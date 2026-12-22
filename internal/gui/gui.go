package gui

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"gofetch/internal/bench"
	"gofetch/internal/downloader"
	"gofetch/internal/mirror"
	"gofetch/internal/update"
)

//go:embed index.html
var indexHTML []byte

//go:embed favicon.svg
var faviconSVG []byte

const maxListedFiles = 200

type segment struct {
	Start   int64 `json:"start"`
	End     int64 `json:"end"`
	Written int64 `json:"written"`
	Done    bool  `json:"done"`
}

type job struct {
	ID       string         `json:"id"`
	Kind     string         `json:"kind"`
	Status   string         `json:"status"`
	Error    string         `json:"error,omitempty"`
	URL      string         `json:"url"`
	Output   string         `json:"output"`
	TaskPath string         `json:"taskPath,omitempty"`
	Total    int64          `json:"total"`
	Done     int64          `json:"done"`
	Segments []segment      `json:"segments,omitempty"`
	Files    []string       `json:"files,omitempty"`
	Skipped  int            `json:"skipped,omitempty"`
	Results  []bench.Result `json:"results,omitempty"`
	Started  time.Time      `json:"started"`
	External bool           `json:"external,omitempty"` // running in another gofetch process
	Retry    int            `json:"retry,omitempty"`    // failed tries in a row

	Sequential bool `json:"sequential,omitempty"`

	segs   map[int]segment
	cancel context.CancelFunc
	client *downloader.Client // of the current try

	start     downloadFunc
	queuedAt  time.Time
	notBefore time.Time // when to try again after a failure
	before    int64     // progress when the current try started
}

// DefaultAddr is fixed so the GUI always has the same home link.
const DefaultAddr = "127.0.0.1:4633"

type server struct {
	ctx   context.Context
	quit  context.CancelFunc
	link  string
	token string // set only when the GUI is reachable from other machines
	home  string
	mu    sync.Mutex
	jobs  map[string]*job
	order []string
	wg    sync.WaitGroup

	jobsSaved time.Time

	cfg        settings
	limit      downloader.Limiter
	queueSaved string

	updated string // release installed while running, active after a restart
}

// Run serves the GUI on addr (DefaultAddr when empty) until ctx ends, opening it in the
// browser when openBrowser is set. If a gofetch GUI already runs there, it opens that one.
func Run(ctx context.Context, addr string, openBrowser, autoUpdate bool, stdout io.Writer) error {
	return run(ctx, addr, openBrowser, autoUpdate, stdout, func(*server) {
		fmt.Fprintln(stdout, "Press Ctrl+C to stop.")
	})
}

// run calls ready once the GUI is up, but not if one was already running.
func run(ctx context.Context, addr string, openBrowser, autoUpdate bool, stdout io.Writer, ready func(*server)) error {
	ctx, quit := context.WithCancel(ctx)
	defer quit()
	open := func(link string) {
		if openBrowser {
			_ = openURL(link)
		}
	}
	want := addr
	if want == "" {
		want = DefaultAddr
	}
	ln, err := net.Listen("tcp", want)
	if err != nil {
		if link := runningGUI(want); link != "" {
			fmt.Fprintf(stdout, "gofetch gui is already running at %s\n", link)
			open(link)
			return nil
		}
		if addr != "" {
			return err
		}
		fmt.Fprintf(stdout, "%s is taken by another program, using a different port this time.\n", want)
		if ln, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
			return err
		}
	}
	home, _ := os.UserHomeDir()
	s := &server{ctx: ctx, quit: quit, home: home, jobs: map[string]*job{}}
	link := fmt.Sprintf("http://%s/", ln.Addr())
	if !ln.Addr().(*net.TCPAddr).IP.IsLoopback() {
		if s.token, err = savedToken(); err != nil {
			ln.Close()
			return err
		}
		link += "#t=" + s.token
	}
	s.link = link
	s.loadSettings()
	s.loadJobs()
	s.loadQueue()
	fmt.Fprintf(stdout, "gofetch gui running at %s\n", link)
	ready(s)
	open(link)
	if autoUpdate {
		go s.update(stdout)
	}
	srv := &http.Server{Handler: s.routes()}
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-drained // so the reply to /api/quit still goes out
	// Exiting earlier would lose the final progress save of running downloads.
	saved := make(chan struct{})
	go func() { s.wg.Wait(); close(saved) }()
	select {
	case <-saved:
	case <-time.After(5 * time.Second):
	}
	return nil
}

// update installs a newer release for the next start. Running downloads are not interrupted.
func (s *server) update(stdout io.Writer) {
	u, err := update.New()
	if err != nil {
		return
	}
	tag, err := u.Run(s.ctx)
	if err != nil && !errors.Is(err, update.ErrDevBuild) && s.ctx.Err() == nil {
		fmt.Fprintf(stdout, "Automatic update failed: %v\n", err)
	}
	if err != nil || tag == "" {
		return
	}
	fmt.Fprintf(stdout, "Updated to %s. Restart gofetch to use it.\n", tag)
	s.mu.Lock()
	s.updated = tag
	s.mu.Unlock()
}

func (s *server) updateReady() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.updated
}

// summary describes the current activity for the tray menu.
func (s *server) summary() (text string, canPause, canResume bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var running, waiting int
	var done, total int64
	for _, j := range s.jobs {
		if j.Kind != "download" {
			continue
		}
		switch {
		case j.Status == "queued":
			waiting++
			canPause = true
		case j.Status == "running" && j.cancel != nil:
			running++
			canPause = true
			if j.Total > 0 {
				done, total = done+j.progress(), total+j.Total
			}
		case j.Status == "paused" && j.TaskPath != "":
			canResume = true
		}
	}
	switch {
	case running == 0 && waiting == 0:
		return "No active downloads", canPause, canResume
	case total > 0:
		text = fmt.Sprintf("%d downloading, %d%%", running, done*100/total)
	default:
		text = fmt.Sprintf("%d downloading", running)
	}
	if waiting > 0 {
		text += fmt.Sprintf(", %d waiting", waiting)
	}
	return text, canPause, canResume
}

func (s *server) pauseAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.Kind == "download" {
			s.pause(j)
		}
	}
}

func (s *server) resumeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncTasks()
	for _, j := range s.jobs {
		if j.Kind == "download" && j.Status == "paused" && j.TaskPath != "" {
			s.resume(j)
		}
	}
}

// savedToken returns the access token, kept between runs so a remote browser stays signed in.
func savedToken() (string, error) {
	path := filepath.Join(downloader.StateDir(), "token")
	if data, err := os.ReadFile(path); err == nil && len(data) > 0 {
		return string(data), nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", err
	}
	token := rand.Text()
	return token, os.WriteFile(path, []byte(token), 0o600)
}

// runningGUI returns the home link of the gofetch GUI at addr, or "" if something else is there.
func runningGUI(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return ""
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	link := "http://" + net.JoinHostPort(host, port) + "/"
	client := &http.Client{Timeout: 2 * time.Second}
	res, err := client.Get(link + "ping")
	if err != nil {
		return ""
	}
	defer res.Body.Close()
	var pong struct {
		App   string `json:"app"`
		Token bool   `json:"token"`
	}
	if json.NewDecoder(io.LimitReader(res.Body, 1024)).Decode(&pong) != nil || pong.App != "gofetch" {
		return ""
	}
	if pong.Token {
		if token, err := savedToken(); err == nil {
			link += "#t=" + token
		}
	}
	return link
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(indexHTML)
	})
	mux.HandleFunc("GET /favicon.svg", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/svg+xml")
		_, _ = w.Write(faviconSVG)
	})
	mux.HandleFunc("GET /ping", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"app": "gofetch", "token": s.token != ""})
	})
	api := http.NewServeMux()
	api.HandleFunc("GET /api/state", s.handleState)
	api.HandleFunc("POST /api/download", s.handleDownload)
	api.HandleFunc("POST /api/resume", s.handleResume)
	api.HandleFunc("POST /api/mirror", s.handleMirror)
	api.HandleFunc("POST /api/bench", s.handleBench)
	api.HandleFunc("POST /api/jobs/{id}/pause", s.handlePause)
	api.HandleFunc("POST /api/jobs/{id}/remove", s.handleRemove)
	api.HandleFunc("POST /api/jobs/{id}/discard", s.handleDiscard)
	api.HandleFunc("POST /api/jobs/{id}/replace", s.handleReplace)
	api.HandleFunc("POST /api/jobs/{id}/reveal", s.handleReveal)
	api.HandleFunc("POST /api/jobs/{id}/open", s.handleOpen)
	api.HandleFunc("POST /api/jobs/{id}/sequential", s.handleSequential)
	api.HandleFunc("POST /api/settings", s.handleSettings)
	api.HandleFunc("POST /api/pick", s.handlePick)
	api.HandleFunc("POST /api/quit", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]bool{"ok": true})
		s.quit()
	})
	mux.Handle("/api/", http.NewCrossOriginProtection().Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.token != "" {
			if subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Gofetch-Token")), []byte(s.token)) != 1 {
				http.Error(w, "open the link printed by `gofetch gui`", http.StatusForbidden)
				return
			}
		} else if !isLoopbackHost(r.Host) {
			// Stops a site from pointing its own domain at 127.0.0.1 to reach this API.
			http.Error(w, "open gofetch at 127.0.0.1 or localhost", http.StatusForbidden)
			return
		}
		api.ServeHTTP(w, r)
	})))
	return mux
}

func isLoopbackHost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return strings.EqualFold(host, "localhost") || (ip != nil && ip.IsLoopback())
}

var pageVersion = fmt.Sprintf("%x", sha256.Sum256(indexHTML))[:12]

func (s *server) handleState(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.syncTasks()
	jobs := make([]job, 0, len(s.order))
	for _, id := range s.order {
		j := s.jobs[id]
		snap := *j
		snap.Segments = nil
		snap.Files = append([]string(nil), j.Files...)
		snap.Results = append([]bench.Result(nil), j.Results...)
		if j.segs != nil {
			snap.Done = j.progress()
			for _, sg := range j.segs {
				snap.Segments = append(snap.Segments, sg)
			}
			sort.Slice(snap.Segments, func(a, b int) bool { return snap.Segments[a].Start < snap.Segments[b].Start })
		}
		jobs = append(jobs, snap)
	}
	updated, cfg := s.updated, s.cfg
	s.mu.Unlock()
	// Pages loaded from v0.3.1 and earlier still expect "pending".
	writeJSON(w, map[string]any{"jobs": jobs, "pending": []job{}, "page": pageVersion, "updated": updated, "settings": cfg})
}

// syncTasks makes the job list match the task files on disk, which cover downloads from
// earlier runs, the command line and other gofetch processes. Downloads running in this
// process are left alone. Callers hold s.mu.
func (s *server) syncTasks() {
	downloader.MigrateLegacyTasks()
	byPath := map[string]*job{}
	for _, j := range s.jobs {
		if j.TaskPath != "" {
			byPath[j.TaskPath] = j
		}
	}
	type found struct {
		path string
		task *downloader.Task
	}
	var fresh []found
	onDisk := map[string]bool{}
	for _, p := range downloader.TaskFiles() {
		onDisk[p] = true
		j := byPath[p]
		if j != nil && (j.cancel != nil || j.Status == "queued") {
			continue
		}
		t, err := downloader.LoadTask(p)
		if err != nil {
			continue
		}
		if j == nil {
			fresh = append(fresh, found{p, t})
			continue
		}
		j.load(t)
	}
	sort.Slice(fresh, func(a, b int) bool { return fresh[a].task.CreatedAt.Before(fresh[b].task.CreatedAt) })
	for _, f := range fresh {
		j := s.insert("download", f.task.URL, f.task.Output, f.path)
		j.Started = f.task.CreatedAt
		j.load(f.task)
	}
	for p, j := range byPath {
		if !onDisk[p] && j.cancel == nil && j.Status != "queued" {
			s.drop(j.ID)
		}
	}
}

func (j *job) load(t *downloader.Task) {
	j.URL, j.Output, j.Total, j.Error, j.External = t.URL, t.Output, t.TotalSize, "", false
	j.Sequential = t.Sequential
	j.segs = map[int]segment{}
	for i, rt := range t.Ranges {
		sg := segment{Start: rt.Start, End: rt.End, Written: rt.BytesWritten, Done: rt.Done}
		if !t.Completed {
			_, sg.Written = t.Stored(rt)
		}
		j.segs[i] = sg
	}
	switch {
	case t.Completed:
		j.Status = "done"
	case downloader.IsRunning(t.Output):
		j.Status, j.External = "running", true
	case t.Error != "":
		j.Status, j.Error = "error", t.Error
	default:
		j.Status = "paused"
	}
}

func (j *job) progress() int64 {
	var done int64
	for _, sg := range j.segs {
		done += sg.Written
	}
	return done
}

func (s *server) handleDownload(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL     string `json:"url"`
		Output  string `json:"output"`
		Workers int    `json:"workers"`
		Paused  bool   `json:"paused"`

		Sequential bool `json:"sequential"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	if !isHTTP(req.URL) {
		http.Error(w, "URL must start with http:// or https://", http.StatusBadRequest)
		return
	}
	dest := downloader.CleanPathInput(req.Output)
	if dest == "" {
		dest = s.downloads()
	}
	out := s.outputPath(dest, downloader.FilenameFromURL(req.URL))
	workers := req.Workers
	if workers < 1 {
		workers = 8
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncTasks()
	taskPath := downloader.TaskPath(req.URL, out)
	again := false
	for id, old := range s.jobs {
		if old.Kind != "download" || (old.Output != out && old.TaskPath != taskPath) {
			continue
		}
		if old.Status == "running" || old.Status == "queued" {
			http.Error(w, "that file is already downloading", http.StatusConflict)
			return
		}
		again = again || old.Status == "done"
		if old.Status != "done" && old.progress() > 0 {
			http.Error(w, downloader.ErrUnfinished.Error(), http.StatusConflict)
			return
		}
		s.drop(id)
	}
	if _, err := downloader.Enqueue(req.URL, dest, workers, req.Sequential); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	j := s.insert("download", req.URL, out, taskPath)
	j.Sequential = req.Sequential
	if req.Paused {
		j.Status = "paused"
	} else {
		s.enqueue(j, func(ctx context.Context, c *downloader.Client) (*downloader.Task, error) {
			c.KeepUnfinished = !again
			return c.Download(ctx, req.URL, dest, workers)
		})
	}
	writeJSON(w, map[string]string{"id": j.ID})
}

func (s *server) handleResume(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID string `json:"id"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if j := s.jobs[req.ID]; j != nil && j.Status == "queued" {
		s.begin(j) // the user does not want to wait for its turn
		writeJSON(w, map[string]string{"id": j.ID})
		return
	}
	j := s.stoppedDownload(w, req.ID)
	if j == nil {
		return
	}
	s.resume(j)
	writeJSON(w, map[string]string{"id": j.ID})
}

func (s *server) handleReplace(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL string `json:"url"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	req.URL = strings.TrimSpace(req.URL)
	if !isHTTP(req.URL) {
		http.Error(w, "URL must start with http:// or https://", http.StatusBadRequest)
		return
	}
	id := r.PathValue("id")
	s.mu.Lock()
	j := s.stoppedDownload(w, id)
	if j == nil {
		s.mu.Unlock()
		return
	}
	taskPath := j.TaskPath
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), time.Minute)
	defer cancel()
	if err := downloader.New().ReplaceURL(ctx, taskPath, req.URL); err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if j = s.stoppedDownload(w, id); j == nil {
		return
	}
	s.resume(j)
	writeJSON(w, map[string]string{"id": j.ID})
}

// stoppedDownload finds a download that can be resumed, or writes the error. Callers hold s.mu.
func (s *server) stoppedDownload(w http.ResponseWriter, id string) *job {
	s.syncTasks()
	j := s.jobs[id]
	switch {
	case j == nil || j.TaskPath == "" || j.Status == "done":
		http.Error(w, "no unfinished download with that id", http.StatusNotFound)
	case j.Status == "running" || j.Status == "queued":
		http.Error(w, "that file is already downloading", http.StatusConflict)
	default:
		return j
	}
	return nil
}

func (s *server) resume(j *job) {
	j.Retry = 0
	s.enqueue(j, resumeTask(j.TaskPath))
}

// begin starts a queued download in the background. Callers hold s.mu.
func (s *server) begin(j *job) {
	j.before = j.progress()
	ctx, cancel := context.WithCancel(s.ctx)
	j.Status, j.Error, j.External, j.cancel, j.Started = "running", "", false, cancel, time.Now()
	c := downloader.New()
	c.Limiter = &s.limit
	c.SetSequential(j.Sequential)
	j.client = c
	fn, first := j.start, true
	c.Progress = func(ev downloader.ProgressEvent) {
		s.mu.Lock()
		defer s.mu.Unlock()
		j.Total, j.URL = ev.TotalSize, ev.URL
		if ev.Output != "" {
			j.Output = ev.Output
		}
		if ev.TaskPath != j.TaskPath {
			for id, other := range s.jobs {
				if other.TaskPath == ev.TaskPath {
					s.drop(id)
				}
			}
			j.TaskPath = ev.TaskPath
			s.saveQueue()
		}
		if first {
			j.segs, first = map[int]segment{}, false
		}
		if ev.Gone() {
			delete(j.segs, ev.Segment)
			return
		}
		j.segs[ev.Segment] = segment{Start: ev.SegmentStart, End: ev.SegmentEnd, Written: ev.SegmentWritten, Done: ev.Done}
	}
	s.saveQueue()
	s.wg.Go(func() {
		_, err := fn(ctx, c)
		s.finish(j, ctx, err)
	})
}

func (s *server) handleMirror(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL     string `json:"url"`
		Output  string `json:"output"`
		Workers int    `json:"workers"`
		Depth   int    `json:"depth"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	u, err := url.Parse(req.URL)
	if err != nil || !isHTTP(req.URL) {
		http.Error(w, "URL must start with http:// or https://", http.StatusBadRequest)
		return
	}
	out := s.outputPath(req.Output, "mirror-"+u.Hostname())
	ctx, cancel := context.WithCancel(s.ctx)
	s.mu.Lock()
	j := s.insert("mirror", req.URL, out, "")
	j.cancel = cancel
	s.mu.Unlock()
	opts := mirror.Options{OutputDir: out, Workers: req.Workers, MaxDepth: req.Depth, OnFile: func(f string) {
		s.mu.Lock()
		defer s.mu.Unlock()
		j.Done++
		j.Files = append(j.Files, f)
		if len(j.Files) > maxListedFiles {
			j.Files = j.Files[len(j.Files)-maxListedFiles:]
		}
		if time.Since(s.jobsSaved) > 2*time.Second {
			s.saveJobs()
		}
	}}
	go func() {
		res, err := mirror.Run(ctx, http.DefaultClient, req.URL, opts)
		s.mu.Lock()
		j.Skipped = len(res.Skipped)
		s.mu.Unlock()
		s.finish(j, ctx, err)
	}()
	writeJSON(w, map[string]string{"id": j.ID})
}

func (s *server) handleBench(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URLs    []string `json:"urls"`
		Samples int      `json:"samples"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	var urls []string
	for _, u := range req.URLs {
		if u = strings.TrimSpace(u); isHTTP(u) {
			urls = append(urls, u)
		}
	}
	if len(urls) == 0 {
		http.Error(w, "add at least one http(s) URL", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithCancel(s.ctx)
	s.mu.Lock()
	j := s.insert("bench", urls[0], "", "")
	j.cancel, j.Total = cancel, int64(len(urls))
	s.mu.Unlock()
	client := &http.Client{Timeout: 30 * time.Second}
	go func() {
		results := bench.Run(ctx, client, urls, req.Samples, func(res bench.Result) {
			s.mu.Lock()
			defer s.mu.Unlock()
			j.Done++
			j.Results = append(j.Results, res)
		})
		s.mu.Lock()
		j.Results = results
		s.mu.Unlock()
		s.finish(j, ctx, nil)
	}()
	writeJSON(w, map[string]string{"id": j.ID})
}

func (s *server) handlePause(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[r.PathValue("id")]
	if j != nil && j.External {
		http.Error(w, "this download runs in another gofetch, pause it there", http.StatusConflict)
		return
	}
	if j != nil {
		s.pause(j)
	}
	writeJSON(w, map[string]bool{"ok": j != nil})
}

func (s *server) handleSequential(w http.ResponseWriter, r *http.Request) {
	var req struct {
		On bool `json:"on"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncTasks()
	j := s.jobs[r.PathValue("id")]
	if j == nil || j.TaskPath == "" || j.Status == "done" {
		http.Error(w, "no unfinished download with that id", http.StatusNotFound)
		return
	}
	if j.cancel != nil {
		j.client.SetSequential(req.On)
	} else if err := downloader.SetSequential(j.TaskPath, req.On); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	j.Sequential = req.On
	writeJSON(w, map[string]bool{"ok": true})
}

// handleRemove clears an entry, and deletes the finished file only when asked.
func (s *server) handleRemove(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DeleteFile bool `json:"deleteFile"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1024)).Decode(&req); err != nil && err != io.EOF {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return
	}
	id := r.PathValue("id")
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncTasks()
	if j := s.jobs[id]; j != nil {
		if j.Status == "running" || j.Status == "queued" {
			http.Error(w, "stop it before clearing it", http.StatusConflict)
			return
		}
		if j.TaskPath != "" {
			if j.Status != "done" {
				http.Error(w, "this download is unfinished, discard it instead", http.StatusConflict)
				return
			}
			if req.DeleteFile {
				if err := os.Remove(j.Output); err != nil && !os.IsNotExist(err) {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
			}
			if err := os.Remove(j.TaskPath); err != nil && !os.IsNotExist(err) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
	}
	s.drop(id)
	writeJSON(w, map[string]bool{"ok": true})
}

func (s *server) handleDiscard(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.stoppedDownload(w, r.PathValue("id"))
	if j == nil {
		return
	}
	if err := downloader.DiscardTask(j.TaskPath); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	s.drop(j.ID)
	writeJSON(w, map[string]bool{"ok": true})
}

// jobsPath lists mirrors and benchmarks, which have no task files.
func jobsPath() string { return filepath.Join(downloader.StateDir(), "jobs.json") }

func (s *server) loadJobs() {
	data, err := os.ReadFile(jobsPath())
	if err != nil {
		return
	}
	var jobs []*job
	if json.Unmarshal(data, &jobs) != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range jobs {
		if j.Status == "running" {
			j.Status = "paused" // gofetch was cut off while it ran
		}
		s.jobs[j.ID] = j
		s.order = append(s.order, j.ID)
	}
}

// saveJobs is called with s.mu held.
// ponytail: two GUIs on different ports overwrite each other's history, use one file per job if that matters.
func (s *server) saveJobs() {
	jobs := []*job{}
	for _, id := range s.order {
		if j := s.jobs[id]; j.Kind != "download" {
			jobs = append(jobs, j)
		}
	}
	s.jobsSaved = time.Now()
	_ = downloader.WriteJSON(jobsPath(), jobs)
}

// insert adds a job at the top of the list. Callers hold s.mu.
func (s *server) insert(kind, raw, output, taskPath string) *job {
	// Random ids, because a page left open across a restart must not act on another job.
	j := &job{ID: rand.Text(), Kind: kind, URL: raw, Output: output, TaskPath: taskPath, Status: "running", Started: time.Now()}
	s.jobs[j.ID] = j
	s.order = append([]string{j.ID}, s.order...)
	if kind != "download" {
		s.saveJobs()
	}
	return j
}

func (s *server) drop(id string) {
	if j := s.jobs[id]; j != nil && j.Kind != "download" {
		defer s.saveJobs()
	}
	delete(s.jobs, id)
	for i, o := range s.order {
		if o == id {
			s.order = append(s.order[:i], s.order[i+1:]...)
			break
		}
	}
}

func (s *server) finish(j *job, ctx context.Context, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stopped := ctx.Err() != nil
	j.cancel()
	j.cancel = nil
	if _, statErr := os.Stat(j.TaskPath); statErr != nil || errors.Is(err, downloader.ErrUnfinished) {
		// Nothing of this run was saved, so there is nothing to resume.
		j.TaskPath = ""
	}
	switch {
	case stopped && (err != nil || j.Kind != "download"):
		j.Status = "paused"
	case err != nil:
		j.Status, j.Error = "error", err.Error()
		if j.Kind == "download" && s.retryLater(j, err) {
			break
		}
		s.tell(j, "failed")
	default:
		j.Status, j.Retry = "done", 0
		s.tell(j, "finished")
	}
	if j.Kind != "download" {
		s.saveJobs()
		return
	}
	s.saveQueue()
	s.startQueued()
}

func (s *server) handleReveal(w http.ResponseWriter, r *http.Request) {
	if !isLoopbackHost(r.RemoteAddr) {
		http.Error(w, "folders can only be opened on the computer running gofetch", http.StatusForbidden)
		return
	}
	s.mu.Lock()
	var path string
	if j := s.jobs[r.PathValue("id")]; j != nil {
		path = j.Output
	}
	s.mu.Unlock()
	if path == "" {
		http.Error(w, "no folder for that item", http.StatusNotFound)
		return
	}
	if _, err := os.Stat(path); err != nil {
		path = filepath.Dir(path)
		if _, err := os.Stat(path); err != nil {
			http.Error(w, "that folder no longer exists", http.StatusNotFound)
			return
		}
	}
	if err := reveal(path); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]bool{"ok": true})
}

var reveal = nativeReveal

func (s *server) handlePick(w http.ResponseWriter, r *http.Request) {
	path, err := chooseFolder()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]string{"path": path})
}

var chooseFolder = nativeChooseFolder

func nativeChooseFolder() (string, error) {
	switch runtime.GOOS {
	case "darwin":
		if _, err := exec.LookPath("osascript"); err != nil {
			return "", fmt.Errorf("osascript not found")
		}
		out, err := exec.Command("osascript", "-e", `POSIX path of (choose folder with prompt "Choose save location")`).Output()
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok && strings.Contains(string(ee.Stderr), "User canceled") {
				return "", nil
			}
			return "", fmt.Errorf("folder picker failed: %w", err)
		}
		picked := strings.TrimSpace(string(out))
		if len(picked) > 1 {
			picked = strings.TrimSuffix(picked, "/")
		}
		return picked, nil
	case "windows":
		script := `Add-Type -AssemblyName System.Windows.Forms; $d = New-Object System.Windows.Forms.FolderBrowserDialog; $d.Description = 'Choose save location'; if ($d.ShowDialog() -eq 'OK') { $d.SelectedPath }`
		out, err := exec.Command("powershell", "-NoProfile", "-STA", "-Command", script).Output()
		if err != nil {
			return "", fmt.Errorf("folder picker failed: %w", err)
		}
		return strings.TrimSpace(string(out)), nil
	default:
		if _, err := exec.LookPath("zenity"); err == nil {
			out, err := exec.Command("zenity", "--file-selection", "--directory", "--title=Choose save location").Output()
			if err != nil {
				return "", nil
			}
			return strings.TrimSpace(string(out)), nil
		}
		if _, err := exec.LookPath("kdialog"); err == nil {
			out, err := exec.Command("kdialog", "--getexistingdirectory", ".", "--title", "Choose save location").Output()
			if err != nil {
				return "", nil
			}
			return strings.TrimSpace(string(out)), nil
		}
		return "", fmt.Errorf("no folder picker found (install zenity)")
	}
}

// downloads ends in a slash so it counts as a folder even before it exists.
func (s *server) downloads() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cfg.Folder != "" {
		return s.cfg.Folder + "/"
	}
	return filepath.Join(s.home, "Downloads") + "/"
}

// outputPath resolves a user-supplied save location; empty means ~/Downloads, and a directory gets the default name.
func (s *server) outputPath(out, name string) string {
	out = downloader.CleanPathInput(out)
	if out == "" {
		out = s.downloads()
	}
	if st, err := os.Stat(out); strings.HasSuffix(out, "/") || (err == nil && st.IsDir()) {
		out = filepath.Join(out, name)
	}
	abs, err := filepath.Abs(out)
	if err != nil {
		return out
	}
	return abs
}

func isHTTP(raw string) bool {
	return strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://")
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(v); err != nil {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func openURL(link string) error {
	switch runtime.GOOS {
	case "darwin":
		return exec.Command("open", link).Start()
	case "windows":
		return exec.Command("rundll32", "url.dll,FileProtocolHandler", link).Start()
	default:
		return exec.Command("xdg-open", link).Start()
	}
}
