package gui

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	_ "embed"
	"encoding/hex"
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
)

//go:embed index.html
var indexHTML []byte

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

	segs   map[int]segment
	cancel context.CancelFunc
}

type pendingTask struct {
	TaskPath string    `json:"taskPath"`
	URL      string    `json:"url"`
	Output   string    `json:"output"`
	Total    int64     `json:"total"`
	Done     int64     `json:"done"`
	Updated  time.Time `json:"updated"`
}

type server struct {
	ctx    context.Context
	token  string
	home   string
	mu     sync.Mutex
	jobs   map[string]*job
	order  []string
	nextID int
}

// Run serves the GUI on addr until ctx ends, opening it in the browser when openBrowser is set.
func Run(ctx context.Context, addr string, openBrowser bool, stdout io.Writer) error {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return err
	}
	home, _ := os.UserHomeDir()
	s := &server{ctx: ctx, token: hex.EncodeToString(buf), home: home, jobs: map[string]*job{}}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	link := fmt.Sprintf("http://%s/#t=%s", ln.Addr(), s.token)
	fmt.Fprintf(stdout, "gofetch gui running at %s\nPress Ctrl+C to stop.\n", link)
	if openBrowser {
		_ = openURL(link)
	}
	srv := &http.Server{Handler: s.routes()}
	go func() {
		<-ctx.Done()
		s.mu.Lock()
		for _, j := range s.jobs {
			if j.cancel != nil {
				j.cancel()
			}
		}
		s.mu.Unlock()
		shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'")
		_, _ = w.Write(indexHTML)
	})
	api := http.NewServeMux()
	api.HandleFunc("GET /api/state", s.handleState)
	api.HandleFunc("POST /api/download", s.handleDownload)
	api.HandleFunc("POST /api/resume", s.handleResume)
	api.HandleFunc("POST /api/mirror", s.handleMirror)
	api.HandleFunc("POST /api/bench", s.handleBench)
	api.HandleFunc("POST /api/jobs/{id}/pause", s.handlePause)
	api.HandleFunc("POST /api/jobs/{id}/remove", s.handleRemove)
	api.HandleFunc("POST /api/discard", s.handleDiscard)
	api.HandleFunc("POST /api/pick", s.handlePick)
	// A secret header keeps other sites in the browser from driving this API.
	mux.Handle("/api/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Gofetch-Token")), []byte(s.token)) != 1 {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		api.ServeHTTP(w, r)
	}))
	return mux
}

func (s *server) handleState(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	jobs := make([]job, 0, len(s.order))
	running := map[string]bool{}
	for _, id := range s.order {
		j := s.jobs[id]
		snap := *j
		snap.Segments = nil
		snap.Files = append([]string(nil), j.Files...)
		snap.Results = append([]bench.Result(nil), j.Results...)
		if j.segs != nil {
			snap.Done = 0
			for _, sg := range j.segs {
				snap.Segments = append(snap.Segments, sg)
				snap.Done += sg.Written
			}
			sort.Slice(snap.Segments, func(a, b int) bool { return snap.Segments[a].Start < snap.Segments[b].Start })
		}
		if j.TaskPath != "" {
			running[j.TaskPath] = true
		}
		jobs = append(jobs, snap)
	}
	s.mu.Unlock()
	writeJSON(w, map[string]any{"jobs": jobs, "pending": pendingTasks(running)})
}

func pendingTasks(skip map[string]bool) []pendingTask {
	paths, _ := filepath.Glob(filepath.Join(downloader.TempRoot(), "*.task"))
	out := []pendingTask{}
	for _, p := range paths {
		if skip[p] {
			continue
		}
		t, err := downloader.LoadTask(p)
		if err != nil || t.Completed {
			continue
		}
		pt := pendingTask{TaskPath: p, URL: t.URL, Output: t.Output, Total: t.TotalSize, Updated: t.UpdatedAt}
		for _, rt := range t.Ranges {
			if rt.PartPath == t.Output {
				pt.Done += rt.BytesWritten
			} else if st, err := os.Stat(rt.PartPath); err == nil {
				pt.Done += st.Size()
			}
		}
		out = append(out, pt)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Updated.After(out[b].Updated) })
	return out
}

func (s *server) handleDownload(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL     string `json:"url"`
		Output  string `json:"output"`
		Workers int    `json:"workers"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	if !isHTTP(req.URL) {
		http.Error(w, "URL must start with http:// or https://", http.StatusBadRequest)
		return
	}
	out := s.outputPath(req.Output, downloader.FilenameFromURL(req.URL))
	dlOut := out
	if cleaned := downloader.CleanPathInput(req.Output); cleaned == "" {
		dlOut = filepath.Join(s.home, "Downloads")
	} else if strings.HasSuffix(cleaned, "/") || downloader.IsExistingDir(cleaned) {
		dlOut = cleaned
	}
	workers := req.Workers
	if workers < 1 {
		workers = 8
	}
	j := s.add("download", req.URL, out, downloader.TaskPath(req.URL, out))
	if j == nil {
		http.Error(w, "that file is already downloading", http.StatusConflict)
		return
	}
	s.runDownload(j, func(ctx context.Context, c *downloader.Client) (*downloader.Task, error) {
		return c.Download(ctx, req.URL, dlOut, workers)
	})
	writeJSON(w, map[string]string{"id": j.ID})
}

func (s *server) handleResume(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TaskPath string `json:"taskPath"`
		ID       string `json:"id"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	var j *job
	if req.ID != "" {
		s.mu.Lock()
		j = s.jobs[req.ID]
		if j != nil && j.Status == "running" {
			j = nil
		} else if j != nil {
			j.Status = "running"
		}
		s.mu.Unlock()
		if j == nil {
			http.Error(w, "no paused download with that id", http.StatusBadRequest)
			return
		}
	} else {
		if !s.isTaskFile(req.TaskPath) {
			http.Error(w, "unknown task", http.StatusBadRequest)
			return
		}
		t, err := downloader.LoadTask(req.TaskPath)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		j = s.add("download", t.URL, t.Output, req.TaskPath)
		if j == nil {
			http.Error(w, "that file is already downloading", http.StatusConflict)
			return
		}
	}
	s.mu.Lock()
	taskPath := j.TaskPath
	s.mu.Unlock()
	s.runDownload(j, func(ctx context.Context, c *downloader.Client) (*downloader.Task, error) {
		return c.Resume(ctx, taskPath)
	})
	writeJSON(w, map[string]string{"id": j.ID})
}

func (s *server) runDownload(j *job, fn func(context.Context, *downloader.Client) (*downloader.Task, error)) {
	ctx, cancel := context.WithCancel(s.ctx)
	s.mu.Lock()
	j.Status, j.Error, j.cancel, j.Started = "running", "", cancel, time.Now()
	j.segs = map[int]segment{}
	s.mu.Unlock()
	c := downloader.New()
	c.Progress = func(ev downloader.ProgressEvent) {
		s.mu.Lock()
		defer s.mu.Unlock()
		j.Total = ev.TotalSize
		if ev.Output != "" {
			j.Output = ev.Output
		}
		if ev.TaskPath != "" {
			j.TaskPath = ev.TaskPath
		}
		j.segs[ev.Segment] = segment{Start: ev.SegmentStart, End: ev.SegmentEnd, Written: ev.SegmentWritten, Done: ev.Done}
	}
	go func() {
		_, err := fn(ctx, c)
		s.finish(j, ctx, err)
	}()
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
	j := s.add("mirror", req.URL, out, "")
	ctx, cancel := context.WithCancel(s.ctx)
	s.mu.Lock()
	j.Status, j.cancel, j.Started = "running", cancel, time.Now()
	s.mu.Unlock()
	opts := mirror.Options{OutputDir: out, Workers: req.Workers, MaxDepth: req.Depth, OnFile: func(f string) {
		s.mu.Lock()
		defer s.mu.Unlock()
		j.Done++
		j.Files = append(j.Files, f)
		if len(j.Files) > maxListedFiles {
			j.Files = j.Files[len(j.Files)-maxListedFiles:]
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
	j := s.add("bench", urls[0], "", "")
	ctx, cancel := context.WithCancel(s.ctx)
	s.mu.Lock()
	j.Status, j.cancel, j.Started, j.Total = "running", cancel, time.Now(), int64(len(urls))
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
	j := s.jobs[r.PathValue("id")]
	if j != nil && j.cancel != nil {
		j.cancel()
	}
	s.mu.Unlock()
	writeJSON(w, map[string]bool{"ok": j != nil})
}

func (s *server) handleRemove(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	defer s.mu.Unlock()
	if j := s.jobs[id]; j != nil && j.Status == "running" {
		http.Error(w, "stop it before clearing it", http.StatusConflict)
		return
	}
	s.drop(id)
	writeJSON(w, map[string]bool{"ok": true})
}

func (s *server) handleDiscard(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TaskPath string `json:"taskPath"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	if !s.isTaskFile(req.TaskPath) {
		http.Error(w, "unknown task", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	for _, j := range s.jobs {
		if j.TaskPath == req.TaskPath && j.Status == "running" {
			s.mu.Unlock()
			http.Error(w, "pause the download first", http.StatusConflict)
			return
		}
	}
	s.mu.Unlock()
	if t, err := downloader.LoadTask(req.TaskPath); err == nil {
		if t.TempDir != "" {
			_ = os.RemoveAll(t.TempDir)
		}
		if !t.Completed {
			_ = os.Remove(t.Output)
		}
	}
	_ = os.Remove(req.TaskPath)
	writeJSON(w, map[string]bool{"ok": true})
}

// add registers a running job, or returns nil if another run already owns taskPath.
func (s *server) add(kind, raw, output, taskPath string) *job {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, old := range s.jobs {
		if taskPath != "" && old.TaskPath == taskPath {
			if old.Status == "running" {
				return nil
			}
			s.drop(id)
		}
	}
	s.nextID++
	j := &job{ID: fmt.Sprint(s.nextID), Kind: kind, URL: raw, Output: output, TaskPath: taskPath, Status: "running", Started: time.Now()}
	s.jobs[j.ID] = j
	s.order = append([]string{j.ID}, s.order...)
	return j
}

func (s *server) drop(id string) {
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
	switch {
	case ctx.Err() != nil:
		j.Status = "paused"
	case err != nil:
		j.Status, j.Error = "error", err.Error()
	default:
		j.Status = "done"
	}
}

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

// outputPath resolves a user-supplied save location; empty means ~/Downloads, and a directory gets the default name.
func (s *server) outputPath(out, name string) string {
	out = downloader.CleanPathInput(out)
	if out == "" {
		out = filepath.Join(s.home, "Downloads")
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

func (s *server) isTaskFile(p string) bool {
	return filepath.Dir(p) == downloader.TempRoot() && strings.HasSuffix(p, ".task")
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
