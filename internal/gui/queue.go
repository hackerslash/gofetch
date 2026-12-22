package gui

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gofetch/internal/downloader"
)

type settings struct {
	Folder    string `json:"folder"`    // empty means ~/Downloads
	Workers   int    `json:"workers"`   // connections per new download
	MaxActive int    `json:"maxActive"` // downloads at once, 0 means no limit
	SpeedKiB  int64  `json:"speedKiB"`  // for all downloads together, 0 means no limit
	Retries   int    `json:"retries"`   // tries after a failure
	Continue  bool   `json:"continue"`  // resume what was running when gofetch stopped
	Notify    bool   `json:"notify"`
}

var defaultSettings = settings{Workers: 8, MaxActive: 3, Retries: 10, Continue: true, Notify: true}

func settingsPath() string { return filepath.Join(downloader.StateDir(), "settings.json") }

func (s *server) loadSettings() {
	cfg := defaultSettings
	if data, err := os.ReadFile(settingsPath()); err == nil {
		if json.Unmarshal(data, &cfg) != nil || cfg.check() != nil {
			cfg = defaultSettings
		}
	}
	s.cfg = cfg
	s.limit.SetRate(cfg.SpeedKiB << 10)
}

func (c *settings) check() error {
	switch {
	case c.Workers < 1 || c.Workers > 64:
		return errors.New("connections must be between 1 and 64")
	case c.MaxActive < 0 || c.MaxActive > 100:
		return errors.New("downloads at once must be between 0 and 100")
	case c.SpeedKiB < 0 || c.SpeedKiB > 1<<30:
		return errors.New("the speed limit is out of range")
	case c.Retries < 0 || c.Retries > 1000:
		return errors.New("retries must be between 0 and 1000")
	}
	return nil
}

func (s *server) handleSettings(w http.ResponseWriter, r *http.Request) {
	var cfg settings
	if !readJSON(w, r, &cfg) {
		return
	}
	cfg.Folder = strings.TrimRight(downloader.CleanPathInput(cfg.Folder), "/")
	if err := cfg.check(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if cfg.Folder != "" && (!filepath.IsAbs(cfg.Folder) || !downloader.IsExistingDir(cfg.Folder)) {
		http.Error(w, "that download folder does not exist", http.StatusBadRequest)
		return
	}
	if err := downloader.WriteJSON(settingsPath(), cfg); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg = cfg
	s.limit.SetRate(cfg.SpeedKiB << 10)
	s.startQueued()
	writeJSON(w, map[string]bool{"ok": true})
}

type downloadFunc func(context.Context, *downloader.Client) (*downloader.Task, error)

func resumeTask(path string) downloadFunc {
	return func(ctx context.Context, c *downloader.Client) (*downloader.Task, error) { return c.Resume(ctx, path) }
}

// enqueue is called with s.mu held.
func (s *server) enqueue(j *job, fn downloadFunc) {
	j.start, j.Status, j.Error, j.External = fn, "queued", "", false
	j.queuedAt, j.notBefore = time.Now(), time.Time{}
	s.saveQueue()
	s.startQueued()
}

// startQueued fills the free places in order. Callers hold s.mu.
func (s *server) startQueued() {
	if s.ctx.Err() != nil {
		return
	}
	for {
		active := 0
		var next *job
		for _, j := range s.jobs {
			if j.Kind == "download" && j.cancel != nil {
				active++
			}
			if j.Status == "queued" && !time.Now().Before(j.notBefore) && (next == nil || j.queuedAt.Before(next.queuedAt)) {
				next = j
			}
		}
		if next == nil || (s.cfg.MaxActive > 0 && active >= s.cfg.MaxActive) {
			return
		}
		s.begin(next)
	}
}

// pause is called with s.mu held.
func (s *server) pause(j *job) {
	if j.cancel != nil {
		j.cancel()
	} else if j.Status == "queued" {
		j.Status, j.Retry, j.Error = "paused", 0, ""
		s.saveQueue()
	}
}

var retryBase = 2 * time.Second

// retryLater queues j again if err may pass. Callers hold s.mu.
func (s *server) retryLater(j *job, err error) bool {
	if j.progress() > j.before {
		j.Retry = 0
	}
	if j.Retry >= s.cfg.Retries || !downloader.Temporary(err) {
		return false
	}
	wait := min(retryBase<<min(j.Retry, 5), time.Minute)
	j.Retry++
	if j.TaskPath != "" {
		j.start = resumeTask(j.TaskPath)
	}
	j.Status, j.queuedAt, j.notBefore = "queued", time.Now(), time.Now().Add(wait)
	time.AfterFunc(wait+10*time.Millisecond, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.startQueued()
	})
	return true
}

func queuePath() string { return filepath.Join(downloader.StateDir(), "queue.json") }

// saveQueue records which downloads to continue after a restart. It does nothing during shutdown,
// where cancelled downloads would look paused by the user. Callers hold s.mu.
func (s *server) saveQueue() {
	if s.ctx.Err() != nil {
		return
	}
	paths := []string{}
	for i := len(s.order) - 1; i >= 0; i-- {
		j := s.jobs[s.order[i]]
		if j.Kind == "download" && j.TaskPath != "" && (j.cancel != nil || j.Status == "queued") {
			paths = append(paths, j.TaskPath)
		}
	}
	if key := strings.Join(paths, "\n"); key != s.queueSaved {
		if downloader.WriteJSON(queuePath(), paths) == nil {
			s.queueSaved = key
		}
	}
}

func (s *server) loadQueue() {
	var paths []string
	data, err := os.ReadFile(queuePath())
	if err != nil || json.Unmarshal(data, &paths) != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queueSaved = strings.Join(paths, "\n")
	if !s.cfg.Continue {
		s.saveQueue() // forget them, or turning the setting on later would start them
		return
	}
	s.syncTasks()
	for i, p := range paths {
		for _, j := range s.jobs {
			if j.TaskPath == p && (j.Status == "paused" || j.Status == "error") {
				j.start, j.Status, j.Error = resumeTask(p), "queued", ""
				j.queuedAt = time.Now().Add(time.Duration(i)) // keeps their order
			}
		}
	}
	s.startQueued()
}

// tell shows a desktop notification. Callers hold s.mu.
func (s *server) tell(j *job, outcome string) {
	if !s.cfg.Notify {
		return
	}
	title, name := "Download", filepath.Base(j.Output)
	switch j.Kind {
	case "mirror":
		title, name = "Site mirror", j.URL
	case "bench":
		title, name = "Benchmark", j.URL
	}
	go func() { _ = notify(title+" "+outcome, name) }()
}

var notify = nativeNotify

// openable leaves out programs, because other accounts on this machine can reach the API.
var (
	playable = extensions(`mp4 mkv avi mov webm m4v wmv flv ts mpg mpeg m2ts
		mp3 flac wav aac m4a ogg opus wma aiff`)
	openable = extensions(`jpg jpeg png gif webp heic avif bmp tiff zip rar 7z gz tgz bz2 xz zst tar
		pdf doc docx xls xlsx ppt pptx txt md csv epub odt rtf`)
)

func extensions(list string) map[string]bool {
	set := map[string]bool{}
	for _, ext := range strings.Fields(list) {
		set["."+ext] = true
	}
	return set
}

func (s *server) handleOpen(w http.ResponseWriter, r *http.Request) {
	if !isLoopbackHost(r.RemoteAddr) {
		http.Error(w, "files can only be opened on the computer running gofetch", http.StatusForbidden)
		return
	}
	s.mu.Lock()
	var path, ext string
	if j := s.jobs[r.PathValue("id")]; j != nil && j.Kind == "download" {
		ext = strings.ToLower(filepath.Ext(j.Output))
		if j.Status == "done" || (j.Sequential && playable[ext] && j.progress() > 0) {
			path = j.Output
		}
	}
	s.mu.Unlock()
	switch st, err := os.Stat(path); {
	case path == "":
		http.Error(w, "that download is not finished", http.StatusConflict)
	case err != nil:
		http.Error(w, "the file was moved or deleted", http.StatusNotFound)
	case !st.Mode().IsRegular() || !(openable[ext] || playable[ext]):
		http.Error(w, "open this type of file from its folder", http.StatusForbidden)
	default:
		if err := openFile(path); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, map[string]bool{"ok": true})
	}
}

var openFile = openURL // the same system command opens links and files
