package gui

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gofetch/internal/downloader"
)

type rig struct {
	*testing.T
	s     *server
	files *httptest.Server
	hold  chan struct{} // closed to let downloads finish
	fail  atomic.Int32  // number of requests to answer with 503
	dir   string
}

func newRig(t *testing.T, cfg settings) *rig {
	isolate(t.Setenv, t.TempDir())
	r := &rig{T: t, hold: make(chan struct{}), dir: t.TempDir()}
	r.files = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if r.fail.Add(-1) >= 0 {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		if q.Method == http.MethodGet {
			select {
			case <-r.hold:
			case <-q.Context().Done():
				return
			}
		}
		http.ServeContent(w, q, "f.bin", time.Time{}, bytes.NewReader(make([]byte, 1000)))
	}))
	r.s = r.start(cfg)
	t.Cleanup(func() { r.s.quit(); r.s.wg.Wait(); r.files.Close() })
	return r
}

func (r *rig) start(cfg settings) *server {
	ctx, quit := context.WithCancel(context.Background())
	return &server{ctx: ctx, quit: quit, home: r.dir, jobs: map[string]*job{}, cfg: cfg}
}

func (r *rig) post(path, body string) (int, string) {
	req := httptest.NewRequest("POST", "http://127.0.0.1"+path, strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:1"
	w := httptest.NewRecorder()
	r.s.routes().ServeHTTP(w, req)
	return w.Code, w.Body.String()
}

func (r *rig) add(name, extra string) *job {
	r.Helper()
	code, msg := r.post("/api/download", `{"url":"`+r.files.URL+"/"+name+`","output":"`+filepath.ToSlash(filepath.Join(r.dir, name))+`","workers":2`+extra+`}`)
	if code != 200 {
		r.Fatalf("adding %s got %d %s", name, code, msg)
	}
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	return r.s.jobs[r.s.order[0]]
}

func (r *rig) wait(j *job, status string) {
	r.Helper()
	var got string
	for range 300 {
		r.s.mu.Lock()
		got = j.Status + " " + j.Error
		ok := j.Status == status
		r.s.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	r.Fatalf("%s is %q, want %s", filepath.Base(j.Output), got, status)
}

func TestQueueRunsOneAtATime(t *testing.T) {
	r := newRig(t, settings{MaxActive: 1})
	a, b, c := r.add("a.bin", ""), r.add("b.bin", ""), r.add("c.bin", "")
	r.wait(a, "running")
	r.wait(b, "queued")
	if code, _ := r.post("/api/jobs/"+b.ID+"/pause", "{}"); code != 200 {
		t.Fatal(code)
	}
	r.wait(b, "paused")
	if code, msg := r.post("/api/resume", `{"id":"`+c.ID+`"}`); code != 200 {
		t.Fatal(msg)
	}
	r.wait(c, "running") // start now ignores the limit
	close(r.hold)
	r.wait(a, "done")
	r.wait(c, "done")
	r.wait(b, "paused")
}

func TestQueueSurvivesARestart(t *testing.T) {
	r := newRig(t, settings{MaxActive: 1})
	r.wait(r.add("a.bin", ""), "running")
	r.wait(r.add("b.bin", ""), "queued")
	r.wait(r.add("later.bin", `,"paused":true`), "paused")
	r.s.quit()
	r.s.wg.Wait()
	close(r.hold)
	r.s = r.start(settings{MaxActive: 1, Continue: true})
	r.s.loadQueue()
	for name, want := range map[string]string{"a.bin": "done", "b.bin": "done", "later.bin": "paused"} {
		r.s.mu.Lock()
		var j *job
		for _, x := range r.s.jobs {
			if filepath.Base(x.Output) == name {
				j = x
			}
		}
		r.s.mu.Unlock()
		if j == nil {
			t.Fatalf("%s was forgotten", name)
		}
		r.wait(j, want)
	}
}

func TestContinueOffForgetsTheQueue(t *testing.T) {
	r := newRig(t, settings{})
	r.wait(r.add("a.bin", ""), "running")
	r.s.quit()
	r.s.wg.Wait()
	r.s = r.start(settings{})
	r.s.loadQueue()
	r.s.quit()
	r.s = r.start(settings{Continue: true})
	r.s.loadQueue()
	if len(r.s.jobs) != 1 {
		t.Fatalf("got %d jobs", len(r.s.jobs))
	}
	for _, j := range r.s.jobs {
		r.wait(j, "paused")
	}
}

func TestRetriesABusyServerButNotAMissingFile(t *testing.T) {
	old := retryBase
	retryBase = time.Millisecond
	defer func() { retryBase = old }()
	r := newRig(t, settings{Retries: 3})
	close(r.hold)
	r.fail.Store(4) // a try sends two requests before it gives up
	r.wait(r.add("a.bin", ""), "done")
	r.fail.Store(1000)
	j := r.add("b.bin", "")
	r.wait(j, "error")
	if j.Retry != 3 {
		t.Fatalf("gave up after %d retries", j.Retry)
	}

	gone := httptest.NewServer(http.NotFoundHandler())
	defer gone.Close()
	r.files.URL = gone.URL
	j = r.add("c.bin", "")
	r.wait(j, "error")
	if j.Retry != 0 {
		t.Fatal("retried a 404")
	}
}

func TestRemoveDeletesTheFileOnlyWhenAsked(t *testing.T) {
	r := newRig(t, settings{})
	close(r.hold)
	for body, kept := range map[string]bool{"{}": true, `{"deleteFile":true}`: false} {
		j := r.add("a.bin", "")
		r.wait(j, "done")
		if code, msg := r.post("/api/jobs/"+j.ID+"/remove", body); code != 200 {
			t.Fatal(msg)
		}
		if _, err := os.Stat(j.Output); (err == nil) != kept {
			t.Fatalf("%s: file kept %v, want %v", body, err == nil, kept)
		}
		_ = os.Remove(j.Output)
	}
}

func TestOpensDocumentsButNotPrograms(t *testing.T) {
	var opened string
	openFile = func(p string) error { opened = p; return nil }
	defer func() { openFile = openURL }()
	r := newRig(t, settings{})
	close(r.hold)
	exe, pdf := r.add("setup.exe", ""), r.add("a.PDF", "")
	r.wait(exe, "done")
	r.wait(pdf, "done")
	if code, _ := r.post("/api/jobs/"+exe.ID+"/open", "{}"); code != http.StatusForbidden || opened != "" {
		t.Fatalf("program: got %d, opened %q", code, opened)
	}
	if code, _ := r.post("/api/jobs/"+pdf.ID+"/open", "{}"); code != 200 || opened != pdf.Output {
		t.Fatalf("document: got %d, opened %q", code, opened)
	}
}

func TestSettingsAreCheckedAndKept(t *testing.T) {
	r := newRig(t, settings{})
	for _, bad := range []string{`{"workers":0}`, `{"workers":8,"maxActive":-1}`, `{"workers":8,"folder":"/not/there"}`} {
		if code, _ := r.post("/api/settings", bad); code != http.StatusBadRequest {
			t.Fatalf("%s got %d", bad, code)
		}
	}
	if code, msg := r.post("/api/settings", `{"workers":4,"speedKiB":512,"folder":"`+filepath.ToSlash(r.dir)+`/"}`); code != 200 {
		t.Fatal(msg)
	}
	s := &server{}
	s.loadSettings()
	if s.cfg.Workers != 4 || s.cfg.SpeedKiB != 512 || s.cfg.Folder != filepath.ToSlash(r.dir) || s.downloads() != s.cfg.Folder+"/" {
		t.Fatalf("loaded %+v", s.cfg)
	}
	_ = os.WriteFile(settingsPath(), []byte("{broken"), 0o600)
	if s.loadSettings(); s.cfg != defaultSettings {
		t.Fatalf("broken file gave %+v", s.cfg)
	}
}

func TestDownloadInOrderCanBeChangedAndPlayed(t *testing.T) {
	var opened string
	openFile = func(p string) error { opened = p; return nil }
	defer func() { openFile = openURL }()
	r := newRig(t, settings{MaxActive: 1})
	running := r.add("a.mp4", `,"sequential":true`)
	r.wait(running, "running")
	queued, paused := r.add("b.mp4", ""), r.add("c.mp4", `,"paused":true`)
	for _, j := range []*job{queued, paused} {
		if code, msg := r.post("/api/jobs/"+j.ID+"/sequential", `{"on":true}`); code != 200 {
			t.Fatal(msg)
		}
		if task, err := downloader.LoadTask(j.TaskPath); err != nil || !task.Sequential {
			t.Fatalf("not saved: %v", err)
		}
	}
	if code, _ := r.post("/api/jobs/"+running.ID+"/open", "{}"); code != http.StatusConflict || opened != "" {
		t.Fatalf("opened a video without data: %d", code)
	}
	r.s.mu.Lock()
	running.segs = map[int]segment{0: {End: 999, Written: 10}}
	r.s.mu.Unlock()
	if code, msg := r.post("/api/jobs/"+running.ID+"/open", "{}"); code != 200 || opened != running.Output {
		t.Fatalf("could not play: %d %s", code, msg)
	}
	close(r.hold)
	r.wait(running, "done")
	r.wait(queued, "done")
	if code, _ := r.post("/api/jobs/"+queued.ID+"/sequential", `{"on":false}`); code != http.StatusNotFound {
		t.Fatalf("changed a finished download: %d", code)
	}
}
