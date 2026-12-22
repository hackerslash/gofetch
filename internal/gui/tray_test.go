package gui

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestSummaryForTray(t *testing.T) {
	cancel := func() {}
	s := &server{jobs: map[string]*job{
		"a": {Kind: "download", Status: "running", Total: 100, cancel: cancel, segs: map[int]segment{0: {Written: 50}}},
		"b": {Kind: "download", Status: "running", Total: 300, cancel: cancel, segs: map[int]segment{0: {Written: 50}}},
		"c": {Kind: "download", Status: "running", External: true},
		"e": {Kind: "download", Status: "running", Total: -1, cancel: cancel, segs: map[int]segment{0: {Written: 900}}},
	}}
	if text, pause, resume := s.summary(); text != "3 downloading, 25%" || !pause || resume {
		t.Fatalf("got %q %v %v", text, pause, resume)
	}
	s.jobs = map[string]*job{"d": {Kind: "download", Status: "paused", TaskPath: "x"}}
	if text, pause, resume := s.summary(); text != "No active downloads" || pause || !resume {
		t.Fatalf("got %q %v %v", text, pause, resume)
	}
}

func TestQuitStopsTheRunningGUI(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	ready, done := make(chan *server, 1), make(chan error, 1)
	go func() {
		done <- run(context.Background(), "127.0.0.1:0", false, false, io.Discard, func(s *server) { ready <- s })
	}()
	addr := strings.Trim(strings.TrimPrefix((<-ready).link, "http://"), "/")
	if err := Quit(addr, io.Discard); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still running")
	}
	if Quit(addr, io.Discard) == nil {
		t.Fatal("quitting a stopped gofetch should fail")
	}
}

func TestRevealOnlyFromThisComputer(t *testing.T) {
	var shown string
	reveal = func(p string) error { shown = p; return nil }
	defer func() { reveal = nativeReveal }()
	dir := t.TempDir()
	s := &server{jobs: map[string]*job{"a": {Output: filepath.Join(dir, "not-there-yet.iso")}}}
	call := func(remote, id string) int {
		req := httptest.NewRequest("POST", "http://127.0.0.1/api/jobs/"+id+"/reveal", nil)
		req.RemoteAddr = remote
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, req)
		return w.Code
	}
	if code := call("192.168.0.9:1", "a"); code != http.StatusForbidden || shown != "" {
		t.Fatalf("remote got %d, showed %q", code, shown)
	}
	if code := call("127.0.0.1:1", "nope"); code != http.StatusNotFound {
		t.Fatalf("unknown id got %d", code)
	}
	if code := call("127.0.0.1:1", "a"); code != http.StatusOK || shown != dir {
		t.Fatalf("got %d, showed %q", code, shown)
	}
}

func TestStartAtLogin(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("would change the registry")
	}
	home := t.TempDir()
	isolate(t.Setenv, home)
	t.Setenv("HOME", home)
	if autostartEnabled() {
		t.Fatal("on before it was set")
	}
	if err := setAutostart(true, "/Apps & <Tools>/gofetch", trayArgs("", false, true)); err != nil {
		t.Fatal(err)
	}
	if !autostartEnabled() {
		t.Fatal("not on after setting it")
	}
	var text string
	_ = filepath.Walk(home, func(p string, i os.FileInfo, err error) error {
		if strings.Contains(p, "gofetch.") {
			b, _ := os.ReadFile(p)
			text += string(b)
		}
		return nil
	})
	if !strings.Contains(text, "--foreground") || (runtime.GOOS == "darwin" && !strings.Contains(text, "/Apps &amp; &lt;Tools&gt;/gofetch")) {
		t.Fatalf("bad autostart file:\n%s", text)
	}
	if err := setAutostart(false, "", nil); err != nil || autostartEnabled() {
		t.Fatalf("still on, err %v", err)
	}
}

func TestMirrorsAndBenchmarksSurviveARestart(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	old := &server{ctx: context.Background(), jobs: map[string]*job{}}
	old.insert("download", "http://x/f", "/f", "") // has its own task file
	cut := old.insert("mirror", "http://x/", "/site", "")
	done := old.insert("bench", "http://y/", "", "")
	done.cancel = func() {}
	old.finish(done, context.Background(), nil)

	s := &server{jobs: map[string]*job{}}
	s.loadJobs()
	if len(s.jobs) != 2 || s.jobs[cut.ID].Status != "paused" || s.jobs[done.ID].Status != "done" {
		t.Fatalf("restored %+v", s.jobs)
	}
	s.drop(cut.ID)
	s = &server{jobs: map[string]*job{}}
	s.loadJobs()
	if len(s.jobs) != 1 {
		t.Fatalf("a cleared job came back: %+v", s.jobs)
	}
}
