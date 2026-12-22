package cli

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gofetch/internal/downloader"
)

func TestGetURLList(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(r.URL.Path))
	}))
	defer srv.Close()

	dir := t.TempDir()
	list := filepath.Join(dir, "urls.txt")
	if err := os.WriteFile(list, []byte(srv.URL+"/one\n"+srv.URL+"/two\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "downloads")
	var stdout, stderr bytes.Buffer
	code := Run([]string{"get", list, "--workers", "2", "--output", out}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run exited %d: %s", code, stderr.String())
	}
	for _, name := range []string{"one", "two"} {
		if _, err := os.Stat(filepath.Join(out, name)); err != nil {
			t.Fatalf("missing %s: %v", name, err)
		}
	}
}

func TestResumeAcceptsTaskPathFromOldVersion(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	data := bytes.Repeat([]byte("legacy"), 1000)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "f.bin", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()
	out := filepath.Join(t.TempDir(), "f.bin")
	old := filepath.Join(downloader.TempRoot(), "0123456789abcdef.task")
	if err := downloader.SaveTask(old, &downloader.Task{
		Version: 1, URL: srv.URL + "/f.bin", Output: out, TotalSize: int64(len(data)), AcceptRanges: true, Workers: 1,
		Ranges: []downloader.RangeTask{{Start: 0, End: int64(len(data)) - 1, PartPath: out}},
	}); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if code := Run([]string{"resume", old}, &stdout, &stderr); code != 0 {
		t.Fatalf("resume exited %d: %s", code, stderr.String())
	}
	if got, _ := os.ReadFile(out); !bytes.Equal(got, data) {
		t.Fatal("bytes differ")
	}
	if code := Run([]string{"clean"}, &stdout, &stderr); code != 0 || len(downloader.TaskFiles()) != 0 {
		t.Fatalf("clean exited %d, left %v", code, downloader.TaskFiles())
	}
	if _, err := os.Stat(out); err != nil {
		t.Fatal("clean deleted a finished file")
	}
}
