package gui

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestAPIRequiresTokenAndDownloads(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	data := bytes.Repeat([]byte("gofetch-gui "), 4096)
	files := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "f.bin", time.Time{}, bytes.NewReader(data))
	}))
	defer files.Close()

	s := &server{ctx: context.Background(), token: "secret", home: t.TempDir(), jobs: map[string]*job{}}
	ui := httptest.NewServer(s.routes())
	defer ui.Close()

	call := func(method, path, token, body string) *http.Response {
		req, _ := http.NewRequest(method, ui.URL+path, strings.NewReader(body))
		req.Header.Set("X-Gofetch-Token", token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if res := call("POST", "/api/download", "wrong", `{}`); res.StatusCode != http.StatusForbidden {
		t.Fatalf("missing token got %d", res.StatusCode)
	}

	out := filepath.Join(t.TempDir(), "f.bin")
	res := call("POST", "/api/download", "secret", fmt.Sprintf(`{"url":%q,"output":%q,"workers":3}`, files.URL+"/f.bin", out))
	if res.StatusCode != http.StatusOK {
		t.Fatalf("download got %d", res.StatusCode)
	}
	for i := 0; i < 100; i++ {
		var st struct{ Jobs []job }
		_ = json.NewDecoder(call("GET", "/api/state", "secret", "").Body).Decode(&st)
		if len(st.Jobs) == 1 && st.Jobs[0].Status != "running" {
			if st.Jobs[0].Status != "done" || st.Jobs[0].Done != int64(len(data)) {
				t.Fatalf("job ended %s %q done=%d", st.Jobs[0].Status, st.Jobs[0].Error, st.Jobs[0].Done)
			}
			got, _ := os.ReadFile(out)
			if !bytes.Equal(got, data) {
				t.Fatal("downloaded bytes differ, len " + strconv.Itoa(len(got)))
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("download never finished")
}

func TestOutputPathQuotedFolder(t *testing.T) {
	s := &server{home: t.TempDir()}
	dir := filepath.Join(t.TempDir(), "SSD drive", "Games")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if got, want := s.outputPath("'"+dir+"'", "file.zip"), filepath.Join(dir, "file.zip"); got != want {
		t.Fatalf("quoted folder outputPath = %q, want %q", got, want)
	}
}

func TestPickRequiresToken(t *testing.T) {
	defer func(old func() (string, error)) { chooseFolder = old }(chooseFolder)
	chooseFolder = func() (string, error) { return "/Volumes/SSD drive/Games", nil }
	s := &server{ctx: context.Background(), token: "secret", home: t.TempDir(), jobs: map[string]*job{}}
	ui := httptest.NewServer(s.routes())
	defer ui.Close()
	req, _ := http.NewRequest("POST", ui.URL+"/api/pick", strings.NewReader(`{}`))
	req.Header.Set("X-Gofetch-Token", "secret")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("pick got %d", res.StatusCode)
	}
	var body struct {
		Path string `json:"path"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Path != "/Volumes/SSD drive/Games" {
		t.Fatalf("pick path = %q", body.Path)
	}
}

func TestDownloadFolderUsesContentDisposition(t *testing.T) {
	data := bytes.Repeat([]byte("folder-cd "), 4096)
	files := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Disposition", `attachment; filename="real-name.zip"`)
		http.ServeContent(w, r, "ignored.bin", time.Time{}, bytes.NewReader(data))
	}))
	defer files.Close()

	s := &server{ctx: context.Background(), token: "secret", home: t.TempDir(), jobs: map[string]*job{}}
	ui := httptest.NewServer(s.routes())
	defer ui.Close()

	dir := t.TempDir()
	raw := files.URL + "/download/ag1." + strings.Repeat("A", 300) + ".sig"
	req, _ := http.NewRequest("POST", ui.URL+"/api/download", strings.NewReader(fmt.Sprintf(`{"url":%q,"output":%q,"workers":3}`, raw, dir)))
	req.Header.Set("X-Gofetch-Token", "secret")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("download got %d", res.StatusCode)
	}
	want := filepath.Join(dir, "real-name.zip")
	for i := 0; i < 200; i++ {
		if got, _ := os.ReadFile(want); bytes.Equal(got, data) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("download never produced a complete real-name.zip in folder")
}

func TestCompletedJobsAreNotShownAsStopped(t *testing.T) {
	s := &server{ctx: context.Background(), jobs: map[string]*job{}}
	for _, c := range []struct {
		kind, want string
		stop       bool
		err        error
	}{
		{"bench", "done", false, nil},
		{"mirror", "error", false, errors.New("boom")},
		{"download", "error", false, errors.New("boom")},
		{"mirror", "paused", true, nil},
	} {
		ctx, cancel := context.WithCancel(s.ctx)
		j := s.insert(c.kind, "http://x/", "", "")
		j.cancel = cancel
		if c.stop {
			cancel()
		}
		s.finish(j, ctx, c.err)
		if j.Status != c.want {
			t.Errorf("%s stop=%v err=%v: got %s, want %s", c.kind, c.stop, c.err, j.Status, c.want)
		}
	}
}

func TestServesFavicon(t *testing.T) {
	w := httptest.NewRecorder()
	(&server{}).routes().ServeHTTP(w, httptest.NewRequest("GET", "/favicon.svg", nil))
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "image/svg+xml" {
		t.Fatalf("got %d %q", w.Code, w.Header().Get("Content-Type"))
	}
}
