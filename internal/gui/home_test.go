package gui

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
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

type client struct {
	t   *testing.T
	url string
}

// start runs a fresh GUI server, as a new `gofetch gui` process would.
func start(t *testing.T) (client, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &server{ctx: ctx, home: t.TempDir(), jobs: map[string]*job{}}
	ui := httptest.NewServer(s.routes())
	stop := func() { cancel(); s.wg.Wait(); ui.Close() }
	t.Cleanup(stop)
	return client{t, ui.URL}, stop
}

func (c client) post(path string, body any) (int, string) {
	c.t.Helper()
	data, _ := json.Marshal(body)
	res, err := http.Post(c.url+path, "application/json", bytes.NewReader(data))
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	out, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(out)
}

func (c client) jobs() []job {
	c.t.Helper()
	res, err := http.Get(c.url + "/api/state")
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	var st struct{ Jobs []job }
	if err := json.NewDecoder(res.Body).Decode(&st); err != nil {
		c.t.Fatal(err)
	}
	return st.Jobs
}

// only waits until the single listed job has the wanted status.
func (c client) only(status string) job {
	c.t.Helper()
	var jobs []job
	for range 250 {
		if jobs = c.jobs(); len(jobs) == 1 && jobs[0].Status == status {
			return jobs[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("want one %s job, got %+v", status, jobs)
	return job{}
}

type origin struct {
	*httptest.Server
	expired atomic.Bool
	stall   atomic.Bool
}

func serveFile(t *testing.T, data []byte) *origin {
	o := &origin{}
	o.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if o.expired.Load() {
			http.Error(w, "expired", http.StatusForbidden)
			return
		}
		if o.stall.Load() && r.Method == http.MethodGet {
			var from, to int
			_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &from, &to)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", from, to, len(data)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(data[from : from+1000])
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		http.ServeContent(w, r, "f.bin", time.Time{}, bytes.NewReader(data))
	}))
	t.Cleanup(o.Close)
	return o
}

func waitProgress(t *testing.T, c client) {
	t.Helper()
	for range 250 {
		if jobs := c.jobs(); len(jobs) == 1 && jobs[0].Done >= 2000 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no progress")
}

func TestHomeShowsEverythingAfterRestart(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	data := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	files := serveFile(t, data)
	out := filepath.Join(t.TempDir(), "f.bin")

	files.stall.Store(true)
	c, stop := start(t)
	if code, msg := c.post("/api/download", map[string]any{"url": files.URL + "/f.bin", "output": out, "workers": 2}); code != 200 {
		t.Fatal(code, msg)
	}
	waitProgress(t, c)
	stop()

	c, stop = start(t)
	j := c.only("paused")
	if j.Done != 2000 || j.Output != out || len(j.Segments) != 2 {
		t.Fatalf("restored job = %+v", j)
	}
	if code, _ := c.post("/api/jobs/"+j.ID+"/remove", nil); code != http.StatusConflict {
		t.Fatalf("clearing an unfinished download got %d", code)
	}
	if code, msg := c.post("/api/download", map[string]any{"url": "http://new.invalid/x", "output": out}); code != http.StatusConflict {
		t.Fatalf("overwriting partial data got %d %s", code, msg)
	}

	files.stall.Store(false)
	files.expired.Store(true)
	c.post("/api/resume", map[string]string{"id": j.ID})
	c.only("error")
	stop()

	c, stop = start(t)
	j = c.only("error")
	if !strings.Contains(j.Error, "403") {
		t.Fatalf("error after restart = %q", j.Error)
	}
	fresh := serveFile(t, data)
	if code, msg := c.post("/api/jobs/"+j.ID+"/replace", map[string]string{"url": files.URL}); code != http.StatusUnprocessableEntity {
		t.Fatalf("dead replacement got %d %s", code, msg)
	}
	if code, _ := c.post("/api/jobs/"+j.ID+"/replace", map[string]string{"url": "file:///etc/passwd"}); code != http.StatusBadRequest {
		t.Fatalf("non-http replacement got %d", code)
	}
	if code, msg := c.post("/api/jobs/"+j.ID+"/replace", map[string]string{"url": " " + fresh.URL + "/new "}); code != 200 {
		t.Fatal(code, msg)
	}
	j = c.only("done")
	if got, _ := os.ReadFile(out); !bytes.Equal(got, data) || j.URL != fresh.URL+"/new" {
		t.Fatalf("bad result, url %s", j.URL)
	}
	stop()

	c, _ = start(t)
	j = c.only("done")
	if code, _ := c.post("/api/jobs/"+j.ID+"/discard", nil); code != http.StatusNotFound {
		t.Fatalf("discarding a finished file got %d", code)
	}
	if code, msg := c.post("/api/jobs/"+j.ID+"/remove", nil); code != 200 || len(c.jobs()) != 0 {
		t.Fatal("clear failed", code, msg)
	}
	if _, err := os.Stat(out); err != nil {
		t.Fatal("clearing deleted the finished file")
	}
}

func TestHomeShowsDownloadsOfOtherProcesses(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	files := serveFile(t, make([]byte, 100_000))
	files.stall.Store(true)
	out := filepath.Join(t.TempDir(), "cli.bin")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = downloader.New().Download(ctx, files.URL+"/cli.bin", out, 2)
	}()
	c, _ := start(t)
	j := c.only("running")
	if !j.External {
		t.Fatal("not marked as running elsewhere")
	}
	for _, path := range []string{"/pause", "/remove", "/discard", "/replace"} {
		if code, _ := c.post("/api/jobs/"+j.ID+path, map[string]string{"url": files.URL}); code != http.StatusConflict {
			t.Errorf("%s on another process's download got %d", path, code)
		}
	}
	cancel()
	<-done
	if j = c.only("paused"); j.External {
		t.Fatal("still marked as running elsewhere")
	}
	if code, msg := c.post("/api/jobs/"+j.ID+"/discard", nil); code != 200 {
		t.Fatal(code, msg)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatal("discard kept the partial file")
	}
}

func TestFailedFirstTryCanBeRetried(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	data := []byte(strings.Repeat("retry", 1000))
	files := serveFile(t, data)
	files.expired.Store(true)
	dir := t.TempDir()
	c, _ := start(t)
	c.post("/api/download", map[string]any{"url": files.URL + "/f.bin", "output": dir})
	j := c.only("error")
	files.expired.Store(false)
	if code, msg := c.post("/api/resume", map[string]string{"id": j.ID}); code != 200 {
		t.Fatal(code, msg)
	}
	c.only("done")
	if got, _ := os.ReadFile(filepath.Join(dir, "f.bin")); !bytes.Equal(got, data) {
		t.Fatal("bytes differ")
	}
}

func TestLocalAPIRejectsOtherSites(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	c, _ := start(t)
	for name, tc := range map[string]struct {
		method, host string
		header       map[string]string
		want         int
	}{
		"own page":          {"POST", "", map[string]string{"Sec-Fetch-Site": "same-origin"}, 400},
		"v0.3.1 page":       {"GET", "", map[string]string{"X-Gofetch-Token": "stale"}, 200},
		"localhost":         {"GET", "localhost:4633", nil, 200},
		"ipv6":              {"GET", "[::1]:4633", nil, 200},
		"other site":        {"POST", "", map[string]string{"Sec-Fetch-Site": "cross-site"}, 403},
		"other local port":  {"POST", "", map[string]string{"Sec-Fetch-Site": "same-site"}, 403},
		"other origin":      {"POST", "", map[string]string{"Origin": "https://evil.example"}, 403},
		"dns rebinding":     {"GET", "evil.example:4633", nil, 403},
		"lookalike host":    {"GET", "127.0.0.1.evil.example", nil, 403},
		"rebinding a write": {"POST", "evil.example", map[string]string{"Sec-Fetch-Site": "same-origin"}, 403},
	} {
		path := "/api/state"
		if tc.method == "POST" {
			path = "/api/download"
		}
		req, _ := http.NewRequest(tc.method, c.url+path, strings.NewReader(`{}`))
		if tc.host != "" {
			req.Host = tc.host
		}
		for k, v := range tc.header {
			req.Header.Set(k, v)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.want {
			t.Errorf("%s: got %d, want %d", name, res.StatusCode, tc.want)
		}
	}
}

func freeAddr(t *testing.T, host string) string {
	ln, err := net.Listen("tcp", host+":0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	return host + ":" + port
}

func runGUI(t *testing.T, addr string) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, addr, false, false, io.Discard) }()
	for range 100 {
		if runningGUI(addr) != "" {
			return func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("gui did not start")
	return nil
}

func TestSecondGUIPointsToTheFirst(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	addr := freeAddr(t, "127.0.0.1")
	stop := runGUI(t, addr)
	defer stop()
	var out bytes.Buffer
	if err := Run(context.Background(), addr, false, false, &out); err != nil {
		t.Fatal(err)
	}
	if want := "already running at http://" + addr + "/\n"; !strings.Contains(out.String(), want) {
		t.Fatalf("output %q, want %q", out.String(), want)
	}
}

func TestBusyPortIsNotMistakenForGofetch(t *testing.T) {
	other := httptest.NewServer(http.NotFoundHandler())
	defer other.Close()
	if err := Run(context.Background(), strings.TrimPrefix(other.URL, "http://"), false, false, io.Discard); err == nil {
		t.Fatal("expected an error for a port used by another program")
	}
}

func TestNetworkGUIKeepsStableToken(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	addr := freeAddr(t, "0.0.0.0")
	stop := runGUI(t, addr)
	first := runningGUI(addr)
	base, token, ok := strings.Cut(first, "#t=")
	if !ok || token == "" {
		t.Fatalf("no token in %q", first)
	}
	res, err := http.Get(base + "api/state")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("network GUI without a token got %d", res.StatusCode)
	}
	stop()
	stop = runGUI(t, addr)
	defer stop()
	if again := runningGUI(addr); again != first {
		t.Fatalf("link changed from %q to %q", first, again)
	}
}

func TestDefaultFolderIsCreated(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	files := serveFile(t, []byte("hello"))
	c, _ := start(t)
	c.post("/api/download", map[string]any{"url": files.URL + "/f.bin"})
	if j := c.only("done"); filepath.Base(j.Output) != "f.bin" || filepath.Base(filepath.Dir(j.Output)) != "Downloads" {
		t.Fatalf("saved to %s", j.Output)
	}
}
