package downloader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type fileServer struct {
	*httptest.Server
	served atomic.Int64
	status atomic.Int32
}

// serve hosts data with range support and counts body bytes sent. Setting status makes every request fail.
func serve(t *testing.T, data []byte, etag string) *fileServer {
	t.Helper()
	fs := &fileServer{}
	fs.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code := fs.status.Load(); code != 0 {
			http.Error(w, "expired", int(code))
			return
		}
		w.Header().Set("ETag", etag)
		w.Header().Set("Accept-Ranges", "bytes")
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			return
		}
		start, end := parseRange(r.Header.Get("Range"), int64(len(data)))
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.WriteHeader(http.StatusPartialContent)
		n, _ := w.Write(data[start : end+1])
		fs.served.Add(int64(n))
	}))
	t.Cleanup(fs.Close)
	return fs
}

func randomData(n int) []byte {
	data := make([]byte, n)
	rand.New(rand.NewSource(int64(n))).Read(data)
	return data
}

// partial creates a two-range task whose ranges hold the given number of bytes on disk.
func partial(t *testing.T, raw, out string, data []byte, etag string, have0, have1 int64) string {
	t.Helper()
	task := newTask(raw, out, 2, ProbeInfo{TotalSize: int64(len(data)), AcceptRanges: true, ETag: etag})
	file := make([]byte, len(data))
	for i, n := range []int64{have0, have1} {
		rt := &task.Ranges[i]
		copy(file[rt.Start:rt.Start+n], data[rt.Start:])
		rt.BytesWritten = n
		rt.Done = n == rt.End-rt.Start+1
	}
	if err := os.WriteFile(out, file, 0o644); err != nil {
		t.Fatal(err)
	}
	path := TaskPath(raw, out)
	if err := SaveTask(path, task); err != nil {
		t.Fatal(err)
	}
	return path
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestReplaceURLResumesExpiredDownload(t *testing.T) {
	data := randomData(1 << 20)
	old, fresh := serve(t, data, `"old"`), serve(t, data, `"new-host"`)
	out := filepath.Join(t.TempDir(), "big.iso")
	path := partial(t, old.URL+"/big.iso", out, data, `"old"`, 512<<10, 100<<10)

	old.status.Store(http.StatusForbidden)
	if _, err := New().Resume(context.Background(), path); err == nil {
		t.Fatal("expired link should fail")
	}
	if saved, _ := LoadTask(path); !strings.Contains(saved.Error, "403") || saved.Progress() != 612<<10 {
		t.Fatalf("error or progress lost: %q %d", saved.Error, saved.Progress())
	}

	if err := New().ReplaceURL(context.Background(), path, fresh.URL+"/other-name"); err != nil {
		t.Fatal(err)
	}
	if saved, _ := LoadTask(path); saved.Error != "" || saved.URL != fresh.URL+"/other-name" || saved.Output != out {
		t.Fatalf("replaced task = %#v", saved)
	}
	if _, err := New().Resume(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustRead(t, out), data) {
		t.Fatal("bytes differ")
	}
	if missing, got := int64(412<<10), fresh.served.Load(); got > missing+2*sampleSize {
		t.Fatalf("fetched %d bytes, only %d were missing", got, missing)
	}
}

func TestReplaceURLRejectsWithoutTouchingAnything(t *testing.T) {
	data := randomData(1 << 20)
	other := bytes.Clone(data)
	for i := range other {
		other[i] ^= 0xff
	}
	dead := serve(t, data, `"x"`)
	dead.status.Store(http.StatusNotFound)
	noRanges := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if r.Method != http.MethodHead {
			_, _ = w.Write(data)
		}
	}))
	defer noRanges.Close()

	for name, tc := range map[string]struct{ url, want string }{
		"other size":    {serve(t, data[:1000], `"x"`).URL, "different file"},
		"other content": {serve(t, other, `"x"`).URL, "does not match"},
		"no ranges":     {noRanges.URL, "cannot resume"},
		"dead link":     {dead.URL, "does not work"},
	} {
		t.Run(name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "f.bin")
			path := partial(t, "http://gone.invalid/f.bin", out, data, "", 300<<10, 10)
			task, file := mustRead(t, path), mustRead(t, out)
			err := New().ReplaceURL(context.Background(), path, tc.url)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if !bytes.Equal(task, mustRead(t, path)) || !bytes.Equal(file, mustRead(t, out)) {
				t.Fatal("a rejected link changed the download")
			}
		})
	}
}

func TestReplaceURLAfterFirstLinkNeverWorked(t *testing.T) {
	data := randomData(200 << 10)
	dead, good := serve(t, data, `"a"`), serve(t, data, `"b"`)
	dead.status.Store(http.StatusGone)
	out := filepath.Join(t.TempDir(), "f.bin")
	raw := dead.URL + "/f.bin"
	if _, err := New().Download(context.Background(), raw, out, 4); err == nil {
		t.Fatal("dead link should fail")
	}
	path := TaskPath(raw, out)
	if saved, err := LoadTask(path); err != nil || saved.Error == "" {
		t.Fatalf("failed download not on record: %#v %v", saved, err)
	}
	if err := New().ReplaceURL(context.Background(), path, good.URL); err != nil {
		t.Fatal(err)
	}
	if _, err := New().Resume(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustRead(t, out), data) {
		t.Fatal("bytes differ")
	}
}

func TestResumeKeepsPartialWhenLinkServesSomethingElse(t *testing.T) {
	data := randomData(1 << 20)
	login := serve(t, []byte("<html>please log in</html>"), `"login"`)
	out := filepath.Join(t.TempDir(), "f.bin")
	path := partial(t, login.URL+"/f.bin", out, data, `"old"`, 400<<10, 0)
	before := mustRead(t, out)
	if _, err := New().Resume(context.Background(), path); err == nil {
		t.Fatal("changed file should not resume")
	}
	if !bytes.Equal(before, mustRead(t, out)) {
		t.Fatal("partial data was destroyed")
	}
	if saved, _ := LoadTask(path); saved.Progress() != 400<<10 || saved.Error == "" {
		t.Fatalf("progress=%d error=%q", saved.Progress(), saved.Error)
	}
}

// legacyTask moves a task to where v0.3.1 kept it, with the progress that version would have saved.
func legacyTask(t *testing.T, path string) string {
	t.Helper()
	task, err := LoadTask(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := range task.Ranges {
		if !task.Ranges[i].Done {
			task.Ranges[i].BytesWritten = 0
		}
	}
	old := filepath.Join(TempRoot(), filepath.Base(path))
	if err := writeTask(old, task); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	return old
}

func TestMigrateRecoversUnsavedProgress(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	data := randomData(4 << 20)
	srv := serve(t, data, `"e"`)
	out := filepath.Join(t.TempDir(), "big.bin")
	old := legacyTask(t, partial(t, srv.URL+"/big.bin", out, data, `"e"`, 1500<<10, 700<<10))

	MigrateLegacyTasks()
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("legacy task left behind: %v", err)
	}
	path := FindTask(old)
	task, err := LoadTask(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := task.Progress(); got > 2200<<10 || got < 2180<<10 {
		t.Fatalf("recovered %d bytes, want just under %d", got, 2200<<10)
	}
	if _, err := New().Resume(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustRead(t, out), data) {
		t.Fatal("bytes differ")
	}
	if got := srv.served.Load(); got > 2200<<10 {
		t.Fatalf("fetched %d bytes, recovered data was not used", got)
	}
}

func TestMigrateDoesNotTrustForeignContent(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	data := randomData(2 << 20)
	srv := serve(t, data, `"e"`)
	out := filepath.Join(t.TempDir(), "f.bin")
	old := legacyTask(t, partial(t, srv.URL+"/f.bin", out, data, `"e"`, 1000, 0))
	if err := os.WriteFile(out, bytes.Repeat([]byte("old file"), 256<<10), 0o644); err != nil {
		t.Fatal(err)
	}
	MigrateLegacyTasks()
	if _, err := New().Resume(context.Background(), FindTask(old)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustRead(t, out), data) {
		t.Fatal("content from before the download survived")
	}
}

func TestMigrateKeepsNewerTask(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	data := randomData(1000)
	out := filepath.Join(t.TempDir(), "f.bin")
	path := partial(t, "http://x.invalid/f.bin", out, data, "", 200, 0)
	stale, _ := LoadTask(path)
	stale.UpdatedAt = stale.UpdatedAt.Add(-time.Hour)
	stale.Ranges[0].BytesWritten = 1
	if err := writeTask(filepath.Join(TempRoot(), filepath.Base(path)), stale); err != nil {
		t.Fatal(err)
	}
	MigrateLegacyTasks()
	if got, _ := LoadTask(path); got.Progress() != 200 {
		t.Fatalf("stale task won: %d", got.Progress())
	}
}

func TestRelativeLegacyOutputResolvesNextToItsCache(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "x.task")
	task := &Task{Version: taskVersion, URL: "http://x.invalid/f", Output: "f.bin", TempDir: filepath.Join(dir, ".gofetch-abc"), Ranges: []RangeTask{{PartPath: "f.bin"}}}
	if err := writeTask(path, task); err != nil {
		t.Fatal(err)
	}
	got, err := LoadTask(path)
	if want := filepath.Join(dir, "f.bin"); err != nil || got.Output != want || got.Ranges[0].PartPath != want {
		t.Fatalf("got %#v %v", got, err)
	}
}

func TestProgressIsSavedWhileDownloading(t *testing.T) {
	defer func(old time.Duration) { saveInterval = old }(saveInterval)
	saveInterval = 5 * time.Millisecond
	data := randomData(64 << 10)
	for _, workers := range []int{1, 2} {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Accept-Ranges", "bytes")
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				return
			}
			start, end := parseRange(r.Header.Get("Range"), int64(len(data)))
			if r.Header.Get("Range") != "" {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				w.WriteHeader(http.StatusPartialContent)
			}
			for i := range int64(2) {
				_, _ = w.Write(data[start+i*1000 : start+(i+1)*1000])
				w.(http.Flusher).Flush()
				time.Sleep(20 * time.Millisecond)
			}
			<-release
			_, _ = w.Write(data[start+2000 : end+1])
		}))
		out := filepath.Join(t.TempDir(), "f.bin")
		raw := srv.URL + "/f.bin"
		done := make(chan error, 1)
		go func() {
			_, err := New().Download(context.Background(), raw, out, workers)
			done <- err
		}()
		deadline := time.Now().Add(5 * time.Second)
		for {
			if task, err := LoadTask(TaskPath(raw, out)); err == nil && task.Progress() >= 1000 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("workers=%d: no progress on disk during the download", workers)
			}
			time.Sleep(5 * time.Millisecond)
		}
		if !IsRunning(out) {
			t.Error("download not reported as running")
		}
		if _, err := New().Resume(context.Background(), TaskPath(raw, out)); !errors.Is(err, ErrBusy) {
			t.Errorf("second writer got %v, want ErrBusy", err)
		}
		if err := DiscardTask(TaskPath(raw, out)); !errors.Is(err, ErrBusy) {
			t.Errorf("discard of a running download got %v, want ErrBusy", err)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if IsRunning(out) {
			t.Error("finished download still reported as running")
		}
		srv.Close()
	}
}

func TestDownloadContinuesOrphanedFile(t *testing.T) {
	defer func(old int64) { minAdopt = old }(minAdopt)
	minAdopt = 128 << 10
	data := randomData(4 << 20)
	holed := bytes.Clone(data)
	clear(holed[1<<20 : 2<<20])
	clear(holed[3<<20+1234 : 3<<20+400<<10])

	run := func(t *testing.T, onDisk []byte, keep bool) int64 {
		srv := serve(t, data, `"e"`)
		out := filepath.Join(t.TempDir(), "f.bin")
		if err := os.WriteFile(out, onDisk, 0o644); err != nil {
			t.Fatal(err)
		}
		c := New()
		c.KeepUnfinished = keep
		task, err := c.Download(context.Background(), srv.URL+"/f.bin", out, 4)
		if err != nil {
			t.Fatal(err)
		}
		if !task.Completed || !bytes.Equal(mustRead(t, out), data) {
			t.Fatal("bytes differ")
		}
		return srv.served.Load()
	}
	if got := run(t, holed, true); got > 2<<20 {
		t.Errorf("holes: fetched %d bytes", got)
	}
	if got := run(t, data, true); got > maxSamples*sampleSize {
		t.Errorf("complete file: fetched %d bytes", got)
	}
	if got := run(t, randomData(4<<20 + 1)[1:], true); got < 4<<20 {
		t.Errorf("unrelated file was reused, fetched only %d bytes", got)
	}
	if got := run(t, holed, false); got != 4<<20 {
		t.Errorf("without KeepUnfinished: fetched %d bytes, want all", got)
	}
}

func TestKeepUnfinishedProtectsPartialData(t *testing.T) {
	data := randomData(1 << 20)
	srv := serve(t, data, `"e"`)
	out := filepath.Join(t.TempDir(), "f.bin")
	path := partial(t, "http://old.invalid/f.bin", out, data, "", 1000, 0)
	c := New()
	c.KeepUnfinished = true
	if _, err := c.Download(context.Background(), srv.URL+"/f.bin", out, 2); !errors.Is(err, ErrUnfinished) {
		t.Fatalf("err = %v", err)
	}
	if task, err := LoadTask(path); err != nil || task.Progress() != 1000 {
		t.Fatalf("partial lost: %v", err)
	}
	if _, err := New().Download(context.Background(), srv.URL+"/f.bin", out, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("entry for the overwritten file should be gone")
	}
}

func TestResumeFinishesWhenEveryByteIsAlreadyThere(t *testing.T) {
	data := randomData(100 << 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "f.bin", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()
	raw, out := srv.URL+"/f.bin", filepath.Join(t.TempDir(), "f.bin")
	task := newTask(raw, out, 1, ProbeInfo{TotalSize: int64(len(data)), AcceptRanges: true})
	task.Ranges[0].BytesWritten = int64(len(data))
	if err := os.WriteFile(out, data, 0o644); err != nil {
		t.Fatal(err)
	}
	path := TaskPath(raw, out)
	if err := SaveTask(path, task); err != nil {
		t.Fatal(err)
	}
	if got, err := New().Resume(context.Background(), path); err != nil || !got.Completed {
		t.Fatalf("resume: %v", err)
	}
	if !bytes.Equal(mustRead(t, out), data) {
		t.Fatal("bytes differ")
	}
}

func TestResumeDoesNotTrustProgressPastTheEndOfTheFile(t *testing.T) {
	data := randomData(1 << 20)
	srv := serve(t, data, `"e"`)
	for _, workers := range []int{1, 2} {
		raw, out := srv.URL+"/f.bin", filepath.Join(t.TempDir(), "f.bin")
		task := newTask(raw, out, workers, ProbeInfo{TotalSize: int64(len(data)), AcceptRanges: true, ETag: `"e"`})
		task.Ranges[0].BytesWritten = 400 << 10
		if err := os.WriteFile(out, data[:100<<10], 0o644); err != nil {
			t.Fatal(err)
		}
		path := TaskPath(raw, out)
		if err := SaveTask(path, task); err != nil {
			t.Fatal(err)
		}
		if _, err := New().Resume(context.Background(), path); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(mustRead(t, out), data) {
			t.Errorf("workers=%d: shortened file left a hole", workers)
		}
	}
}

func TestSuccessfulRetryReplacesFailedEntry(t *testing.T) {
	isolate(t.Setenv, t.TempDir())
	data := randomData(1000)
	var ok atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !ok.Load() {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Disposition", `attachment; filename="real.bin"`)
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()
	dir := t.TempDir()
	if _, err := New().Download(context.Background(), srv.URL+"/token", dir, 2); err == nil {
		t.Fatal("first try should fail")
	}
	ok.Store(true)
	if _, err := New().Download(context.Background(), srv.URL+"/token", dir, 2); err != nil {
		t.Fatal(err)
	}
	if files := TaskFiles(); len(files) != 1 {
		t.Fatalf("failed entry lingers next to the finished one: %v", files)
	}
}
