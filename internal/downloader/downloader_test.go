package downloader

import (
	"bytes"
	"context"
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

func TestSplitRanges(t *testing.T) {
	got := SplitRanges(10, 3)
	want := []ByteRange{{0, 3}, {4, 6}, {7, 9}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("SplitRanges() = %#v, want %#v", got, want)
	}
}

func TestFilenameFromURL(t *testing.T) {
	tests := map[string]string{
		"https://example.com/file.zip":       "file.zip",
		"https://example.com/path/":          "index.html",
		"https://example.com":                "index.html",
		"https://example.com/archive.tar.gz": "archive.tar.gz",
		"https://ia801405.us.archive.org/zip_dir.php?path=/5/items/holiday-des.zip&formats=ISO%20IMAGE": "holiday-des.zip",
	}
	for raw, want := range tests {
		if got := FilenameFromURL(raw); got != want {
			t.Fatalf("FilenameFromURL(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestTaskRoundTrip(t *testing.T) {
	dir := t.TempDir()
	task := &Task{
		Version:      taskVersion,
		URL:          "https://example.com/file",
		Output:       filepath.Join(dir, "file"),
		TotalSize:    3,
		AcceptRanges: true,
		Workers:      2,
		Ranges:       []RangeTask{{Start: 0, End: 2, PartPath: filepath.Join(dir, "part")}},
	}
	path := filepath.Join(dir, "download.task")
	if err := SaveTask(path, task); err != nil {
		t.Fatal(err)
	}
	got, err := LoadTask(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.URL != task.URL || got.Ranges[0].End != 2 {
		t.Fatalf("loaded task mismatch: %#v", got)
	}
}

func TestSegmentedDownload(t *testing.T) {
	data := bytes.Repeat([]byte("abcdef"), 1024)
	srv := rangeServer(data, true)
	defer srv.Close()

	dir := t.TempDir()
	out := filepath.Join(dir, "file.bin")
	raw := srv.URL + "/file.bin"
	task, err := New().Download(context.Background(), raw, out, 4)
	if err != nil {
		t.Fatal(err)
	}
	if !task.Completed || len(task.Ranges) != 4 {
		t.Fatalf("expected completed segmented task, got %#v", task)
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("downloaded bytes differ")
	}
	if _, err := os.Stat(out + ".parts"); !os.IsNotExist(err) {
		t.Fatalf("parts directory should not be created next to output, err=%v", err)
	}
	if saved, err := LoadTask(TaskPath(raw, out)); err != nil || !saved.Completed {
		t.Fatalf("finished download should stay on record, got %#v err=%v", saved, err)
	}
	if _, err := os.Stat(task.TempDir); !os.IsNotExist(err) {
		t.Fatalf("temp dir should be removed after success, err=%v", err)
	}
}

func TestNoRangeFallbackDownload(t *testing.T) {
	data := []byte("plain response")
	srv := rangeServer(data, false)
	defer srv.Close()

	dir := t.TempDir()
	out := filepath.Join(dir, "plain.txt")
	task, err := New().Download(context.Background(), srv.URL+"/plain.txt", out, 8)
	if err != nil {
		t.Fatal(err)
	}
	if !task.Completed || len(task.Ranges) != 1 {
		t.Fatalf("expected single-stream task, got %#v", task)
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(data) {
		t.Fatalf("got %q, want %q", got, data)
	}
}

func TestDownloadSendsUserAgent(t *testing.T) {
	data := []byte("needs user agent")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "gofetch/") {
			http.Error(w, "missing user agent", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(data)
	}))
	defer srv.Close()

	dir := t.TempDir()
	out := filepath.Join(dir, "ua.txt")
	if _, err := New().Download(context.Background(), srv.URL+"/ua.txt", out, 2); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(data) {
		t.Fatalf("got %q, want %q", got, data)
	}
}

func TestResumeSegmentedTask(t *testing.T) {
	data := []byte("0123456789abcdefghij")
	srv := rangeServer(data, true)
	defer srv.Close()

	dir := t.TempDir()
	out := filepath.Join(dir, "resume.bin")
	partDir := out + ".parts"
	if err := os.MkdirAll(partDir, 0o755); err != nil {
		t.Fatal(err)
	}
	part0 := filepath.Join(partDir, "part-0000")
	part1 := filepath.Join(partDir, "part-0001")
	if err := os.WriteFile(part0, data[:10], 0o644); err != nil {
		t.Fatal(err)
	}
	task := &Task{
		Version:      taskVersion,
		URL:          srv.URL + "/resume.bin",
		Output:       out,
		TotalSize:    int64(len(data)),
		AcceptRanges: true,
		ETag:         `"test-etag"`,
		Workers:      2,
		Ranges: []RangeTask{
			{Start: 0, End: 9, Done: true, PartPath: part0, BytesWritten: 10},
			{Start: 10, End: 19, PartPath: part1},
		},
	}
	taskPath := filepath.Join(dir, "download.task")
	if err := SaveTask(taskPath, task); err != nil {
		t.Fatal(err)
	}
	resumed, err := New().Resume(context.Background(), taskPath)
	if err != nil {
		t.Fatal(err)
	}
	if !resumed.Completed {
		t.Fatal("task was not completed")
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("resumed bytes differ")
	}
}

func rangeServer(data []byte, ranges bool) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"test-etag"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if ranges {
			w.Header().Set("Accept-Ranges", "bytes")
		}
		if r.Method == http.MethodHead {
			return
		}
		if ranges && r.Header.Get("Range") != "" {
			start, end := parseRange(r.Header.Get("Range"), int64(len(data)))
			w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(data[start : end+1])
			return
		}
		_, _ = w.Write(data)
	}))
}

func parseRange(header string, total int64) (int64, int64) {
	spec := strings.TrimPrefix(header, "bytes=")
	parts := strings.Split(spec, "-")
	start, _ := strconv.ParseInt(parts[0], 10, 64)
	end := total - 1
	if len(parts) > 1 && parts[1] != "" {
		end, _ = strconv.ParseInt(parts[1], 10, 64)
	}
	return start, end
}

func TestIdleWorkersSplitSlowRange(t *testing.T) {
	defer func(old int64) { minSplit = old }(minSplit)
	minSplit = 1024
	data := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			return
		}
		start, end := parseRange(r.Header.Get("Range"), int64(len(data)))
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.WriteHeader(http.StatusPartialContent)
		for i := start; i <= end; i += 1024 {
			_, _ = w.Write(data[i:min(i+1024, end+1)])
			w.(http.Flusher).Flush()
			if start == 0 {
				time.Sleep(5 * time.Millisecond)
			}
		}
	}))
	defer srv.Close()

	out := filepath.Join(t.TempDir(), "split.bin")
	task, err := New().Download(context.Background(), srv.URL+"/split.bin", out, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(task.Ranges) <= 2 {
		t.Fatalf("slow range was never split: %d ranges", len(task.Ranges))
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("split download bytes differ")
	}
}

func TestPartsFollowOutputVolume(t *testing.T) {
	data := bytes.Repeat([]byte("external"), 2048)
	srv := rangeServer(data, true)
	defer srv.Close()

	dir := t.TempDir()
	out := filepath.Join(dir, "ext.bin")
	raw := srv.URL + "/ext.bin"
	task := newTask(raw, out, 2, ProbeInfo{TotalSize: int64(len(data)), AcceptRanges: true})
	if filepath.Dir(task.TempDir) != dir {
		t.Fatalf("cache not next to output: %s", task.TempDir)
	}
	if task.Ranges[0].PartPath != out {
		t.Fatalf("expected direct write to output, got part %s", task.Ranges[0].PartPath)
	}
	taskPath := TaskPath(raw, out)
	if err := SaveTask(taskPath, task); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadTask(taskPath)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.TempDir != task.TempDir {
		t.Fatalf("LoadTask moved parts to %s", loaded.TempDir)
	}
	if _, err := New().Resume(context.Background(), taskPath); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(out); !bytes.Equal(got, data) {
		t.Fatal("bytes differ")
	}
	if _, err := os.Stat(task.TempDir); !os.IsNotExist(err) {
		t.Fatalf("part dir left behind: %v", err)
	}
}

func TestResolveOutputQuotedFolder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "SSD drive", "Games")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	raw := "https://example.com/file.iso"
	if got, want := ResolveOutput(raw, "'"+dir+"'"), filepath.Join(dir, "file.iso"); got != want {
		t.Fatalf("ResolveOutput quoted folder = %q, want %q", got, want)
	}
	if got, want := ResolveOutput(raw, dir+"/"), filepath.Join(dir, "file.iso"); got != want {
		t.Fatalf("ResolveOutput trailing slash = %q, want %q", got, want)
	}
	if got := CleanPathInput(`"/Volumes/SSD drive/Games"`); got != "/Volumes/SSD drive/Games" {
		t.Fatalf("CleanPathInput = %q", got)
	}
}

func TestDownloadUsesQueryFilename(t *testing.T) {
	data := bytes.Repeat([]byte("zipdata"), 512)
	srv := rangeServer(data, true)
	defer srv.Close()
	dir := t.TempDir()
	t.Chdir(dir)
	raw := srv.URL + "/zip_dir.php?path=/5/items/holiday-des.zip&formats=ISO%20IMAGE,ITEM%20TILE"
	if _, err := New().Download(context.Background(), raw, "", 2); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "holiday-des.zip"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("downloaded bytes differ")
	}
}

func TestDirectWriteResume(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789"), 1024)
	srv := rangeServer(data, true)
	defer srv.Close()
	dir := t.TempDir()
	out := filepath.Join(dir, "direct.bin")
	raw := srv.URL + "/direct.bin"
	task := newTask(raw, out, 2, ProbeInfo{TotalSize: int64(len(data)), AcceptRanges: true, ETag: `"test-etag"`})
	first := task.Ranges[0]
	need := first.End - first.Start + 1
	f, err := os.OpenFile(out, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(data[:need], 0); err != nil {
		t.Fatal(err)
	}
	f.Close()
	task.Ranges[0].Done = true
	task.Ranges[0].BytesWritten = need
	taskPath := TaskPath(raw, out)
	if err := SaveTask(taskPath, task); err != nil {
		t.Fatal(err)
	}
	if _, err := New().Resume(context.Background(), taskPath); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("resumed bytes differ")
	}
	if _, err := os.Stat(out + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("merge temp left behind: %v", err)
	}
}

func TestFilenameFromURLLongToken(t *testing.T) {
	token := "ag1." + strings.Repeat("A", 320) + "." + strings.Repeat("B", 320) + ".sig"
	got := FilenameFromURL("https://tunnel5.dlproxy.uk/download/" + token)
	if len(got) > 255 {
		t.Fatalf("long token name not capped: %d bytes", len(got))
	}
	if !strings.HasSuffix(got, ".sig") {
		t.Fatalf("expected .sig suffix preserved, got %q", got)
	}
	longZip := FilenameFromURL("https://example.com/" + strings.Repeat("a", 300) + ".zip")
	if len(longZip) != 255 || !strings.HasSuffix(longZip, ".zip") {
		t.Fatalf("long .zip name = %d bytes %q", len(longZip), longZip)
	}
	if again := FilenameFromURL("https://tunnel5.dlproxy.uk/download/" + token); again != got {
		t.Fatal("truncation must be deterministic")
	}
}

func TestDownloadContentDispositionInFolder(t *testing.T) {
	data := bytes.Repeat([]byte("cd-data "), 1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Disposition", `attachment; filename="real-name.zip"`)
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("ETag", `"test-etag"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if r.Method == http.MethodHead {
			return
		}
		if r.Header.Get("Range") != "" {
			start, end := parseRange(r.Header.Get("Range"), int64(len(data)))
			w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(data[start : end+1])
			return
		}
		_, _ = w.Write(data)
	}))
	defer srv.Close()
	dir := t.TempDir()
	raw := srv.URL + "/download/ag1." + strings.Repeat("A", 300)
	task, err := New().Download(context.Background(), raw, dir, 2)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(dir, "real-name.zip")
	if task.Output != want {
		t.Fatalf("output = %q, want %q", task.Output, want)
	}
	got, err := os.ReadFile(want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("downloaded bytes differ")
	}
}
