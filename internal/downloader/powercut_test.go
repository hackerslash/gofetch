package downloader

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// Throws away everything written after the last sync, as a power cut would, and resumes.
func TestPowerCutKeepsSavedProgress(t *testing.T) {
	for name, workers := range map[string]int{"segmented": 4, "sequential": 4, "single stream": 1} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_CONFIG_HOME", t.TempDir())
			t.Setenv("AppData", t.TempDir())
			data := randomData(4 << 20)
			slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("ETag", `"v1"`)
				http.ServeContent(&slowWriter{w}, r, "f.bin", time.Time{}, bytes.NewReader(data))
			}))
			defer slow.Close()
			out := filepath.Join(t.TempDir(), "f.bin")
			taskPath := TaskPath(slow.URL, out)

			var mu sync.Mutex
			var durable []byte
			var syncs int
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			oldSync, oldInterval := syncFile, saveInterval
			defer func() { syncFile, saveInterval = oldSync, oldInterval }()
			saveInterval = 20 * time.Millisecond
			var savedTask []byte
			syncFile = func(f *os.File) error {
				mu.Lock()
				defer mu.Unlock()
				if ctx.Err() != nil {
					return nil
				}
				// Written after the previous sync, so it may only claim that data.
				savedTask, _ = os.ReadFile(taskPath)
				if syncs++; syncs == 6 {
					cancel()
					return nil
				}
				durable, _ = os.ReadFile(f.Name())
				return nil
			}
			defer func(old int64) { seqChunk = old }(seqChunk)
			seqChunk = 256 << 10
			c := New()
			c.SetSequential(name == "sequential")
			if _, err := c.Download(ctx, slow.URL, out, workers); err == nil {
				t.Fatal("the download finished before the power cut")
			}
			syncFile = oldSync
			if err := os.WriteFile(out, durable, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(taskPath, savedTask, 0o600); err != nil {
				t.Fatal(err)
			}
			task, err := LoadTask(taskPath)
			if err != nil {
				t.Fatal(err)
			}
			if task.Progress() == 0 {
				t.Fatal("no progress survived")
			}
			if _, err := New().Resume(context.Background(), taskPath); err != nil {
				t.Fatal(err)
			}
			if got, _ := os.ReadFile(out); !bytes.Equal(got, data) {
				t.Fatal("the resumed file is corrupt")
			}
		})
	}
}

type slowWriter struct{ http.ResponseWriter }

func (w *slowWriter) Write(p []byte) (int, error) {
	time.Sleep(15 * time.Millisecond)
	return w.ResponseWriter.Write(p)
}
