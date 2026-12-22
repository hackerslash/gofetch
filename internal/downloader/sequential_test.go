package downloader

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestSequentialDownload(t *testing.T) {
	defer func(old int64) { seqChunk = old }(seqChunk)
	seqChunk = 256 << 10
	const size = 8 << 20
	data := randomData(size)
	for name, late := range map[string]bool{"from the start": false, "turned on while running": true} {
		t.Run(name, func(t *testing.T) {
			c := New()
			c.SetSequential(!late)
			var mu sync.Mutex
			var starts []int64
			switched := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if start, end := parseRange(r.Header.Get("Range"), size); r.Method == http.MethodGet && end > 0 {
					mu.Lock()
					starts = append(starts, start)
					mu.Unlock()
				}
				http.ServeContent(&slowWriter{w}, r, "f.bin", time.Time{}, bytes.NewReader(data))
			}))
			defer srv.Close()
			segs, most := map[int]int64{}, 0
			c.Progress = func(ev ProgressEvent) {
				mu.Lock()
				defer mu.Unlock()
				if ev.Gone() {
					delete(segs, ev.Segment)
				} else {
					segs[ev.Segment] = ev.SegmentWritten
				}
				most = max(most, len(segs))
				var done int64
				for _, n := range segs {
					done += n
				}
				if done > size {
					t.Errorf("progress is %d of %d", done, size)
				}
				if late && switched == 0 && done > 1<<20 {
					switched = len(starts)
					c.SetSequential(true)
				}
			}
			out := filepath.Join(t.TempDir(), "f.bin")
			task, err := c.Download(context.Background(), srv.URL, out, 4)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(mustRead(t, out), data) {
				t.Fatal("the file is corrupt")
			}
			if !task.Sequential || most > 16 {
				t.Fatalf("sequential %v, %d segments at once", task.Sequential, most)
			}
			tail, high := 0, int64(0)
			for _, start := range starts[switched:] {
				if start == size-seqChunk {
					tail++
					continue
				}
				// Four connections, so requests can only arrive a few chunks out of order.
				if start < high-4*seqChunk {
					t.Fatalf("went back from %d to %d: %v", high, start, starts)
				}
				high = max(high, start)
			}
			if tail != 1 {
				t.Fatalf("the last chunk was requested %d times: %v", tail, starts)
			}
		})
	}
}
