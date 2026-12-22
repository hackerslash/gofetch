package downloader

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"
	"time"
)

func TestLimiterCapsTheCombinedSpeed(t *testing.T) {
	c := &Client{Limiter: &Limiter{}}
	c.Limiter.SetRate(1 << 20)
	start := time.Now()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			_, _ = io.Copy(io.Discard, c.limited(context.Background(), bytes.NewReader(make([]byte, 256<<10))))
		})
	}
	wg.Wait()
	if took := time.Since(start); took < 700*time.Millisecond || took > 1600*time.Millisecond {
		t.Fatalf("1 MiB at 1 MiB/s took %v", took)
	}

	c.Limiter.SetRate(1) // a byte per second, until the user lifts the limit
	time.AfterFunc(100*time.Millisecond, func() { c.Limiter.SetRate(0) })
	start = time.Now()
	_, _ = io.Copy(io.Discard, c.limited(context.Background(), bytes.NewReader(make([]byte, 1<<20))))
	if took := time.Since(start); took > time.Second {
		t.Fatalf("lifting the limit took %v to work", took)
	}
}
