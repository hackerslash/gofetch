package downloader

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// Limiter caps the combined speed of every download that shares it. The zero value has no limit.
type Limiter struct {
	rate   atomic.Int64 // bytes per second
	mu     sync.Mutex
	tokens float64
	last   time.Time
}

// SetRate also applies to running downloads. Zero removes the limit.
func (l *Limiter) SetRate(bytesPerSecond int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.rate.Store(bytesPerSecond)
	l.tokens, l.last = 0, time.Now()
}

// take waits until earlier reads are paid off, then books n bytes.
func (l *Limiter) take(ctx context.Context, n int) error {
	for {
		rate := float64(l.rate.Load())
		if rate <= 0 {
			return nil
		}
		l.mu.Lock()
		now := time.Now()
		l.tokens = min(l.tokens+now.Sub(l.last).Seconds()*rate, rate/4)
		l.last = now
		if l.tokens > 0 {
			l.tokens -= float64(n)
			l.mu.Unlock()
			return nil
		}
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

type limitedReader struct {
	ctx context.Context
	r   io.Reader
	l   *Limiter
}

func (r limitedReader) Read(p []byte) (int, error) {
	if r.l.rate.Load() > 0 {
		p = p[:min(len(p), 16<<10)] // small steps keep the speed even
	}
	n, err := r.r.Read(p)
	if n > 0 {
		if lerr := r.l.take(r.ctx, n); lerr != nil {
			return n, lerr
		}
	}
	return n, err
}

func (c *Client) limited(ctx context.Context, r io.Reader) io.Reader {
	if c.Limiter == nil {
		return r
	}
	return limitedReader{ctx, r, c.Limiter}
}

type httpError struct {
	msg  string
	code int
}

func (e *httpError) Error() string { return e.msg }

func statusError(op string, resp *http.Response) error {
	return &httpError{op + ": " + resp.Status, resp.StatusCode}
}

// Temporary reports whether trying again later can help, unlike for an expired link or a full disk.
func Temporary(err error) bool {
	var status *httpError
	if errors.As(err, &status) {
		return status.code >= 500 || status.code == http.StatusTooManyRequests || status.code == http.StatusRequestTimeout
	}
	var disk *fs.PathError
	return err != nil && !errors.As(err, &disk) && !errors.Is(err, ErrBusy) && !errors.Is(err, ErrUnfinished) && !errors.Is(err, ErrChanged)
}

// Enqueue records a download that has not started yet.
func Enqueue(raw, output string, workers int, sequential bool) (taskPath string, err error) {
	folder := isFolder(output)
	if output, err = filepath.Abs(ResolveOutput(raw, output)); err != nil {
		return "", err
	}
	task := newTask(raw, output, workers, ProbeInfo{})
	task.Ranges, task.Folder, task.Sequential = nil, folder, sequential
	taskPath = TaskPath(raw, output)
	return taskPath, SaveTask(taskPath, task)
}
