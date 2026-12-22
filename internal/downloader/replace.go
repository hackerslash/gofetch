package downloader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

const (
	sampleSize = 64 << 10
	maxSamples = 4
)

// ReplaceURL points an unfinished task at a new link for the same file. Data already on
// disk is compared with the new link first; on any mismatch the task is left untouched.
func (c *Client) ReplaceURL(ctx context.Context, taskPath, raw string) error {
	task, err := LoadTask(taskPath)
	if err != nil {
		return err
	}
	if task.Completed {
		return errors.New("this download is already complete")
	}
	loaded := task.UpdatedAt
	probe, err := c.Probe(ctx, raw)
	if err != nil {
		return fmt.Errorf("the new link does not work: %w", err)
	}
	if task.Progress() > 0 {
		if err := c.checkSameFile(ctx, task, raw, probe); err != nil {
			return err
		}
		task.AcceptRanges = true
		if task.TotalSize <= 0 && probe.TotalSize > 0 {
			task.TotalSize = probe.TotalSize
			task.Ranges[0].End = probe.TotalSize - 1
		}
	} else {
		// Resume plans the ranges again from the new link.
		task.Ranges = nil
	}
	task.URL, task.ETag, task.LastModified, task.Error = raw, probe.ETag, probe.LastModified, ""

	unlock, err := lockOutput(task.Output)
	if err != nil {
		return err
	}
	defer unlock()
	if cur, err := LoadTask(taskPath); err != nil {
		return err
	} else if !cur.UpdatedAt.Equal(loaded) {
		return errors.New("the download changed while the new link was being checked, try again")
	}
	return SaveTask(taskPath, task)
}

func (c *Client) checkSameFile(ctx context.Context, task *Task, raw string, probe ProbeInfo) error {
	if task.TotalSize > 0 && probe.TotalSize != task.TotalSize {
		if probe.TotalSize <= 0 {
			return errors.New("the new link does not report a file size, so it cannot be matched to this download")
		}
		return fmt.Errorf("the new link is a different file: %d bytes, expected %d", probe.TotalSize, task.TotalSize)
	}
	var started []RangeTask
	for _, rt := range task.Ranges {
		if _, n := task.Stored(rt); n > 0 {
			started = append(started, rt)
		}
	}
	count := min(len(started), maxSamples)
	for i := range count {
		same, err := c.tailMatches(ctx, task, started[i*len(started)/count], raw)
		if err != nil {
			return err
		}
		if !same {
			return errors.New("the new link is a different file: its content does not match what is already downloaded")
		}
	}
	return nil
}

// tailMatches compares the last bytes stored for rt with the same bytes at raw.
func (c *Client) tailMatches(ctx context.Context, task *Task, rt RangeTask, raw string) (bool, error) {
	offset, have := task.Stored(rt)
	n := min(have, sampleSize)
	local := make([]byte, n)
	f, err := os.Open(rt.PartPath)
	if err != nil {
		return false, err
	}
	defer f.Close()
	if _, err := f.ReadAt(local, offset+have-n); err != nil {
		return false, err
	}
	from := rt.Start + have - n
	req, err := c.newRequest(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", from, from+n-1))
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return false, fmt.Errorf("checking the link failed: %s", resp.Status)
	}
	if resp.StatusCode != http.StatusPartialContent || !strings.HasPrefix(resp.Header.Get("Content-Range"), fmt.Sprintf("bytes %d-", from)) {
		return false, errors.New("the server behind this link cannot resume downloads")
	}
	remote := make([]byte, n)
	if _, err := io.ReadFull(resp.Body, remote); err != nil {
		return false, err
	}
	return bytes.Equal(local, remote), nil
}

// verifyRecovered drops the estimated progress of ranges whose bytes do not match the server.
func (c *Client) verifyRecovered(ctx context.Context, task *Task) error {
	for i := range task.Ranges {
		rt := &task.Ranges[i]
		if _, n := task.Stored(*rt); rt.Done || rt.PartPath != task.Output || n == 0 {
			continue
		}
		same, err := c.tailMatches(ctx, task, *rt, task.URL)
		if err != nil {
			return err
		}
		if !same {
			rt.BytesWritten = 0
		}
	}
	task.Recover = false
	return nil
}
