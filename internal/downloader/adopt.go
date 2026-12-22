package downloader

import (
	"bytes"
	"context"
	"io"
	"os"
)

const (
	adoptBlock = 64 << 10
	zeroRun    = 64
)

// minAdopt is the shortest run of existing data worth keeping instead of fetching again.
var minAdopt int64 = 4 << 20

// adopt rebuilds a task for a partial file whose task file is gone. Downloads are
// preallocated with zeros, so blocks containing zeros are treated as missing. Fetching a
// genuine run of zeros again is harmless. It returns nil if the file is not a partial
// copy of what raw serves.
func (c *Client) adopt(ctx context.Context, raw, output string, workers int, probe ProbeInfo) (*Task, error) {
	st, err := os.Stat(output)
	if err != nil || !st.Mode().IsRegular() || !probe.AcceptRanges || probe.TotalSize <= 0 || st.Size() != probe.TotalSize {
		return nil, nil
	}
	have, err := writtenRuns(ctx, output)
	if err != nil {
		return nil, err
	}
	if len(have) == 0 {
		return nil, nil
	}
	task := newTask(raw, output, workers, probe)
	task.Ranges = nil
	var next int64
	for _, run := range have {
		if run.Start > next {
			task.Ranges = append(task.Ranges, RangeTask{Start: next, End: run.Start - 1, PartPath: output})
		}
		task.Ranges = append(task.Ranges, RangeTask{Start: run.Start, End: run.End, PartPath: output, Done: true, BytesWritten: run.End - run.Start + 1})
		next = run.End + 1
	}
	if next < probe.TotalSize {
		task.Ranges = append(task.Ranges, RangeTask{Start: next, End: probe.TotalSize - 1, PartPath: output})
	}
	if err := c.checkSameFile(ctx, task, raw, probe); err != nil {
		return nil, ctx.Err()
	}
	task.Completed = len(task.Ranges) == 1
	return task, nil
}

// writtenRuns lists the parts of a file that were certainly written.
func writtenRuns(ctx context.Context, path string) ([]ByteRange, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var runs []ByteRange
	zeros := make([]byte, zeroRun)
	buf := make([]byte, adoptBlock)
	start, off := int64(-1), int64(0)
	// The block before a gap is dropped too, since the writer may have stopped inside it.
	flush := func(end int64) {
		if start >= 0 && end-start >= minAdopt {
			runs = append(runs, ByteRange{Start: start, End: end - 1})
		}
		start = -1
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, err := io.ReadFull(f, buf)
		if n > 0 {
			if bytes.Contains(buf[:n], zeros) {
				flush(off - adoptBlock)
			} else if start < 0 {
				start = off
			}
			off += int64(n)
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			flush(off)
			return runs, nil
		}
		if err != nil {
			return nil, err
		}
	}
}
