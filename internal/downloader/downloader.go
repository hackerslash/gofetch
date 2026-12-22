package downloader

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"gofetch/internal/update"
)

type ProbeInfo struct {
	URL          string
	TotalSize    int64
	AcceptRanges bool
	ETag         string
	LastModified string
	ContentType  string
	Filename     string
	StatusCode   int
}

type Client struct {
	HTTPClient *http.Client
	UserAgent  string
	Progress   ProgressFunc
	// KeepUnfinished stops Download from overwriting partial data: it fails with ErrUnfinished
	// when a task owns the data, and continues from the data when no task knows about it.
	KeepUnfinished bool
	Limiter        *Limiter

	sequential atomic.Bool
}

// SetSequential makes connections fetch the file from its start, so a video can be played before
// it is complete. It also works while downloading.
func (c *Client) SetSequential(on bool) { c.sequential.Store(on) }

type ByteRange struct {
	Start int64
	End   int64
}

type ProgressFunc func(ProgressEvent)

// Gone reports that a segment was merged into another one.
func (ev ProgressEvent) Gone() bool { return ev.TotalSize > 0 && ev.SegmentEnd < ev.SegmentStart }

type ProgressEvent struct {
	TaskPath       string
	URL            string
	Output         string
	Segment        int
	SegmentStart   int64
	SegmentEnd     int64
	SegmentWritten int64
	SegmentSize    int64
	TotalSize      int64
	Done           bool
	Completed      bool
}

var defaultUserAgent = "gofetch/" + strings.TrimPrefix(update.Version, "v") + " (+https://github.com/hackerslash/gofetch)"

func New() *Client {
	return &Client{
		HTTPClient: &http.Client{Timeout: 0},
		UserAgent:  defaultUserAgent,
	}
}

func (c *Client) httpClient() *http.Client {
	if c != nil && c.HTTPClient != nil {
		return c.HTTPClient
	}
	return http.DefaultClient
}

func (c *Client) newRequest(ctx context.Context, method, raw string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, raw, body)
	if err != nil {
		return nil, err
	}
	userAgent := defaultUserAgent
	if c != nil && c.UserAgent != "" {
		userAgent = c.UserAgent
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept", "*/*")
	return req, nil
}

func sanitizeFilename(name string) string {
	if unescaped, err := url.PathUnescape(name); err == nil {
		name = unescaped
	}
	name = path.Base(strings.ReplaceAll(name, "\\", "/"))
	name = strings.TrimSpace(name)
	name = strings.ReplaceAll(name, string(os.PathSeparator), "_")
	if name == "." || name == "/" || name == "" {
		return ""
	}
	const maxFilenameLen = 255
	if len(name) > maxFilenameLen {
		ext := ""
		if i := strings.LastIndexByte(name, '.'); i > 0 && len(name)-i-1 >= 1 && len(name)-i-1 <= 10 {
			ext = name[i:]
		}
		sum := sha256.Sum256([]byte(name))
		suffix := "-" + hex.EncodeToString(sum[:6]) + ext
		name = name[:maxFilenameLen-len(suffix)] + suffix
		for !utf8.ValidString(name) {
			name = name[:len(name)-1]
		}
	}
	return name
}

func FilenameFromURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "download"
	}
	query := u.Query()
	for _, key := range []string{"path", "file", "filename", "name"} {
		if value := query.Get(key); value != "" {
			if name := sanitizeFilename(value); name != "" && strings.Contains(name, ".") {
				return name
			}
		}
	}
	if u.Path == "" || strings.HasSuffix(u.Path, "/") {
		return "index.html"
	}
	name := sanitizeFilename(u.Path)
	if name == "" {
		return "index.html"
	}
	return name
}

func filenameFromContentDisposition(v string) string {
	plain := ""
	for _, part := range strings.Split(v, ";") {
		key, value, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		value = strings.Trim(strings.TrimSpace(value), `"`)
		switch strings.ToLower(key) {
		case "filename*":
			if _, decoded, ok := strings.Cut(value, "'"); ok {
				if _, encoded, ok := strings.Cut(decoded, "'"); ok {
					if name := sanitizeFilename(encoded); name != "" {
						return name
					}
				}
			}
		case "filename":
			plain = sanitizeFilename(value)
		}
	}
	return plain
}

func SplitRanges(total int64, workers int) []ByteRange {
	if total <= 0 {
		return nil
	}
	if workers < 1 {
		workers = 1
	}
	if int64(workers) > total {
		workers = int(total)
	}
	chunk := total / int64(workers)
	rem := total % int64(workers)
	ranges := make([]ByteRange, 0, workers)
	var start int64
	for i := 0; i < workers; i++ {
		size := chunk
		if int64(i) < rem {
			size++
		}
		end := start + size - 1
		ranges = append(ranges, ByteRange{Start: start, End: end})
		start = end + 1
	}
	return ranges
}

func (c *Client) Probe(ctx context.Context, raw string) (ProbeInfo, error) {
	req, err := c.newRequest(ctx, http.MethodHead, raw, nil)
	if err != nil {
		return ProbeInfo{}, err
	}
	resp, err := c.httpClient().Do(req)
	if err == nil {
		defer resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 400 {
			info := probeFromResponse(raw, resp)
			if strings.EqualFold(resp.Header.Get("Accept-Ranges"), "bytes") {
				info.AcceptRanges = true
			}
			if info.AcceptRanges || info.TotalSize > 0 {
				return info, nil
			}
		}
	}

	req, err = c.newRequest(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return ProbeInfo{}, err
	}
	req.Header.Set("Range", "bytes=0-0")
	resp, err = c.httpClient().Do(req)
	if err != nil {
		return ProbeInfo{}, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	info := probeFromResponse(raw, resp)
	if resp.StatusCode == http.StatusPartialContent {
		info.AcceptRanges = true
		if total := parseContentRangeTotal(resp.Header.Get("Content-Range")); total > 0 {
			info.TotalSize = total
		}
	}
	if resp.StatusCode >= 400 {
		return info, statusError("probe failed", resp)
	}
	return info, nil
}

func probeFromResponse(raw string, resp *http.Response) ProbeInfo {
	return ProbeInfo{
		URL:          raw,
		TotalSize:    resp.ContentLength,
		AcceptRanges: strings.EqualFold(resp.Header.Get("Accept-Ranges"), "bytes"),
		ETag:         resp.Header.Get("ETag"),
		LastModified: resp.Header.Get("Last-Modified"),
		ContentType:  resp.Header.Get("Content-Type"),
		Filename:     filenameFromContentDisposition(resp.Header.Get("Content-Disposition")),
		StatusCode:   resp.StatusCode,
	}
}

func parseContentRangeTotal(v string) int64 {
	slash := strings.LastIndex(v, "/")
	if slash < 0 || slash == len(v)-1 {
		return 0
	}
	var total int64
	if _, err := fmt.Sscanf(v[slash+1:], "%d", &total); err != nil {
		return 0
	}
	return total
}

func isFolder(output string) bool {
	cleaned := CleanPathInput(output)
	return cleaned == "" || strings.HasSuffix(cleaned, "/") || IsExistingDir(cleaned)
}

func (c *Client) Download(ctx context.Context, raw, output string, workers int) (*Task, error) {
	folderDest := isFolder(output)
	output, err := filepath.Abs(ResolveOutput(raw, output))
	if err != nil {
		return nil, err
	}
	if workers < 1 {
		workers = 1
	}
	probe, err := c.Probe(ctx, raw)
	if err != nil {
		taskPath := TaskPath(raw, output)
		if old, loadErr := LoadTask(taskPath); loadErr != nil || len(old.Ranges) == 0 {
			task := newTask(raw, output, workers, ProbeInfo{})
			task.Ranges, task.Folder, task.Sequential = nil, folderDest, c.sequential.Load()
			saveFailure(ctx, taskPath, task, err)
		}
		return nil, err
	}
	if folderDest && probe.Filename != "" {
		output = filepath.Join(filepath.Dir(output), probe.Filename)
	}
	unlock, err := lockOutput(output)
	if err != nil {
		return nil, err
	}
	defer unlock()
	var task *Task
	if c.KeepUnfinished {
		if unfinishedAt(output, "") {
			return nil, ErrUnfinished
		}
		// A finished entry means the user is downloading the file again on purpose.
		if !completedAt(output) {
			if task, err = c.adopt(ctx, raw, output, workers, probe); err != nil {
				return nil, err
			}
		}
	}
	if task == nil {
		task = newTask(raw, output, workers, probe)
	}
	taskPath := TaskPath(raw, output)
	supersede(raw, output, taskPath)
	task.Sequential = c.sequential.Load()
	if err := SaveTask(taskPath, task); err != nil {
		return nil, err
	}
	return c.runTask(ctx, taskPath, task)
}

func (c *Client) Resume(ctx context.Context, taskPath string) (*Task, error) {
	task, err := LoadTask(taskPath)
	if err != nil {
		return nil, err
	}
	unlock, err := lockOutput(task.Output)
	if err != nil {
		return nil, err
	}
	defer func() { unlock() }()
	if task, err = LoadTask(taskPath); err != nil {
		return nil, err
	}
	if task.Completed {
		if _, err := os.Stat(task.Output); err == nil {
			return task, nil
		}
		task.Completed = false
	}
	if task.Sequential {
		c.SetSequential(true)
	}
	fail := func(err error) (*Task, error) {
		task.Sequential = c.sequential.Load()
		saveFailure(ctx, taskPath, task, err)
		return nil, err
	}
	probe, err := c.Probe(ctx, task.URL)
	if err != nil {
		return fail(err)
	}
	changed := validatorsChanged(task, probe)
	if changed && task.Progress() > 0 {
		return fail(ErrChanged)
	}
	if len(task.Ranges) == 0 && task.Folder && probe.Filename != "" {
		if out := filepath.Join(filepath.Dir(task.Output), probe.Filename); out != task.Output {
			unlockNew, err := lockOutput(out)
			if err != nil {
				return fail(err)
			}
			unlock()
			unlock = unlockNew
			if unfinishedAt(out, taskPath) {
				return fail(ErrUnfinished)
			}
			supersede(task.URL, out, taskPath)
			task.Output = out
		}
	}
	if changed || len(task.Ranges) == 0 {
		fresh := newTask(task.URL, task.Output, task.Workers, probe)
		fresh.CreatedAt = task.CreatedAt
		task = fresh
	}
	if task.Recover && task.AcceptRanges {
		if err := c.verifyRecovered(ctx, task); err != nil {
			return fail(err)
		}
	}
	task.Error, task.Sequential = "", c.sequential.Load()
	if err := SaveTask(taskPath, task); err != nil {
		return nil, err
	}
	return c.runTask(ctx, taskPath, task)
}

// saveFailure records why a download stopped. A cancelled context is a pause, not an error.
func saveFailure(ctx context.Context, taskPath string, task *Task, err error) {
	task.Error = ""
	if ctx.Err() == nil {
		task.Error = err.Error()
	}
	_ = SaveTask(taskPath, task)
}

func newTask(raw, output string, workers int, probe ProbeInfo) *Task {
	now := time.Now().UTC()
	task := &Task{
		Version:      taskVersion,
		URL:          raw,
		Output:       output,
		TotalSize:    probe.TotalSize,
		AcceptRanges: probe.AcceptRanges,
		ETag:         probe.ETag,
		LastModified: probe.LastModified,
		Workers:      workers,
		TempDir:      TempDir(raw, output),
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if probe.AcceptRanges && probe.TotalSize > 0 && workers > 1 {
		for _, br := range SplitRanges(probe.TotalSize, workers) {
			task.Ranges = append(task.Ranges, RangeTask{
				Start:    br.Start,
				End:      br.End,
				PartPath: output,
			})
		}
		return task
	}
	end := probe.TotalSize - 1
	if probe.TotalSize <= 0 {
		end = -1
	}
	task.Ranges = []RangeTask{{Start: 0, End: end, PartPath: output}}
	return task
}

func (c *Client) runTask(ctx context.Context, taskPath string, task *Task) (*Task, error) {
	if len(task.Ranges) == 0 {
		return nil, errors.New("task has no ranges")
	}
	c.emitTaskProgress(taskPath, task)
	if task.Completed {
		return task, nil
	}
	run := c.runSingle
	if task.AcceptRanges && task.TotalSize > 0 && len(task.Ranges) > 1 {
		run = c.runSegmented
	}
	done, err := run(ctx, taskPath, task)
	task.Sequential = c.sequential.Load()
	if err != nil && !task.Completed {
		saveFailure(ctx, taskPath, task, err)
	}
	return done, err
}

func (c *Client) runSingle(ctx context.Context, taskPath string, task *Task) (*Task, error) {
	if err := os.MkdirAll(filepath.Dir(task.Output), 0o755); err != nil && filepath.Dir(task.Output) != "." {
		return nil, err
	}
	rt := &task.Ranges[0]
	var start int64
	if task.AcceptRanges {
		_, start = task.Stored(*rt)
	}
	if rt.PartPath != task.Output {
		if start > 0 {
			if err := moveFile(rt.PartPath, task.Output); err != nil {
				return nil, err
			}
		} else {
			_ = os.Remove(rt.PartPath)
		}
		rt.PartPath = task.Output
	}
	if start > 0 && start == task.TotalSize {
		// Asking for the bytes after the last one would be answered with an error.
		rt.BytesWritten, rt.Done = start, true
		if err := os.Truncate(task.Output, start); err != nil {
			return nil, err
		}
		return c.complete(taskPath, task)
	}
	mode := os.O_CREATE | os.O_WRONLY
	if !task.AcceptRanges {
		mode |= os.O_TRUNC
	}
	req, err := c.newRequest(ctx, http.MethodGet, task.URL, nil)
	if err != nil {
		return nil, err
	}
	if start > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, statusError("download failed", resp)
	}
	if start > 0 && resp.StatusCode != http.StatusPartialContent {
		start = 0
	}
	out, err := os.OpenFile(rt.PartPath, mode, 0o644)
	if err != nil {
		return nil, err
	}
	if start > 0 {
		if _, err := out.Seek(start, io.SeekStart); err != nil {
			out.Close()
			return nil, err
		}
	}
	saved := time.Now()
	writer := &progressWriter{
		writer: out,
		onWrite: func(n int64) {
			rt.BytesWritten = start + n
			if time.Since(saved) >= saveInterval {
				if syncFile(out) == nil {
					_ = SaveTask(taskPath, task)
				}
				saved = time.Now()
			}
			c.emitProgress(taskPath, task, 0, *rt, false, false)
		},
	}
	written, copyErr := io.Copy(writer, c.limited(ctx, resp.Body))
	rt.BytesWritten = start + written
	var truncErr error
	if copyErr == nil {
		truncErr = out.Truncate(start + written)
	}
	syncErr := syncFile(out)
	closeErr := out.Close()
	if copyErr != nil {
		return nil, copyErr
	}
	if truncErr != nil {
		return nil, truncErr
	}
	if err := errors.Join(syncErr, closeErr); err != nil {
		return nil, err
	}
	rt.Done = true
	return c.complete(taskPath, task)
}

func (c *Client) complete(taskPath string, task *Task) (*Task, error) {
	task.Completed = true
	c.emitTaskProgress(taskPath, task)
	if err := SaveTask(taskPath, task); err != nil {
		return nil, err
	}
	cleanupParts(task)
	return task, nil
}

// minSplit is the smallest half an idle worker will take over from a busy range.
var minSplit int64 = 4 << 20

// seqChunk is what a connection fetches at a time in sequential mode.
var seqChunk int64 = 4 << 20

// saveInterval bounds how much progress a crash or power cut can lose.
var saveInterval = 2 * time.Second

// syncFile runs before progress is saved, or a power cut could leave holes in the finished file.
var syncFile = (*os.File).Sync

var errRangeShrunk = errors.New("range shrunk")

type scheduler struct {
	mu       sync.Mutex
	c        *Client
	taskPath string
	task     *Task
	active   map[int]bool
	pos      map[int]int64 // reserved, may run ahead of the disk
	written  map[int]int64 // on disk, the only offset safe to save
	free     []int         // ranges emptied by merging, for reuse
	err      error
}

// next claims an unstarted range, or splits the busiest active range in half.
func (s *scheduler) next() int {
	if s.err != nil {
		return -1
	}
	if s.c.sequential.Load() {
		if i := s.nextInOrder(); i >= 0 {
			s.claim(i)
			return i
		}
	}
	for i, rt := range s.task.Ranges {
		if !rt.Done && !s.active[i] {
			s.claim(i)
			return i
		}
	}
	victim, best := -1, int64(0)
	for i := range s.active {
		if rem := s.task.Ranges[i].End - s.pos[i] + 1; rem > best {
			victim, best = i, rem
		}
	}
	if victim < 0 || best < 2*minSplit {
		return -1
	}
	idx := s.split(victim, s.pos[victim]+best/2)
	s.claim(idx)
	s.c.emitProgress(s.taskPath, s.task, victim, s.snapshot(victim), false, false)
	return idx
}

// nextInOrder finds the first missing chunk. The last chunk of the file goes second, because many
// videos keep their index there.
func (s *scheduler) nextInOrder() int {
	first, last := -1, -1
	for i, rt := range s.task.Ranges {
		if rt.Done || s.active[i] {
			continue
		}
		if first < 0 || rt.Start < s.task.Ranges[first].Start {
			first = i
		}
		if rt.End == s.task.TotalSize-1 {
			last = i
		}
	}
	if last >= 0 && len(s.active) > 0 {
		rt := s.task.Ranges[last]
		if at := rt.End + 1 - seqChunk; at > rt.Start+rt.BytesWritten {
			front := last
			last = s.split(front, at)
			s.c.emitProgress(s.taskPath, s.task, front, s.task.Ranges[front], false, false)
		}
		return last
	}
	if first >= 0 {
		rt := s.task.Ranges[first]
		if at := rt.Start + rt.BytesWritten + seqChunk; at <= rt.End {
			s.split(first, at)
		}
	}
	return first
}

// split ends range i before at and returns the index of the rest.
func (s *scheduler) split(i int, at int64) int {
	rest := RangeTask{Start: at, End: s.task.Ranges[i].End, PartPath: s.task.Output}
	s.task.Ranges[i].End = at - 1
	if n := len(s.free); n > 0 {
		idx := s.free[n-1]
		s.free = s.free[:n-1]
		s.task.Ranges[idx] = rest
		return idx
	}
	s.task.Ranges = append(s.task.Ranges, rest)
	return len(s.task.Ranges) - 1
}

// finish marks range i as done. Sequential mode merges it with finished neighbours, or a large
// file would end up with thousands of ranges.
func (s *scheduler) finish(i int) {
	rt := &s.task.Ranges[i]
	rt.Done = true
	if s.c.sequential.Load() {
		for j, o := range s.task.Ranges {
			if j == i || !o.Done || o.End < o.Start {
				continue
			}
			if o.End+1 == rt.Start {
				rt.Start = o.Start
				s.release(j)
			} else if rt.End+1 == o.Start {
				rt.End = o.End
				s.release(j)
			}
		}
	}
	if rt.End < rt.Start {
		s.release(i)
		return
	}
	rt.BytesWritten = rt.End - rt.Start + 1
	s.c.emitProgress(s.taskPath, s.task, i, *rt, true, false)
}

func (s *scheduler) release(i int) {
	s.task.Ranges[i] = RangeTask{End: -1, Done: true, PartPath: s.task.Output}
	delete(s.pos, i)
	delete(s.written, i)
	s.free = append(s.free, i)
	s.c.emitProgress(s.taskPath, s.task, i, s.task.Ranges[i], true, false)
}

func (s *scheduler) claim(i int) {
	rt := s.task.Ranges[i]
	s.active[i] = true
	s.pos[i] = rt.Start + rt.BytesWritten
	s.written[i] = s.pos[i]
}

func (s *scheduler) syncBytesWrittenLocked() {
	for i := range s.task.Ranges {
		if p, ok := s.written[i]; ok && !s.task.Ranges[i].Done {
			s.task.Ranges[i].BytesWritten = p - s.task.Ranges[i].Start
		}
	}
}

func (s *scheduler) snapshot(i int) RangeTask {
	rt := s.task.Ranges[i]
	rt.BytesWritten = s.pos[i] - rt.Start
	return rt
}

// reserve claims up to n bytes of range i before they are written, so a split never cuts below them.
func (s *scheduler) reserve(i int, n int64) (int64, RangeTask) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if left := s.task.Ranges[i].End - s.pos[i] + 1; n > left {
		n = left
	}
	s.pos[i] += n
	// Sequential mode was turned on during a long range: free this connection for the front.
	if s.c.sequential.Load() && s.task.Ranges[i].End-s.pos[i] >= seqChunk {
		s.split(i, s.pos[i])
	}
	return n, s.snapshot(i)
}

func (c *Client) runSegmented(ctx context.Context, taskPath string, task *Task) (*Task, error) {
	if err := os.MkdirAll(filepath.Dir(task.Output), 0o755); err != nil && filepath.Dir(task.Output) != "." {
		return nil, err
	}
	for i := range task.Ranges {
		rt := &task.Ranges[i]
		need := rt.End - rt.Start + 1
		_, have := task.Stored(*rt)
		if rt.PartPath != task.Output {
			if have > 0 {
				if err := copyPartIntoOutput(rt.PartPath, task.Output, rt.Start, need); err != nil {
					return nil, err
				}
				_ = os.Remove(rt.PartPath)
			}
			rt.PartPath = task.Output
		}
		rt.BytesWritten = have
		rt.Done = have == need
	}
	out, err := os.OpenFile(task.Output, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	defer out.Close()
	if err := out.Truncate(task.TotalSize); err != nil {
		return nil, err
	}
	s := &scheduler{c: c, taskPath: taskPath, task: task, active: map[int]bool{}, pos: map[int]int64{}, written: map[int]int64{}}
	workers := task.Workers
	if workers < 1 {
		workers = 1
	}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				s.mu.Lock()
				idx := s.next()
				s.mu.Unlock()
				if idx < 0 {
					return
				}
				err := c.downloadRange(ctx, s, idx)
				s.mu.Lock()
				delete(s.active, idx)
				if err != nil {
					if s.err == nil {
						s.err = err
					}
				} else {
					s.finish(idx)
				}
				s.mu.Unlock()
			}
		}()
	}
	stopSaving := make(chan struct{})
	var saver sync.WaitGroup
	saver.Go(func() {
		tick := time.NewTicker(saveInterval)
		defer tick.Stop()
		for {
			select {
			case <-stopSaving:
				return
			case <-tick.C:
				s.mu.Lock()
				s.syncBytesWrittenLocked()
				snap := *task
				snap.Ranges, snap.Sequential = slices.Clone(task.Ranges), c.sequential.Load()
				s.mu.Unlock()
				if syncFile(out) == nil {
					_ = SaveTask(taskPath, &snap)
				}
			}
		}
	})
	wg.Wait()
	close(stopSaving)
	saver.Wait()
	s.mu.Lock()
	s.syncBytesWrittenLocked()
	s.mu.Unlock()
	syncErr := syncFile(out)
	if s.err != nil {
		return nil, s.err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if syncErr != nil {
		return nil, syncErr
	}
	return c.complete(taskPath, task)
}

func (c *Client) downloadRange(ctx context.Context, s *scheduler, idx int) error {
	s.mu.Lock()
	rt := s.task.Ranges[idx]
	from := s.pos[idx]
	snap := s.snapshot(idx)
	s.mu.Unlock()
	if from > rt.End {
		return nil
	}
	c.emitProgress(s.taskPath, s.task, idx, snap, false, false)
	req, err := c.newRequest(ctx, http.MethodGet, s.task.URL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", from, rt.End))
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return statusError("range request failed", resp)
	}
	out, err := os.OpenFile(rt.PartPath, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	w := &rangeWriter{c: c, s: s, idx: idx, f: out, off: from}
	_, copyErr := io.Copy(w, c.limited(ctx, resp.Body))
	closeErr := out.Close()
	if copyErr != nil && copyErr != errRangeShrunk {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	s.mu.Lock()
	short := s.pos[idx] != s.task.Ranges[idx].End+1
	s.mu.Unlock()
	if short {
		return fmt.Errorf("range %d ended early", idx)
	}
	return nil
}

type rangeWriter struct {
	c   *Client
	s   *scheduler
	idx int
	f   *os.File
	off int64
}

func (w *rangeWriter) Write(p []byte) (int, error) {
	n, snap := w.s.reserve(w.idx, int64(len(p)))
	written, err := w.f.WriteAt(p[:n], w.off)
	w.off += int64(written)
	w.s.mu.Lock()
	w.s.written[w.idx] = w.off
	w.s.mu.Unlock()
	if written > 0 {
		w.c.emitProgress(w.s.taskPath, w.s.task, w.idx, snap, false, false)
	}
	if err == nil && int(n) < len(p) {
		err = errRangeShrunk
	}
	return written, err
}

type progressWriter struct {
	writer  io.Writer
	written int64
	onWrite func(int64)
}

func (w *progressWriter) Write(p []byte) (int, error) {
	n, err := w.writer.Write(p)
	if n > 0 {
		w.written += int64(n)
		if w.onWrite != nil {
			w.onWrite(w.written)
		}
	}
	return n, err
}

func (c *Client) emitTaskProgress(taskPath string, task *Task) {
	if c == nil || c.Progress == nil {
		return
	}
	for i, rt := range task.Ranges {
		c.emitProgress(taskPath, task, i, rt, rt.Done, task.Completed)
	}
}

func (c *Client) emitProgress(taskPath string, task *Task, segment int, rt RangeTask, done, completed bool) {
	if c == nil || c.Progress == nil {
		return
	}
	size := int64(-1)
	if rt.End >= rt.Start {
		size = rt.End - rt.Start + 1
	}
	c.Progress(ProgressEvent{
		TaskPath:       taskPath,
		URL:            task.URL,
		Output:         task.Output,
		Segment:        segment,
		SegmentStart:   rt.Start,
		SegmentEnd:     rt.End,
		SegmentWritten: rt.BytesWritten,
		SegmentSize:    size,
		TotalSize:      task.TotalSize,
		Done:           done,
		Completed:      completed,
	})
}

func copyPartIntoOutput(partPath, output string, offset, need int64) error {
	part, err := os.Open(partPath)
	if err != nil {
		return err
	}
	defer part.Close()
	out, err := os.OpenFile(output, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer out.Close()
	limited := &io.LimitedReader{R: part, N: need}
	buf := make([]byte, 1<<20)
	for {
		n, readErr := limited.Read(buf)
		if n > 0 {
			if _, err := out.WriteAt(buf[:n], offset); err != nil {
				return err
			}
			offset += int64(n)
		}
		if readErr == io.EOF {
			return syncFile(out) // the caller deletes the part next
		}
		if readErr != nil {
			return readErr
		}
	}
}

func moveFile(src, dst string) error {
	if err := os.Rename(src, dst); err == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	if err := errors.Join(copyErr, syncFile(out), out.Close()); err != nil {
		return err
	}
	return os.Remove(src)
}

func cleanupParts(task *Task) {
	for _, rt := range task.Ranges {
		if rt.PartPath != "" && rt.PartPath != task.Output {
			_ = os.Remove(rt.PartPath)
		}
	}
	if task.TempDir != "" {
		_ = os.RemoveAll(task.TempDir)
	}
}
