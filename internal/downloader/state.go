package downloader

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"
)

var (
	ErrBusy       = errors.New("this file is already being downloaded by another gofetch")
	ErrUnfinished = errors.New("an unfinished download already saves to this file: resume it, replace its link, or discard it first")
	ErrChanged    = errors.New("the link now returns a different file, so the partial download was kept as it is: replace the link, or discard this download and start again")
)

// StateDir holds everything gofetch remembers between runs. Unlike the OS temp
// dir used up to v0.3.1, nothing purges it behind the user's back.
func StateDir() string {
	dir, err := os.UserConfigDir()
	if err != nil {
		return filepath.Join(os.TempDir(), "gofetch-state")
	}
	return filepath.Join(dir, "gofetch")
}

func TaskDir() string {
	return filepath.Join(StateDir(), "tasks")
}

func TaskFiles() []string {
	paths, _ := filepath.Glob(filepath.Join(TaskDir(), "*.task"))
	return paths
}

// FindTask maps a task path printed by an older version to where that task lives now.
func FindTask(path string) string {
	if _, err := os.Stat(path); err != nil && filepath.Dir(path) == TempRoot() {
		return filepath.Join(TaskDir(), filepath.Base(path))
	}
	return path
}

// MigrateLegacyTasks moves task files written by v0.3.1 and earlier out of the OS temp dir.
func MigrateLegacyTasks() {
	paths, _ := filepath.Glob(filepath.Join(TempRoot(), "*.task"))
	for _, old := range paths {
		task, err := LoadTask(old)
		if err != nil {
			continue
		}
		dst := filepath.Join(TaskDir(), filepath.Base(old))
		if cur, err := LoadTask(dst); err != nil || task.UpdatedAt.After(cur.UpdatedAt) {
			task.Recover = true
			if WriteJSON(dst, task) != nil {
				continue
			}
		}
		_ = os.Remove(old)
	}
	_ = os.Remove(TempRoot())
}

func lockPath(output string) string {
	if abs, err := filepath.Abs(output); err == nil {
		output = abs
	}
	sum := sha256.Sum256([]byte(output))
	return filepath.Join(StateDir(), "locks", hex.EncodeToString(sum[:])[:16]+".lock")
}

// lockOutput makes this process the only writer of output. The OS drops the lock if the process dies.
func lockOutput(output string) (func(), error) {
	path := lockPath(output)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	var err error
	// IsRunning holds the lock for an instant, so one failed attempt does not mean it is taken.
	for range 5 {
		f, lerr := openLock(path, true)
		if lerr == nil {
			return func() { closeLock(f) }, nil
		}
		err = lerr
		time.Sleep(20 * time.Millisecond)
	}
	return nil, err
}

// IsRunning reports whether any gofetch process is currently writing output.
func IsRunning(output string) bool {
	f, err := openLock(lockPath(output), false)
	if err == nil {
		closeLock(f)
	}
	return errors.Is(err, ErrBusy)
}

// Stored returns how many bytes of rt are on disk, starting at offset in rt.PartPath.
func (t *Task) Stored(rt RangeTask) (offset, n int64) {
	st, err := os.Stat(rt.PartPath)
	if err != nil {
		return 0, 0
	}
	if rt.PartPath != t.Output {
		n = st.Size()
		if rt.End >= rt.Start {
			n = min(n, rt.End-rt.Start+1)
		}
		return 0, n
	}
	return rt.Start, max(0, min(rt.BytesWritten, st.Size()-rt.Start))
}

// SetSequential changes a download that is not running.
func SetSequential(taskPath string, on bool) error {
	task, err := LoadTask(taskPath)
	if err != nil {
		return err
	}
	unlock, err := lockOutput(task.Output)
	if err != nil {
		return err
	}
	defer unlock()
	if task, err = LoadTask(taskPath); err != nil {
		return err
	}
	task.Sequential = on
	return SaveTask(taskPath, task)
}

// Progress is the number of downloaded bytes already on disk.
func (t *Task) Progress() int64 {
	var done int64
	for _, rt := range t.Ranges {
		_, n := t.Stored(rt)
		done += n
	}
	return done
}

// unfinishedAt reports whether a task other than except has partial data in output.
func unfinishedAt(output, except string) bool {
	return hasTask(output, func(p string, t *Task) bool {
		return p != except && !t.Completed && t.Progress() > 0
	})
}

func completedAt(output string) bool {
	return hasTask(output, func(_ string, t *Task) bool { return t.Completed })
}

func hasTask(output string, match func(string, *Task) bool) bool {
	for _, p := range TaskFiles() {
		if t, err := LoadTask(p); err == nil && t.Output == output && match(p, t) {
			return true
		}
	}
	return false
}

// supersede forgets other tasks for output, whose file is about to be overwritten, and
// failed attempts at raw in the same folder that never learned the real filename.
func supersede(raw, output, except string) {
	for _, p := range TaskFiles() {
		t, err := LoadTask(p)
		if err != nil || p == except {
			continue
		}
		failedTry := t.Folder && len(t.Ranges) == 0 && t.URL == raw && filepath.Dir(t.Output) == filepath.Dir(output)
		if t.Output == output || failedTry {
			if t.TempDir != "" {
				_ = os.RemoveAll(t.TempDir)
			}
			_ = os.Remove(p)
		}
	}
}

// DiscardTask deletes a task along with its partial data. Finished files are kept.
func DiscardTask(path string) error {
	task, err := LoadTask(path)
	if err != nil {
		return err
	}
	unlock, err := lockOutput(task.Output)
	if err != nil {
		return err
	}
	defer unlock()
	if task.TempDir != "" {
		_ = os.RemoveAll(task.TempDir)
	}
	if !task.Completed && len(task.Ranges) > 0 {
		_ = os.Remove(task.Output)
	}
	return os.Remove(path)
}

const recoverBlock = 4096

// estimateWritten works out how far each range got when the task file does not say.
// Up to v0.3.1 progress was saved only when a range ended, so a killed process left
// gigabytes on disk that its task file knew nothing about. Each range is written front
// to back into a zero-filled file, so any non-zero block means everything before it was
// written. The binary search can only guess low. The caller must verify the result,
// because the file may have had other content before the download.
func estimateWritten(task *Task) {
	if len(task.Ranges) == 0 {
		return
	}
	f, err := os.Open(task.Output)
	if err != nil {
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || task.TotalSize <= 0 || !task.AcceptRanges {
		return
	}
	if rt := &task.Ranges[0]; len(task.Ranges) == 1 && !rt.Done && st.Size() < task.TotalSize {
		// A single stream is not preallocated, so the file size is the progress.
		rt.BytesWritten = st.Size()
		return
	}
	if st.Size() != task.TotalSize {
		return
	}
	buf := make([]byte, recoverBlock)
	for i := range task.Ranges {
		rt := &task.Ranges[i]
		if rt.Done || rt.PartPath != task.Output {
			continue
		}
		base := rt.Start + rt.BytesWritten
		lo, hi := int64(0), (rt.End-base+1)/recoverBlock
		for hi-lo > 1 {
			mid := (lo + hi) / 2
			if _, err := f.ReadAt(buf, base+mid*recoverBlock); err != nil {
				return
			}
			if len(bytes.Trim(buf, "\x00")) > 0 {
				lo = mid
			} else {
				hi = mid
			}
		}
		rt.BytesWritten += lo * recoverBlock
	}
}

// WriteJSON replaces path atomically, also across a power cut.
func WriteJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(append(data, '\n'))
	// Without the sync, a power cut after the rename can leave an empty file.
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	// Windows refuses the rename while another gofetch is reading the file.
	for range 10 {
		if err = os.Rename(tmp, path); err == nil {
			// Makes the rename permanent. Windows cannot and need not do this.
			if dir, err := os.Open(filepath.Dir(path)); err == nil {
				_ = dir.Sync()
				dir.Close()
			}
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return err
}
