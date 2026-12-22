package downloader

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const taskVersion = 1

type Task struct {
	Version      int         `json:"version"`
	URL          string      `json:"url"`
	Output       string      `json:"output"`
	TotalSize    int64       `json:"total_size"`
	AcceptRanges bool        `json:"accept_ranges"`
	ETag         string      `json:"etag,omitempty"`
	LastModified string      `json:"last_modified,omitempty"`
	Workers      int         `json:"workers"`
	TempDir      string      `json:"temp_dir"`
	Ranges       []RangeTask `json:"ranges"`
	Completed    bool        `json:"completed"`
	Error        string      `json:"error,omitempty"`
	Sequential   bool        `json:"sequential,omitempty"`
	Folder       bool        `json:"folder,omitempty"`  // Output's name is a guess until the server answers
	Recover      bool        `json:"recover,omitempty"` // BytesWritten is not trustworthy, see estimateWritten
	CreatedAt    time.Time   `json:"created_at"`
	UpdatedAt    time.Time   `json:"updated_at"`
}

type RangeTask struct {
	Start        int64  `json:"start"`
	End          int64  `json:"end"`
	Done         bool   `json:"done"`
	PartPath     string `json:"part_path"`
	BytesWritten int64  `json:"bytes_written"`
}

func TaskPath(raw, output string) string {
	return filepath.Join(TaskDir(), taskKey(raw, output)+".task")
}

// CleanPathInput undoes shell-style quoting and expands ~ in a typed path.
func CleanPathInput(s string) string {
	s = strings.TrimSpace(s)
	for len(s) >= 2 {
		first, last := s[0], s[len(s)-1]
		if (first == '\'' || first == '"') && last == first {
			s = strings.TrimSpace(s[1 : len(s)-1])
			continue
		}
		break
	}
	if s == "~" || strings.HasPrefix(s, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			if s == "~" {
				return home
			}
			return filepath.Join(home, s[2:])
		}
	}
	return s
}

// ResolveOutput turns a typed save location into a file path: quotes and ~ are
// cleaned, and a folder (existing, or with a trailing separator) gets the URL's filename.
func ResolveOutput(raw, output string) string {
	output = CleanPathInput(output)
	if output == "" {
		return FilenameFromURL(raw)
	}
	if strings.HasSuffix(output, "/") || strings.HasSuffix(output, string(os.PathSeparator)) {
		return filepath.Join(output, FilenameFromURL(raw))
	}
	if IsExistingDir(output) {
		return filepath.Join(output, FilenameFromURL(raw))
	}
	return output
}

func IsExistingDir(p string) bool {
	st, err := os.Stat(p)
	return err == nil && st.IsDir()
}

// TempDir is the part-file cache for a download. It always sits next to the
// selected output, so whichever location the user picks is also where the
// parts are cached — never the OS temp dir on another volume.
func TempDir(raw, output string) string {
	resolved := ResolveOutput(raw, output)
	dir := filepath.Dir(resolved)
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	return filepath.Join(dir, ".gofetch-"+taskKey(raw, resolved))
}

// TempRoot is where v0.3.1 and earlier kept task files.
func TempRoot() string {
	return filepath.Join(os.TempDir(), "gofetch")
}

func taskKey(raw, output string) string {
	abs, err := filepath.Abs(output)
	if err != nil {
		abs = output
	}
	sum := sha256.Sum256([]byte(raw + "\n" + abs))
	return hex.EncodeToString(sum[:])[:16]
}

func LoadTask(path string) (*Task, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var task Task
	if err := json.Unmarshal(data, &task); err != nil {
		return nil, err
	}
	if task.Version != taskVersion {
		return nil, errors.New("unsupported task file version")
	}
	if task.TotalSize > 0 {
		task.Ranges = slices.DeleteFunc(task.Ranges, func(rt RangeTask) bool { return rt.End < rt.Start })
	}
	task.Output = ResolveOutput(task.URL, task.Output)
	// Normalize TempDir and PartPaths to the current machine's temp root.
	// The hash component is machine-independent; only the OS temp prefix changes.
	if task.TempDir != "" && filepath.Base(filepath.Dir(task.TempDir)) == "gofetch" {
		hash := filepath.Base(task.TempDir)
		expected := filepath.Join(os.TempDir(), "gofetch", hash)
		if task.TempDir != expected {
			for i := range task.Ranges {
				task.Ranges[i].PartPath = filepath.Join(expected, filepath.Base(task.Ranges[i].PartPath))
			}
			task.TempDir = expected
		}
	}
	// Older versions stored the output as typed, which only works from the same directory.
	if !filepath.IsAbs(task.Output) && strings.HasPrefix(filepath.Base(task.TempDir), ".gofetch-") {
		abs := filepath.Join(filepath.Dir(task.TempDir), filepath.Base(task.Output))
		for i := range task.Ranges {
			if task.Ranges[i].PartPath == task.Output {
				task.Ranges[i].PartPath = abs
			}
		}
		task.Output = abs
	}
	if task.Recover {
		estimateWritten(&task)
	}
	return &task, nil
}

func SaveTask(path string, task *Task) error {
	task.UpdatedAt = time.Now().UTC()
	if task.CreatedAt.IsZero() {
		task.CreatedAt = task.UpdatedAt
	}
	return WriteJSON(path, task)
}

func validatorsChanged(task *Task, probe ProbeInfo) bool {
	if task.TotalSize > 0 && probe.TotalSize > 0 && task.TotalSize != probe.TotalSize {
		return true
	}
	if task.ETag != "" && probe.ETag != "" && task.ETag != probe.ETag {
		return true
	}
	if task.LastModified != "" && probe.LastModified != "" && task.LastModified != probe.LastModified {
		return true
	}
	return false
}
