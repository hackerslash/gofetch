package downloader

import (
	"os"
	"path/filepath"
	"testing"
)

// TestMain keeps tests away from the real download list.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "gofetch-test")
	if err != nil {
		panic(err)
	}
	isolate(func(k, v string) { os.Setenv(k, v) }, dir)
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func isolate(setenv func(k, v string), dir string) {
	tmp := filepath.Join(dir, "tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		panic(err)
	}
	for _, k := range []string{"HOME", "XDG_CONFIG_HOME", "AppData"} {
		setenv(k, dir)
	}
	for _, k := range []string{"TMPDIR", "TMP", "TEMP"} {
		setenv(k, tmp)
	}
}
