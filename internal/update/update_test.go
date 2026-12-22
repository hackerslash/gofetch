package update

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func release(t *testing.T, tag, content string, corrupt bool) *httptest.Server {
	t.Helper()
	var buf bytes.Buffer
	ext := "tar.gz"
	if runtime.GOOS == "windows" {
		ext = "zip"
		zw := zip.NewWriter(&buf)
		w, _ := zw.Create("gofetch.exe")
		_, _ = w.Write([]byte(content))
		zw.Close()
	} else {
		gz := gzip.NewWriter(&buf)
		tw := tar.NewWriter(gz)
		_ = tw.WriteHeader(&tar.Header{Name: "gofetch", Mode: 0o755, Size: int64(len(content))})
		_, _ = tw.Write([]byte(content))
		tw.Close()
		gz.Close()
	}
	name := fmt.Sprintf("gofetch-%s-%s-%s.%s", tag, runtime.GOOS, runtime.GOARCH, ext)
	sums := fmt.Sprintf("%064d  other.zip\n%x  %s\n", 0, sha256.Sum256(buf.Bytes()), name)
	body := buf.Bytes()
	if corrupt {
		body = append(bytes.Clone(body), 'x')
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/latest", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/tag/"+tag, http.StatusFound)
	})
	mux.HandleFunc("/download/"+tag+"/checksums.txt", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(sums)) })
	mux.HandleFunc("/download/"+tag+"/"+name, func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(body) })
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestRun(t *testing.T) {
	for name, tc := range map[string]struct {
		current, latest string
		corrupt         bool
		wantTag, onDisk string
		wantErr         string
	}{
		"newer release":  {"v0.3.1", "v0.10.0", false, "v0.10.0", "new", ""},
		"same version":   {"v0.4.0", "v0.4.0", false, "", "old", ""},
		"older release":  {"v0.4.0", "v0.3.9", false, "", "old", ""},
		"bad checksum":   {"v0.3.1", "v0.4.0", true, "", "old", "checksum"},
		"dev build":      {"dev", "v0.4.0", false, "", "old", "development build"},
		"no release yet": {"v0.3.1", "releases", false, "", "old", "no release found"},
	} {
		t.Run(name, func(t *testing.T) {
			exe := filepath.Join(t.TempDir(), "gofetch")
			if err := os.WriteFile(exe, []byte("old"), 0o755); err != nil {
				t.Fatal(err)
			}
			u := &Updater{Base: release(t, tc.latest, "new", tc.corrupt).URL, Current: tc.current, Exe: exe}
			tag, err := u.Run(context.Background())
			if (err == nil) != (tc.wantErr == "") || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("err = %v, want %q", err, tc.wantErr)
			}
			if err == nil && tag != tc.wantTag {
				t.Fatalf("tag = %q, want %q", tag, tc.wantTag)
			}
			if got, _ := os.ReadFile(exe); string(got) != tc.onDisk {
				t.Fatalf("binary = %q, want %q", got, tc.onDisk)
			}
			st, _ := os.Stat(exe)
			if runtime.GOOS != "windows" && st.Mode().Perm() != 0o755 {
				t.Fatalf("mode = %v", st.Mode())
			}
			if left, _ := filepath.Glob(filepath.Join(filepath.Dir(exe), "gofetch-update-*")); len(left) != 0 {
				t.Fatalf("left behind %v", left)
			}
		})
	}
}

func TestNewUsesDevVersionByDefault(t *testing.T) {
	u, err := New()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := u.Run(context.Background()); !errors.Is(err, ErrDevBuild) {
		t.Fatalf("err = %v", err)
	}
}
