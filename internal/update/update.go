// Package update replaces the running gofetch binary with the latest GitHub release.
package update

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// Version is the release tag, set by the release build. Other builds never update themselves.
var Version = "dev"

var ErrDevBuild = errors.New("this is a development build, install a release to get updates")

const maxDownload = 200 << 20

type Updater struct {
	Base    string // GitHub releases page
	Current string
	Exe     string // binary to replace
}

func New() (*Updater, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	if exe, err = filepath.EvalSymlinks(exe); err != nil {
		return nil, err
	}
	return &Updater{Base: "https://github.com/hackerslash/gofetch/releases", Current: Version, Exe: exe}, nil
}

// Run installs the latest release if it is newer and returns its tag, or "" when already up to date.
func (u *Updater) Run(ctx context.Context) (string, error) {
	_ = os.Remove(u.Exe + ".old")
	if _, ok := parse(u.Current); !ok {
		return "", ErrDevBuild
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	tag, err := u.latest(ctx)
	if err != nil {
		return "", fmt.Errorf("checking for updates: %w", err)
	}
	if !newer(tag, u.Current) {
		return "", nil
	}
	ext, binary := "tar.gz", "gofetch"
	if runtime.GOOS == "windows" {
		ext, binary = "zip", "gofetch.exe"
	}
	name := fmt.Sprintf("gofetch-%s-%s-%s.%s", tag, runtime.GOOS, runtime.GOARCH, ext)
	sums, err := u.fetch(ctx, tag, "checksums.txt")
	if err != nil {
		return "", err
	}
	archive, err := u.fetch(ctx, tag, name)
	if err != nil {
		return "", err
	}
	if sum := sha256.Sum256(archive); !listed(string(sums), name, hex.EncodeToString(sum[:])) {
		return "", fmt.Errorf("%s does not match its published checksum, nothing was changed", name)
	}
	data, err := extract(archive, ext, binary)
	if err != nil {
		return "", err
	}
	return tag, replace(u.Exe, data)
}

// latest reads the tag from the releases/latest redirect, which unlike the GitHub API has no hourly limit.
func (u *Updater) latest(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u.Base+"/latest", nil)
	if err != nil {
		return "", err
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return "", err
	}
	res.Body.Close()
	tag := path.Base(res.Header.Get("Location"))
	if _, ok := parse(tag); !ok {
		return "", fmt.Errorf("no release found (%s)", res.Status)
	}
	return tag, nil
}

func (u *Updater) fetch(ctx context.Context, tag, name string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.Base+"/download/"+tag+"/"+name, nil)
	if err != nil {
		return nil, err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("downloading %s: %s", name, res.Status)
	}
	return io.ReadAll(io.LimitReader(res.Body, maxDownload))
}

func listed(sums, name, sum string) bool {
	for line := range strings.Lines(sums) {
		if f := strings.Fields(line); len(f) == 2 && strings.TrimPrefix(f[1], "*") == name {
			return strings.EqualFold(f[0], sum)
		}
	}
	return false
}

func extract(archive []byte, ext, binary string) ([]byte, error) {
	if ext == "zip" {
		zr, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
		if err != nil {
			return nil, err
		}
		f, err := zr.Open(binary)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		return io.ReadAll(io.LimitReader(f, maxDownload))
	}
	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		return nil, err
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err != nil {
			return nil, fmt.Errorf("no %s in the release archive: %w", binary, err)
		}
		if path.Clean(h.Name) == binary && h.Typeflag == tar.TypeReg {
			return io.ReadAll(io.LimitReader(tr, maxDownload))
		}
	}
}

// replace swaps exe for data in one rename, so an interrupted update leaves the old binary working.
func replace(exe string, data []byte) error {
	st, err := os.Stat(exe)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(exe), "gofetch-update-*")
	if err != nil {
		return fmt.Errorf("cannot update %s: %w", exe, err)
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err = errors.Join(err, tmp.Chmod(st.Mode().Perm()), tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	if runtime.GOOS != "windows" {
		return os.Rename(tmp.Name(), exe)
	}
	// Windows cannot overwrite a running program, but it can rename it.
	if err := os.Rename(exe, exe+".old"); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), exe); err != nil {
		return errors.Join(err, os.Rename(exe+".old", exe))
	}
	return nil
}

func parse(v string) (n [3]int, ok bool) {
	var rest string
	c, _ := fmt.Sscanf(v+" .", "v%d.%d.%d %s", &n[0], &n[1], &n[2], &rest)
	return n, c == 4 && rest == "."
}

func newer(a, b string) bool {
	x, okA := parse(a)
	y, okB := parse(b)
	if !okA || !okB {
		return false
	}
	for i := range x {
		if x[i] != y[i] {
			return x[i] > y[i]
		}
	}
	return false
}
