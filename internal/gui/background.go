package gui

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"gofetch/internal/downloader"
)

func trayArgs(addr string, openBrowser, autoUpdate bool) []string {
	args := []string{"tray", "--foreground"}
	if addr != "" {
		args = append(args, "--addr", addr)
	}
	if !openBrowser {
		args = append(args, "--no-open")
	}
	if !autoUpdate {
		args = append(args, "--no-update")
	}
	return args
}

// Background starts the tray as a detached process and waits until it is up.
func Background(addr string, openBrowser, autoUpdate bool, stdout io.Writer) error {
	const stop = "Stop it from its icon, or with: gofetch tray --quit"
	want := addr
	if want == "" {
		want = DefaultAddr
	}
	if link := runningGUI(want); link != "" {
		fmt.Fprintf(stdout, "gofetch is already running at %s\n%s\n", link, stop)
		if openBrowser {
			_ = openURL(link)
		}
		return nil
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	exited, logPath, err := startDetached(exe, trayArgs(addr, openBrowser, autoUpdate))
	if err != nil {
		return err
	}
	timeout := time.After(15 * time.Second)
	for {
		select {
		case <-exited:
			out, _ := os.ReadFile(logPath)
			return fmt.Errorf("gofetch did not start: %s", bytes.TrimSpace(out))
		case <-timeout:
			return fmt.Errorf("gofetch did not start in time, see %s", logPath)
		case <-time.After(50 * time.Millisecond):
		}
		if out, _ := os.ReadFile(logPath); bytes.Contains(out, []byte("running at ")) {
			fmt.Fprintf(stdout, "%s\n%s\n", bytes.TrimSpace(out), stop)
			return nil
		}
	}
}

// startDetached keeps the log private, because it holds the access link.
func startDetached(exe string, args []string) (exited <-chan struct{}, logPath string, err error) {
	logPath = filepath.Join(downloader.StateDir(), "tray.log")
	if err := os.MkdirAll(filepath.Dir(logPath), 0o700); err != nil {
		return nil, "", err
	}
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, "", err
	}
	defer log.Close()
	cmd := exec.Command(exe, args...)
	cmd.Stdout, cmd.Stderr = log, log
	detach(cmd)
	if err := cmd.Start(); err != nil {
		return nil, "", err
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	return done, logPath, nil
}

// Quit stops the GUI at addr and waits until it is gone.
func Quit(addr string, stdout io.Writer) error {
	if addr == "" {
		addr = DefaultAddr
	}
	link := runningGUI(addr)
	if link == "" {
		return fmt.Errorf("gofetch is not running at %s", addr)
	}
	u, err := url.Parse(link)
	if err != nil {
		return err
	}
	token := strings.TrimPrefix(u.Fragment, "t=")
	u.Fragment, u.Path = "", "/api/quit"
	req, err := http.NewRequest(http.MethodPost, u.String(), nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Gofetch-Token", token)
	res, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("could not stop gofetch: %s", res.Status)
	}
	for range 100 {
		if runningGUI(addr) == "" {
			fmt.Fprintln(stdout, "gofetch stopped. Unfinished downloads can be resumed later.")
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return errors.New("gofetch is still shutting down")
}
