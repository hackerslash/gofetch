//go:build !darwin && !windows

package gui

import (
	_ "embed"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/godbus/dbus/v5"
)

//go:embed icons/tray.png
var trayIcon []byte

// trayAvailable fails on servers and in SSH sessions, where the tray library would crash on quit.
func trayAvailable() error {
	_, err := dbus.SessionBus()
	return err
}

func detach(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }

func nativeReveal(path string) error {
	if st, err := os.Stat(path); err == nil && !st.IsDir() {
		path = filepath.Dir(path)
	}
	return exec.Command("xdg-open", path).Start()
}

func autostartFile() string {
	dir, _ := os.UserConfigDir()
	return filepath.Join(dir, "autostart", "gofetch.desktop")
}

func autostartEnabled() bool {
	_, err := os.Stat(autostartFile())
	return err == nil
}

func setAutostart(on bool, exe string, args []string) error {
	if !on {
		return os.Remove(autostartFile())
	}
	quote := strings.NewReplacer(`\`, `\\\\`, `"`, `\\"`, "`", "\\\\`", `$`, `\\$`, `%`, `%%`)
	cmd := make([]string, 0, len(args)+1)
	for _, a := range append([]string{exe}, args...) {
		cmd = append(cmd, `"`+quote.Replace(a)+`"`)
	}
	if err := os.MkdirAll(filepath.Dir(autostartFile()), 0o755); err != nil {
		return err
	}
	return os.WriteFile(autostartFile(), fmt.Appendf(nil, "[Desktop Entry]\nType=Application\nName=gofetch\nComment=Download manager\nExec=%s\nTerminal=false\n", strings.Join(cmd, " ")), 0o644)
}

func nativeNotify(title, text string) error {
	return exec.Command("notify-send", "--app-name=gofetch", "--", title, text).Run()
}
