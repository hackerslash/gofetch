package gui

import (
	_ "embed"
	"encoding/xml"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
)

//go:embed icons/menubar.png
var trayIcon []byte

func trayAvailable() error { return nil }

func detach(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }

func nativeReveal(path string) error { return exec.Command("open", "-R", path).Run() }

func autostartFile() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, "Library", "LaunchAgents", "io.github.hackerslash.gofetch.plist")
}

func autostartEnabled() bool {
	_, err := os.Stat(autostartFile())
	return err == nil
}

// ProcessType Interactive keeps macOS from slowing down downloads.
func setAutostart(on bool, exe string, args []string) error {
	if !on {
		return os.Remove(autostartFile())
	}
	var list strings.Builder
	for _, a := range append([]string{exe}, args...) {
		list.WriteString("\t\t<string>")
		_ = xml.EscapeText(&list, []byte(a))
		list.WriteString("</string>\n")
	}
	if err := os.MkdirAll(filepath.Dir(autostartFile()), 0o755); err != nil {
		return err
	}
	return os.WriteFile(autostartFile(), fmt.Appendf(nil, `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>io.github.hackerslash.gofetch</string>
	<key>ProgramArguments</key>
	<array>
%s	</array>
	<key>RunAtLoad</key>
	<true/>
	<key>ProcessType</key>
	<string>Interactive</string>
</dict>
</plist>
`, list.String()), 0o644)
}

// nativeNotify passes the text as arguments, so a file name can never run as script.
func nativeNotify(title, text string) error {
	return exec.Command("osascript", "-e", "on run argv", "-e", "display notification (item 2 of argv) with title (item 1 of argv)", "-e", "end run", title, text).Run()
}
