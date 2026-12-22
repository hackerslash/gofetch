package gui

import (
	_ "embed"
	"errors"
	"os"
	"os/exec"
	"strings"
	"syscall"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"
)

//go:embed icons/tray.ico
var trayIcon []byte

func trayAvailable() error { return nil }

// A hidden console, instead of none, also hides the ones of programs started later.
func detach(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NO_WINDOW | windows.CREATE_NEW_PROCESS_GROUP}
}

func nativeReveal(path string) error {
	cmd := exec.Command("explorer.exe")
	// Explorer only accepts quotes around the path, not around the whole argument.
	cmd.SysProcAttr = &syscall.SysProcAttr{CmdLine: `explorer.exe /select,"` + path + `"`}
	return cmd.Start() // its exit code is 1 even when it works
}

const runKey, runName = `Software\Microsoft\Windows\CurrentVersion\Run`, "gofetch"

func autostartEnabled() bool {
	k, err := registry.OpenKey(registry.CURRENT_USER, runKey, registry.QUERY_VALUE)
	if err != nil {
		return false
	}
	defer k.Close()
	_, _, err = k.GetStringValue(runName)
	return err == nil
}

func setAutostart(on bool, exe string, args []string) error {
	k, _, err := registry.CreateKey(registry.CURRENT_USER, runKey, registry.SET_VALUE)
	if err != nil {
		return err
	}
	defer k.Close()
	if !on {
		if err := k.DeleteValue(runName); !errors.Is(err, registry.ErrNotExist) {
			return err
		}
		return nil
	}
	cmd := []string{syscall.EscapeArg(exe)}
	for _, a := range args {
		if a != "--foreground" { // started detached instead, so no console window stays open
			cmd = append(cmd, syscall.EscapeArg(a))
		}
	}
	return k.SetStringValue(runName, strings.Join(cmd, " "))
}

// nativeNotify passes the text in the environment, so a file name can never run as script.
func nativeNotify(title, text string) error {
	cmd := exec.Command("powershell", "-NoProfile", "-Command", `Add-Type -AssemblyName System.Windows.Forms, System.Drawing
$n = New-Object System.Windows.Forms.NotifyIcon
$n.Icon = [System.Drawing.SystemIcons]::Information
$n.Visible = $true
$n.ShowBalloonTip(5000, $env:GOFETCH_TITLE, $env:GOFETCH_TEXT, 'None')
Start-Sleep 6
$n.Dispose()`)
	cmd.Env = append(os.Environ(), "GOFETCH_TITLE="+title, "GOFETCH_TEXT="+text)
	return cmd.Run()
}
