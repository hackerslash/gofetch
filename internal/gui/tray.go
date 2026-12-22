//go:build !darwin || cgo

package gui

import (
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync/atomic"
	"time"

	"fyne.io/systray"
)

// Tray runs the GUI with a tray icon. macOS requires calling it from the main goroutine.
func Tray(ctx context.Context, addr string, openBrowser, autoUpdate bool, stdout io.Writer) error {
	exe, err := os.Executable() // read before an update can replace the file
	if err != nil {
		return err
	}
	ready := make(chan *server, 1)
	stopped := make(chan struct{})
	var runErr error
	go func() {
		defer close(stopped)
		runErr = run(ctx, addr, openBrowser, autoUpdate, stdout, func(s *server) { ready <- s })
	}()
	var s *server
	select {
	case s = <-ready:
	case <-stopped:
		return runErr
	}
	if err := trayAvailable(); err != nil {
		fmt.Fprintf(stdout, "No tray icon: %v\n", err)
		<-stopped
		return runErr
	}

	var restart atomic.Bool
	go func() {
		<-stopped
		if runErr != nil {
			fmt.Fprintln(stdout, runErr)
		}
		if restart.Load() {
			if _, _, err := startDetached(exe, trayArgs(addr, false, autoUpdate)); err != nil {
				fmt.Fprintln(stdout, err)
			}
		}
		systray.Quit()
	}()
	if autoUpdate {
		go func() {
			for range time.Tick(24 * time.Hour) {
				if s.updateReady() == "" {
					s.update(stdout)
				}
			}
		}()
	}
	if runtime.GOOS != "darwin" {
		systray.SetOnTapped(func() { _ = openURL(s.link) })
	}
	systray.Run(func() {
		s.trayMenu(stdout, func() { restart.Store(true); s.quit() }, exe, trayArgs(addr, false, autoUpdate))
	}, func() {
		// Logging out ends the tray too, so save the downloads first.
		s.quit()
		<-stopped
	})
	return runErr
}

func (s *server) trayMenu(stdout io.Writer, restart func(), exe string, args []string) {
	systray.SetTemplateIcon(trayIcon, trayIcon)
	systray.SetTooltip("gofetch")
	status := systray.AddMenuItem("No active downloads", "")
	status.Disable()
	systray.AddSeparator()
	open := systray.AddMenuItem("Open gofetch", "")
	pause := systray.AddMenuItem("Pause all", "")
	resume := systray.AddMenuItem("Resume all", "")
	systray.AddSeparator()
	login := systray.AddMenuItemCheckbox("Start at login", "", autostartEnabled())
	update := systray.AddMenuItem("Restart to update", "")
	update.Hide()
	quit := systray.AddMenuItem("Quit gofetch", "")

	s.mu.Lock()
	s.syncTasks()
	s.mu.Unlock()
	var last string
	refresh := func() {
		text, active, paused := s.summary()
		tag := s.updateReady()
		key := fmt.Sprint(text, active, paused, tag)
		if key == last {
			return // redrawing an open menu makes it flicker
		}
		last = key
		status.SetTitle(text)
		enable(pause, active)
		enable(resume, paused)
		if tag != "" {
			update.SetTitle("Restart to update to " + tag)
			update.Show()
		}
	}
	refresh()
	go func() {
		tick := time.Tick(2 * time.Second)
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-tick:
			case <-open.ClickedCh:
				_ = openURL(s.link)
			case <-pause.ClickedCh:
				s.pauseAll()
			case <-resume.ClickedCh:
				s.resumeAll()
			case <-login.ClickedCh:
				if err := setAutostart(!autostartEnabled(), exe, args); err != nil {
					fmt.Fprintf(stdout, "Start at login: %v\n", err)
				}
				if autostartEnabled() {
					login.Check()
				} else {
					login.Uncheck()
				}
			case <-update.ClickedCh:
				restart()
			case <-quit.ClickedCh:
				s.quit()
			}
			refresh()
		}
	}()
}

func enable(m *systray.MenuItem, on bool) {
	if on {
		m.Enable()
	} else {
		m.Disable()
	}
}
