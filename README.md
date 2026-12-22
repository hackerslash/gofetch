<h1 align="center">Gofetch</h1>

<p align="center">Segmented, resumable download manager for the terminal, written in Go.</p>

<p align="center">
  <a href="https://github.com/hackerslash/gofetch/releases/latest"><img src="https://img.shields.io/github/v/release/hackerslash/gofetch?style=flat-square" alt="Release"></a>
  <a href="https://github.com/hackerslash/gofetch/actions/workflows/release.yml"><img src="https://img.shields.io/github/actions/workflow/status/hackerslash/gofetch/release.yml?style=flat-square&label=release" alt="Release workflow"></a>
  <img src="https://img.shields.io/github/go-mod/go-version/hackerslash/gofetch?style=flat-square&logo=go&logoColor=white" alt="Go version">
  <img src="https://img.shields.io/badge/platform-macOS%20%7C%20Linux%20%7C%20Windows-lightgrey?style=flat-square" alt="Platforms">
</p>

Gofetch downloads files over HTTP with several concurrent workers, splitting the file into byte ranges when the server allows it. Downloads can be paused and resumed, and it can also mirror a static site or benchmark a set of mirrors.

![Gofetch terminal UI](assets/screen.gif)

## Features

- Concurrent downloads with a configurable worker count
- Segmented `Range` downloads when the server supports byte ranges
- Idle workers split the slowest remaining part so the last stragglers finish faster
- Segments write directly into the final file at their offsets — no rebuild/merge pass and no second copy on disk
- Live terminal UI with total progress, per-segment progress and speed
- Browser GUI (`gofetch gui`) for downloads, mirroring and benchmarks, with a folder picker for the save location
- Runs in the background with a menu bar or tray icon on macOS, Windows and Linux (`gofetch tray`)
- One home link, <http://127.0.0.1:4633/>, listing every download: running, paused, failed and finished, from the GUI and the command line
- Download queue with a limit on how many run at once, a shared speed limit, automatic retries, and desktop notifications, all under Settings in the GUI
- Add many links at once, by pasting or dropping them on the page, and start them now or later
- Downloads that were running or waiting continue when gofetch starts again, also after a power cut
- Download in order (`--sequential`, or per download in the GUI, also while it runs): all connections work from the start of the file, so a video can be played before it is complete
- Add download fills in a link from the clipboard
- Open a finished file or its folder, download it again, or remove it with or without its file
- Replace the link of a failed or paused download; the new link is checked against the data you already have before resuming
- Self-updating: `gofetch update`, or automatically when the GUI starts
- Progress survives crashes and power cuts: data is flushed to the disk before it is recorded as downloaded, at most about 2 seconds are fetched again
- Pause with `p` or `Ctrl+C`, resume later from the printed task file
- Downloads write directly into the file at the location you selected, so in-progress data lives there too — never in the OS temp dir on another volume. Older part-file caches (`.gofetch-<id>` next to the output) are migrated into place on resume. The small `.task` files with progress and history live in your user config directory (`~/.config/gofetch` on Linux, `~/Library/Application Support/gofetch` on macOS, `%AppData%\gofetch` on Windows)
- Batch downloads from a URL list file
- Same-host static mirroring (HTML, CSS, JS, images, fonts, linked assets)
- Mirror benchmarking ranked by latency and throughput

## Install

Download a binary for macOS, Linux or Windows from [Releases](https://github.com/hackerslash/gofetch/releases/latest) (`checksums.txt` included), or build from source with Go 1.25+:

```bash
go build -o gofetch ./cmd/gofetch
```

## Usage

```bash
gofetch get https://example.com/file.zip                  # single file
gofetch get https://example.com/file.zip --workers 10     # more workers (default 4)
gofetch get urls.txt --workers 10 --output downloads      # URL list into a directory
gofetch resume <path/to/id.task>                           # continue a paused download
gofetch mirror https://example.com --depth 2 --workers 8 --output mirror
gofetch bench https://mirror1.example/file https://mirror2.example/file --samples 3
gofetch clean                                              # forget all paused, failed and finished downloads
gofetch gui                                                # open the browser GUI at http://127.0.0.1:4633/
gofetch tray                                               # same GUI in the background, with a menu bar or tray icon
gofetch tray --quit                                        # stop it
gofetch update                                             # install the latest release
```

| Command | Flags |
|---|---|
| `get <url\|file>` | `--workers` (4), `--output` (file path for one URL, directory for a list), `--sequential` |
| `mirror <url>` | `--workers` (4), `--depth` (2), `--output` (`mirror`) |
| `bench <url>...` | `--samples` (1) |
| `resume <task>` | |
| `clean` | |
| `gui` | `--addr` (`127.0.0.1:4633`), `--no-open`, `--no-update` |
| `tray` | same as `gui`, plus `--quit` and `--foreground` |
| `update` | |

A URL list has one URL per line; blank lines and lines starting with `#` are skipped.

During `get` or `resume`, press `p` or `Ctrl+C` to pause. The UI prints the exact `gofetch resume ...` command to continue.

### Running in the background

`gofetch tray` starts the GUI, gives the terminal back and puts an icon in the macOS menu bar, the Windows notification area or the Linux system tray. Its menu opens the GUI, pauses or resumes all downloads, turns on starting at login, and quits. Quitting saves unfinished downloads so they can be resumed. When an update has been installed, the menu offers a restart.

GNOME shows tray icons only with the [AppIndicator extension](https://extensions.gnome.org/extension/615/appindicator-support/). Without a tray, or on a server, gofetch still runs: open its link and stop it with `gofetch tray --quit`. For a service manager use `gofetch tray --foreground --no-open` or `gofetch gui --no-open`.

Building on macOS needs the Xcode command line tools for the menu bar icon.

### GUI access

The GUI only listens on your own machine, and it rejects requests from other websites. Other user accounts on the same machine can reach it. With a network address such as `--addr 0.0.0.0:4633` it asks for a token instead: open the printed link once per browser, after that the plain address works.

### Upgrading from v0.3.1 or earlier

These versions have no `update` command, so install the new release by hand once. Stop any running gofetch first. Unfinished downloads are picked up from the old location (`gofetch` in the OS temp dir) the next time gofetch runs. If that record is already gone, start the download again in the GUI with the same link and save location: gofetch compares the partial file with the server and only fetches what is missing.

## Development

```bash
go run ./cmd/gofetch --help
go test ./...
```

Tests use local HTTP test servers. In sandboxed environments, point `GOCACHE` (and `GOMODCACHE` if needed) at a writable directory.

Pushing a `v*` tag runs [`release.yml`](.github/workflows/release.yml), which builds darwin/linux (amd64, arm64) and windows/amd64 binaries and publishes them with checksums.

Built with [Bubble Tea](https://github.com/charmbracelet/bubbletea) and [Lip Gloss](https://github.com/charmbracelet/lipgloss).
