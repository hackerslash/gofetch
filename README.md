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
- Pause with `p` or `Ctrl+C`, resume later from the printed task file
- Downloads write directly into the file at the location you selected, so in-progress data lives there too — never in the OS temp dir on another volume. Older part-file caches (`.gofetch-<id>` next to the output) are migrated into place on resume. The small `.task` resume file lives in the OS temp dir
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
gofetch clean                                              # delete all paused download state
gofetch gui                                                # open the browser GUI on 127.0.0.1
```

| Command | Flags |
|---|---|
| `get <url\|file>` | `--workers` (4), `--output` (file path for one URL, directory for a list) |
| `mirror <url>` | `--workers` (4), `--depth` (2), `--output` (`mirror`) |
| `bench <url>...` | `--samples` (1) |
| `resume <task>` | |
| `clean` | |

A URL list has one URL per line; blank lines and lines starting with `#` are skipped.

During `get` or `resume`, press `p` or `Ctrl+C` to pause. The UI prints the exact `gofetch resume ...` command to continue.

## Development

```bash
go run ./cmd/gofetch --help
go test ./...
```

Tests use local HTTP test servers. In sandboxed environments, point `GOCACHE` (and `GOMODCACHE` if needed) at a writable directory.

Pushing a `v*` tag runs [`release.yml`](.github/workflows/release.yml), which builds darwin/linux (amd64, arm64) and windows/amd64 binaries and publishes them with checksums.

Built with [Bubble Tea](https://github.com/charmbracelet/bubbletea) and [Lip Gloss](https://github.com/charmbracelet/lipgloss).
