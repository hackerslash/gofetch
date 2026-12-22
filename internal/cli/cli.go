package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gofetch/internal/bench"
	"gofetch/internal/downloader"
	"gofetch/internal/gui"
	"gofetch/internal/mirror"
	"gofetch/internal/tui"
	"gofetch/internal/update"
)

func Run(args []string, stdout, stderr io.Writer) int {
	return RunContext(context.Background(), args, stdout, stderr)
}

func RunContext(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	downloader.MigrateLegacyTasks()
	switch args[0] {
	case "get":
		return runGet(ctx, args[1:], stdout, stderr)
	case "resume":
		return runResume(ctx, args[1:], stdout, stderr)
	case "mirror":
		return runMirror(ctx, args[1:], stdout, stderr)
	case "bench":
		return runBench(ctx, args[1:], stdout, stderr)
	case "clean":
		return runClean(args[1:], stdout, stderr)
	case "gui":
		return runGUI(ctx, args[1:], stdout, stderr)
	case "tray":
		return runTray(ctx, args[1:], stdout, stderr)
	case "update":
		return runUpdate(ctx, args[1:], stdout, stderr)
	case "version", "--version":
		fmt.Fprintf(stdout, "gofetch %s\n", update.Version)
		return 0
	case "-h", "--help", "help":
		usage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command: %s\n", args[0])
		usage(stderr)
		return 2
	}
}

func runGet(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	workers := fs.Int("workers", 4, "number of workers")
	output := fs.String("output", "", "output file for one URL or output directory for URL lists")
	sequential := fs.Bool("sequential", false, "download from start to end, to play a video before it is complete")
	if err := fs.Parse(interspersed(args)); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(stderr, "usage: gofetch get <url|urls.txt> [--workers N] [--output PATH] [--sequential]")
		return 2
	}
	target := downloader.CleanPathInput(fs.Arg(0))
	*output = downloader.CleanPathInput(*output)
	client := downloader.New()
	client.SetSequential(*sequential)
	urls, fromFile, err := resolveTargets(target)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	for _, raw := range urls {
		out := *output
		if fromFile {
			if out == "" {
				out = "."
			}
			if err := os.MkdirAll(out, 0o755); err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}
			out = filepath.Join(out, downloader.FilenameFromURL(raw))
		} else if out == "" {
			out = downloader.FilenameFromURL(raw)
		}
		taskPath := downloader.TaskPath(raw, out)
		if tui.IsTerminal(stdout) {
			res := tui.RunDownload(ctx, stdout, client, taskPath, raw, out, func(ctx context.Context) (*downloader.Task, error) {
				return client.Download(ctx, raw, out, *workers)
			})
			if res.Err != nil {
				if res.Paused {
					return 130
				}
				fmt.Fprintf(stderr, "%s: %v\n", raw, res.Err)
				return 1
			}
			continue
		}
		fmt.Fprintf(stdout, "resume task: %s\n", taskPath)
		task, err := client.Download(ctx, raw, out, *workers)
		if err != nil {
			fmt.Fprintf(stderr, "%s: %v\n", raw, err)
			if _, statErr := os.Stat(taskPath); statErr == nil {
				fmt.Fprintf(stderr, "resume with: gofetch resume %s\n", taskPath)
			}
			return 1
		}
		fmt.Fprintf(stdout, "downloaded %s -> %s\n", raw, task.Output)
	}
	return 0
}

func runResume(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("resume", flag.ContinueOnError)
	fs.SetOutput(stderr)
	if err := fs.Parse(interspersed(args)); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(stderr, "usage: gofetch resume <download.task>")
		return 2
	}
	taskPath := downloader.FindTask(downloader.CleanPathInput(fs.Arg(0)))
	client := downloader.New()
	if tui.IsTerminal(stdout) {
		task, err := downloader.LoadTask(taskPath)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		res := tui.RunDownload(ctx, stdout, client, taskPath, task.URL, task.Output, func(ctx context.Context) (*downloader.Task, error) {
			return client.Resume(ctx, taskPath)
		})
		if res.Err != nil {
			if res.Paused {
				return 130
			}
			fmt.Fprintln(stderr, res.Err)
			return 1
		}
		return 0
	}
	task, err := client.Resume(ctx, taskPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "resumed %s -> %s\n", task.URL, task.Output)
	return 0
}

func runMirror(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("mirror", flag.ContinueOnError)
	fs.SetOutput(stderr)
	workers := fs.Int("workers", 4, "number of workers")
	depth := fs.Int("depth", 2, "maximum same-host HTML crawl depth")
	output := fs.String("output", "mirror", "output directory")
	if err := fs.Parse(interspersed(args)); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(stderr, "usage: gofetch mirror <url> [--workers N] [--depth N] [--output DIR]")
		return 2
	}
	if tui.IsTerminal(stdout) {
		tui.RunMirror(ctx, stdout, http.DefaultClient, fs.Arg(0), mirror.Options{OutputDir: *output, Workers: *workers, MaxDepth: *depth})
		return 0
	}
	res, err := mirror.Run(ctx, http.DefaultClient, fs.Arg(0), mirror.Options{OutputDir: *output, Workers: *workers, MaxDepth: *depth})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "mirrored %d files into %s\n", len(res.Downloaded), *output)
	return 0
}

func runBench(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	samples := fs.Int("samples", 1, "samples per URL")
	if err := fs.Parse(interspersed(args)); err != nil {
		return 2
	}
	if fs.NArg() < 1 {
		fmt.Fprintln(stderr, "usage: gofetch bench <url...> [--samples N]")
		return 2
	}
	client := &http.Client{Timeout: 30 * time.Second}
	if tui.IsTerminal(stdout) {
		tui.RunBench(ctx, stdout, client, fs.Args(), *samples)
		return 0
	}
	results := bench.Run(ctx, client, fs.Args(), *samples, nil)
	for i, res := range results {
		if res.Error != "" {
			fmt.Fprintf(stdout, "%d. %s error=%s\n", i+1, res.URL, res.Error)
			continue
		}
		fmt.Fprintf(stdout, "%d. %s status=%d latency=%s bytes=%d speed=%.2f MiB/s\n",
			i+1, res.URL, res.StatusCode, res.Latency.Round(time.Millisecond), res.Bytes, res.ThroughputBps/(1024*1024))
	}
	if len(results) > 0 && results[0].Error == "" {
		fmt.Fprintf(stdout, "best: %s\n", results[0].URL)
	}
	return 0
}

func runGUI(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("gui", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "", "listen address (default "+gui.DefaultAddr+")")
	noOpen := fs.Bool("no-open", false, "do not open the browser")
	noUpdate := fs.Bool("no-update", false, "do not install new releases in the background")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if err := gui.Run(ctx, *addr, !*noOpen, !*noUpdate, stdout); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

// runTray starts the GUI in the background with a menu bar or tray icon and returns.
func runTray(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("tray", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "", "listen address (default "+gui.DefaultAddr+")")
	noOpen := fs.Bool("no-open", false, "do not open the browser")
	noUpdate := fs.Bool("no-update", false, "do not install new releases in the background")
	quit := fs.Bool("quit", false, "stop the gofetch running in the background")
	foreground := fs.Bool("foreground", false, "keep running in this process, for service managers")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	var err error
	switch {
	case *quit:
		err = gui.Quit(*addr, stdout)
	case *foreground:
		err = gui.Tray(ctx, *addr, !*noOpen, !*noUpdate, stdout)
	default:
		err = gui.Background(*addr, !*noOpen, !*noUpdate, stdout)
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func runUpdate(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) != 0 {
		fmt.Fprintln(stderr, "usage: gofetch update")
		return 2
	}
	u, err := update.New()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	tag, err := u.Run(ctx)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if tag == "" {
		fmt.Fprintf(stdout, "gofetch %s is up to date\n", update.Version)
	} else {
		fmt.Fprintf(stdout, "updated gofetch %s to %s\n", update.Version, tag)
	}
	return 0
}

func runClean(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("clean", flag.ContinueOnError)
	fs.SetOutput(stderr)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	var count int
	for _, path := range downloader.TaskFiles() {
		if task, err := downloader.LoadTask(path); err == nil {
			if !task.Completed && downloader.IsRunning(task.Output) {
				fmt.Fprintf(stdout, "skipping, still downloading: %s\n", task.URL)
				continue
			}
			fmt.Fprintf(stdout, "removing: %s\n", task.URL)
		}
		if err := os.Remove(path); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		count++
	}
	if err := os.RemoveAll(downloader.TempRoot()); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	caches, _ := filepath.Glob(filepath.Join(".", ".gofetch-*"))
	for _, cache := range caches {
		fmt.Fprintf(stdout, "removing cache: %s\n", cache)
		if err := os.RemoveAll(cache); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	if count == 0 && len(caches) == 0 {
		fmt.Fprintln(stdout, "no temp files to clean")
	} else {
		fmt.Fprintf(stdout, "removed %d task(s)\n", count)
	}
	return 0
}

func resolveTargets(target string) ([]string, bool, error) {
	if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") {
		return []string{target}, false, nil
	}
	data, err := os.ReadFile(target)
	if err != nil {
		return nil, false, err
	}
	var urls []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		urls = append(urls, line)
	}
	if len(urls) == 0 {
		return nil, true, fmt.Errorf("%s contains no URLs", target)
	}
	return urls, true, nil
}

func usage(w io.Writer) {
	fmt.Fprintln(w, `gofetch: concurrent curl + segmented download manager

Commands:
  gofetch get <url|urls.txt> [--workers N] [--output PATH]
  gofetch mirror <url> [--workers N] [--depth N] [--output DIR]
  gofetch resume <download.task>
  gofetch bench <url...> [--samples N]
  gofetch clean
  gofetch gui [--addr HOST:PORT] [--no-open] [--no-update]
  gofetch tray [--addr HOST:PORT] [--no-open] [--no-update] [--quit]
  gofetch update
  gofetch version`)
}

func interspersed(args []string) []string {
	flags := make([]string, 0, len(args))
	positionals := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if strings.HasPrefix(arg, "-") {
			flags = append(flags, arg)
			if !strings.Contains(arg, "=") && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				flags = append(flags, args[i+1])
				i++
			}
			continue
		}
		positionals = append(positionals, arg)
	}
	return append(flags, positionals...)
}
