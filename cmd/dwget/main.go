package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Rythlan/dwget/internal/dl"
)

const usageText = `dwget — a fast, resumable, parallel downloader

usage:
  dwget [flags] <url>...

examples:
  dwget https://example.com/archive.tar.zst
  dwget -x 8 -k 4M https://huggingface.co/org/repo/resolve/main/model.gguf
  dwget --auto https://example.com/big.iso
  dwget -o model.gguf --sha256 <hex> https://cdn.example.com/model.gguf
  dwget --limit 5M https://example.com/big.iso

flags:
  -x, -s, --connections N   parallel connections per file (1-16, default 4)
  -k, --chunk SIZE          minimum chunk size per split (default 1M)
  -d, --dir DIR             save into DIR (created if missing)
  -o, --output NAME         output file name (default: derived from the URL)
  -c, --continue            resume partial downloads (default; -c=false disables)
      --fresh               ignore previous progress and start over
      --force               overwrite an existing output file
      --auto                ramp connections up while the server keeps up
      --probe               check a url without downloading: size, ranges, name
      --sha256 HEX          verify SHA-256 checksum after download
      --limit SIZE          cap download speed, e.g. 5M (default: unlimited)
      --retries N           retries per chunk on failure (default 5)
      --timeout DUR         response header timeout (default 30s)
      --stall DUR           reconnect after this much inactivity (default 90s)
      --insecure            skip TLS certificate verification (not recommended)
      --no-color            disable colored output
  -q, --quiet               minimal output
      --version             show version
`

func main() {
	cfg, urls, code := parseArgs()
	if code != 0 || cfg == nil { // --version / -h already printed
		os.Exit(code)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// first signal: save and exit. second: quit now.
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		cancel()
		<-sigCh
		fmt.Fprintln(os.Stderr, "\ndget: force quit")
		os.Exit(137)
	}()

	os.Exit(run(ctx, cfg, urls))
}

func parseArgs() (*dl.Config, []string, int) {
	cfg := &dl.Config{
		Conns:         4,
		MinChunk:      1 << 20,
		Resume:        true,
		Retries:       5,
		HeaderTimeout: 30 * time.Second,
		Stall:         90 * time.Second,
	}
	var chunkStr, limitStr string
	var noColor bool

	fs := flag.NewFlagSet("dwget", flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(fs.Output(), usageText) }

	fs.IntVar(&cfg.Conns, "x", 4, "max connections per file")
	fs.IntVar(&cfg.Conns, "connections", 4, "alias of -x")
	fs.IntVar(&cfg.Conns, "s", 4, "alias of -x")
	fs.StringVar(&chunkStr, "k", "1M", "minimum chunk size per split")
	fs.StringVar(&chunkStr, "chunk", "1M", "alias of -k")
	fs.StringVar(&cfg.Output, "o", "", "output file name")
	fs.StringVar(&cfg.Output, "output", "", "alias of -o")
	fs.StringVar(&cfg.OutDir, "d", "", "save into DIR (created if missing)")
	fs.StringVar(&cfg.OutDir, "dir", "", "alias of -d")
	fs.StringVar(&cfg.OutDir, "output-dir", "", "alias of -d")
	fs.BoolVar(&cfg.Resume, "c", true, "resume partial downloads")
	fs.BoolVar(&cfg.Resume, "continue", true, "alias of -c")
	fs.BoolVar(&cfg.Fresh, "fresh", false, "discard previous progress")
	fs.BoolVar(&cfg.Force, "force", false, "overwrite existing output file")
	fs.BoolVar(&cfg.Auto, "auto", false, "ramp connections up while the server keeps up")
	fs.BoolVar(&cfg.Probe, "probe", false, "report url/size/ranges and exit, download nothing")
	fs.StringVar(&cfg.SHA256, "sha256", "", "verify SHA-256 after download")
	fs.StringVar(&limitStr, "limit", "", "cap download speed (e.g. 5M)")
	fs.IntVar(&cfg.Retries, "retries", 5, "retries per chunk")
	fs.DurationVar(&cfg.HeaderTimeout, "timeout", 30*time.Second, "response header timeout")
	fs.DurationVar(&cfg.Stall, "stall", 90*time.Second, "stall detection threshold")
	fs.BoolVar(&cfg.Insecure, "insecure", false, "skip TLS verification")
	fs.BoolVar(&noColor, "no-color", false, "disable colors")
	fs.BoolVar(&cfg.Quiet, "q", false, "minimal output")
	fs.BoolVar(&cfg.Quiet, "quiet", false, "alias of -q")
	showVersion := fs.Bool("version", false, "show version")
	showVersionShort := fs.Bool("V", false, "alias of --version")

	if err := fs.Parse(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, nil, 0
		}
		return nil, nil, 2
	}
	if *showVersion || *showVersionShort {
		fmt.Printf("dwget %s\n", dl.Version)
		return nil, nil, 0
	}

	urls := fs.Args()
	if len(urls) == 0 {
		fs.Usage()
		return nil, nil, 2
	}

	n, err := dl.ParseSize(chunkStr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dwget:", err)
		return nil, nil, 2
	}
	cfg.MinChunk = n

	n, err = dl.ParseSize(limitStr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dwget:", err)
		return nil, nil, 2
	}
	cfg.Limit = n

	if cfg.Conns < 1 {
		cfg.Conns = 1
	}
	if cfg.Conns > dl.MaxConnections {
		cfg.Conns = dl.MaxConnections
		fmt.Fprintln(os.Stderr, "dwget: connections capped at 16")
	}
	if cfg.Retries < 0 {
		cfg.Retries = 0
	}
	if cfg.HeaderTimeout <= 0 {
		fmt.Fprintln(os.Stderr, "dwget: --timeout must be positive")
		return nil, nil, 2
	}
	if cfg.Stall <= 0 {
		fmt.Fprintln(os.Stderr, "dwget: --stall must be positive")
		return nil, nil, 2
	}
	cfg.Color = !noColor && os.Getenv("NO_COLOR") == "" && dl.IsTTY(os.Stdout)
	return cfg, urls, 0
}

func run(ctx context.Context, cfg *dl.Config, urls []string) int {
	if cfg.Output != "" && len(urls) > 1 {
		fmt.Fprintln(os.Stderr, "dwget: --output requires exactly one URL")
		return 2
	}
	if cfg.Probe {
		failed := 0
		for _, u := range urls {
			if err := dl.Probe(ctx, cfg, u); err != nil {
				fmt.Fprintf(os.Stderr, "dwget: %v\n", err)
				failed++
			}
		}
		if failed > 0 {
			return 1
		}
		return 0
	}
	failed := 0
	for _, u := range urls {
		err := dl.Download(ctx, cfg, u)
		if err == nil {
			continue
		}
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			fmt.Fprintln(os.Stderr, "dwget: interrupted — progress saved; run the same command to resume")
			return 130
		}
		fmt.Fprintf(os.Stderr, "dwget: %v\n", err)
		failed++
	}
	if failed > 0 {
		return 1
	}
	return 0
}
