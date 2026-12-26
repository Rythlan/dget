// Package dl is the download engine: probe, split, fetch, resume, verify.
// The CLI (flags, signals) lives in cmd/dget.
package dl

import (
	"fmt"
	"os"
	"time"
)

// version shown by --version, also in the User-Agent header.
var Version = "1.0.0"

// hard cap on parallel connections.
const MaxConnections = 16

// everything a download needs. the CLI fills it, the engine reads it.
type Config struct {
	Conns         int           // parallel connections (1-16)
	MinChunk      int64         // smallest split size
	Output        string        // output name ("" = derive from URL)
	OutDir        string        // save into this dir ("" = cwd)
	Resume        bool          // pick up where we left off
	Fresh         bool          // throw away old progress
	Force         bool          // overwrite existing file
	SHA256        string        // expected checksum ("" = skip)
	Limit         int64         // bytes/s cap (0 = unlimited)
	Retries       int           // retries per chunk
	HeaderTimeout time.Duration // wait for response headers
	Stall         time.Duration // reconnect after this much silence
	Insecure      bool          // skip TLS verify (please don't)
	Quiet         bool          // minimal output
	Color         bool          // colors on
	Auto          bool          // ramp connections up while server keeps up
	Probe         bool          // report url/size/ranges and exit, download nothing
}

// info line to stderr. silent when quiet.
func (cfg *Config) infof(format string, a ...any) {
	if cfg.Quiet {
		return
	}
	prefix := "dget:"
	if cfg.Color {
		prefix = colorDim + prefix + colorReset
	}
	fmt.Fprintf(os.Stderr, "%s "+format+"\n", append([]any{prefix}, a...)...)
}

// is f a terminal?
func IsTTY(f *os.File) bool {
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}
