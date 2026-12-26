package dl

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	colorReset  = "\x1b[0m"
	colorDim    = "\x1b[90m"
	colorGreen  = "\x1b[32m"
	colorYellow = "\x1b[33m"
	colorCyan   = "\x1b[36m"
	colorBold   = "\x1b[1m"
)

// the live one-line status. ~10fps on a tty, plain lines when piped.
type progressUI struct {
	name     string
	total    int64 // -1 when unknown
	done     *atomic.Int64
	active   *atomic.Int64
	color    bool
	quiet    bool
	tty      bool
	start    time.Time
	finished chan struct{}
	mu       sync.Mutex
}

func newProgress(name string, total int64, done, active *atomic.Int64, cfg *Config) *progressUI {
	return &progressUI{
		name:     name,
		total:    total,
		done:     done,
		active:   active,
		color:    cfg.Color,
		quiet:    cfg.Quiet,
		tty:      IsTTY(os.Stdout),
		start:    time.Now(),
		finished: make(chan struct{}),
	}
}

// renders until canceled (error: clears the line) or finish() (success).
func (p *progressUI) run(ctx context.Context) {
	if p.quiet {
		return
	}
	interval := 100 * time.Millisecond
	if !p.tty {
		interval = 10 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()

	var lastBytes int64
	var lastT = time.Now()
	var speed float64

	for {
		select {
		case <-ctx.Done():
			p.clear()
			return
		case <-p.finished:
			p.line(speed)
			fmt.Fprint(os.Stdout, "\n")
			return
		case now := <-t.C:
			cur := p.done.Load()
			if dt := now.Sub(lastT).Seconds(); dt > 0 {
				inst := float64(cur-lastBytes) / dt
				if speed == 0 {
					speed = inst
				} else {
					speed = speed*0.7 + inst*0.3
				}
			}
			lastBytes = cur
			lastT = now
			p.line(speed)
		}
	}
}

// signal success. safe to call once.
func (p *progressUI) finish() {
	select {
	case <-p.finished:
	default:
		close(p.finished)
	}
}

func (p *progressUI) line(speed float64) {
	if p.quiet {
		return
	}
	s := p.build(p.done.Load(), speed)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.tty {
		fmt.Fprintf(os.Stdout, "\r\x1b[K%s", s)
	} else {
		fmt.Fprintln(os.Stdout, s)
	}
}

func (p *progressUI) build(done int64, speed float64) string {
	name := p.name
	if len(name) > 48 {
		name = name[:20] + "…" + name[len(name)-26:]
	}
	var b strings.Builder
	if p.color {
		b.WriteString(colorCyan + "⬇" + colorReset + " ")
	} else {
		b.WriteString("⬇ ")
	}
	b.WriteString(name)

	if p.total > 0 {
		frac := float64(done) / float64(p.total)
		if frac > 1 {
			frac = 1
		}
		const width = 26
		filled := int(frac*float64(width) + 0.5)
		fill := strings.Repeat("█", filled)
		empty := strings.Repeat("░", width-filled)
		if p.color {
			b.WriteString(" " + colorGreen)
			b.WriteString(fill)
			b.WriteString(colorDim)
			b.WriteString(empty)
			b.WriteString(colorReset)
		} else {
			b.WriteString(" ")
			b.WriteString(fill)
			b.WriteString(empty)
		}
		pct := fmt.Sprintf("%5.1f%%", frac*100)
		if p.color {
			pct = colorBold + pct + colorReset
		}
		b.WriteString(" ")
		b.WriteString(pct)
		b.WriteString(" ")
		b.WriteString(humanBytes(float64(done)))
		b.WriteString("/")
		b.WriteString(humanBytes(float64(p.total)))
		if speed > 0 && done < p.total {
			eta := time.Duration(float64(p.total-done)/speed) * time.Second
			b.WriteString(" eta ")
			b.WriteString(humanDuration(eta))
		}
	} else {
		b.WriteString(" ")
		b.WriteString(humanBytes(float64(done)))
	}

	if speed > 0 {
		b.WriteString(" ")
		b.WriteString(humanBytes(speed))
		b.WriteString("/s")
	}
	if p.active != nil {
		if a := p.active.Load(); a > 0 {
			if p.color {
				b.WriteString(" ")
				b.WriteString(colorDim)
				b.WriteString(fmt.Sprintf("x%d", a))
				b.WriteString(colorReset)
			} else {
				b.WriteString(fmt.Sprintf(" x%d", a))
			}
		}
	}
	return b.String()
}

func (p *progressUI) clear() {
	if p.quiet || !p.tty {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprint(os.Stdout, "\r\x1b[K")
}

// 1024-style units.
func humanBytes(n float64) string {
	units := []string{"B", "KB", "MB", "GB", "TB", "PB"}
	i := 0
	for n >= 1024 && i < len(units)-1 {
		n /= 1024
		i++
	}
	switch {
	case i == 0:
		return fmt.Sprintf("%.0fB", n)
	case n >= 100:
		return fmt.Sprintf("%.0f%s", n, units[i])
	case n >= 10:
		return fmt.Sprintf("%.1f%s", n, units[i])
	default:
		return fmt.Sprintf("%.2f%s", n, units[i])
	}
}

func humanDuration(d time.Duration) string {
	if d < 0 {
		return "--"
	}
	d = d.Round(time.Second)
	h := int(d.Hours())
	m := int(d.Minutes()) % 60
	s := int(d.Seconds()) % 60
	switch {
	case h > 0:
		return fmt.Sprintf("%dh%02dm", h, m)
	case m > 0:
		return fmt.Sprintf("%dm%02ds", m, s)
	default:
		return fmt.Sprintf("%ds", s)
	}
}
