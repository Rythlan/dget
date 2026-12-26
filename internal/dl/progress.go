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

// layout: bar fills leftover width; when tight, tails drop
// (xN, eta, speed) before the name.
const (
	defaultTermW = 80 // when tty size is unknown (piped, etc.)
	barMin       = 8
	barMax       = 64
	nameMax      = 24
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
	s := p.buildWidth(p.done.Load(), speed, p.termW())
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.tty {
		fmt.Fprintf(os.Stdout, "\r\x1b[K%s", s)
	} else {
		fmt.Fprintln(os.Stdout, s)
	}
}

func (p *progressUI) termW() int {
	if w := termWidth(); w > 0 {
		return w
	}
	return defaultTermW
}

func (p *progressUI) buildWidth(done int64, speed float64, w int) string {
	hasTotal := p.total > 0
	frac := 0.0
	if hasTotal {
		frac = min(1.0, float64(done)/float64(p.total))
	}

	pctStr, sizeStr := "", humanBytes(float64(done))
	if hasTotal {
		pctStr = strings.TrimSpace(fmt.Sprintf("%5.1f%%", frac*100))
		sizeStr += "/" + humanBytes(float64(p.total))
	}
	etaStr := ""
	if hasTotal && speed > 0 && done < p.total {
		eta := time.Duration(float64(p.total-done)/speed) * time.Second
		etaStr = "eta " + humanDuration(eta)
	}
	speedStr := ""
	if speed > 0 {
		speedStr = humanBytes(speed) + "/s"
	}
	xStr := ""
	if p.active != nil {
		if a := p.active.Load(); a > 0 {
			xStr = fmt.Sprintf("x%d", a)
		}
	}
	tails := [3]string{etaStr, speedStr, xStr}
	keep := [3]bool{true, true, true}
	dropOrder := [3]int{2, 0, 1} // least useful first: xN, eta, speed

	name := truncMid(p.name, nameMax)

	fixedW := func() int {
		n := 1 + cells(sizeStr) // icon + size
		pieces := 2
		if name != "" {
			n += cells(name)
			pieces++
		}
		if pctStr != "" {
			n += cells(pctStr)
			pieces++
		}
		for i, k := range keep {
			if k && tails[i] != "" {
				n += cells(tails[i])
				pieces++
			}
		}
		return n + pieces // + pieces: joining spaces, bar included
	}

	drop := func() bool {
		for _, i := range dropOrder {
			if keep[i] && tails[i] != "" {
				keep[i] = false
				return true
			}
		}
		return false
	}

	barW := 0
	if hasTotal {
		for w-fixedW() < barMin && drop() {
		}
		// name gets the bar's slack (down to barMin), full length if it fits.
		name = truncMid(p.name, max(0, w-fixedW()+cells(name)-barMin))
		barW = min(barMax, max(barMin, w-fixedW())) // tiny terminal: bar stays readable
	} else {
		for fixedW() > w && drop() {
		}
		name = truncMid(p.name, max(0, w-fixedW()+cells(name)))
	}

	var b strings.Builder
	add := func(plain, styled string) {
		if plain == "" {
			return
		}
		if b.Len() > 0 {
			b.WriteString(" ")
		}
		b.WriteString(styled)
	}

	if p.color {
		add("⬇", colorCyan+"⬇"+colorReset)
	} else {
		add("⬇", "⬇")
	}
	add(name, name)

	if hasTotal {
		filled := min(barW, int(frac*float64(barW)+0.5))
		fill := strings.Repeat("█", filled)
		empty := strings.Repeat("░", barW-filled)
		styled := fill + empty
		if p.color {
			styled = colorGreen + fill + colorDim + empty + colorReset
		}
		add(fill+empty, styled)
	}

	styled := pctStr
	if p.color && pctStr != "" {
		styled = colorBold + pctStr + colorReset
	}
	add(pctStr, styled)
	add(sizeStr, sizeStr)

	for i, k := range keep {
		if !k {
			continue
		}
		s := tails[i]
		if p.color && i == 2 { // xN stays dim
			s = colorDim + s + colorReset
		}
		add(tails[i], s)
	}
	return b.String()
}

// display width in columns; wide runes (CJK, emoji) count 2, control 0.
func cells(s string) int {
	w := 0
	for _, r := range s {
		w += runeWidth(r)
	}
	return w
}

// rough wcwidth for the common cases.
func runeWidth(r rune) int {
	switch {
	case r < 0x20:
		return 0
	case r < 0x7F:
		return 1
	case r >= 0x1100 && r <= 0x115F, // hangul jamo
		r >= 0x2E80 && r <= 0x303E, // cjk radicals
		r >= 0x3041 && r <= 0x33FF, // kana, cjk compat, etc
		r >= 0x3400 && r <= 0x4DBF,
		r >= 0x4E00 && r <= 0x9FFF, // cjk unified
		r >= 0xA000 && r <= 0xA4CF,
		r >= 0xAC00 && r <= 0xD7A3, // hangul syllables
		r >= 0xF900 && r <= 0xFAFF,
		r >= 0xFE30 && r <= 0xFE4F,
		r >= 0xFF00 && r <= 0xFF60, // fullwidth forms
		r >= 0x1F300 && r <= 0x1F64F,
		r >= 0x1F900 && r <= 0x1F9FF: // emoji
		return 2
	default:
		return 1
	}
}

func truncCells(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if cells(s) <= max {
		return s
	}
	if max == 1 {
		return "…"
	}
	var b strings.Builder
	w := 0
	for _, r := range s {
		rw := runeWidth(r)
		if w+rw > max-1 {
			break
		}
		b.WriteRune(r)
		w += rw
	}
	return b.String() + "…"
}

// head + "…" + tail so long filenames keep their extension.
func truncMid(s string, max int) string {
	if cells(s) <= max {
		return s
	}
	if max <= 2 {
		return truncCells(s, max)
	}
	rs := []rune(s)
	hb := (max - 1) * 2 / 3
	i, w := 0, 0
	for i < len(rs) && w+runeWidth(rs[i]) <= hb {
		w += runeWidth(rs[i])
		i++
	}
	tb := max - 1 - w
	j, tw := len(rs), 0
	for j > i && tw+runeWidth(rs[j-1]) <= tb {
		tw += runeWidth(rs[j-1])
		j--
	}
	return string(rs[:i]) + "…" + string(rs[j:])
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
