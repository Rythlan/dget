package dl

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const copyBufSize = 256 << 10

var bufPool = sync.Pool{
	New: func() any {
		b := make([]byte, copyBufSize)
		return &b
	},
}

var errServerIgnoredRange = errors.New("server ignored Range requests")

// errors we never retry.
type errFatal struct{ error }

func fatal(err error) error { return errFatal{err} }

// writes bytes at absolute offsets (pwrite), so many connections can share
// one file. also feeds progress, the stall watchdog and the limiter.
type segWriter struct {
	ctx   context.Context
	f     *os.File
	seg   *segment
	pos   int64
	total *atomic.Int64
	wd    *watchdog
	lim   *limiter
}

func (w *segWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if w.lim != nil {
		if err := w.lim.wait(w.ctx, len(p)); err != nil {
			return 0, err
		}
	}
	n, err := w.f.WriteAt(p, w.pos)
	w.pos += int64(n)
	if n > 0 {
		if np := w.pos - w.seg.Start; np > w.seg.written.Load() {
			w.seg.written.Store(np)
		}
		w.total.Add(int64(n))
		w.wd.touch()
	}
	return n, err
}

// same idea, sequential. for single-stream downloads.
type countWriter struct {
	ctx   context.Context
	f     *os.File
	total *atomic.Int64
	wd    *watchdog
	lim   *limiter
}

func (w *countWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if w.lim != nil {
		if err := w.lim.wait(w.ctx, len(p)); err != nil {
			return 0, err
		}
	}
	n, err := w.f.Write(p)
	if n > 0 {
		w.total.Add(int64(n))
		w.wd.touch()
	}
	return n, err
}

// cancels requests that stopped making progress.
type watchdog struct {
	stall   time.Duration
	last    atomic.Int64 // unix nanos of last received byte
	onStall func()

	mu      sync.Mutex
	nextID  int
	cancels map[int]context.CancelFunc
}

func (w *watchdog) touch() { w.last.Store(time.Now().UnixNano()) }

// track a cancel func, hand back an id.
func (w *watchdog) register(c context.CancelFunc) int {
	w.mu.Lock()
	if w.cancels == nil {
		w.cancels = make(map[int]context.CancelFunc)
	}
	w.nextID++
	id := w.nextID
	w.cancels[id] = c
	w.mu.Unlock()
	return id
}

func (w *watchdog) unregister(id int) {
	w.mu.Lock()
	delete(w.cancels, id)
	w.mu.Unlock()
}

func (w *watchdog) run(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			w.mu.Lock()
			cancels := make([]context.CancelFunc, 0, len(w.cancels))
			for _, c := range w.cancels {
				cancels = append(cancels, c)
			}
			stalled := len(cancels) > 0 &&
				time.Duration(now.UnixNano()-w.last.Load()) > w.stall
			w.mu.Unlock()
			if stalled {
				w.last.Store(now.UnixNano()) // re-arm
				if w.onStall != nil {
					w.onStall()
				}
				for _, c := range cancels {
					c()
				}
			}
		}
	}
}

// token bucket for --limit.
type limiter struct {
	mu     sync.Mutex
	rate   float64 // bytes per second
	tokens float64
	max    float64
	last   time.Time
}

func newLimiter(bytesPerSec int64) *limiter {
	if bytesPerSec <= 0 {
		return nil
	}
	rate := float64(bytesPerSec)
	return &limiter{rate: rate, tokens: rate, max: rate, last: time.Now()}
}

// blocks until n bytes worth of tokens. the sleep is cancellable so
// Ctrl-C is instant even at low rate limits.
func (l *limiter) wait(ctx context.Context, n int) error {
	if l == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	now := time.Now()
	l.tokens += now.Sub(l.last).Seconds() * l.rate
	l.last = now
	if l.tokens > l.max {
		l.tokens = l.max
	}
	l.tokens -= float64(n)
	delay := 0.0
	if l.tokens < 0 {
		delay = -l.tokens / l.rate
	}
	l.mu.Unlock()
	if delay <= 0 {
		return nil
	}
	t := time.NewTimer(time.Duration(delay * float64(time.Second)))
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// split size: the file spread over connections, never below --chunk.
// with --auto we plan for the full ceiling so late joiners still get work.
func planChunk(size int64, cfg *Config) int64 {
	n := int64(max(1, min(cfg.Conns, MaxConnections)))
	if cfg.Auto {
		n = MaxConnections
	}
	chunk := (size + n - 1) / n
	if cfg.MinChunk > chunk {
		chunk = cfg.MinChunk
	}
	return chunk
}

func planSegments(size, chunk int64) []*segment {
	var segs []*segment
	for start := int64(0); start < size; start += chunk {
		segs = append(segs, &segment{Start: start, End: min(start+chunk, size) - 1})
	}
	return segs
}

// probe, plan, fetch, verify, rename into place.
func Download(ctx context.Context, cfg *Config, rawURL string) error {
	pool := cfg.Conns
	if cfg.Auto {
		pool = MaxConnections // headroom for connections that join via ramping
	}
	client := newHTTPClient(cfg, pool)
	defer client.CloseIdleConnections()

	pr, err := probe(ctx, client, rawURL)
	if err != nil {
		return fmt.Errorf("%s: %w", rawURL, err)
	}

	name, err := resolveName(cfg.Output, pr.filename, rawURL)
	if err != nil {
		return err
	}
	// -d wins over cwd; an absolute -o path stays absolute.
	if cfg.OutDir != "" && !filepath.IsAbs(name) {
		name = filepath.Join(cfg.OutDir, name)
	}
	if dir := filepath.Dir(name); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}

	if _, err := os.Stat(name); err == nil && !cfg.Force {
		return fmt.Errorf("%s already exists (use --force to overwrite)", name)
	}

	partPath := name + ".part"
	statePath := partPath + ".json"
	if cfg.Fresh {
		os.Remove(partPath)
		os.Remove(statePath)
	}

	if err := checkDisk(cfg, filepath.Dir(name), name, partPath, pr.size); err != nil {
		return err
	}

	switch {
	case pr.size == 0:
		if err := finalizeEmpty(cfg, name, partPath); err != nil {
			return err
		}
		cfg.infof("created empty file %s", name)
		return nil
	case pr.size > 0 && pr.ranges:
		return downloadSegmented(ctx, cfg, client, rawURL, name, partPath, statePath, pr)
	default:
		return downloadStream(ctx, cfg, client, rawURL, name, partPath, pr)
	}
}

// empty file, same path as everything else: temp file, checksum, rename.
func finalizeEmpty(cfg *Config, name, partPath string) error {
	f, err := os.OpenFile(partPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(partPath)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(partPath)
		return err
	}
	if cfg.SHA256 != "" {
		if err := verifySHA256(partPath, cfg.SHA256); err != nil {
			os.Remove(partPath)
			return err
		}
	}
	return os.Rename(partPath, name)
}

// can we trust the saved progress? url, validators and size must all
// match. no validator anywhere = no proof, start over.
func stateMatches(st *fileState, pr *probeResult, rawURL, partPath string) bool {
	if st.URL != "" && st.URL != rawURL {
		return false
	}
	if st.FinalURL != "" && pr.finalURL != "" && st.FinalURL != pr.finalURL {
		return false
	}
	if st.Size != pr.size {
		return false
	}
	switch {
	case pr.etag != "" || st.ETag != "":
		if pr.etag != st.ETag {
			return false
		}
	case pr.lastMod != "" || st.LastModified != "":
		if pr.lastMod != st.LastModified {
			return false
		}
	default:
		return false
	}
	fi, err := os.Stat(partPath)
	if err != nil || fi.Size() != pr.size {
		return false
	}
	return true
}

func downloadSegmented(ctx context.Context, cfg *Config, client *http.Client, rawURL, name, partPath, statePath string, pr *probeResult) error {
	var (
		meta fileState
		segs []*segment
	)

	if cfg.Resume && !cfg.Fresh {
		if st := loadState(statePath); st != nil && st.Version == stateVersion && stateMatches(st, pr, rawURL, partPath) {
			if s, err := restoreSegments(st.Segs, pr.size); err == nil {
				meta = *st
				segs = s
				var resumed int64
				for i := range segs {
					resumed += segs[i].written.Load()
				}
				if resumed > 0 {
					cfg.infof("resuming %s at %s (%.1f%%)", name,
						humanBytes(float64(resumed)), 100*float64(resumed)/float64(pr.size))
				}
			}
		}
	}
	if segs == nil {
		chunk := planChunk(pr.size, cfg)
		segs = planSegments(pr.size, chunk)
		meta = fileState{
			Version:      stateVersion,
			URL:          rawURL,
			FinalURL:     pr.finalURL,
			ETag:         pr.etag,
			LastModified: pr.lastMod,
			Size:         pr.size,
			Chunk:        chunk,
		}
	}

	f, err := os.OpenFile(partPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	// Preallocate (sparse) so every connection can pwrite anywhere.
	if err := f.Truncate(pr.size); err != nil {
		return err
	}

	workers := max(1, min(cfg.Conns, len(segs)))
	if cfg.Auto {
		cfg.infof("%s → %s (%s, %d connection%s to start, up to %d with --auto)", rawURL, name,
			humanBytes(float64(pr.size)), workers, plural(workers), min(MaxConnections, len(segs)))
	} else {
		cfg.infof("%s → %s (%s, %d connection%s)", rawURL, name,
			humanBytes(float64(pr.size)), workers, plural(workers))
	}
	return runSegmented(ctx, cfg, client, rawURL, name, partPath, statePath, meta, segs, f)
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

func runSegmented(ctx context.Context, cfg *Config, client *http.Client, rawURL, name, partPath, statePath string, meta fileState, segs []*segment, f *os.File) error {
	start := time.Now()
	size := meta.Size

	var doneTotal atomic.Int64
	var active atomic.Int64
	for i := range segs {
		doneTotal.Add(segs[i].written.Load())
	}

	wd := &watchdog{stall: cfg.Stall, onStall: func() { cfg.infof("stall detected — reconnecting") }}
	wd.touch()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go wd.run(runCtx)

	lim := newLimiter(cfg.Limit)

	p := newProgress(name, size, &doneTotal, &active, cfg)
	pDone := make(chan struct{})
	go func() { p.run(runCtx); close(pDone) }()

	// save state every 2s and after each segment; Ctrl-C loses almost nothing.
	var saveMu sync.Mutex
	var saveWarned atomic.Bool
	save := func() {
		saveMu.Lock()
		if err := saveState(statePath, meta.snapshot(segs)); err != nil && saveWarned.CompareAndSwap(false, true) {
			cfg.infof("warning: resume state not saved: %v", err)
		}
		saveMu.Unlock()
	}
	stopSave := make(chan struct{})
	saveDone := make(chan struct{})
	go func() {
		defer close(saveDone)
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-runCtx.Done():
				save()
				return
			case <-stopSave:
				save()
				return
			case <-t.C:
				save()
			}
		}
	}()

	var lastSave atomic.Int64
	maybeSave := func() {
		now := time.Now().UnixMilli()
		if now-lastSave.Load() < 500 {
			return
		}
		lastSave.Store(now)
		save()
	}

	jobs := make(chan int)
	go func() {
		defer close(jobs)
		for i := range segs {
			select {
			case jobs <- i:
			case <-runCtx.Done():
				return
			}
		}
	}()

	// semaphore caps in-flight connections. all workers exist up front;
	// --auto just lends more permits over time.
	maxWorkers := max(1, min(MaxConnections, len(segs)))
	startWorkers := max(1, min(cfg.Conns, maxWorkers))
	sem := make(chan struct{}, maxWorkers)
	for i := 0; i < startWorkers; i++ {
		sem <- struct{}{}
	}
	tuneStop := make(chan struct{})
	if cfg.Auto {
		go autoTuner(runCtx, tuneStop, cfg, &doneTotal, size, sem, startWorkers, maxWorkers)
	}

	errCh := make(chan error, len(segs))
	var wg sync.WaitGroup
	for w := 0; w < maxWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				select {
				case <-sem: // acquire a connection slot
				case <-runCtx.Done():
					return
				}
				seg := segs[i]
				if seg.done.Load() {
					sem <- struct{}{} // release the slot
					continue
				}
				err := fetchSegmentLoop(runCtx, cfg, client, rawURL, seg, f, &doneTotal, wd, lim, &active)
				sem <- struct{}{} // release the slot
				if err != nil {
					if runCtx.Err() == nil {
						cancel() // stop siblings with the real error
					}
					errCh <- err
					return
				}
				maybeSave()
			}
		}()
	}
	wg.Wait()
	close(tuneStop)

	close(stopSave)
	<-saveDone
	close(errCh)

	var firstErr error
	for e := range errCh {
		if firstErr == nil && !errors.Is(e, context.Canceled) {
			firstErr = e
		}
	}
	if firstErr == nil && runCtx.Err() != nil {
		firstErr = runCtx.Err()
	}
	if firstErr == nil {
		for i := range segs {
			if !segs[i].done.Load() {
				firstErr = errors.New("download incomplete")
				break
			}
		}
	}

	if firstErr != nil {
		cancel()
		<-pDone
		return firstErr
	}

	p.finish()
	<-pDone

	if err := f.Sync(); err != nil {
		return err
	}
	shaOK := false
	if cfg.SHA256 != "" {
		if err := verifySHA256(partPath, cfg.SHA256); err != nil {
			// bad checksum = garbage. delete it so resume can't reuse it.
			f.Close()
			os.Remove(partPath)
			os.Remove(statePath)
			return err
		}
		shaOK = true
	}
	if err := os.Rename(partPath, name); err != nil {
		return err
	}
	os.Remove(statePath)

	printSummary(cfg, name, size, time.Since(start), shaOK)
	return nil
}

// --auto: every 3s, lend two more permits. if throughput drops after a
// ramp, stop probing — more connections aren't helping.
func autoTuner(ctx context.Context, stop <-chan struct{}, cfg *Config, done *atomic.Int64, size int64, sem chan struct{}, start, maxW int) {
	const window = 3 * time.Second
	t := time.NewTicker(window)
	defer t.Stop()

	var lastBytes int64
	var lastSpeed float64
	permits := int32(start)
	hurt := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-t.C:
			cur := done.Load()
			if cur >= size {
				return
			}
			speed := float64(cur-lastBytes) / window.Seconds()
			lastBytes = cur
			if lastSpeed > 0 && speed < lastSpeed*0.85 {
				hurt = true // the last ramp did not help; stop probing
			}
			lastSpeed = speed
			if hurt || permits >= int32(maxW) {
				return
			}
			before := permits
			for k := 0; k < 2 && permits < int32(maxW); k++ {
				select {
				case sem <- struct{}{}:
					permits++
				default:
				}
			}
			cfg.infof("auto: %d → %d connections (%s/s)", before, permits, humanBytes(speed))
		}
	}
}

// fetch one segment, retry with backoff.
func fetchSegmentLoop(runCtx context.Context, cfg *Config, client *http.Client, rawURL string, seg *segment, f *os.File, total *atomic.Int64, wd *watchdog, lim *limiter, active *atomic.Int64) error {
	for attempt := 0; ; attempt++ {
		if err := runCtx.Err(); err != nil {
			return err
		}
		err := fetchSegmentOnce(runCtx, cfg, client, rawURL, seg, f, total, wd, lim, active)
		if err == nil {
			seg.written.Store(seg.End - seg.Start + 1)
			seg.done.Store(true)
			return nil
		}
		if runCtx.Err() != nil {
			return runCtx.Err()
		}
		var fe errFatal
		if errors.As(err, &fe) {
			return fmt.Errorf("bytes %d-%d: %w", seg.Start, seg.End, fe.error)
		}
		if attempt >= cfg.Retries {
			return fmt.Errorf("bytes %d-%d: %w (after %d retries)", seg.Start, seg.End, err, cfg.Retries)
		}
		d := backoff(attempt)
		cfg.infof("retrying bytes %d- in %s (%v)", seg.Start, humanDuration(d), err)
		select {
		case <-time.After(d):
		case <-runCtx.Done():
			return runCtx.Err()
		}
	}
}

func fetchSegmentOnce(runCtx context.Context, cfg *Config, client *http.Client, rawURL string, seg *segment, f *os.File, total *atomic.Int64, wd *watchdog, lim *limiter, active *atomic.Int64) error {
	off := seg.Start + seg.written.Load()
	if off > seg.End {
		return nil
	}

	active.Add(1)
	defer active.Add(-1)

	actx, cancel := context.WithCancel(runCtx)
	defer cancel()
	id := wd.register(cancel)
	defer wd.unregister(id)
	wd.touch()

	req, err := http.NewRequestWithContext(actx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, seg.End))
	req.Header.Set("User-Agent", userAgent())

	resp, err := client.Do(req)
	if err != nil {
		if runCtx.Err() != nil {
			return runCtx.Err()
		}
		return err // retryable
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == http.StatusPartialContent:
		// good
	case resp.StatusCode == http.StatusRequestedRangeNotSatisfiable:
		if off > seg.End {
			return nil
		}
		return fatal(fmt.Errorf("HTTP 416 for range %d-%d", off, seg.End))
	case resp.StatusCode == http.StatusOK:
		return fatal(errServerIgnoredRange)
	case resp.StatusCode == http.StatusNotFound ||
		resp.StatusCode == http.StatusForbidden ||
		resp.StatusCode == http.StatusUnauthorized:
		return fatal(fmt.Errorf("HTTP %d", resp.StatusCode))
	case resp.StatusCode >= 500 ||
		resp.StatusCode == http.StatusTooManyRequests ||
		resp.StatusCode == http.StatusRequestTimeout:
		return fmt.Errorf("HTTP %d", resp.StatusCode) // retryable
	default:
		return fatal(fmt.Errorf("HTTP %d", resp.StatusCode))
	}

	bp := bufPool.Get().(*[]byte)
	defer bufPool.Put(bp)

	// don't fully trust the server: check the content-range, cap the body.
	want := seg.End - off + 1
	var body io.Reader = io.LimitReader(resp.Body, want)
	cr := resp.Header.Get("Content-Range")
	start, end, ok := parseContentRange(cr)
	if !ok {
		return fatal(fmt.Errorf("bad Content-Range %q", cr))
	}
	if start != off || end != seg.End {
		return fatal(fmt.Errorf("server returned wrong range (%s), wanted bytes=%d-%d", cr, off, seg.End))
	}

	w := &segWriter{ctx: actx, f: f, seg: seg, pos: off, total: total, wd: wd, lim: lim}
	n, err := io.CopyBuffer(w, body, *bp)
	if err != nil {
		if runCtx.Err() != nil {
			return runCtx.Err()
		}
		return fmt.Errorf("read body: %w", err)
	}
	if n != want {
		return fmt.Errorf("short body: got %d of %d bytes", n, want)
	}
	return nil
}

// "bytes 100-199/200" -> 100, 199, true.
func parseContentRange(v string) (start, end int64, ok bool) {
	v = strings.TrimPrefix(strings.TrimSpace(v), "bytes ")
	dash := strings.Index(v, "-")
	slash := strings.Index(v, "/")
	if dash <= 0 || slash < dash {
		return 0, 0, false
	}
	s, err := strconv.ParseInt(v[:dash], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	e, err := strconv.ParseInt(v[dash+1:slash], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return s, e, true
}

// no range support? one plain GET per attempt. retries restart from
// byte 0 — there is nothing to resume from.
func downloadStream(ctx context.Context, cfg *Config, client *http.Client, rawURL, name, partPath string, pr *probeResult) error {
	if pr.size > 0 && !cfg.Quiet {
		cfg.infof("server does not support range requests — using a single connection (no resume)")
	}
	start := time.Now()
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := streamOnce(ctx, cfg, client, rawURL, name, partPath, pr, start)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		var fe errFatal
		if errors.As(err, &fe) {
			return err
		}
		if attempt >= cfg.Retries {
			return fmt.Errorf("%w (after %d retries)", err, cfg.Retries)
		}
		d := backoff(attempt)
		cfg.infof("retrying in %s (%v)", humanDuration(d), err)
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func streamOnce(ctx context.Context, cfg *Config, client *http.Client, rawURL, name, partPath string, pr *probeResult, start time.Time) error {
	actx, cancelReq := context.WithCancel(ctx)
	defer cancelReq()
	req, err := http.NewRequestWithContext(actx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", userAgent())

	wd := &watchdog{stall: cfg.Stall}
	wd.touch()
	id := wd.register(cancelReq)
	defer wd.unregister(id)

	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err // retryable
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode >= 500 ||
		resp.StatusCode == http.StatusTooManyRequests ||
		resp.StatusCode == http.StatusRequestTimeout:
		return fmt.Errorf("HTTP %d", resp.StatusCode) // retryable
	case resp.StatusCode >= 400:
		return fatal(fmt.Errorf("HTTP %d", resp.StatusCode))
	}

	f, err := os.OpenFile(partPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	var doneTotal atomic.Int64
	var active atomic.Int64
	active.Store(1)
	lim := newLimiter(cfg.Limit)

	p := newProgress(name, pr.size, &doneTotal, &active, cfg)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	pDone := make(chan struct{})
	go func() { p.run(runCtx); close(pDone) }()
	go wd.run(runCtx)

	cw := &countWriter{ctx: actx, f: f, total: &doneTotal, wd: wd, lim: lim}
	bp := bufPool.Get().(*[]byte)
	_, copyErr := io.CopyBuffer(cw, resp.Body, *bp)
	bufPool.Put(bp)

	fail := func(err error) error {
		cancel()
		<-pDone
		f.Close()
		os.Remove(partPath)
		return err
	}
	if copyErr != nil {
		if ctx.Err() != nil {
			return fail(ctx.Err())
		}
		return fail(fmt.Errorf("connection lost: %w", copyErr))
	}
	if pr.size >= 0 {
		if fi, err := f.Stat(); err == nil && fi.Size() != pr.size {
			return fail(fmt.Errorf("truncated transfer: got %d of %d bytes", fi.Size(), pr.size))
		}
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	shaOK := false
	if cfg.SHA256 != "" {
		if err := verifySHA256(partPath, cfg.SHA256); err != nil {
			f.Close()
			os.Remove(partPath)
			return fatal(err) // the bytes are wrong; retrying won't help
		}
		shaOK = true
	}

	p.finish()
	<-pDone
	if err := os.Rename(partPath, name); err != nil {
		return err
	}
	printSummary(cfg, name, doneTotal.Load(), time.Since(start), shaOK)
	return nil
}

func verifySHA256(path, want string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	bp := bufPool.Get().(*[]byte)
	defer bufPool.Put(bp)
	if _, err := io.CopyBuffer(h, f, *bp); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(got, want) {
		return fmt.Errorf("sha256 mismatch for %s\n  got:  %s\n  want: %s", path, got, want)
	}
	return nil
}

func printSummary(cfg *Config, name string, size int64, elapsed time.Duration, shaOK bool) {
	check := "✔"
	if cfg.Color {
		check = colorGreen + check + colorReset
	}
	avg := 0.0
	if elapsed > 0 {
		avg = float64(size) / elapsed.Seconds()
	}
	sha := ""
	if shaOK {
		sha = "  sha256 ok"
	}
	fmt.Printf("%s %s  %s in %s (%s/s)%s\n",
		check, name, humanBytes(float64(size)), humanDuration(elapsed.Round(time.Millisecond)), humanBytes(avg), sha)
}

func backoff(attempt int) time.Duration {
	d := time.Duration(500*(1<<min(attempt, 6))) * time.Millisecond
	if d > 30*time.Second {
		d = 30 * time.Second
	}
	return d + time.Duration(rand.Int64N(int64(d/4)+1))
}
