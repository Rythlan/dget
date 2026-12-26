package dl

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func testConfig() *Config {
	return &Config{
		Conns:         4,
		MinChunk:      1 << 20,
		Resume:        true,
		Retries:       3,
		HeaderTimeout: 10 * time.Second,
		Stall:         10 * time.Second,
		Quiet:         true,
	}
}

// testData returns deterministic pseudo-random bytes.
func testData(n int) []byte {
	b := make([]byte, n)
	rng := rand.New(rand.NewSource(42))
	rng.Read(b)
	return b
}

func sha256hex(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// noProxyEnv keeps httptest traffic direct even if the machine has proxies.
func noProxyEnv(t *testing.T) {
	for _, k := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"} {
		t.Setenv(k, "")
	}
}

func contentServer(t *testing.T, data []byte, etag string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if etag != "" {
			w.Header().Set("ETag", etag)
		}
		http.ServeContent(w, r, "file", time.Time{}, bytes.NewReader(data))
	}))
}

func runDownload(t *testing.T, cfg *Config, url string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := Download(ctx, cfg, url); err != nil {
		t.Fatalf("Download: %v", err)
	}
}

func TestSegmentedDownload(t *testing.T) {
	noProxyEnv(t)
	data := testData(10 << 20)
	srv := contentServer(t, data, `"etag-seg"`)
	defer srv.Close()

	t.Chdir(t.TempDir())
	cfg := testConfig()
	cfg.SHA256 = sha256hex(data) // exercise the verify path too
	runDownload(t, cfg, srv.URL+"/files/model.gguf")

	got, err := os.ReadFile("model.gguf")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("content mismatch: got %d bytes, sha %s, want %s", len(got), sha256hex(got), sha256hex(data))
	}
	// Part file and state must be cleaned up after success.
	if _, err := os.Stat("model.gguf.part"); !os.IsNotExist(err) {
		t.Errorf(".part file should be gone")
	}
	if _, err := os.Stat("model.gguf.part.json"); !os.IsNotExist(err) {
		t.Errorf("state file should be gone")
	}
}

func TestOutDir(t *testing.T) {
	noProxyEnv(t)
	data := testData(1 << 20)
	srv := contentServer(t, data, `"etag-outdir"`)
	defer srv.Close()

	t.Chdir(t.TempDir())
	cfg := testConfig()
	cfg.OutDir = filepath.Join("a", "b") // nested dirs must be created
	runDownload(t, cfg, srv.URL+"/files/model.gguf")

	if _, err := os.Stat(filepath.Join("a", "b", "model.gguf")); err != nil {
		t.Fatalf("file not in OutDir: %v", err)
	}

	// -o is a name inside OutDir
	cfg2 := testConfig()
	cfg2.OutDir = "c"
	cfg2.Output = "custom.bin"
	runDownload(t, cfg2, srv.URL+"/files/other.bin")
	got, err := os.ReadFile(filepath.Join("c", "custom.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("content mismatch in OutDir+Output")
	}
}

func TestResumePartial(t *testing.T) {
	noProxyEnv(t)
	data := testData(10 << 20)
	srv := contentServer(t, data, `"etag-resume"`)
	defer srv.Close()

	t.Chdir(t.TempDir())

	size := int64(len(data))
	chunk := planChunk(size, testConfig())
	segs := planSegments(size, chunk)
	if len(segs) < 2 {
		t.Fatalf("expected multiple segments, got %d", len(segs))
	}

	// Simulate a crash: first segment complete, second half done.
	half := (segs[1].End - segs[1].Start + 1) / 2
	partPath := "big.bin.part"
	f, err := os.Create(partPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(data[:segs[0].End+1], segs[0].Start); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(data[segs[1].Start:segs[1].Start+half], segs[1].Start); err != nil {
		t.Fatal(err)
	}
	f.Close()

	st := fileState{
		Version: stateVersion,
		URL:     srv.URL + "/big.bin",
		ETag:    `"etag-resume"`,
		Size:    size,
		Chunk:   chunk,
	}
	for i, s := range segs {
		sj := segJSON{Start: s.Start, End: s.End}
		switch i {
		case 0:
			sj.Done = true
			sj.Written = s.End - s.Start + 1
		case 1:
			sj.Written = half
		}
		st.Segs = append(st.Segs, sj)
	}
	b, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(partPath+".json", b, 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := testConfig()
	cfg.Output = "big.bin"
	runDownload(t, cfg, srv.URL+"/big.bin")

	got, err := os.ReadFile("big.bin")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("resumed download content mismatch")
	}
}

func TestStaleStateRestartsFresh(t *testing.T) {
	noProxyEnv(t)
	data := testData(2 << 20)
	srv := contentServer(t, data, `"new-etag"`)
	defer srv.Close()

	t.Chdir(t.TempDir())

	// Old state from a different version of the file (wrong etag, wrong bytes).
	size := int64(len(data))
	partPath := "f.bin.part"
	f, err := os.Create(partPath)
	if err != nil {
		t.Fatal(err)
	}
	f.Truncate(size)
	f.WriteAt(bytes.Repeat([]byte{0xFF}, int(size)), 0)
	f.Close()

	st := fileState{
		Version: stateVersion,
		URL:     srv.URL + "/f.bin",
		ETag:    `"old-etag"`,
		Size:    size,
		Chunk:   1 << 20,
		Segs:    []segJSON{{Start: 0, End: size - 1, Written: size, Done: true}},
	}
	b, _ := json.Marshal(st)
	os.WriteFile(partPath+".json", b, 0o644)

	cfg := testConfig()
	cfg.Output = "f.bin"
	runDownload(t, cfg, srv.URL+"/f.bin")

	got, err := os.ReadFile("f.bin")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("stale state was not discarded correctly")
	}
}

func TestChecksumMismatch(t *testing.T) {
	noProxyEnv(t)
	data := testData(1 << 20)
	srv := contentServer(t, data, "")
	defer srv.Close()

	t.Chdir(t.TempDir())
	cfg := testConfig()
	cfg.SHA256 = strings.Repeat("de", 32) // valid hex, wrong digest
	cfg.Output = "x.bin"

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err := Download(ctx, cfg, srv.URL+"/x.bin")
	if err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("expected sha256 mismatch error, got %v", err)
	}
	if _, err := os.Stat("x.bin"); !os.IsNotExist(err) {
		t.Error("final file must not exist after checksum failure")
	}
	if _, err := os.Stat("x.bin.part"); !os.IsNotExist(err) {
		t.Error(".part file must be removed after checksum failure")
	}
}

func TestNoRangeSupport(t *testing.T) {
	noProxyEnv(t)
	data := testData(3 << 20)
	// Server that ignores Range and always returns the full body with a
	// known Content-Length but no Accept-Ranges.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		w.Write(data)
	}))
	defer srv.Close()

	t.Chdir(t.TempDir())
	cfg := testConfig()
	runDownload(t, cfg, srv.URL+"/plain.iso")

	got, err := os.ReadFile("plain.iso")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("single-stream download content mismatch")
	}
}

func TestParseSize(t *testing.T) {
	ok := map[string]int64{
		"":     0,
		"100":  100,
		"1K":   1024,
		"1k":   1024,
		"512K": 512 * 1024,
		"1M":   1 << 20,
		"2MB":  2 << 20,
		"1GiB": 1 << 30,
		"4MiB": 4 << 20,
		"1G":   1 << 30,
		"3T":   3 << 40,
		" 8M ": 8 << 20,
	}
	for in, want := range ok {
		got, err := ParseSize(in)
		if err != nil || got != want {
			t.Errorf("ParseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"abc", "-1", "1X", "1.5M", "M", "8388608T", "16777216T"} {
		if _, err := ParseSize(bad); err == nil {
			t.Errorf("ParseSize(%q) should fail", bad)
		}
	}
}

func TestResolveName(t *testing.T) {
	cases := []struct{ output, cd, raw, want string }{
		{"", "", "https://example.com/a/b/file.iso?token=x", "file.iso"},
		{"out.bin", "cd.bin", "https://example.com/f", "out.bin"},
		{"", "CD name.tar.gz", "https://example.com/f", "CD name.tar.gz"},
		{"", "", "https://example.com/", "download"},
		{"", "", "https://example.com", "download"},
		{"", "", "https://example.com/dir%2Ffile%20name.bin", "file name.bin"},
	}
	for _, c := range cases {
		got, err := resolveName(c.output, c.cd, c.raw)
		if err != nil {
			t.Errorf("resolveName(%q): %v", c.raw, err)
			continue
		}
		if got != c.want {
			t.Errorf("resolveName(%q, %q) = %q, want %q", c.output, c.cd, got, c.want)
		}
	}
}

func TestParseRangeTotal(t *testing.T) {
	cases := map[string]int64{
		"bytes 0-0/12345": 12345,
		"bytes */0":       0,
		"bytes 0-0/*":     -1,
		"":                -1,
		"garbage":         -1,
	}
	for in, want := range cases {
		if got := parseRangeTotal(in); got != want {
			t.Errorf("parseRangeTotal(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestDispositionFilename(t *testing.T) {
	cases := map[string]string{
		`attachment; filename="x.tar.gz"`:                  "x.tar.gz",
		`attachment; filename=y.zip`:                       "y.zip",
		`attachment; filename*=UTF-8''caf%C3%A9.bin`:       "café.bin",
		`attachment; filename="a"; filename*=UTF-8''b%20c`: "b c",
		"":                        "",
		`form-data; name="field"`: "",
	}
	for in, want := range cases {
		if got := dispositionFilename(in); got != want {
			t.Errorf("dispositionFilename(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPlanSegments(t *testing.T) {
	segs := planSegments(10, 4)
	want := [][2]int64{{0, 3}, {4, 7}, {8, 9}}
	if len(segs) != len(want) {
		t.Fatalf("got %d segments, want %d", len(segs), len(want))
	}
	for i, s := range segs {
		if s.Start != want[i][0] || s.End != want[i][1] {
			t.Errorf("segment %d = [%d,%d], want [%d,%d]", i, s.Start, s.End, want[i][0], want[i][1])
		}
	}
}

func TestPlanChunkAuto(t *testing.T) {
	cfg := testConfig()
	cfg.Auto = true
	// 64 MiB spread over all MaxConnections potential connections, above
	// the 1 MiB floor.
	if got, want := planChunk(64<<20, cfg), int64(4<<20); got != want {
		t.Errorf("planChunk(64MiB, auto) = %d, want %d", got, want)
	}
	// The minimum-chunk floor still applies for small files.
	if got, want := planChunk(2<<20, cfg), int64(1<<20); got != want {
		t.Errorf("planChunk(2MiB, auto) = %d, want %d", got, want)
	}
}

func TestAutoDownload(t *testing.T) {
	noProxyEnv(t)
	data := testData(6 << 20)
	srv := contentServer(t, data, `"etag-auto"`)
	defer srv.Close()

	t.Chdir(t.TempDir())
	cfg := testConfig()
	cfg.Auto = true
	cfg.SHA256 = sha256hex(data)
	runDownload(t, cfg, srv.URL+"/auto.bin")

	got, err := os.ReadFile("auto.bin")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("auto-mode download content mismatch")
	}
	if _, err := os.Stat("auto.bin.part"); !os.IsNotExist(err) {
		t.Error(".part file should be gone")
	}
}

func TestExistingFileGuard(t *testing.T) {
	noProxyEnv(t)
	data := testData(1024)
	srv := contentServer(t, data, "")
	defer srv.Close()

	t.Chdir(t.TempDir())
	os.WriteFile("exists.bin", []byte("precious"), 0o644)

	cfg := testConfig()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := Download(ctx, cfg, srv.URL+"/exists.bin")
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("expected already-exists error, got %v", err)
	}
}

// fake a dead previous run: partial file + state on disk.
func plantState(t *testing.T, out, url string, size int64, content []byte) {
	t.Helper()
	partPath := out + ".part"
	f, err := os.Create(partPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(content); err != nil {
		t.Fatal(err)
	}
	f.Close()

	chunk := planChunk(size, testConfig())
	st := fileState{
		Version: stateVersion,
		URL:     url,
		Size:    size,
		Chunk:   chunk,
	}
	for _, s := range planSegments(size, chunk) {
		st.Segs = append(st.Segs, segJSON{Start: s.Start, End: s.End, Written: s.End - s.Start + 1, Done: true})
	}
	b, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(partPath+".json", b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestResumeDifferentURL(t *testing.T) {
	noProxyEnv(t)
	dataA := testData(2 << 20)
	dataB := testData(2 << 20) // same size, different bytes
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data := dataB
		if r.URL.Path == "/a.bin" {
			data = dataA
		}
		http.ServeContent(w, r, "f", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()

	t.Chdir(t.TempDir())
	size := int64(len(dataB))
	// state left behind by an interrupted download of /a.bin
	plantState(t, "out.bin", srv.URL+"/a.bin", size, dataA)

	cfg := testConfig()
	cfg.Output = "out.bin"
	runDownload(t, cfg, srv.URL+"/b.bin")

	got, err := os.ReadFile("out.bin")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, dataB) {
		t.Fatal("state from a different url was trusted")
	}
}

func TestResumeNoValidators(t *testing.T) {
	noProxyEnv(t)
	data := testData(2 << 20)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "f", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()

	t.Chdir(t.TempDir())
	size := int64(len(data))
	// same url, but no etag/last-modified and the partial bytes are
	// garbage — nothing proves they match, so they must be discarded.
	garbage := bytes.Repeat([]byte{0xFF}, int(size))
	plantState(t, "out.bin", srv.URL+"/f.bin", size, garbage)

	cfg := testConfig()
	cfg.Output = "out.bin"
	runDownload(t, cfg, srv.URL+"/f.bin")

	got, err := os.ReadFile("out.bin")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("unverifiable partial data was trusted")
	}
}

func TestAcceptRangesLies(t *testing.T) {
	noProxyEnv(t)
	data := testData(1 << 20)
	// advertises Accept-Ranges but answers everything with 200.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Write(data)
	}))
	defer srv.Close()

	t.Chdir(t.TempDir())
	cfg := testConfig()
	runDownload(t, cfg, srv.URL+"/liar.bin")

	got, err := os.ReadFile("liar.bin")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("content mismatch")
	}
}

func TestBadContentRange(t *testing.T) {
	noProxyEnv(t)
	data := testData(4096)
	cases := map[string]string{
		"missing":    "",
		"garbage":    "banana",
		"wrongrange": "bytes 4095-4095/4096",
	}
	for name, cr := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Range") == "bytes=0-0" {
					http.ServeContent(w, r, "f", time.Time{}, bytes.NewReader(data)) // keep the probe happy
					return
				}
				if cr != "" {
					w.Header().Set("Content-Range", cr)
				}
				w.WriteHeader(http.StatusPartialContent)
				w.Write(data[:64])
			}))
			defer srv.Close()

			t.Chdir(t.TempDir())
			cfg := testConfig()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			err := Download(ctx, cfg, srv.URL+"/f.bin")
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), "range") {
				t.Fatalf("expected content-range error, got %v", err)
			}
			if _, err := os.Stat("f.bin"); !os.IsNotExist(err) {
				t.Error("final file must not exist")
			}
		})
	}
}

func TestEmptyFileChecksum(t *testing.T) {
	noProxyEnv(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 200 with an empty body
	}))
	defer srv.Close()

	t.Run("wrong checksum", func(t *testing.T) {
		t.Chdir(t.TempDir())
		cfg := testConfig()
		cfg.SHA256 = strings.Repeat("de", 32)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err := Download(ctx, cfg, srv.URL+"/empty.bin")
		if err == nil || !strings.Contains(err.Error(), "mismatch") {
			t.Fatalf("expected sha256 mismatch, got %v", err)
		}
		if _, err := os.Stat("empty.bin"); !os.IsNotExist(err) {
			t.Error("final file must not exist")
		}
	})

	t.Run("correct checksum", func(t *testing.T) {
		t.Chdir(t.TempDir())
		cfg := testConfig()
		cfg.SHA256 = sha256hex(nil)
		runDownload(t, cfg, srv.URL+"/empty.bin")
		fi, err := os.Stat("empty.bin")
		if err != nil {
			t.Fatal(err)
		}
		if fi.Size() != 0 {
			t.Errorf("expected empty file, got %d bytes", fi.Size())
		}
	})
}

func TestStreamRetry(t *testing.T) {
	noProxyEnv(t)
	data := testData(1 << 20)
	var attempts atomic.Int32
	// no range support; the download request drops the connection twice.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Write(data) // probe: honest 200
			return
		}
		n := attempts.Add(1)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(200)
		w.Write(data[:len(data)/2])
		if n < 3 {
			return // short body: server hangs up
		}
		w.Write(data[len(data)/2:])
	}))
	defer srv.Close()

	t.Chdir(t.TempDir())
	cfg := testConfig()
	runDownload(t, cfg, srv.URL+"/flaky.bin")

	got, err := os.ReadFile("flaky.bin")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("content mismatch after retries")
	}
	if attempts.Load() != 3 {
		t.Errorf("expected 3 attempts, got %d", attempts.Load())
	}
}

func TestDiskFree(t *testing.T) {
	avail, total, err := diskFree(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if avail <= 0 || total <= 0 || avail > total {
		t.Errorf("weird statfs result: avail=%d total=%d", avail, total)
	}
}

func TestSpaceCheck(t *testing.T) {
	mb := int64(1) << 20
	gb := 1024 * mb
	size10 := 10 * gb
	cases := []struct {
		name           string
		avail, total   int64
		size, havePart int64
		wantNeed       int64
		wantRefuse     bool
		wantWarn       bool
	}{
		{"plenty of room", 100 * gb, 1000 * gb, size10, 0, size10, false, false},
		{"doesn't fit", gb, 1000 * gb, size10, 0, size10, true, false},
		{"fits but leaves little", 11 * gb, 1000 * gb, size10, 0, size10, false, true},
		{"resume, part already there", 512 * mb, 1000 * gb, size10, size10, 0, false, false},
		{"small disk, tight after", 600 * mb, 20 * gb, 500 * mb, 0, 500 * mb, false, true},
		{"no headroom left on big file", 10*gb + 32*mb, 1000 * gb, size10, 0, size10, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			need, refuse, warn := spaceCheck(c.avail, c.total, c.size, c.havePart)
			if need != c.wantNeed || refuse != c.wantRefuse || warn != c.wantWarn {
				t.Errorf("spaceCheck = need %d, refuse %v, warn %v; want %d, %v, %v",
					need, refuse, warn, c.wantNeed, c.wantRefuse, c.wantWarn)
			}
		})
	}
}

func TestProbe(t *testing.T) {
	noProxyEnv(t)
	srv := contentServer(t, testData(1024), `"etag-probe"`)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := Probe(ctx, testConfig(), srv.URL+"/f.bin"); err != nil {
		t.Fatal(err)
	}

	srv404 := httptest.NewServer(http.NotFoundHandler())
	defer srv404.Close()
	if err := Probe(ctx, testConfig(), srv404.URL+"/nope"); err == nil {
		t.Fatal("expected error for 404")
	}
}

var ansiRe = regexp.MustCompile("\x1b\\[[0-9;]*m")

func stripANSI(s string) string { return ansiRe.ReplaceAllString(s, "") }

func TestCells(t *testing.T) {
	cases := []struct {
		s    string
		want int
	}{
		{"", 0},
		{"hello", 5},
		{"日本", 4},
		{"a日b", 4},
		{"😀", 2},
		{"각", 2},
		{"ＡＢ", 4}, // fullwidth forms
	}
	for _, c := range cases {
		if got := cells(c.s); got != c.want {
			t.Errorf("cells(%q) = %d, want %d", c.s, got, c.want)
		}
	}
}

func TestTruncCells(t *testing.T) {
	cases := []struct {
		s    string
		max  int
		want string
	}{
		{"abc", 10, "abc"},
		{"abc", 3, "abc"},
		{"abcdef", 4, "abc…"},
		{"日本語", 5, "日本…"},
		{"日本語", 4, "日…"},
		{"xy", 1, "…"},
		{"x", 1, "x"},
		{"", 5, ""},
		{"ab", 0, ""},
	}
	for _, c := range cases {
		if got := truncCells(c.s, c.max); got != c.want {
			t.Errorf("truncCells(%q, %d) = %q, want %q", c.s, c.max, got, c.want)
		}
	}
}

func TestTruncMid(t *testing.T) {
	if got := truncMid("hello", 10); got != "hello" {
		t.Errorf("short name should pass through: %q", got)
	}
	if got, want := truncMid("abcdefghij", 7), "abcd…ij"; got != want {
		t.Errorf("truncMid = %q, want %q", got, want)
	}
	// wide runes are never split, head and tail both survive.
	if got, want := truncMid("日本語テスト", 7), "日本…ト"; got != want {
		t.Errorf("truncMid = %q, want %q", got, want)
	}
	// property: result always fits, head/tail preserved.
	names := []string{
		"a-very-long-filename-that-keeps-going-and-going.tar.gz",
		"日本語のファイル名、とても長いです.tar.gz",
		"😀emoji-name.tar.gz",
	}
	for _, n := range names {
		for max := 1; max <= 30; max++ {
			got := truncMid(n, max)
			if cells(got) > max && max >= 2 {
				t.Errorf("truncMid(%q, %d) = %q exceeds %d cells", n, max, got, max)
			}
		}
	}
}

func TestBuildWidthFits(t *testing.T) {
	var done, active atomic.Int64
	names := []string{
		"f.bin",
		"a-very-long-filename-that-keeps-going-and-going.tar.gz",
		"日本語のファイル名、とても長いです.tar.gz",
		"😀emoji-name.tar.gz",
		"",
	}
	states := []struct {
		total, dn int64
		speed     float64
		act       int64
	}{
		{1 << 30, 1 << 28, 5 << 20, 4},
		{1 << 30, 0, 0, 0},
		{1 << 30, 1 << 30, 5 << 20, 1}, // finished: no eta
		{-1, 1 << 20, 1 << 20, 8},      // unknown size
		{-1, 0, 0, 0},
	}
	for _, name := range names {
		for _, st := range states {
			for _, color := range []bool{false, true} {
				done.Store(st.dn)
				active.Store(st.act)
				p := &progressUI{name: name, total: st.total, done: &done, active: &active, color: color}
				for w := 40; w <= 200; w++ {
					got := p.buildWidth(st.dn, st.speed, w)
					if n := cells(stripANSI(got)); n > w {
						t.Fatalf("w=%d name=%q total=%d color=%v: line is %d cells: %q",
							w, name, st.total, color, n, got)
					}
				}
			}
		}
	}
}

func TestBuildWidthWide(t *testing.T) {
	var done, active atomic.Int64
	done.Store(256 << 20)
	active.Store(4)
	p := &progressUI{name: "big.iso", total: 1 << 30, done: &done, active: &active}
	got := p.buildWidth(done.Load(), 5<<20, 200)
	for _, want := range []string{"big.iso", "█", "░", "25.0%", "256MB/1.00GB", "eta", "/s", "x4"} {
		if !strings.Contains(got, want) {
			t.Errorf("line missing %q: %q", want, got)
		}
	}
}

func TestBuildWidthNarrowDrops(t *testing.T) {
	var done, active atomic.Int64
	done.Store(1 << 28)
	active.Store(8)
	p := &progressUI{name: "a-very-long-filename-that-keeps-going.tar.gz", total: 1 << 30, done: &done, active: &active}
	got := p.buildWidth(done.Load(), 5<<20, 50)
	for _, gone := range []string{"x8", "eta", "/s"} {
		if strings.Contains(got, gone) {
			t.Errorf("%q should be dropped at w=50: %q", gone, got)
		}
	}
	if !strings.Contains(got, "a-very") {
		t.Errorf("name head should survive: %q", got)
	}
	if !strings.Contains(got, "█") {
		t.Errorf("bar should survive: %q", got)
	}
}

func TestBuildWidthUnknownTotal(t *testing.T) {
	var done, active atomic.Int64
	done.Store(1 << 20)
	active.Store(4)
	p := &progressUI{name: "f.bin", total: -1, done: &done, active: &active}
	got := p.buildWidth(done.Load(), 1<<20, 80)
	if strings.Contains(got, "█") || strings.Contains(got, "%") {
		t.Errorf("unknown total should have no bar or pct: %q", got)
	}
	for _, want := range []string{"f.bin", "1.00MB", "/s", "x4"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q: %q", want, got)
		}
	}
}
