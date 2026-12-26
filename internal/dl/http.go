package dl

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func userAgent() string { return "dwget/" + Version }

// transport tuned for bulk downloads: http/2, conn reuse, no gzip (raw
// bytes, less CPU). TLS verified unless --insecure.
func newHTTPClient(cfg *Config, conns int) *http.Client {
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          2 * conns,
		MaxIdleConnsPerHost:   conns,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: cfg.HeaderTimeout,
		DisableCompression:    true,
		WriteBufferSize:       32 << 10,
	}
	if cfg.Insecure {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
	return &http.Client{
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return http.ErrUseLastResponse
			}
			// never downgrade https to plain http.
			if len(via) > 0 && via[0].URL.Scheme == "https" && req.URL.Scheme == "http" && !cfg.Insecure {
				return errors.New("refusing to redirect from https to insecure http")
			}
			return nil
		},
	}
}

// what one cheap request told us about the file.
type probeResult struct {
	size     int64 // -1 when unknown
	etag     string
	lastMod  string
	filename string // from Content-Disposition, if any
	finalURL string
	ranges   bool // server honors byte-range requests
}

// 1-byte ranged GET (plain GET fallback) to learn size, range support,
// validators and filename. follows redirects, so CDNs just work.
func probe(ctx context.Context, client *http.Client, rawURL string) (*probeResult, error) {
	get := func(ranged bool) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			return nil, err
		}
		if ranged {
			req.Header.Set("Range", "bytes=0-0")
		}
		req.Header.Set("User-Agent", userAgent())
		return client.Do(req)
	}

	resp, err := get(true)
	if err == nil && resp.StatusCode < 400 {
		return finishProbe(resp)
	}
	if resp != nil {
		resp.Body.Close()
	}
	resp, err = get(false)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		resp.Body.Close()
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return finishProbe(resp)
}

func finishProbe(resp *http.Response) (*probeResult, error) {
	defer resp.Body.Close()
	pr := &probeResult{size: -1}
	// only a 206 proves range support; Accept-Ranges alone can lie.
	if resp.StatusCode == http.StatusPartialContent {
		pr.size = parseRangeTotal(resp.Header.Get("Content-Range"))
		pr.ranges = pr.size >= 0
	} else {
		pr.size = resp.ContentLength
	}
	pr.etag = resp.Header.Get("ETag")
	pr.lastMod = resp.Header.Get("Last-Modified")
	pr.filename = dispositionFilename(resp.Header.Get("Content-Disposition"))
	if resp.Request != nil && resp.Request.URL != nil {
		pr.finalURL = resp.Request.URL.String()
	}
	return pr, nil
}

// Probe reports what a download of rawURL would look like
func Probe(ctx context.Context, cfg *Config, rawURL string) error {
	client := newHTTPClient(cfg, 4)
	defer client.CloseIdleConnections()

	pr, err := probe(ctx, client, rawURL)
	if err != nil {
		return fmt.Errorf("%s: %w", rawURL, err)
	}
	name, err := resolveName(cfg.Output, pr.filename, rawURL)
	if err != nil {
		return err
	}

	final := pr.finalURL
	if final == "" {
		final = rawURL
	}
	fmt.Printf("%-11s%s\n", "url:", final)
	fmt.Printf("%-11s%s\n", "name:", name)
	if pr.size >= 0 {
		fmt.Printf("%-11s%s\n", "size:", humanBytes(float64(pr.size)))
	} else {
		fmt.Printf("%-11s%s\n", "size:", "unknown")
	}
	if pr.ranges {
		fmt.Println("ranges:     yes (parallel + resume)")
	} else {
		fmt.Println("ranges:     no (single stream, no resume)")
	}
	if pr.etag != "" {
		fmt.Printf("%-11s%s\n", "etag:", pr.etag)
	}
	if pr.lastMod != "" {
		fmt.Printf("%-11s%s\n", "modified:", pr.lastMod)
	}
	if pr.etag == "" && pr.lastMod == "" {
		fmt.Println("validators: none (resume would start over)")
	}
	return nil
}

// "bytes 0-0/12345" -> 12345. -1 when unknown.
func parseRangeTotal(v string) int64 {
	i := strings.LastIndex(v, "/")
	if i < 0 {
		return -1
	}
	t := strings.TrimSpace(v[i+1:])
	if t == "*" {
		return -1
	}
	n, err := strconv.ParseInt(t, 10, 64)
	if err != nil {
		return -1
	}
	return n
}

// pull the filename out of Content-Disposition. filename* beats filename.
func dispositionFilename(v string) string {
	if v == "" {
		return ""
	}
	parts := strings.Split(v, ";")
	// filename* takes precedence over filename.
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if len(part) >= 10 && strings.EqualFold(part[:10], "filename*=") {
			val := strings.TrimSpace(part[10:])
			if i := strings.Index(val, "''"); i >= 0 {
				val = val[i+2:]
				if dec, err := url.PathUnescape(val); err == nil && dec != "" {
					return dec
				}
			}
		}
	}
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if len(part) >= 9 && strings.EqualFold(part[:9], "filename=") {
			val := strings.TrimSpace(part[9:])
			val = strings.Trim(val, `"`)
			if val != "" {
				return val
			}
		}
	}
	return ""
}

// -o wins, then Content-Disposition, then the last URL segment.
func resolveName(output, cdName, rawURL string) (string, error) {
	if output != "" {
		p := filepath.Clean(output)
		if p == "." || p == string(filepath.Separator) {
			return "", errors.New("invalid output path")
		}
		return p, nil
	}
	name := cdName
	if name == "" {
		if u, err := url.Parse(rawURL); err == nil {
			name = u.Path
		}
	}
	name = path.Base(strings.TrimSpace(name))
	name = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, name)
	if name == "" || name == "." || name == ".." || name == "/" {
		name = "download"
	}
	return name, nil
}

// parses "512K", "1M", "4MB", "1GiB", "1500". binary units, like aria2.
func ParseSize(in string) (int64, error) {
	s := strings.ToUpper(strings.TrimSpace(in))
	if s == "" {
		return 0, nil
	}
	s = strings.TrimSuffix(s, "IB")
	s = strings.TrimSuffix(s, "B")
	var mult int64 = 1
	switch {
	case strings.HasSuffix(s, "K"):
		mult = 1 << 10
		s = s[:len(s)-1]
	case strings.HasSuffix(s, "M"):
		mult = 1 << 20
		s = s[:len(s)-1]
	case strings.HasSuffix(s, "G"):
		mult = 1 << 30
		s = s[:len(s)-1]
	case strings.HasSuffix(s, "T"):
		mult = 1 << 40
		s = s[:len(s)-1]
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid size %q (try 512K, 1M, 4G)", in)
	}
	if n > math.MaxInt64/mult {
		return 0, fmt.Errorf("size %q overflows", in)
	}
	return n * mult, nil
}
