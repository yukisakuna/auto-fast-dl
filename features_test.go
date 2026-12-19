package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetriesTransientFailures(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) <= 2 {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(testPayload)))
		_, _ = w.Write(testPayload)
	}))
	defer server.Close()

	manager := newManagerForTest(t, Options{
		Concurrency:  1,
		Repeat:       1,
		Sink:         "null",
		Retries:      2,
		RetryBackoff: time.Millisecond,
	})
	stats, err := manager.Run(context.Background(), server.URL+"/payload.bin")
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got, want := stats.TotalFiles(), int64(1); got != want {
		t.Fatalf("TotalFiles() = %d, want %d", got, want)
	}
	if got := stats.FailedDownloads(); got != 0 {
		t.Fatalf("FailedDownloads() = %d, want 0", got)
	}
	if got, want := stats.Retries(), int64(2); got != want {
		t.Fatalf("Retries() = %d, want %d", got, want)
	}
	if got, want := requests.Load(), int64(3); got != want {
		t.Fatalf("requests = %d, want %d", got, want)
	}
	if got, want := stats.TotalBytes(), int64(len(testPayload)); got != want {
		t.Fatalf("TotalBytes() = %d, want %d", got, want)
	}
}

func TestRetriesRespectMaxFailuresAfterExhaustion(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer server.Close()

	manager := newManagerForTest(t, Options{
		Concurrency:  1,
		Repeat:       10,
		Sink:         "null",
		Retries:      2,
		RetryBackoff: time.Millisecond,
		MaxFailures:  1,
	})
	stats, err := manager.Run(context.Background(), server.URL+"/fail.bin")
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got, want := requests.Load(), int64(3); got != want {
		t.Fatalf("requests = %d, want %d", got, want)
	}
	if got := stats.TotalFiles(); got != 0 {
		t.Fatalf("TotalFiles() = %d, want 0", got)
	}
	if got, want := stats.FailedDownloads(), int64(1); got != want {
		t.Fatalf("FailedDownloads() = %d, want %d", got, want)
	}
	if got, want := stats.Retries(), int64(2); got != want {
		t.Fatalf("Retries() = %d, want %d", got, want)
	}
	if !strings.Contains(stats.LastError(), "HTTP 500") {
		t.Fatalf("LastError() = %q, want HTTP 500", stats.LastError())
	}
}

func TestNonRetryableStatusIsNotRetried(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.NotFound(w, r)
	}))
	defer server.Close()

	manager := newManagerForTest(t, Options{
		Concurrency:  1,
		Repeat:       1,
		Sink:         "null",
		Retries:      3,
		RetryBackoff: time.Millisecond,
	})
	stats, err := manager.Run(context.Background(), server.URL+"/missing.bin")
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got, want := requests.Load(), int64(1); got != want {
		t.Fatalf("requests = %d, want %d", got, want)
	}
	if got, want := stats.FailedDownloads(), int64(1); got != want {
		t.Fatalf("FailedDownloads() = %d, want %d", got, want)
	}
	if got := stats.Retries(); got != 0 {
		t.Fatalf("Retries() = %d, want 0", got)
	}
}

func TestRetryAfterParsingAndDelay(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	if got, want := parseRetryAfter("5", now), 5*time.Second; got != want {
		t.Fatalf("parseRetryAfter(5) = %s, want %s", got, want)
	}
	if got, want := parseRetryAfter(now.Add(3*time.Second).Format(http.TimeFormat), now), 3*time.Second; got != want {
		t.Fatalf("parseRetryAfter(http-date) = %s, want %s", got, want)
	}
	for _, value := range []string{"", "0", "-1", "not-a-date"} {
		if got := parseRetryAfter(value, now); got != 0 {
			t.Fatalf("parseRetryAfter(%q) = %s, want 0", value, got)
		}
	}

	manager := &DownloadManager{opts: Options{RetryBackoff: time.Millisecond}}
	delay := manager.retryDelay(1, &httpStatusError{RetryAfter: 100 * time.Millisecond})
	if delay < 50*time.Millisecond || delay > 100*time.Millisecond {
		t.Fatalf("retryDelay() = %s, want between 50ms and 100ms", delay)
	}
}

func truncatedServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Error("response writer does not support hijacking")
			return
		}
		conn, buf, err := hijacker.Hijack()
		if err != nil {
			return
		}
		_, _ = fmt.Fprintf(
			buf,
			"HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: %d\r\nConnection: close\r\n\r\n",
			len(testPayload),
		)
		_, _ = buf.Write(testPayload[:len(testPayload)/2])
		_ = buf.Flush()
		_ = conn.Close()
	}))
}

func TestTruncatedResponseRetriesAndSucceeds(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			hijacker := w.(http.Hijacker)
			conn, buf, err := hijacker.Hijack()
			if err != nil {
				return
			}
			_, _ = fmt.Fprintf(
				buf,
				"HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: %d\r\nConnection: close\r\n\r\n",
				len(testPayload),
			)
			_, _ = buf.Write(testPayload[:len(testPayload)/2])
			_ = buf.Flush()
			_ = conn.Close()
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(testPayload)))
		_, _ = w.Write(testPayload)
	}))
	defer server.Close()

	manager := newManagerForTest(t, Options{
		Concurrency:  1,
		Repeat:       1,
		Sink:         "null",
		Retries:      1,
		RetryBackoff: time.Millisecond,
	})
	stats, err := manager.Run(context.Background(), server.URL+"/payload.bin")
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got, want := stats.TotalFiles(), int64(1); got != want {
		t.Fatalf("TotalFiles() = %d, want %d", got, want)
	}
	if got := stats.FailedDownloads(); got != 0 {
		t.Fatalf("FailedDownloads() = %d, want 0", got)
	}
	if got, want := stats.Retries(), int64(1); got != want {
		t.Fatalf("Retries() = %d, want %d", got, want)
	}
	if got, want := requests.Load(), int64(2); got != want {
		t.Fatalf("requests = %d, want %d", got, want)
	}
	if got := stats.TotalBytes(); got < int64(len(testPayload)) {
		t.Fatalf("TotalBytes() = %d, want at least %d", got, len(testPayload))
	}
}

func TestTruncatedDiskDownloadLeavesNoPartialFiles(t *testing.T) {
	server := truncatedServer(t)
	defer server.Close()

	outputDir := t.TempDir()
	manager := newManagerForTest(t, Options{
		Concurrency: 1,
		Repeat:      1,
		Sink:        "disk",
		OutputDir:   outputDir,
	})
	stats, err := manager.Run(context.Background(), server.URL+"/payload.bin")
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got := stats.TotalFiles(); got != 0 {
		t.Fatalf("TotalFiles() = %d, want 0", got)
	}
	if got, want := stats.FailedDownloads(), int64(1); got != want {
		t.Fatalf("FailedDownloads() = %d, want %d", got, want)
	}
	entries, err := os.ReadDir(outputDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("output dir contains %d files after truncated download, want 0", len(entries))
	}
}

func TestSlowButProgressingDownloadIsNotKilledByTotalTimeout(t *testing.T) {
	const chunkSize = 64 * 1024
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(testPayload)))
		for offset := 0; offset < len(testPayload); offset += chunkSize {
			end := offset + chunkSize
			if end > len(testPayload) {
				end = len(testPayload)
			}
			if _, err := w.Write(testPayload[offset:end]); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
			if end < len(testPayload) {
				time.Sleep(170 * time.Millisecond)
			}
		}
	}))
	defer server.Close()

	manager := newManagerForTest(t, Options{
		Concurrency: 1,
		Repeat:      1,
		Sink:        "null",
		ChunkSize:   8192,
		Timeout:     400 * time.Millisecond,
	})
	start := time.Now()
	stats, err := manager.Run(context.Background(), server.URL+"/payload.bin")
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got, want := stats.TotalFiles(), int64(1); got != want {
		t.Fatalf("TotalFiles() = %d, want %d (last error: %s)", got, want, stats.LastError())
	}
	if got, want := stats.TotalBytes(), int64(len(testPayload)); got != want {
		t.Fatalf("TotalBytes() = %d, want %d", got, want)
	}
	if elapsed := time.Since(start); elapsed < 400*time.Millisecond {
		t.Fatalf("download completed in %s, expected it to span more than one timeout window", elapsed)
	}
}

func TestStalledResponseTimesOut(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(testPayload)))
		_, _ = w.Write(testPayload[:1024])
		if flusher != nil {
			flusher.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer server.Close()

	manager := newManagerForTest(t, Options{
		Concurrency: 1,
		Repeat:      1,
		Sink:        "null",
		Timeout:     150 * time.Millisecond,
	})
	start := time.Now()
	stats, err := manager.Run(context.Background(), server.URL+"/stall.bin")
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got, want := stats.TotalFiles(), int64(0); got != want {
		t.Fatalf("TotalFiles() = %d, want %d", got, want)
	}
	if got, want := stats.FailedDownloads(), int64(1); got != want {
		t.Fatalf("FailedDownloads() = %d, want %d", got, want)
	}
	if stats.LastError() == "" {
		t.Fatal("LastError() is empty, want timeout error")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("stalled download took %s to timeout", elapsed)
	}
}

func TestCustomHeadersAreSent(t *testing.T) {
	var gotHeader, gotHost string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Get("X-Test-Header")
		gotHost = r.Host
		w.Header().Set("Content-Length", strconv.Itoa(len(testPayload)))
		_, _ = w.Write(testPayload)
	}))
	defer server.Close()

	manager := newManagerForTest(t, Options{
		Concurrency: 1,
		Repeat:      1,
		Sink:        "null",
		Headers:     []string{"X-Test-Header: yes", "Host: custom.example"},
	})
	stats, err := manager.Run(context.Background(), server.URL+"/payload.bin")
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got := stats.TotalFiles(); got != 1 {
		t.Fatalf("TotalFiles() = %d, want 1", got)
	}
	if gotHeader != "yes" {
		t.Fatalf("X-Test-Header = %q, want yes", gotHeader)
	}
	if gotHost != "custom.example" {
		t.Fatalf("Host = %q, want custom.example", gotHost)
	}
}

func TestNewManagerValidatesModernOptions(t *testing.T) {
	base := Options{
		Concurrency: 1,
		Repeat:      1,
		Sink:        "null",
		ChunkSize:   1024,
		Timeout:     time.Second,
	}
	cases := []struct {
		name   string
		mutate func(*Options)
	}{
		{name: "negative retries", mutate: func(o *Options) { o.Retries = -1 }},
		{name: "negative backoff", mutate: func(o *Options) { o.RetryBackoff = -time.Second }},
		{name: "negative rate", mutate: func(o *Options) { o.RateLimitMbps = -1 }},
		{name: "missing header colon", mutate: func(o *Options) { o.Headers = []string{"Broken"} }},
		{name: "empty header name", mutate: func(o *Options) { o.Headers = []string{": value"} }},
		{name: "header newline", mutate: func(o *Options) { o.Headers = []string{"X-Test: a\nb"} }},
		{name: "invalid proxy", mutate: func(o *Options) { o.ProxyURL = "ftp://example.com" }},
		{name: "proxy without host", mutate: func(o *Options) { o.ProxyURL = "http://" }},
		{name: "negative max failures", mutate: func(o *Options) { o.MaxFailures = -1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := base
			tc.mutate(&opts)
			if _, err := NewDownloadManager(opts); err == nil {
				t.Fatal("NewDownloadManager() error = nil, want error")
			}
		})
	}

	valid := base
	valid.ProxyURL = "http://127.0.0.1:8080"
	if _, err := NewDownloadManager(valid); err != nil {
		t.Fatalf("NewDownloadManager(valid) error = %v", err)
	}
}

func TestEffectiveChunkSizeCapsMemoryBudget(t *testing.T) {
	cases := []struct {
		name        string
		chunkSize   int
		workerCount int
		want        int
	}{
		{name: "small chunk preserved", chunkSize: 1024, workerCount: 2048, want: 1024},
		{name: "standard profile", chunkSize: 64 * 1024, workerCount: 512, want: 64 * 1024},
		{name: "performance profile", chunkSize: 1024 * 1024, workerCount: 64, want: 1024 * 1024},
		{name: "performance high concurrency", chunkSize: 1024 * 1024, workerCount: 2048, want: 32 * 1024},
		{name: "zero workers", chunkSize: 1024 * 1024, workerCount: 0, want: 1024 * 1024},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := effectiveChunkSize(tc.chunkSize, tc.workerCount); got != tc.want {
				t.Fatalf("effectiveChunkSize(%d, %d) = %d, want %d", tc.chunkSize, tc.workerCount, got, tc.want)
			}
		})
	}
}

func TestRateLimiterWaitAndContextCancel(t *testing.T) {
	var nilLimiter *rateLimiter
	if err := nilLimiter.Wait(context.Background(), 128); err != nil {
		t.Fatalf("nil limiter Wait() error = %v", err)
	}

	limiter := newRateLimiterBytesPerSecond(1024)
	if err := limiter.Wait(context.Background(), 512); err != nil {
		t.Fatalf("Wait() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := limiter.Wait(ctx, 1<<20)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Wait() error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("cancelled Wait() took %s, want prompt cancellation", elapsed)
	}
}

func TestConfigFileAndCLIPrecedence(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.json")
	configJSON := `{
  "url": "http://config.example/file.bin",
  "concurrency": 7,
  "repeat": 5,
  "sink": "disk",
  "outputDir": "from-config",
  "chunkSize": 32768,
  "timeoutSeconds": 12,
  "cleanup": true,
  "maxFailures": 4,
  "noProgress": true,
  "retries": 5,
  "retryBackoffMs": 250,
  "rateLimitMbps": 12.5,
  "headers": ["X-From-Config: one"],
  "proxy": "http://127.0.0.1:8888",
  "insecure": true,
  "json": true,
  "report": "report.json"
}`
	if err := os.WriteFile(configPath, []byte(configJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	opts, rawURL, err := parseCLI([]string{
		"--config", configPath,
		"--concurrency", "9",
		"--header", "X-From-CLI: two",
		"--retry-backoff", "1ms",
	})
	if err != nil {
		t.Fatalf("parseCLI() error = %v", err)
	}
	if rawURL != "http://config.example/file.bin" {
		t.Fatalf("rawURL = %q", rawURL)
	}
	if opts.Concurrency != 9 || opts.Repeat != 5 || opts.Sink != "disk" {
		t.Fatalf("opts = %+v", opts)
	}
	if opts.OutputDir != "from-config" || opts.ChunkSize != 32768 || opts.Timeout != 12*time.Second {
		t.Fatalf("opts = %+v", opts)
	}
	if !opts.Cleanup || opts.MaxFailures != 4 || !opts.NoProgress {
		t.Fatalf("opts = %+v", opts)
	}
	if opts.Retries != 5 || opts.RetryBackoff != time.Millisecond || opts.RateLimitMbps != 12.5 {
		t.Fatalf("opts = %+v", opts)
	}
	if len(opts.Headers) != 1 || opts.Headers[0] != "X-From-CLI: two" {
		t.Fatalf("Headers = %#v, want CLI header", opts.Headers)
	}
	if opts.ProxyURL != "http://127.0.0.1:8888" || !opts.Insecure || !opts.JSONOutput || opts.ReportPath != "report.json" {
		t.Fatalf("opts = %+v", opts)
	}

	t.Setenv("AUTO_FAST_DL_CONFIG", configPath)
	envOpts, envURL, err := parseCLI([]string{"http://cli.example/file.bin"})
	if err != nil {
		t.Fatalf("parseCLI(env) error = %v", err)
	}
	if envURL != "http://cli.example/file.bin" {
		t.Fatalf("envURL = %q", envURL)
	}
	if envOpts.Concurrency != 7 || envOpts.Retries != 5 || len(envOpts.Headers) != 1 || envOpts.Headers[0] != "X-From-Config: one" {
		t.Fatalf("envOpts = %+v", envOpts)
	}

	unknownPath := filepath.Join(dir, "unknown.json")
	if err := os.WriteFile(unknownPath, []byte(`{"concurency": 2}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := parseCLI([]string{"--config", unknownPath, "http://example.com/x"}); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("parseCLI(unknown field) error = %v, want unknown field error", err)
	}
	if _, _, err := parseCLI([]string{"--config", filepath.Join(dir, "missing.json"), "http://example.com/x"}); err == nil {
		t.Fatal("parseCLI(missing config) error = nil, want error")
	}
}

func TestConfigEndlessForcesNullInfiniteMaxConcurrency(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(configPath, []byte(`{"endless": true, "sink": "disk", "repeat": 5, "concurrency": 4}`), 0o644); err != nil {
		t.Fatal(err)
	}
	opts, _, err := parseCLI([]string{"--config", configPath, "http://example.com/payload.bin"})
	if err != nil {
		t.Fatalf("parseCLI() error = %v", err)
	}
	if opts.Sink != "null" || opts.Repeat != 0 || opts.Concurrency != maxConcurrency {
		t.Fatalf("opts = %+v, want sink=null repeat=0 concurrency=%d", opts, maxConcurrency)
	}
}

func TestParseCLIModernDefaults(t *testing.T) {
	opts, _, err := parseCLI([]string{"http://example.com/payload.bin"})
	if err != nil {
		t.Fatalf("parseCLI() error = %v", err)
	}
	if opts.Retries != 3 || opts.RetryBackoff != 500*time.Millisecond {
		t.Fatalf("Retries=%d RetryBackoff=%s, want 3 and 500ms", opts.Retries, opts.RetryBackoff)
	}
	if opts.RateLimitMbps != 0 || opts.JSONOutput || opts.ReportPath != "" {
		t.Fatalf("opts = %+v", opts)
	}
}

func TestPeakMbpsIsRecorded(t *testing.T) {
	server := payloadServer(t)
	defer server.Close()

	manager := newManagerForTest(t, Options{
		Concurrency: 2,
		Repeat:      4,
		Sink:        "null",
	})
	stats, err := manager.Run(context.Background(), server.URL+"/payload.bin")
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if stats.PeakMbps() <= 0 {
		t.Fatalf("PeakMbps() = %v, want > 0", stats.PeakMbps())
	}
}

func TestProgressLineIncludesModernMetrics(t *testing.T) {
	stats := &DownloadStats{}
	stats.reset()
	stats.totalBytes.Store(2_500_000_000)
	stats.totalFiles.Store(17)
	stats.retries.Store(4)
	stats.observeMbps(950.5)

	line := formatProgressLine(stats, 800, Options{Sink: "null"}, "|")
	for _, want := range []string{"peak=", "retries=4", "files/s=", "files=17"} {
		if !strings.Contains(line, want) {
			t.Fatalf("progress line %q does not contain %q", line, want)
		}
	}
}

func TestWriteRunReport(t *testing.T) {
	server := payloadServer(t)
	defer server.Close()

	outputDir := t.TempDir()
	reportPath := filepath.Join(t.TempDir(), "reports", "run.json")
	opts := Options{
		Concurrency: 2,
		Repeat:      3,
		Sink:        "null",
		OutputDir:   outputDir,
		ChunkSize:   4096,
		Timeout:     5 * time.Second,
		Retries:     2,
	}
	manager, err := NewDownloadManager(opts)
	if err != nil {
		t.Fatalf("NewDownloadManager() error = %v", err)
	}
	stats, err := manager.Run(context.Background(), server.URL+"/payload.bin")
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if err := writeRunReport(reportPath, stats, opts, false); err != nil {
		t.Fatalf("writeRunReport() error = %v", err)
	}

	data, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatal(err)
	}
	var report runReport
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatalf("report JSON error = %v", err)
	}
	if report.Summary.Status != "complete" || report.Summary.Files != 3 || report.Summary.Bytes != int64(len(testPayload)*3) {
		t.Fatalf("report summary = %+v", report.Summary)
	}
	if report.Version != versionString() || report.Options.Sink != "null" || report.Options.Concurrency != 2 {
		t.Fatalf("report = %+v", report)
	}
	if _, err := time.Parse(time.RFC3339Nano, report.GeneratedAt); err != nil {
		t.Fatalf("GeneratedAt = %q, error = %v", report.GeneratedAt, err)
	}
	if got := buildRunSummary(stats, true); got.Status != "interrupted" {
		t.Fatalf("interrupted summary status = %q", got.Status)
	}

	entries, err := os.ReadDir(filepath.Dir(reportPath))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".auto-fast-dl-report-") {
			t.Fatalf("temporary report file left behind: %s", entry.Name())
		}
	}
}
