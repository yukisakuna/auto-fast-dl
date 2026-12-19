package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

const maxConfigBytes = 1 << 20

// FileConfig mirrors the CLI options for JSON configuration files.
// Omitted fields leave the built-in default (or CLI value) untouched.
type FileConfig struct {
	URL            string   `json:"url"`
	Concurrency    *int     `json:"concurrency"`
	Repeat         *int     `json:"repeat"`
	Sink           *string  `json:"sink"`
	OutputDir      *string  `json:"outputDir"`
	ChunkSize      *int     `json:"chunkSize"`
	TimeoutSeconds *int     `json:"timeoutSeconds"`
	Cleanup        *bool    `json:"cleanup"`
	MaxFailures    *int     `json:"maxFailures"`
	NoProgress     *bool    `json:"noProgress"`
	Endless        *bool    `json:"endless"`
	Retries        *int     `json:"retries"`
	RetryBackoffMs *int     `json:"retryBackoffMs"`
	RateLimitMbps  *float64 `json:"rateLimitMbps"`
	Headers        []string `json:"headers"`
	Proxy          *string  `json:"proxy"`
	Insecure       *bool    `json:"insecure"`
	JSONOutput     *bool    `json:"json"`
	ReportPath     *string  `json:"report"`
}

func loadConfig(path string) (FileConfig, error) {
	var cfg FileConfig
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("load config %s: %w", path, err)
	}
	if len(data) > maxConfigBytes {
		return cfg, fmt.Errorf("config %s is larger than %d bytes", path, maxConfigBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("parse config %s: %w", path, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return cfg, fmt.Errorf("parse config %s: unexpected extra JSON value", path)
	}
	return cfg, nil
}

type reportOptions struct {
	Sink          string  `json:"sink"`
	Concurrency   int     `json:"concurrency"`
	Repeat        int     `json:"repeat"`
	ChunkSize     int     `json:"chunkSize"`
	Retries       int     `json:"retries"`
	RateLimitMbps float64 `json:"rateLimitMbps"`
}

type runSummary struct {
	Status           string  `json:"status"`
	Files            int64   `json:"files"`
	Failed           int64   `json:"failed"`
	Retries          int64   `json:"retries"`
	Bytes            int64   `json:"bytes"`
	Gigabytes        float64 `json:"gigabytes"`
	ElapsedSeconds   float64 `json:"elapsedSeconds"`
	Mbps             float64 `json:"mbps"`
	PeakMbps         float64 `json:"peakMbps"`
	MiBPerSecond     float64 `json:"mibPerSecond"`
	GigabytesPerHour float64 `json:"gigabytesPerHour"`
	FilesPerSecond   float64 `json:"filesPerSecond"`
	LastError        string  `json:"lastError,omitempty"`
}

type runReport struct {
	Version     string        `json:"version"`
	GeneratedAt string        `json:"generatedAt"`
	Summary     runSummary    `json:"summary"`
	Options     reportOptions `json:"options"`
}

func buildRunSummary(stats *DownloadStats, interrupted bool) runSummary {
	status := "complete"
	if interrupted {
		status = "interrupted"
	}
	return runSummary{
		Status:           status,
		Files:            stats.TotalFiles(),
		Failed:           stats.FailedDownloads(),
		Retries:          stats.Retries(),
		Bytes:            stats.TotalBytes(),
		Gigabytes:        stats.GB(),
		ElapsedSeconds:   stats.Elapsed().Seconds(),
		Mbps:             stats.Mbps(),
		PeakMbps:         stats.PeakMbps(),
		MiBPerSecond:     stats.MiBPerSecond(),
		GigabytesPerHour: stats.GBPerHour(),
		FilesPerSecond:   stats.FilesPerSecond(),
		LastError:        stats.LastError(),
	}
}

func writeRunReport(path string, stats *DownloadStats, opts Options, interrupted bool) error {
	report := runReport{
		Version:     versionString(),
		GeneratedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Summary:     buildRunSummary(stats, interrupted),
		Options: reportOptions{
			Sink:          opts.Sink,
			Concurrency:   opts.Concurrency,
			Repeat:        opts.Repeat,
			ChunkSize:     opts.ChunkSize,
			Retries:       opts.Retries,
			RateLimitMbps: opts.RateLimitMbps,
		},
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("encode report: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("prepare report directory %s: %w", dir, err)
	}
	temp, err := os.CreateTemp(dir, ".auto-fast-dl-report-*.tmp")
	if err != nil {
		return fmt.Errorf("create report temp file: %w", err)
	}
	tempPath := temp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tempPath)
		}
	}()
	if _, err := temp.Write(data); err != nil {
		_ = temp.Close()
		return fmt.Errorf("write report: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close report: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("save report %s: %w", path, err)
	}
	cleanup = false
	return nil
}

func printJSONSummary(stats *DownloadStats, interrupted bool) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(buildRunSummary(stats, interrupted)); err != nil {
		return fmt.Errorf("encode summary: %w", err)
	}
	return nil
}
