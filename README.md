# auto-fast-dl

High-throughput downloader for authorized download and bandwidth tests.

The Go CLI remains supported (`go run .` / built binary). The Android port lives in `app/` and mirrors the Go feature set in a native UI.

## Modern core

- Tuned `net/http` transport: connection pooling, keep-alive reuse, HTTP/2, explicit TLS 1.2 minimum, IPv4/IPv6 dialer with keep-alive, and identity encoding.
- Retry policy with exponential backoff, jitter, and `Retry-After` support. Network errors, truncated bodies, HTTP `408`/`425`/`429`, and `5xx` responses are retried; disk errors and other `4xx` responses are not.
- Response integrity check: downloads fail and retry when the received byte count does not match `Content-Length`.
- Global token-bucket rate limit (`--rate-limit`, Mbps) shared across all workers.
- Bounded memory: per-run streaming buffers are capped at a roughly `64 MiB` budget. `--chunk-size` is the requested maximum; high worker counts automatically use smaller buffers per worker.
- Better observability: live peak Mbps, average Mbps, current Mbps, total GB, 1-hour projections, retry count, files/s, machine-readable JSON summary (`--json`), and atomic JSON run reports (`--report`).
- Operational controls: JSON config files, repeatable request headers, explicit proxy support, structured exit codes, and graceful cancellation of retries.

## Go Setup

```powershell
go test ./...
go vet ./...
go build -o auto-fast-dl.exe .
go build -ldflags="-X main.BuildProfile=performance" -o auto-fast-dl-performance.exe .
```

## Go Usage

Download one copy and discard it after receiving the bytes:

```powershell
go run . https://example.com/file.bin
```

Save files to disk only when you explicitly need them:

```powershell
go run . https://example.com/file.bin --sink disk --repeat 1
```

Fast discard mode for an authorized endpoint:

```powershell
go run . https://example.com/file.bin --repeat 1000 --concurrency 128
```

Run continuously until Ctrl+C:

```powershell
go run . https://example.com/file.bin --endless
```

`--endless` forces `--sink null`, `--repeat 0`, and `--concurrency` equal to the build's maximum (`512` standard, `2048` performance).
Infinite runs are only supported with `--sink null`; use a finite `--repeat` and explicit `--sink disk` for disk writes.
Progress output shows current Mbps, peak Mbps, average Mbps, total GB received, the current 1-hour GB projection, retries, and files/s. Use `--no-progress` to hide the live status line.

Retry, rate-limit, and reporting example:

```powershell
go run . https://example.com/file.bin `
  --repeat 10 --concurrency 32 `
  --retries 5 --retry-backoff 500ms `
  --rate-limit 250 `
  --header "Authorization: Bearer token" `
  --json --report reports/run.json
```

Configuration files are strict JSON (unknown fields are rejected). Values from `--config` or `AUTO_FAST_DL_CONFIG` are used unless overridden by an explicit CLI flag. See [`auto-fast-dl.example.json`](auto-fast-dl.example.json):

```powershell
go run . --config .\auto-fast-dl.example.json
$env:AUTO_FAST_DL_CONFIG = ".\auto-fast-dl.example.json"
go run . https://example.com/file.bin
```

The performance build is intentionally not power-saving. It uses higher defaults and raises the Go concurrency cap to `2048`; `--endless` uses that cap in performance binaries.

Useful options:

- `--sink null|disk`: discard bytes after receiving them or save files. Default: `null`.
- `--endless`: run continuously with `--sink null`, `--repeat 0`, and the build's max concurrency.
- `--repeat N` / `-n N`: number of downloads. `0` means infinite.
- `--concurrency N` / `-c N`: number of parallel requests, max `512` in standard builds and `2048` in performance builds.
- `--chunk-size N`: requested maximum streaming buffer size in bytes. Default: `65536` standard, `1048576` performance; automatically reduced when needed to respect the memory budget.
- `--timeout N`: socket read/write idle timeout in seconds. Default: `30`. A long download continues as long as data keeps arriving; stalled connections fail and can retry.
- `--cleanup`: delete files created by the current run only.
- `--max-failures N`: stop after N failed downloads (after retries are exhausted). `0` disables the limit.
- `--retries N`: extra attempts after a failed download. Default: `3`.
- `--retry-backoff DURATION`: base retry delay, such as `500ms` or `2s`. Backoff doubles per attempt with jitter and is capped at `30s`; `Retry-After` is honored. Default: `500ms`.
- `--rate-limit MBPS`: shared global download limit in megabits per second. `0` disables it.
- `--header "Name: Value"`: extra request header; repeatable. CLI headers replace configured headers when present.
- `--proxy URL`: explicit `http`, `https`, `socks5`, or `socks5h` proxy; otherwise Go's environment proxy settings are used.
- `--insecure`: skip TLS certificate verification for authorized test endpoints only.
- `--json`: print a machine-readable summary instead of the text summary.
- `--report PATH`: atomically write a JSON report containing the summary and effective options.
- `--config PATH`: load a JSON config file (or set `AUTO_FAST_DL_CONFIG`).
- `--no-progress`: disable the live progress line.

Only use this against URLs you own or have permission to test.

## Android

The Android app includes the same core controls as the Go version:

- URL validation for `http://` and `https://`.
- `sink` mode: `null` discards bytes after receiving them; `disk` saves files.
- `repeat`, including `0` for endless mode with `sink=null`.
- `Endless mode`, which requests Go-style `sink=null`, `repeat=0`, and `concurrency=512` (or `2048` in the performance flavor).
- `concurrency` up to `512` standard / `2048` performance.
- `output directory`, `chunk size` (default: `65536` standard / `1048576` performance), `timeout`, `cleanup`, `max failures`, `retries`, and `retry backoff ms`.
- Live stats for current Mbps, average Mbps, total GB, 1-hour projection, files, failures, retries, and files/s.
- Start runs in a foreground service, so the download keeps running after the app screen is closed. Use the app Stop button or the notification Stop action to cancel it.

Android performance and reliability updates:

- HTTP keep-alive connections are returned to the JVM pool after successful downloads instead of being forcefully disconnected.
- Transient network failures, retryable HTTP statuses (`408`/`425`/`429`/`5xx`), and truncated bodies are retried with exponential backoff and jitter (disk errors are not retried).
- Received byte counts are verified against `Content-Length`; incomplete downloads are rejected and temporary `.part` files are removed.
- Worker buffers share a `64 MiB` per-run budget, so the performance flavor's `256` active workers use smaller effective buffers instead of allocating `256 MiB` at once.

Android has standard and performance build flavors. The standard app caps requested concurrency at `512` and active workers at `64`. The performance app uses a separate application id, caps requested concurrency at `2048`, and raises active workers to `256`. It never starts more workers than a finite repeat count requires, while preserving the requested concurrency value in the UI.

Build and test all release files:

```powershell
$env:JAVA_HOME = "C:\Program Files\Android\Android Studio\jbr"
$env:ANDROID_HOME = "$env:LOCALAPPDATA\Android\Sdk"
.\build-all.ps1
```

The generated files are written to `dist\`:

```text
auto-fast-dl-android-performance-debug.apk
auto-fast-dl-android-standard-debug.apk
auto-fast-dl-darwin-amd64
auto-fast-dl-darwin-arm64
auto-fast-dl-linux-amd64
auto-fast-dl-linux-arm64
auto-fast-dl-performance-darwin-amd64
auto-fast-dl-performance-darwin-arm64
auto-fast-dl-performance-linux-amd64
auto-fast-dl-performance-linux-arm64
auto-fast-dl-performance-windows-amd64.exe
auto-fast-dl-windows-amd64.exe
SHA256SUMS
```

Install it on a connected device or emulator:

```powershell
& "$env:ANDROID_HOME\platform-tools\adb.exe" install -r dist\auto-fast-dl-android-standard-debug.apk
& "$env:ANDROID_HOME\platform-tools\adb.exe" install -r dist\auto-fast-dl-android-performance-debug.apk
```

Disk downloads are saved under the app-specific downloads directory by default, so no broad storage permission is required.

## Verify

```powershell
gofmt -l .
go vet ./...
go test ./... -v
go test -ldflags="-X main.BuildProfile=performance" ./... -v
go test ./... -run ^$ -bench BenchmarkNullSink -benchtime=1000x
.\gradlew.bat testStandardDebugUnitTest testPerformanceDebugUnitTest assembleStandardDebug assemblePerformanceDebug
```

CI runs formatting/vet, Go race tests for both build profiles, a benchmark smoke test, and Android unit tests/builds on every push and pull request. `.github/dependabot.yml` keeps Go, Gradle, and GitHub Actions dependencies up to date.
