# ASR Load Tester

A high-performance Rust CLI for load testing, benchmarking, and regression testing of HTTP and WebSocket ASR (Automatic Speech Recognition) endpoints. Supports concurrency ramping, duration-based testing, deterministic benchmarks, and comprehensive API feature validation.

## Table of Contents

- [Regression Testing](#regression-testing)
- [Quick Start](#quick-start)
- [Test Modes](#test-modes)
- [CLI Reference](#cli-reference)
- [Test Data](#test-data)
- [Environment Variables](#environment-variables)

---

## Regression Testing

The regression test mode provides comprehensive API validation by testing multiple feature combinations across both HTTPS and WebSocket protocols. Results are displayed in an interactive web report with pass/fail matrices.

### Key Features

- **Multi-Protocol Testing**: Automatically tests both HTTPS and WSS endpoints (use `--protos` to limit)
- **Feature Matrix**: Tests 5 feature combinations × N languages × 2 protocols
- **Run-Level KSUIDs**: Single ID for multi-host runs - compare entire deployments with one command
- **Visual Reports**: Interactive web UI with pass/fail table, green checkmarks and red X marks
- **Baseline Comparison**: Detect regressions and improvements between runs

### Quick Start

```bash
# Run regression test (tests both HTTPS and WSS by default)
asr-load --regression --url https://api.example.com/v1/listen --language en-US es

# Output:
# [regression] Run ID: 38RxyzABC...           <- Use this to compare future runs
# [regression] Protocols: https, wss
# [regression] Testing HTTPS baseline / en-US ...
# ...
# === Regression Run Summary ===
# Run ID: 38RxyzABC...
# To compare against this run:
#   asr-load --regression --regression-baseline 38RxyzABC... ...
```

### Multi-Host Testing with Run-Level KSUIDs

When testing multiple hosts, a single run-level KSUID groups all targets:

```bash
# Test 4 hosts - generates one run-level KSUID
asr-load --regression \
  --url https://host1.example.com/v1/listen \
       https://host2.example.com/v1/listen \
       https://host3.example.com/v1/listen \
       https://host4.example.com/v1/listen \
  --language en-US es

# Output:
# [regression] Run ID: 38RxyzABC...
# === Target 1/4 ===
# ...
# === Regression Run Summary ===
# Run ID: 38RxyzABC...

# Compare future runs against the entire baseline
asr-load --regression \
  --regression-baseline 38RxyzABC... \
  --url https://host1.example.com/v1/listen \
       https://host2.example.com/v1/listen \
       https://host3.example.com/v1/listen \
       https://host4.example.com/v1/listen \
  --language en-US es

# Each host is automatically matched to its baseline
```

### Protocol Selection

By default, regression tests run against both HTTPS and WSS. Use `--protos` to limit:

```bash
# Test only HTTPS
asr-load --regression --protos https --url https://api.example.com/v1/listen

# Test only WebSocket
asr-load --regression --protos wss --url https://api.example.com/v1/listen

# Test both (default)
asr-load --regression --protos https,wss --url https://api.example.com/v1/listen
```

### Web Report UI

Reports are viewable at the CDN URL. Each report shows:

- **Pass/Fail Matrix**: Table with feature combinations as rows, protocol/language as columns
- **Status Icons**: Green checkmarks (✓) for pass, red X marks (✗) for fail
- **Feature Flags**: Visual indicators showing which features are enabled (ts/sf/dl)
- **Report ID**: Copyable KSUID with one-click copy button
- **Re-run Command**: Pre-built command to compare against this baseline
- **Baseline Comparison** (when applicable):
  - Status badges showing baseline vs current (PASSED/FAILED)
  - Regressions list (red, with details)
  - Improvements list (green, with details)

### Baseline Comparison

```bash
# Compare against a baseline
asr-load --regression \
  --regression-baseline 38RxyzABC... \
  --url https://api.example.com/v1/listen

# Output shows:
# === Baseline Comparison ===
# Baseline: 38RxyzABC... (PASSED)
# Current:  38RnewDEF... (FAILED)
#
# Regressions (2):
#   - https/timestamps_only/es: was PASS, now FAIL (HTTP 500)
#   - wss/all_features/en-US: edit distance regressed (3.10 -> 8.50, +174%)
#
# Improvements (1):
#   + https/baseline/en-US: edit distance improved (5.20 -> 3.10, -40%)
#
# [regression] COMPARISON FAILED: 2 regression(s) detected
```

### Feature Matrix

The regression test runs a matrix of 5 feature combinations × N languages × M protocols:

| Combination | timestamps | smart_format | detect_language |
|-------------|------------|--------------|-----------------|
| baseline | off | off | off |
| timestamps_only | **on** | off | off |
| smart_format_only | off | **on** | off |
| detect_language_only | off | off | **on** |
| all_features | **on** | **on** | **on** |

With `--language en-US es` and default protocols (https, wss):
- 5 combinations × 2 languages × 2 protocols = **20 test sets**

### Validation Criteria

For each combination, the test validates:

- **HTTP/WS Success**: All requests return success (2xx for HTTP, clean WS session)
- **Feature Presence**: Enabled features appear in >90% of responses
  - `timestamps`: Word-level timestamps in response JSON
  - `smart_format`: First letter of transcript is capitalized
  - `detect_language`: `detected_language` field present
- **Edit Distance**: Transcript accuracy compared to expected labels

### Regression Test Options

| Flag | Default | Description |
|------|---------|-------------|
| `--regression` | - | Enable regression test mode |
| `--regression-files <N>` | 100 | Number of test files per feature combination |
| `--regression-threads <N>` | 100 | Maximum concurrent requests |
| `--regression-baseline <ID>` | - | KSUID of baseline to compare (run-level or per-target) |
| `--protos <LIST>` | `https,wss` | Protocols to test (comma-separated) |
| `--language <LANG>...` | `en_US` | Language(s) to test |

### Report Storage

Reports are automatically uploaded to S3:
- **Per-target reports**: `regression/<ksuid>.json`
- **Run-level reports**: `regression/run_<ksuid>.json`
- **Index**: `regression/index.json` (last 100 entries)

---

## Quick Start

```bash
# Basic load test against an API
cargo run -- --url https://api.example.com/v1/listen --dir testdata/linear16

# Benchmark mode (single pass, deterministic)
cargo run -- --benchmark --url https://api.example.com/v1/listen --dir testdata/linear16

# Regression test with feature matrix
cargo run -- --regression --url https://api.example.com/v1/listen --dir testdata/HARVARD_16k
```

---

## Test Modes

### Concurrency Ramp (Default)

Ramps concurrent workers from `--start` to `--end`, running `--target` completions per worker per stage.

```bash
cargo run -- \
  --start 25 --end 200 --target 200 \
  --dir testdata/linear16 \
  --url https://api.example.com/v1/listen \
  --csv metrics.csv
```

### Duration Strategy

Synthesizes long audio clips by joining PCM segments with padding. Uses `--start` as fixed concurrency.

```bash
cargo run -- \
  --strategy duration \
  --start 50 \
  --min-dur-s 10 --max-dur-s 120 \
  --dir testdata/linear16 \
  --url https://api.example.com/v1/listen
```

### Benchmark Mode

Deterministic single-pass testing: processes each input exactly once with concurrency=1.

```bash
cargo run -- \
  --benchmark \
  --dir testdata/linear16 testdata/mp3 testdata/flac \
  --url https://api.example.com/v1/listen
```

Key characteristics:
- Concurrency fixed to 1
- Files processed in deterministic order
- Real-time streaming cadence preserved

---

## CLI Reference

### Target Configuration

| Flag | Default | Env | Description |
|------|---------|-----|-------------|
| `--url <URL>` | - | `API` | Full URL (`https://.../v1/listen`, `wss://.../v1/listen`, or `aws-transcribe://<region>?language=en-US&pace=0`). Multiple URLs run side-by-side. |
| `--api <URL>` | `https://api.example.com` | - | Base API URL |
| `--hostname <HOST>` | - | - | Override hostname only (uses https) |
| `--path <PATH>` | `/v1/listen` | - | Request path joined to `--api` |
| `--port <PORT>` | - | - | Force plain HTTP with specified port |

### Authentication

| Flag | Default | Env | Description |
|------|---------|-----|-------------|
| `--token <TOKEN>` | - | `TOKEN` | Bearer token for Authorization header |

### Input Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `--dir <PATH>...` | - | Directory/directories of audio files (recursive) |
| `--file <PATH>` | - | Single audio file (alternative to `--dir`) |
| `--json <PATH>` | - | Labels JSON with expected transcripts for edit distance |
| `--single` | false | Reuse first clip per format for all requests |

### Language Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `--language <LANG>...` | `en_US` | Language parameter(s) for the API |

### Concurrency & Load

| Flag | Default | Description |
|------|---------|-------------|
| `--start <N>` | 100 | Starting concurrency (workers) |
| `--end <N>` | 2000 | Ending concurrency (workers) |
| `--target <N>` | 2000 | Completed requests per worker per stage |
| `--strategy <MODE>` | `concurrency` | Test strategy: `concurrency` or `duration` |
| `--benchmark` | false | Single-pass mode (concurrency=1, no repeats) |

### Duration Strategy Options

| Flag | Default | Description |
|------|---------|-------------|
| `--min-dur-s <N>` | 5 | Minimum synthesized clip duration (seconds) |
| `--max-dur-s <N>` | 60 | Maximum synthesized clip duration (seconds) |

### Streaming Options

| Flag | Default | Description |
|------|---------|-------------|
| `--chunk-ms <N>` | ~40 | Chunk size in milliseconds for streaming |
| `--window-s <N>` | 60 | Window for aggregating streaming transcript (edit distance) |
| `--interim` | false | Enable interim results for WebSocket streaming (interim_results=true). Final results are still received. |

### API Feature Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--timestamps` | false | Request word-level timestamps |
| `--diarize` | false | Request speaker diarization (implies `--timestamps`) |
| `--smart-format` | false | Enable smart formatting (auto-capitalization) |
| `--no-punctuate` | false | Disable punctuation in output |
| `--numerals` | false | Convert spelled numbers to digits |
| `--detect-language` | false | Enable language detection |

### Callback Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `--callback <URL>` | - | Callback URL for async results |
| `--callback-method <METHOD>` | `POST` | HTTP method for callbacks |
| `--callback-listen <ADDR>` | - | Start local callback listener (e.g., `0.0.0.0:9000`) |
| `--callback-wait-s <N>` | 5 | Seconds to wait for callbacks after test |

### HTTP Protocol Options

| Flag | Description |
|------|-------------|
| `--h1` | Force HTTP/1.1 |
| `--h2` | Force HTTP/2 |
| `--h2c` | Force HTTP/2 prior knowledge for http:// targets |
| `--h3` | Force HTTP/3/QUIC (https:// only) |

### PCM Duration Accounting

| Flag | Default | Description |
|------|---------|-------------|
| `--s16le-dir <PATH>` | - | Directory with PCM mirrors for duration calculation |
| `--s16le-rate <N>` | 16000 | PCM sample rate |
| `--s16le-bps <N>` | 2 | Bytes per sample (2=16-bit, 4=32-bit) |

### Header Overrides

| Flag | Default | Description |
|------|---------|-------------|
| `--user-agent <UA>` | - | Override User-Agent header |
| `--accept <TYPE>` | `application/x-ndjson` | Override Accept header |
| `--content-type <TYPE>` | `application/octet-stream` | Override Content-Type header |
| `--curl-compat` | false | Mimic curl defaults (UA, headers) |

### Output Options

| Flag | Default | Description |
|------|---------|-------------|
| `--csv <PATH>` | - | Write stage metrics to CSV |
| `--verbose` / `-v` | false | Print HTTP/WS responses and intermediate data |
| `--pretty` | false | Pretty-print JSON in verbose mode |
| `--quiet` | false | Suppress intermediate output |
| `--curl` | false | Print curl command for first payload |
| `--merge` | false | Merge chart data across languages per host |

### Metrics & Averaging

| Flag | Default | Description |
|------|---------|-------------|
| `--avg-window-s <N>` | 10 | Rolling average window (seconds) |

### Warmup & Validation

| Flag | Default | Description |
|------|---------|-------------|
| `--warmup` | false | Run warmup requests before measurement |
| `--deepgram` | false | Validate first payload with Deepgram SDK |

### Regression Testing

| Flag | Default | Description |
|------|---------|-------------|
| `--regression` | false | Run regression test suite |
| `--regression-files <N>` | 100 | Files per feature combination |
| `--regression-threads <N>` | 100 | Max concurrent threads |
| `--regression-baseline <ID>` | - | Baseline report ID (run-level or per-target) |
| `--protos <LIST>` | `https,wss` | Protocols to test (comma-separated) |

### Special Modes

| Flag | Default | Description |
|------|---------|-------------|
| `--pcm` | false | PCM decode mode (media-api validation) |

---

## Test Data

The following test data directories are available locally and at `arn:aws:s3:::asr-load/testdata`:

| Directory | Description |
|-----------|-------------|
| `testdata/linear16` | 16 kHz 16-bit PCM (with `full` and `test` subsets) |
| `testdata/linear32` | 16 kHz 32-bit PCM (with `full` and `test` subsets) |
| `testdata/linear16_48` | 48 kHz 16-bit PCM (with `stdata` subset) |
| `testdata/linear32_48` | 48 kHz 32-bit PCM |
| `testdata/HARVARD_16k` | Harvard sentences at 16 kHz PCM |
| `testdata/flac` | FLAC audio clips |
| `testdata/g729` | G.729 encoded audio |
| `testdata/mp3` | MP3 audio clips |
| `testdata/mac_aac` | AAC (Mac AAC encoder) |
| `testdata/mp4` | MP4/AAC container |
| `testdata/ogg_opus` | Ogg Opus container |
| `testdata/opus` | Opus in `.opus` container |
| `testdata/wav_24` | 24-bit WAV |
| `testdata/wav_32f` | 32-bit float WAV |
| `testdata/wav_stereo` | Stereo WAV |

---

## Environment Variables

| Variable | Description |
|----------|-------------|
| `API` | Default URL if `--url` is omitted (comma-separated for multiple) |
| `TOKEN` | Bearer token if `--token` is omitted |
| `RUST_LOG` | Log level (e.g., `info` for per-request metrics) |

---

## Examples

### Basic Load Test

```bash
cargo run -- \
  --token "$TOKEN" \
  --start 50 --end 400 --target 500 \
  --dir testdata/mp3 \
  --url https://api.example.com/v1/listen \
  --csv metrics.csv
```

### WebSocket Streaming

```bash
cargo run -- \
  --start 25 --end 200 --target 200 \
  --dir testdata/linear16 \
  --url wss://api.example.com/v1/listen/websocket \
  --warmup
```

### WebSocket with Interim Results

```bash
# Enable interim results to see partial transcripts during streaming
# Note: Final results are still received - interim just adds partial results in between
cargo run -- \
  --benchmark \
  --dir testdata/linear16 \
  --url wss://api.example.com/v1/listen \
  --interim --verbose
```

### Multi-Format Benchmark

```bash
RUST_LOG=info cargo run -- \
  --benchmark \
  --dir testdata/linear16 testdata/mp3 testdata/flac testdata/ogg_opus \
  --url https://api.example.com/v1/listen
```

### Async Callback Testing

```bash
cargo run -- \
  --benchmark \
  --dir testdata/linear16/test \
  --url http://localhost:8833/v1/listen \
  --callback-listen 0.0.0.0:9000 \
  --callback-wait-s 30
```

### Full Regression Suite (Multi-Host)

```bash
# Create baseline across all production hosts
asr-load --regression \
  --url https://prod-1.example.com/v1/listen \
       https://prod-2.example.com/v1/listen \
       https://prod-3.example.com/v1/listen \
       https://prod-4.example.com/v1/listen \
  --language en-US es-ES es \
  --dir testdata/mp3

# Output: Run ID: 38RxyzABC...

# After deployment, compare against baseline
asr-load --regression \
  --regression-baseline 38RxyzABC... \
  --url https://prod-1.example.com/v1/listen \
       https://prod-2.example.com/v1/listen \
       https://prod-3.example.com/v1/listen \
       https://prod-4.example.com/v1/listen \
  --language en-US es-ES es \
  --dir testdata/mp3
```

### HTTPS-Only Regression Test

```bash
asr-load --regression \
  --protos https \
  --url https://api.example.com/v1/listen \
  --language en-US
```

---

## Streaming Diarization

The API supports real-time speaker diarization during WebSocket streaming. Speaker labels are assigned to words as audio is processed, with results consistent with HTTP batch processing.

### Enabling Streaming Diarization

```bash
# WebSocket streaming with diarization
asr-load --url wss://api.example.com/v1/listen --diarize --dir testdata/linear16

# Or via URL parameter
wscat -c "wss://api.example.com/v1/listen?diarize=true&interim_results=true"
```

### How It Works

1. Audio chunks are streamed via WebSocket
2. On each `is_final` segment, the API runs diarization on accumulated audio
3. Speaker labels are merged onto words using timestamp alignment
4. PCM offset tracking ensures correct timestamp matching as buffers are trimmed

### Validation Results (heat.mp4 test file)

Comparison of HTTP batch vs WSS streaming diarization:

| Metric | HTTP Batch | WSS Streaming |
|--------|-----------|---------------|
| Total words | 626 | 627 |
| Unique speakers | 3 | 3 |
| Speaker distribution | SPEAKER_00, SPEAKER_01, UNKNOWN | SPEAKER_00: 313, SPEAKER_01: 309, UNKNOWN: 5 |
| First word | "Seven" @ 3.72s (SPEAKER_01) | "Seven" @ 3.68s (SPEAKER_01) |

Key observations:
- Word counts match (±1 due to format decoding differences)
- Same speakers detected in both modes
- Consistent speaker assignment for dialogue
- Minor timestamp differences (~40ms) expected from different decode paths

### Response Format

Streaming diarization results include speaker info in each word:

```json
{
  "type": "Results",
  "is_final": true,
  "channel": {
    "alternatives": [{
      "transcript": "Seven years in Folsom.",
      "words": [
        {"word": "Seven", "start": 3.68, "end": 4.08, "speaker": "SPEAKER_01", "speaker_confidence": 0.9},
        {"word": "years", "start": 4.08, "end": 4.32, "speaker": "SPEAKER_01", "speaker_confidence": 0.9},
        ...
      ]
    }]
  }
}
```

### Notes

- Interim results (`is_final=false`) may not have speaker labels yet
- Final results always include speaker labels when diarization is enabled
- Container formats like MP4/M4A require the full file for streaming (use WAV/PCM/MP3 for true streaming)

---

## Outputs

- **Stage Metrics**: Printed after each stage. Optionally written to CSV with `--csv`
- **Charts**: `throughput_vs_concurrency.svg` (concurrency) or `relative_time_vs_duration.svg` (duration)
- **Regression Reports**: Uploaded to S3 with KSUID identifiers
  - Per-target: `regression/<ksuid>.json`
  - Run-level: `regression/run_<ksuid>.json`
- **Web Reports**: Interactive HTML viewer at CDN URL
- **Logs**: Use `RUST_LOG=info` for per-request and rolling metrics
