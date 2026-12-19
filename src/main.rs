use anyhow::{Context, Result, anyhow};
use aws_config::BehaviorVersion;
use aws_sdk_s3::{Client as S3Client, config::Region, error::SdkError, primitives::ByteStream};
use bytes::{Bytes, BytesMut};
use clap::{Parser, ValueEnum};
use deepgram::common::{
    batch_response::Response as DeepgramBatchResponse,
    stream_response::StreamResponse as DeepgramStreamResponse,
};
use hyper::service::{make_service_fn, service_fn};
use hyper::{
    Body as HyperBody, Method as HyperMethod, Request as HyperRequest, Response as HyperResponse,
    StatusCode,
};
use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom, thread_rng};
use redis::FromRedisValue;
use redis::streams::{StreamId, StreamRangeReply};
use reqwest::header::HeaderMap;
use reqwest::{Client, Url};
use serde::{Deserialize, Serialize};
use std::cmp::max;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::env;
use std::error::Error as StdError;
use std::fs as stdfs;
use std::io::{BufRead, BufReader};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
use svix_ksuid::{Ksuid, KsuidLike};
use tokio::fs;
use tokio::sync::oneshot;
use tokio::time::{Duration, Instant};
use tokio_postgres::NoTls;
use unicode_normalization::UnicodeNormalization;
use url as url_crate;

static QUIET: AtomicBool = AtomicBool::new(false);

// Per-backend metrics tracking for X-Backend-Label header analysis
#[derive(Debug, Default, Clone)]
struct BackendStats {
    requests: usize,
    ok: usize,
    fail: usize,
    audio_ms: u128,
    latency_sum_ms: u128,
    latency_min_ms: Option<u128>,
    latency_max_ms: Option<u128>,
    latency_count: usize,
    edit_sum: u128,
    edit_count: u128,
}

static BACKEND_TRACKER: OnceLock<Mutex<HashMap<String, BackendStats>>> = OnceLock::new();

fn get_backend_tracker() -> &'static Mutex<HashMap<String, BackendStats>> {
    BACKEND_TRACKER.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Feature combination for regression matrix testing
#[derive(Debug, Clone, Serialize, Deserialize)]
struct FeatureCombination {
    name: String,
    timestamps: bool,
    smart_format: bool,
    detect_language: bool,
    #[serde(default)]
    diarize: bool,
    /// Enable interim results for streaming (WSS only)
    #[serde(default)]
    interim: bool,
    /// Keywords to boost (comma-separated)
    #[serde(default)]
    keywords: Option<String>,
    /// Keyword boost strength
    #[serde(default)]
    keyword_boost: Option<f64>,
}

impl FeatureCombination {
    #[allow(dead_code)]
    fn label(&self) -> String {
        let mut parts = Vec::new();
        if self.timestamps {
            parts.push("ts");
        }
        if self.smart_format {
            parts.push("sf");
        }
        if self.detect_language {
            parts.push("dl");
        }
        if self.diarize {
            parts.push("diar");
        }
        if self.keywords.is_some() {
            parts.push("kw");
        }
        if parts.is_empty() {
            "baseline".to_string()
        } else {
            parts.join("+")
        }
    }
}

/// Result of testing one feature combination
#[derive(Debug, Clone, Serialize, Deserialize)]
struct FeatureCombinationResult {
    combination: FeatureCombination,
    /// Language tested in this combination
    language: String,
    /// Protocol used for this test (https or wss)
    #[serde(default)]
    protocol: String,
    total_requests: usize,
    successful_requests: usize,
    failed_requests: usize,
    /// For features that are ON: did they appear in responses?
    feature_validations: Vec<FeatureValidation>,
    edit_distance_mean: f64,
    passed: bool,
    errors: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FeatureValidation {
    feature: String,
    enabled: bool,
    expected_present: bool,
    actually_present_count: usize,
    total_checked: usize,
    pass_rate: f64,
    passed: bool,
}

/// Current schema version for regression reports
const REPORT_SCHEMA_VERSION: &str = "2.0";

/// Comprehensive regression report covering all feature combinations
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RegressionMatrixReport {
    /// Schema version for backwards compatibility
    #[serde(default)]
    schema_version: String,
    /// KSUID - unique identifier for this regression report
    id: String,
    timestamp: String,
    target: String,
    /// Languages tested in this regression run
    languages: Vec<String>,
    files_per_combination: usize,
    thread_limit: usize,
    combinations_tested: usize,
    combinations_passed: usize,
    combinations_failed: usize,
    results: Vec<FeatureCombinationResult>,
    overall_passed: bool,
    summary: String,
    /// Baseline ID if this was a comparison run
    #[serde(skip_serializing_if = "Option::is_none")]
    baseline_id: Option<String>,
    /// Comparison results if baseline was provided
    #[serde(skip_serializing_if = "Option::is_none")]
    comparison: Option<RegressionComparison>,
    /// Direct diarization service test result (port 4434)
    #[serde(skip_serializing_if = "Option::is_none")]
    direct_diarize_test: Option<DirectDiarizeTestResult>,
    /// Content hash of viewer assets (for content-addressed loading)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    viewer_assets_hash: Option<String>,
    /// Callback webhook test result (HTTPS only)
    #[serde(skip_serializing_if = "Option::is_none")]
    callback_test: Option<CallbackTestResult>,
}

/// Result of direct diarization service test (bypasses main API, tests backend directly)
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DirectDiarizeTestResult {
    passed: bool,
    num_speakers: usize,
    num_segments: usize,
    audio_duration_secs: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    /// Speaker segments from diarization service (for UI display)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    segments: Vec<DiarizeSegment>,
}

/// A speaker segment from diarization service
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DiarizeSegment {
    speaker: String,
    start: f64,
    end: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    text: Option<String>,
}

/// Result of callback test (verifies callback webhooks work)
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CallbackTestResult {
    passed: bool,
    /// Whether the callback was received
    callback_received: bool,
    /// Whether the callback contained a transcript
    transcript_in_callback: bool,
    /// Whether callback payload contained timed words
    #[serde(default)]
    timestamps_in_callback: bool,
    /// Whether callback payload contained diarized speaker segments
    #[serde(default)]
    diarization_in_callback: bool,
    /// Total callbacks received by listener
    #[serde(default)]
    callback_count: usize,
    /// Latency from request to callback (ms)
    #[serde(skip_serializing_if = "Option::is_none")]
    latency_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

fn callback_result_line(result: &CallbackTestResult) -> String {
    let mut line = format!(
        "Callback validation: passed={} received={} count={} transcript={} timestamps={} diarization={}",
        result.passed,
        result.callback_received,
        result.callback_count,
        result.transcript_in_callback,
        result.timestamps_in_callback,
        result.diarization_in_callback
    );
    if let Some(lat_ms) = result.latency_ms {
        line.push_str(&format!(" latency_ms={}", lat_ms));
    }
    if let Some(err) = result.error.as_deref() {
        line.push_str(&format!(" error={}", err));
    }
    line
}

/// Comparison between current run and baseline
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RegressionComparison {
    baseline_id: String,
    baseline_passed: bool,
    current_passed: bool,
    regressions: Vec<String>,
    improvements: Vec<String>,
    /// Tests that fail in both baseline and current (stable failures)
    matching_failures: Vec<String>,
    comparison_passed: bool,
    /// True if errors are exactly the same as baseline (no regressions, no improvements)
    is_sound: bool,
}

/// Index entry for a regression report (stored in manifest)
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RegressionIndexEntry {
    id: String,
    timestamp: String,
    target: String,
    passed: bool,
    summary: String,
}

/// Run-level regression report that groups all targets from a single command invocation
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RegressionRunReport {
    /// Unique run-level ID
    id: String,
    timestamp: String,
    command: String,
    targets: Vec<String>,
    /// Per-target reports keyed by target URL
    target_reports: HashMap<String, RegressionMatrixReport>,
    overall_passed: bool,
    summary: String,
    /// True if all hosts have consistent results (all pass or all fail same tests)
    #[serde(default)]
    hosts_consistent: bool,
    /// List of test combinations where hosts have different results
    #[serde(default)]
    host_inconsistencies: Vec<HostInconsistency>,
}

/// Records when different hosts have different results for the same test
#[derive(Debug, Clone, Serialize, Deserialize)]
struct HostInconsistency {
    /// Test combination name (e.g., "baseline/en-US")
    test_name: String,
    /// Hosts that passed this test
    passed_hosts: Vec<String>,
    /// Hosts that failed this test
    failed_hosts: Vec<String>,
}

const TLS_INSECURE_NOTE: &str =
    "TLS: certificate/hostname verification disabled for HTTPS/WSS (insecure)";

fn append_tls_insecure_note(lines: &mut Vec<String>, url: &str) {
    if url.starts_with("https://") || url.starts_with("wss://") {
        lines.push(TLS_INSECURE_NOTE.to_string());
    }
}

/// Build WebSocket connector that accepts invalid certs/hostnames for WSS
/// Returns None for non-TLS (ws://) endpoints
fn build_ws_connector(url: &str) -> Option<Connector> {
    let parsed = url_crate::Url::parse(url).ok()?;
    if parsed.scheme() != "wss" {
        return None;
    }
    let tls_connector = NativeTlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .danger_accept_invalid_hostnames(true)
        .build()
        .ok()?;
    Some(Connector::NativeTls(tls_connector))
}

/// Convert an HTTPS URL to WSS (or HTTP to WS)
fn url_to_wss(url: &str) -> Result<String> {
    let mut parsed = url_crate::Url::parse(url).with_context(|| format!("invalid URL: {}", url))?;
    match parsed.scheme() {
        "https" => {
            parsed.set_scheme("wss").ok();
        }
        "http" => {
            parsed.set_scheme("ws").ok();
        }
        "wss" | "ws" => { /* already websocket */ }
        other => return Err(anyhow!("cannot convert scheme {} to websocket", other)),
    }
    Ok(parsed.as_str().to_string())
}

/// Convert a WSS URL to HTTPS (or WS to HTTP)
fn url_to_https(url: &str) -> Result<String> {
    let mut parsed = url_crate::Url::parse(url).with_context(|| format!("invalid URL: {}", url))?;
    match parsed.scheme() {
        "wss" => {
            parsed.set_scheme("https").ok();
        }
        "ws" => {
            parsed.set_scheme("http").ok();
        }
        "https" | "http" => { /* already http(s) */ }
        other => return Err(anyhow!("cannot convert scheme {} to https", other)),
    }
    Ok(parsed.as_str().to_string())
}

fn is_deepgram_url(url: &str) -> bool {
    url_crate::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
        .map(|h| h.contains("deepgram"))
        .unwrap_or_else(|| url.to_ascii_lowercase().contains("deepgram"))
}

fn resolve_deepgram_compare_url(opts: &Opts) -> Result<String> {
    let raw = opts
        .deepgram_host
        .as_deref()
        .unwrap_or("https://api.deepgram.com/v1/listen")
        .trim();

    let mut parsed = if raw.starts_with("http://")
        || raw.starts_with("https://")
        || raw.starts_with("ws://")
        || raw.starts_with("wss://")
    {
        url_crate::Url::parse(raw)
            .with_context(|| format!("invalid --deepgram-host URL: {}", raw))?
    } else {
        url_crate::Url::parse(&format!("https://{}", raw))
            .with_context(|| format!("invalid --deepgram-host value: {}", raw))?
    };

    if parsed.path().is_empty() || parsed.path() == "/" {
        parsed.set_path("/v1/listen");
    }
    Ok(parsed.as_str().to_string())
}

/// Generates the feature matrix for regression testing
fn generate_feature_matrix() -> Vec<FeatureCombination> {
    vec![
        // Baseline - no features
        FeatureCombination {
            name: "baseline".to_string(),
            timestamps: false,
            smart_format: false,
            detect_language: false,
            diarize: false,
            interim: false,
            keywords: None,
            keyword_boost: None,
        },
        FeatureCombination {
            name: "timestamps_only".to_string(),
            timestamps: true,
            smart_format: false,
            detect_language: false,
            diarize: false,
            interim: false,
            keywords: None,
            keyword_boost: None,
        },
        FeatureCombination {
            name: "smart_format_only".to_string(),
            timestamps: false,
            smart_format: true,
            detect_language: false,
            diarize: false,
            interim: false,
            keywords: None,
            keyword_boost: None,
        },
        // Diarization - end-to-end through main API
        FeatureCombination {
            name: "diarize".to_string(),
            timestamps: true, // diarize requires timestamps
            smart_format: false,
            detect_language: false,
            diarize: true,
            interim: false,
            keywords: None,
            keyword_boost: None,
        },
        // Interim results - WSS only, verifies streaming partial results work
        FeatureCombination {
            name: "interim".to_string(),
            timestamps: false,
            smart_format: false,
            detect_language: false,
            diarize: false,
            interim: true,
            keywords: None,
            keyword_boost: None,
        },
        // Interim results with diarization - tests streaming diarization with partial results
        FeatureCombination {
            name: "interim_diarize".to_string(),
            timestamps: true, // diarize requires timestamps
            smart_format: false,
            detect_language: false,
            diarize: true,
            interim: true,
            keywords: None,
            keyword_boost: None,
        },
        // Keyword boosting test - uses common words to verify feature works
        FeatureCombination {
            name: "keywords".to_string(),
            timestamps: false,
            smart_format: false,
            detect_language: false,
            diarize: false,
            interim: false,
            keywords: Some("the,and,is".to_string()),
            keyword_boost: Some(3.0),
        },
        // All features ON (except diarize which uses different test file)
        FeatureCombination {
            name: "all_features".to_string(),
            timestamps: true,
            smart_format: true,
            detect_language: false,
            diarize: false,
            interim: false,
            keywords: None,
            keyword_boost: None,
        },
    ]
}

/// Extract speaker label from JSON value (handles both string and integer formats)
fn extract_speaker_label(v: &serde_json::Value) -> Option<String> {
    if let Some(s) = v.as_str() {
        let t = s.trim();
        if !t.is_empty() {
            return Some(t.to_string());
        }
    }
    if let Some(n) = v.as_i64() {
        return Some(format!("SPEAKER_{}", n));
    }
    if let Some(n) = v.as_u64() {
        return Some(format!("SPEAKER_{}", n));
    }
    None
}

/// Diarization stats for a response
#[derive(Debug, Clone, Default)]
struct DiarizationStats {
    word_count: usize,
    words_with_speaker: usize,
    unique_speakers: std::collections::HashSet<String>,
}

/// Get diarization stats from a response (word count, words with speakers, unique speakers)
fn get_diarization_stats(json_value: &serde_json::Value) -> DiarizationStats {
    let mut stats = DiarizationStats::default();

    // Check paragraphs for speaker info (HTTP batch format)
    if let Some(paragraphs) =
        json_value.pointer("/results/channels/0/alternatives/0/paragraphs/paragraphs")
    {
        if let Some(arr) = paragraphs.as_array() {
            for para in arr {
                if let Some(speaker) = para.get("speaker").and_then(extract_speaker_label) {
                    stats.unique_speakers.insert(speaker);
                }
            }
        }
    }

    // Check words for speaker info (HTTP batch format)
    if let Some(words) = json_value.pointer("/results/channels/0/alternatives/0/words") {
        if let Some(arr) = words.as_array() {
            stats.word_count += arr.len();
            for word in arr {
                if let Some(speaker) = word.get("speaker").and_then(extract_speaker_label) {
                    stats.words_with_speaker += 1;
                    stats.unique_speakers.insert(speaker);
                }
            }
        }
    }

    // Check words for speaker info (WSS streaming format)
    if let Some(words) = json_value.pointer("/channel/alternatives/0/words") {
        if let Some(arr) = words.as_array() {
            stats.word_count += arr.len();
            for word in arr {
                if let Some(speaker) = word.get("speaker").and_then(extract_speaker_label) {
                    stats.words_with_speaker += 1;
                    stats.unique_speakers.insert(speaker);
                }
            }
        }
    }

    // Check utterances for speaker info
    if let Some(utterances) = json_value.get("results").and_then(|r| r.get("utterances")) {
        if let Some(arr) = utterances.as_array() {
            for utt in arr {
                if let Some(speaker) = utt.get("speaker").and_then(extract_speaker_label) {
                    stats.unique_speakers.insert(speaker);
                }
            }
        }
    }

    stats
}

/// Validates a single response for a given feature combination
fn validate_response_for_combination(
    combo: &FeatureCombination,
    json_value: &serde_json::Value,
    transcript: &str,
) -> Vec<(String, bool, bool)> {
    // Returns: Vec<(feature_name, expected_present, actually_present)>
    let mut validations = Vec::new();

    // Timestamps validation
    // Try both batch format (/results/channels/0/...) and streaming format (/channel/...)
    let has_timestamps = json_value
        .pointer("/results/channels/0/alternatives/0/words")
        .or_else(|| json_value.pointer("/channel/alternatives/0/words"))
        .and_then(|v| v.as_array())
        .map(|a| !a.is_empty())
        .unwrap_or(false);
    validations.push(("timestamps".to_string(), combo.timestamps, has_timestamps));

    // Smart format validation (first letter capitalized)
    let is_capitalized = if !transcript.is_empty() {
        let first_char = transcript.chars().next().unwrap_or(' ');
        first_char.is_uppercase() || !first_char.is_alphabetic()
    } else {
        true // Empty transcript passes
    };
    validations.push((
        "smart_format".to_string(),
        combo.smart_format,
        is_capitalized,
    ));

    // Detect language validation
    let has_detected_lang = json_value
        .pointer("/metadata/detected_language")
        .or_else(|| json_value.get("detected_language"))
        .is_some();
    validations.push((
        "detect_language".to_string(),
        combo.detect_language,
        has_detected_lang,
    ));

    // Diarization validation - broken into subtests for better visibility
    if combo.diarize {
        let stats = get_diarization_stats(json_value);

        // Subtest 1: Did we receive words?
        let has_words = stats.word_count > 0;
        validations.push(("diar:words".to_string(), true, has_words));

        // Subtest 2: Do words have speaker fields?
        let has_speaker_fields = stats.words_with_speaker > 0;
        validations.push(("diar:speaker_fields".to_string(), true, has_speaker_fields));

        // Subtest 3: What percentage of words have speakers?
        let speaker_coverage = if stats.word_count > 0 {
            stats.words_with_speaker as f64 / stats.word_count as f64
        } else {
            0.0
        };
        let good_coverage = speaker_coverage >= 0.9; // 90% of words should have speakers
        validations.push(("diar:speaker_coverage".to_string(), true, good_coverage));

        // Subtest 4: Are there multiple speakers? (the main diarization test)
        let has_multiple_speakers = stats.unique_speakers.len() >= 2;
        validations.push((
            "diar:multi_speaker".to_string(),
            true,
            has_multiple_speakers,
        ));

        // Legacy "diarize" validation for backwards compatibility (passes if multi-speaker)
        validations.push(("diarize".to_string(), true, has_multiple_speakers));

        eprintln!(
            "[diar] words={}, with_speaker={}, coverage={:.1}%, speakers={:?}",
            stats.word_count,
            stats.words_with_speaker,
            speaker_coverage * 100.0,
            stats.unique_speakers
        );
    }

    // Keyword boosting validation - verify transcript is non-empty and at least one keyword appears
    // This validates the feature doesn't break transcription; keyword presence is a soft check
    if let Some(ref keywords) = combo.keywords {
        let transcript_lower = transcript.to_lowercase();
        let keyword_found = keywords
            .split(',')
            .any(|kw| transcript_lower.contains(kw.trim().to_lowercase().as_str()));
        // Pass if transcript is non-empty and contains at least one keyword
        // (using common words like "the,and,is" makes this likely to pass)
        let passed = !transcript.is_empty() && keyword_found;
        validations.push(("keywords".to_string(), true, passed));
    }

    validations
}

// Embed viewer assets at compile time for versioned uploads
const DETAIL_JS: &str = include_str!("../report-app.js");
const DETAIL_CSS: &str = include_str!("../report-app.css");
const SPEAKER_DIAR_JS: &str = include_str!("../speaker-diarization-app.js");
const SPEAKER_DIAR_CSS: &str = include_str!("../speaker-diarization-app.css");

/// Compute content hash for viewer assets (first 12 chars of hex SHA256)
fn viewer_assets_hash() -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(DETAIL_JS.as_bytes());
    hasher.update(DETAIL_CSS.as_bytes());
    let result = hasher.finalize();
    hex::encode(&result[..6]) // 12 hex chars
}

/// Generate regression viewer HTML that dynamically loads versioned assets
fn render_regression_viewer_html() -> String {
    r##"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Regression Report Viewer</title>
  <style>
    body { font-family: system-ui, sans-serif; margin: 2rem; }
    .loading { color: #666; }
    .error { color: #c00; }
  </style>
</head>
<body>
  <div id="app-root"><p class="loading">Loading report...</p></div>
  <script>
    (async function() {
      const params = new URLSearchParams(window.location.search);
      const reportId = params.get('id');
      if (!reportId) {
        document.getElementById('app-root').innerHTML = '<p class="error">No report ID specified. Use ?id=REPORT_ID</p>';
        return;
      }
      try {
        const jsonUrl = `/regression/${reportId}.json`;
        const resp = await fetch(jsonUrl);
        if (!resp.ok) throw new Error(`Failed to load report: ${resp.status}`);
        const report = await resp.json();

        // Get viewer assets hash from report (or use fallback)
        const hash = report.viewer_assets_hash;
        if (!hash) {
          document.getElementById('app-root').innerHTML = '<p class="error">Report missing viewer_assets_hash</p>';
          return;
        }

        // Store report data for the viewer JS
        window.REGRESSION_REPORT = report;
        window.REPORT_CONFIG = { singleReport: true };

        // Load versioned CSS
        const cssLink = document.createElement('link');
        cssLink.rel = 'stylesheet';
        cssLink.href = `/regression/assets/detail-${hash}.css`;
        document.head.appendChild(cssLink);

        // Load versioned JS
        const script = document.createElement('script');
        script.src = `/regression/assets/detail-${hash}.js`;
        script.defer = true;
        document.body.appendChild(script);
      } catch (err) {
        document.getElementById('app-root').innerHTML = `<p class="error">Error: ${err.message}</p>`;
      }
    })();
  </script>
</body>
</html>
"##.to_string()
}

/// Upload regression report to S3 and update the index
async fn upload_regression_report(report: &RegressionMatrixReport) -> Result<String> {
    let shared_config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(REPORT_REGION))
        .load()
        .await;
    let client = S3Client::new(&shared_config);

    // Upload the report JSON
    let report_key = format!("{}/{}.json", REGRESSION_PREFIX, report.id);
    let report_json = serde_json::to_vec_pretty(report)?;
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(&report_key)
        .body(ByteStream::from(report_json))
        .content_type("application/json")
        .send()
        .await
        .with_context(|| format!("uploading regression report {}", report_key))?;

    // Upload content-addressed viewer assets
    let hash = viewer_assets_hash();
    let assets_prefix = format!("{}/assets", REGRESSION_PREFIX);

    // Upload JS with content hash in filename
    let js_key = format!("{}/detail-{}.js", assets_prefix, hash);
    let _ = client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(&js_key)
        .body(ByteStream::from(DETAIL_JS.as_bytes().to_vec()))
        .content_type("application/javascript")
        .cache_control("public, max-age=31536000, immutable")
        .send()
        .await;

    // Upload CSS with content hash in filename
    let css_key = format!("{}/detail-{}.css", assets_prefix, hash);
    let _ = client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(&css_key)
        .body(ByteStream::from(DETAIL_CSS.as_bytes().to_vec()))
        .content_type("text/css")
        .cache_control("public, max-age=31536000, immutable")
        .send()
        .await;

    println!("[regression] Uploaded viewer assets with hash {}", hash);

    // Upload viewer HTML (bootstrap that loads versioned assets)
    let viewer_html = render_regression_viewer_html();
    let _ = client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(REGRESSION_VIEWER_KEY)
        .body(ByteStream::from(viewer_html.into_bytes()))
        .content_type("text/html")
        .send()
        .await;

    // Load existing index
    let index_key = format!("{}/index.json", REGRESSION_PREFIX);
    let mut index: Vec<RegressionIndexEntry> = match client
        .get_object()
        .bucket(REPORT_BUCKET)
        .key(&index_key)
        .send()
        .await
    {
        Ok(output) => {
            let body = output.body.collect().await?.into_bytes();
            serde_json::from_slice(&body).unwrap_or_default()
        }
        Err(_) => Vec::new(),
    };

    // Add new entry
    index.push(RegressionIndexEntry {
        id: report.id.clone(),
        timestamp: report.timestamp.clone(),
        target: report.target.clone(),
        passed: report.overall_passed,
        summary: report.summary.clone(),
    });

    // Sort by timestamp descending (newest first)
    index.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));

    // Keep only last 100 entries
    index.truncate(100);

    // Upload updated index
    let index_json = serde_json::to_vec_pretty(&index)?;
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(&index_key)
        .body(ByteStream::from(index_json))
        .content_type("application/json")
        .send()
        .await
        .with_context(|| "uploading regression index")?;

    let s3_url = format!("s3://{}/{}", REPORT_BUCKET, report_key);
    Ok(s3_url)
}

/// Download a regression report from S3 by its ID
async fn download_regression_report(id: &str) -> Result<RegressionMatrixReport> {
    let shared_config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(REPORT_REGION))
        .load()
        .await;
    let client = S3Client::new(&shared_config);

    let report_key = format!("{}/{}.json", REGRESSION_PREFIX, id);
    let output = client
        .get_object()
        .bucket(REPORT_BUCKET)
        .key(&report_key)
        .send()
        .await
        .with_context(|| format!("downloading regression report {}", id))?;

    let body = output.body.collect().await?.into_bytes();
    let report: RegressionMatrixReport = serde_json::from_slice(&body)
        .with_context(|| format!("parsing regression report {}", id))?;

    Ok(report)
}

/// Upload a run-level regression report to S3
async fn upload_regression_run_report(report: &RegressionRunReport) -> Result<String> {
    let shared_config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(REPORT_REGION))
        .load()
        .await;
    let client = S3Client::new(&shared_config);

    // Upload the report JSON with "run_" prefix to distinguish from per-target reports
    let report_key = format!("{}/run_{}.json", REGRESSION_PREFIX, report.id);
    let report_json = serde_json::to_vec_pretty(report)?;
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(&report_key)
        .body(ByteStream::from(report_json))
        .content_type("application/json")
        .send()
        .await
        .with_context(|| format!("uploading regression run report {}", report_key))?;

    let s3_url = format!("s3://{}/{}", REPORT_BUCKET, report_key);
    Ok(s3_url)
}

/// Download a run-level regression report from S3 by its ID
async fn download_regression_run_report(id: &str) -> Result<RegressionRunReport> {
    let shared_config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(REPORT_REGION))
        .load()
        .await;
    let client = S3Client::new(&shared_config);

    let report_key = format!("{}/run_{}.json", REGRESSION_PREFIX, id);
    let output = client
        .get_object()
        .bucket(REPORT_BUCKET)
        .key(&report_key)
        .send()
        .await
        .with_context(|| format!("downloading regression run report {}", id))?;

    let body = output.body.collect().await?.into_bytes();
    let report: RegressionRunReport = serde_json::from_slice(&body)
        .with_context(|| format!("parsing regression run report {}", id))?;

    Ok(report)
}

/// Download heat.pcm from S3 for WSS diarization tests
async fn download_heat_pcm_from_s3() -> Result<Vec<u8>> {
    const TESTDATA_BUCKET: &str = "asr-load";
    const HEAT_PCM_KEY: &str = "features/heat.pcm";

    let shared_config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .load()
        .await;
    let client = S3Client::new(&shared_config);

    let output = client
        .get_object()
        .bucket(TESTDATA_BUCKET)
        .key(HEAT_PCM_KEY)
        .send()
        .await
        .with_context(|| format!("downloading s3://{}/{}", TESTDATA_BUCKET, HEAT_PCM_KEY))?;

    let body = output.body.collect().await?.into_bytes();
    Ok(body.to_vec())
}

/// Compare current report against baseline and identify regressions
fn compare_regression_reports(
    current: &RegressionMatrixReport,
    baseline: &RegressionMatrixReport,
) -> RegressionComparison {
    let mut regressions = Vec::new();
    let mut improvements = Vec::new();
    let mut matching_failures = Vec::new();

    // Build a map of baseline results by (combination_name, language) key
    let baseline_map: HashMap<(String, String), &FeatureCombinationResult> = baseline
        .results
        .iter()
        .map(|r| ((r.combination.name.clone(), r.language.clone()), r))
        .collect();

    // Compare each combination × language
    for current_result in &current.results {
        let combo_name = &current_result.combination.name;
        let lang = &current_result.language;
        let key = (combo_name.clone(), lang.clone());
        let label = format!("{}/{}", combo_name, lang);

        if let Some(baseline_result) = baseline_map.get(&key) {
            // Check for regressions
            if baseline_result.passed && !current_result.passed {
                regressions.push(format!(
                    "{}: was PASS, now FAIL ({})",
                    label,
                    current_result
                        .errors
                        .first()
                        .unwrap_or(&"unknown error".to_string())
                ));
            }
            // Check for improvements
            if !baseline_result.passed && current_result.passed {
                improvements.push(format!("{}: was FAIL, now PASS", label));
            }
            // Check for matching failures (both failed with same pass status)
            if !baseline_result.passed && !current_result.passed {
                matching_failures.push(format!("{}: consistently FAIL", label));
            }
            // Check for feature validation regressions
            for current_fv in &current_result.feature_validations {
                if let Some(baseline_fv) = baseline_result
                    .feature_validations
                    .iter()
                    .find(|fv| fv.feature == current_fv.feature)
                {
                    if baseline_fv.passed && !current_fv.passed {
                        regressions.push(format!(
                            "{}/{}: feature validation regressed ({:.0}% -> {:.0}%)",
                            label,
                            current_fv.feature,
                            baseline_fv.pass_rate * 100.0,
                            current_fv.pass_rate * 100.0
                        ));
                    }
                    if !baseline_fv.passed && current_fv.passed {
                        improvements.push(format!(
                            "{}/{}: feature validation improved ({:.0}% -> {:.0}%)",
                            label,
                            current_fv.feature,
                            baseline_fv.pass_rate * 100.0,
                            current_fv.pass_rate * 100.0
                        ));
                    }
                }
            }
            // Check for significant edit distance regression (>20% increase)
            if baseline_result.edit_distance_mean > 0.0 {
                let pct_change = (current_result.edit_distance_mean
                    - baseline_result.edit_distance_mean)
                    / baseline_result.edit_distance_mean;
                if pct_change > 0.2 {
                    regressions.push(format!(
                        "{}: edit distance regressed ({:.2} -> {:.2}, +{:.0}%)",
                        label,
                        baseline_result.edit_distance_mean,
                        current_result.edit_distance_mean,
                        pct_change * 100.0
                    ));
                } else if pct_change < -0.2 {
                    improvements.push(format!(
                        "{}: edit distance improved ({:.2} -> {:.2}, {:.0}%)",
                        label,
                        baseline_result.edit_distance_mean,
                        current_result.edit_distance_mean,
                        pct_change * 100.0
                    ));
                }
            }
        } else {
            // Combination/language not in baseline (new test)
            if !current_result.passed {
                regressions.push(format!("{}: new test set FAILED", label));
            }
        }
    }

    let comparison_passed = regressions.is_empty();
    // Test is "sound" if no regressions and no improvements (results are exactly the same)
    let is_sound = regressions.is_empty() && improvements.is_empty();

    RegressionComparison {
        baseline_id: baseline.id.clone(),
        baseline_passed: baseline.overall_passed,
        current_passed: current.overall_passed,
        regressions,
        improvements,
        matching_failures,
        comparison_passed,
        is_sound,
    }
}

fn record_backend_metric(
    backend_label: Option<&str>,
    target_url: &str,
    ok: bool,
    audio_ms: Option<u128>,
    latency_ms: Option<u128>,
    edit_distance: Option<usize>,
) {
    // Use backend label if present, otherwise extract host from target URL
    let label = backend_label.map(|s| s.to_string()).unwrap_or_else(|| {
        // Extract host from URL for grouping
        url_crate::Url::parse(target_url)
            .ok()
            .and_then(|u| u.host_str().map(|h| h.to_string()))
            .unwrap_or_else(|| target_url.to_string())
    });
    if let Ok(mut tracker) = get_backend_tracker().lock() {
        let stats = tracker.entry(label).or_default();
        stats.requests += 1;
        if ok {
            stats.ok += 1;
        } else {
            stats.fail += 1;
        }
        if let Some(a) = audio_ms {
            stats.audio_ms = stats.audio_ms.saturating_add(a);
        }
        if let Some(l) = latency_ms {
            stats.latency_sum_ms = stats.latency_sum_ms.saturating_add(l);
            stats.latency_count += 1;
            // Track min
            stats.latency_min_ms = Some(match stats.latency_min_ms {
                Some(cur) => cur.min(l),
                None => l,
            });
            // Track max
            stats.latency_max_ms = Some(match stats.latency_max_ms {
                Some(cur) => cur.max(l),
                None => l,
            });
        }
        if let Some(ed) = edit_distance {
            stats.edit_sum = stats.edit_sum.saturating_add(ed as u128);
            stats.edit_count += 1;
        }
    }
}

fn print_backend_summary() {
    if let Ok(tracker) = get_backend_tracker().lock() {
        if tracker.is_empty() {
            return;
        }
        println!("\n=== Per-Backend Metrics ===");

        let mut backends: Vec<_> = tracker.iter().collect();
        backends.sort_by(|a, b| b.1.requests.cmp(&a.1.requests));

        // Collect stats for delta comparison
        let mut backend_stats: Vec<(String, f64, f64, f64)> = Vec::new(); // (label, throughput, mean_ttfb, avg_edit)

        for (label, stats) in &backends {
            println!("\n--- {} ---", label);
            println!(
                "  Requests: {} (OK: {}, Fail: {})",
                stats.requests, stats.ok, stats.fail
            );

            // Throughput (RTFx)
            let throughput = if stats.latency_sum_ms > 0 && stats.audio_ms > 0 {
                let t = (stats.audio_ms as f64 / 1000.0) / (stats.latency_sum_ms as f64 / 1000.0);
                println!("  Throughput (RTFx): {:.2}", t);
                t
            } else {
                0.0
            };

            // TTFB min/max/mean
            let mean_ttfb = if stats.latency_count > 0 {
                let mean = stats.latency_sum_ms as f64 / stats.latency_count as f64;
                let min_s = stats
                    .latency_min_ms
                    .map(|v| v.to_string())
                    .unwrap_or("-".to_string());
                let max_s = stats
                    .latency_max_ms
                    .map(|v| v.to_string())
                    .unwrap_or("-".to_string());
                println!(
                    "  TTFB (ms): min={}, max={}, mean={:.2}",
                    min_s, max_s, mean
                );
                mean
            } else {
                println!("  TTFB (ms): insufficient data");
                0.0
            };

            // Average edit distance
            let avg_edit = if stats.edit_count > 0 {
                let e = stats.edit_sum as f64 / stats.edit_count as f64;
                println!("  Avg Edit Distance: {:.2} (n={})", e, stats.edit_count);
                e
            } else {
                0.0
            };

            if stats.ok > 0 {
                backend_stats.push((label.to_string(), throughput, mean_ttfb, avg_edit));
            }
        }

        // Delta comparison section
        if backend_stats.len() >= 2 {
            println!("\n=== Backend Comparison (Delta) ===");
            // Sort by throughput descending to find best
            backend_stats
                .sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

            let (best_label, best_throughput, best_ttfb, best_edit) = &backend_stats[0];
            println!(
                "Best throughput: {} ({:.2} RTFx)",
                best_label, best_throughput
            );

            for (label, throughput, ttfb, edit) in &backend_stats[1..] {
                let throughput_delta = throughput - best_throughput;
                let throughput_pct = if *best_throughput > 0.0 {
                    (throughput_delta / best_throughput) * 100.0
                } else {
                    0.0
                };
                let ttfb_delta = ttfb - best_ttfb;
                let ttfb_pct = if *best_ttfb > 0.0 {
                    (ttfb_delta / best_ttfb) * 100.0
                } else {
                    0.0
                };
                let edit_delta = edit - best_edit;

                println!("\n{} vs {}:", label, best_label);
                println!(
                    "  Throughput: {:+.2} RTFx ({:+.1}%)",
                    throughput_delta, throughput_pct
                );
                println!("  TTFB: {:+.2} ms ({:+.1}%)", ttfb_delta, ttfb_pct);
                if *edit > 0.0 || *best_edit > 0.0 {
                    println!("  Edit Distance: {:+.2}", edit_delta);
                }
            }
        }

        println!();
    }
}

macro_rules! println {
    ($($arg:tt)*) => {
        if !crate::QUIET.load(std::sync::atomic::Ordering::Relaxed) {
            ::std::println!($($arg)*);
        }
    };
}

macro_rules! eprintln {
    ($($arg:tt)*) => {
        if !crate::QUIET.load(std::sync::atomic::Ordering::Relaxed) {
            ::std::eprintln!($($arg)*);
        }
    };
}

const WARMUP_REQUESTS_PER_THREAD: usize = 10;
const LINEAR_PCM_RATE: u32 = 16_000;
const REPORT_BUCKET: &str = "gated-cdn-main-originbucket-xmzkahjce5iz";
const REPORT_REGION: &str = "us-east-1";
const REPORT_PREFIX: &str = "reports";
const REGRESSION_PREFIX: &str = "regression";
const REGRESSION_VIEWER_KEY: &str = "regression/viewer.html";
const MANIFEST_KEY: &str = "reports/manifest.json";
const INDEX_KEY: &str = "index.html";
const SPEAKER_DIAR_PREFIX: &str = "speaker-diarization";
const SPEAKER_DIAR_MANIFEST_KEY: &str = "speaker-diarization/manifest.json";
const SPEAKER_DIAR_INDEX_KEY: &str = "speaker-diarization/index.html";
const SPEAKER_DIAR_JS_KEY: &str = "speaker-diarization/speaker-diarization-app.js";
const SPEAKER_DIAR_CSS_KEY: &str = "speaker-diarization/speaker-diarization-app.css";
const SPEAKER_DIAR_AUDIO_PREFIX: &str = "speaker-diarization/audio";
const FEATURE_TESTS_PREFIX: &str = "feature-tests";
const FEATURE_TESTS_MANIFEST_KEY: &str = "feature-tests/manifest.json";
const FEATURE_DASHBOARD_HTML_KEY: &str = "feature-tests.html";
const FEATURE_DASHBOARD_JS_KEY: &str = "feature-tests/feature-dashboard.js";
const FEATURE_DASHBOARD_CSS_KEY: &str = "feature-tests/feature-dashboard.css";
const THROUGHPUT_ROLLING_WINDOW_S: u64 = 10;
// Send a small overshoot per thread to keep load steady while measurements stop at the target.
const LOAD_OVERSHOOT_RATIO: f64 = 0.15;

// WebSocket (for nemo-asr /listen/v1)
use futures_util::SinkExt as _; // for ws_stream.send()
use futures_util::StreamExt as _; // for ws stream next()
use native_tls::TlsConnector as NativeTlsConnector;
use tokio_tungstenite::{Connector, connect_async, connect_async_tls_with_config};
use tungstenite::{Message as WsMessage, client::IntoClientRequest};

#[derive(Parser, Debug, Clone)]
#[command(
    name = "asr-load",
    version,
    about = "ASR load tester with concurrency or duration ramp"
)]
struct Opts {
    /// When set, force plain HTTP and append this port to the target host (HTTP/1.1 unless overridden with --h2).
    ///
    /// If --url is provided, use the same host/path from --url but change the
    /// scheme to http and add :<port>. Otherwise, fall back to hostname/api+path
    /// resolution with http and :<port> (default host 127.0.0.1).
    #[arg(long)]
    port: Option<u16>,
    /// Full URL override(s) (e.g. https://api.example.com/v1/listen). Accepts multiple values (run in parallel); env API may contain a comma-separated list.
    #[arg(long = "url", env = "API", value_delimiter = ',', num_args = 1..)]
    url: Option<Vec<String>>,

    /// Base API, e.g. https://api.example.com
    #[arg(long, default_value = "https://api.example.com")]
    api: String,

    /// Override hostname only (uses https://<hostname>)
    #[arg(long)]
    hostname: Option<String>,

    /// Request path (joined to --api), e.g. /v1/listen or /v1/listen/websocket
    #[arg(long, default_value = "/v1/listen")]
    path: String,

    /// Language query parameter(s) to append (Deepgram-style)
    #[arg(long = "language", default_value = "en_US", value_delimiter = ',', num_args = 1..)]
    languages: Vec<String>,

    /// Model query parameter to append (Deepgram-style)
    #[arg(long)]
    model: Option<String>,

    /// Bearer token
    #[arg(long, env = "TOKEN")]
    token: Option<String>,

    /// Directory/directories of audio files to send (space/comma-separated or repeated --dir)
    #[arg(long, value_delimiter = ',', num_args = 1..)]
    dir: Option<Vec<PathBuf>>,

    /// Single audio file to send (alternative to --dir)
    #[arg(long)]
    file: Option<PathBuf>,

    /// Optional directory containing matching linear PCM (.s16le/.s32le) files for duration accounting
    #[arg(long)]
    s16le_dir: Option<PathBuf>,

    /// Sample rate for linear PCM duration calculation
    #[arg(long, default_value_t = 16_000)]
    s16le_rate: u32,

    /// Bytes per sample for linear PCM duration calculation (2=linear16, 4=linear32)
    #[arg(long, default_value_t = 2)]
    s16le_bps: u32,

    /// Start concurrency (workers)
    #[arg(long, default_value_t = 100)]
    start: usize,

    /// End concurrency (workers)
    #[arg(long, default_value_t = 2000)]
    end: usize,

    /// Completed requests per thread per stage
    #[arg(long, default_value_t = 2000)]
    target: usize,

    /// Output CSV path for stage metrics
    #[arg(long)]
    csv: Option<PathBuf>,

    /// Output path for report JSON (writes locally; use --publish-report to upload to S3/UI)
    #[arg(long, short = 'o')]
    output: Option<PathBuf>,

    /// Upload report JSON/assets to S3/dashboard after the run
    #[arg(long)]
    publish_report: bool,

    /// Optional path to labels JSON (e.g., ../asr-api/testdata/harvard.json)
    #[arg(long = "json")]
    labels_json: Option<PathBuf>,

    /// Use HTTP/2 prior knowledge (h2c) for http:// targets (default HTTP/1.1)
    #[arg(long, conflicts_with_all = ["h1", "h2", "h3"])]
    h2c: bool,

    /// Force HTTP/1.1 (overrides ALPN and HTTP/2/3 selection for HTTP targets)
    #[arg(long, conflicts_with_all = ["h2", "h2c", "h3"])]
    h1: bool,

    /// Force HTTP/2 (h2c for http:// targets; ALPN for https:// targets)
    #[arg(long, conflicts_with_all = ["h1", "h3"])]
    h2: bool,

    /// Force HTTP/3/QUIC (https:// targets only)
    #[arg(long, conflicts_with_all = ["h1", "h2", "h2c"])]
    h3: bool,

    // Always verbose and log failures now; flags removed
    /// Test strategy: concurrency (default), duration, turns, deepgram-compat, or deepgram-csv-compat
    #[arg(long, value_enum, default_value_t = Strategy::Concurrency)]
    strategy: Strategy,

    /// Min duration in seconds for duration strategy
    #[arg(long, default_value_t = 5u64)]
    min_dur_s: u64,

    /// Max duration in seconds for duration strategy
    #[arg(long, default_value_t = 60u64)]
    max_dur_s: u64,

    /// Start duration in seconds for duration ramp (overrides --min-dur-s when set)
    #[arg(long)]
    dur_start_s: Option<u64>,

    /// Duration increment in seconds for duration ramp (e.g. 10 => 120,130,140...)
    #[arg(long)]
    dur_increment_s: Option<u64>,

    /// Max duration in seconds for duration ramp (overrides --max-dur-s when set)
    #[arg(long)]
    dur_max_s: Option<u64>,

    /// Silence padding in milliseconds inserted between joined segments in duration/turns strategies
    #[arg(long, default_value_t = 0u64)]
    join_silence_ms: u64,

    /// Override upload format for synthesized duration payloads.
    /// Currently supported: mp3 (transcoded from linear PCM via ffmpeg).
    #[arg(long = "format", value_enum)]
    format: Option<UploadFormat>,

    /// MP3 bitrate (kbps) used when --format mp3 is enabled
    #[arg(
        long,
        default_value_t = 256u32,
        value_parser = clap::value_parser!(u32).range(8..=320)
    )]
    mp3_bitrate_kbps: u32,

    /// Chunk size in milliseconds for streaming audio
    #[arg(long)]
    chunk_ms: Option<u64>,

    /// Gap/silence duration in milliseconds between audio clips for WebSocket streaming (default 2000ms)
    #[arg(long, default_value_t = 2000)]
    gap_ms: u64,

    /// Callback URL to request async results (?callback= is appended for HTTP targets)
    #[arg(long)]
    callback: Option<String>,

    /// Callback HTTP method (?callback_method=, default POST)
    #[arg(long, default_value = "POST")]
    callback_method: String,

    /// Request diarization (appends diarize=true for HTTP/WS targets)
    #[arg(long)]
    diarize: bool,

    /// Number of speakers to auto-select for duration/turns tests.
    /// Duration keeps the canonical female_salford_uk baseline as speaker 0;
    /// turns selects only from testdata/linear16/speakers.
    #[arg(long, default_value_t = 1usize)]
    speakers: usize,

    /// Total number of synthesized speaker turns for turns strategy payloads.
    /// Each turn duration is randomized between --turn-min-s and --turn-max-s.
    #[arg(long)]
    turns: Option<usize>,

    /// Minimum speech duration per synthesized turn in seconds (rounded to full sentences).
    #[arg(long, default_value_t = 3.0)]
    turn_min_s: f64,

    /// Maximum speech duration per synthesized turn in seconds (rounded to full sentences).
    #[arg(long, default_value_t = 8.0)]
    turn_max_s: f64,

    /// Deterministic RNG seed for synthesized turn variation.
    #[arg(long, default_value_t = 1u64)]
    seed: u64,

    /// Enable interim results for WebSocket streaming (appends interim_results=true)
    /// Enable interim results for WebSocket streaming (appends interim_results=true)
    #[arg(long)]
    interim: bool,

    /// Request timestamps (appends timestamps=true for HTTP/WS targets; implied by --diarize)
    #[arg(long)]
    timestamps: bool,

    /// Enable smart formatting (auto-capitalize after sentences)
    #[arg(long)]
    smart_format: bool,

    /// Disable punctuation in output
    #[arg(long)]
    no_punctuate: bool,

    /// Enable numeral conversion (e.g., "twenty three" -> "23")
    #[arg(long)]
    numerals: bool,

    /// Enable language detection (returns detected_language in response)
    #[arg(long)]
    detect_language: bool,

    /// Start a local callback listener (e.g., 0.0.0.0:9000) to capture callbacks; defaults callback URL when set
    #[arg(long)]
    callback_listen: Option<String>,

    /// Seconds to wait after the run for callbacks when --callback-listen is set
    #[arg(long, default_value_t = 5u64)]
    callback_wait_s: u64,

    // WS streaming always uses real-time cadence at --chunk_ms (default 40ms).
    /// Rolling average window in seconds for periodic metrics
    #[arg(long, default_value_t = 10u64)]
    avg_window_s: u64,

    /// Print a copy-pastable curl command for HTTPS uploads (first payload, current headers)
    #[arg(long)]
    curl: bool,

    /// If set, mimic curl defaults: Accept */*, omit Content-Type (UA defaults to curl/7.81.0)
    #[arg(long)]
    curl_compat: bool,

    /// Override User-Agent header
    #[arg(long)]
    user_agent: Option<String>,

    /// Override Accept header (default application/x-ndjson unless --curl-compat)
    #[arg(long)]
    accept: Option<String>,

    /// Override Content-Type header (default application/octet-stream unless --curl-compat)
    #[arg(long)]
    content_type: Option<String>,

    /// Benchmark mode: process each input once, in order, with concurrency=1 and target=len(inputs)
    #[arg(long)]
    benchmark: bool,

    /// Run warmup requests before measurement (prewarm + per-worker warmup)
    #[arg(long)]
    warmup: bool,

    /// Enable Deepgram integration.
    /// For turns strategy, this adds an automatic Deepgram comparison run.
    /// deepgram-compat and deepgram-csv-compat always run a Deepgram comparison target.
    #[arg(long = "deepgram")]
    deepgram: bool,

    /// Deepgram API token used for turns/deepgram-compat/deepgram-csv-compat comparison runs (falls back to --token when omitted)
    #[arg(long, env = "DEEPGRAM_TOKEN")]
    deepgram_token: Option<String>,

    /// Verbose output: print HTTP/WS responses and intermediate parts
    #[arg(short = 'v', long = "verbose")]
    verbose: bool,

    /// Pretty-print JSON bodies when verbose output is enabled
    #[arg(long = "pretty")]
    pretty: bool,

    /// Suppress intermediate output; only print final results
    /// Alias: --silent
    #[arg(long, visible_alias = "silent")]
    quiet: bool,

    /// Total window in seconds to aggregate streaming transcript for edit distance (WS only)
    #[arg(long, default_value_t = 60u64)]
    window_s: u64,

    /// Realtime factor for WebSocket streaming (default 10 = 10x realtime, higher = faster)
    #[arg(long, default_value_t = 10)]
    rtf: u64,

    /// Merge chart data across languages per host (single legend entry per host)
    #[arg(long)]
    merge: bool,

    /// Disable traceroute to target hosts (traceroute runs by default)
    #[arg(long = "no-traceroute")]
    no_traceroute: bool,

    /// When set, reuse the first clip seen for each format for all subsequent requests
    #[arg(long)]
    single: bool,

    /// PII redaction type(s) to request (pii, pci, numbers, all). Can be specified multiple times.
    #[arg(long = "redact", value_delimiter = ',', num_args = 0..)]
    redact: Vec<String>,

    /// Keywords to boost (comma-separated list, e.g., "SaveSpace,MyCompany")
    #[arg(long)]
    keywords: Option<String>,

    /// Keyword boost strength (default 3.0)
    #[arg(long, default_value_t = 3.0)]
    keyword_boost: f64,

    /// PCM decode mode: send audio to media-api and validate PCM response (instead of STT).
    /// Output format is derived from folder name (e.g., linear16_48 -> 16-bit 48kHz).
    #[arg(long)]
    pcm: bool,

    /// Publish feature test results from directory to S3
    #[arg(long)]
    publish_feature_tests: Option<PathBuf>,
    /// Sync only the dashboard files (JS/CSS/HTML) to S3 without publishing test results
    #[arg(long)]
    sync_dashboard_only: bool,
    /// Run regression test suite: tests multiple API feature combinations and generates a report
    #[arg(long)]
    regression: bool,

    /// Maximum number of files to test per feature combination in regression mode (default: 100)
    #[arg(long, default_value = "100")]
    regression_files: usize,

    /// Maximum concurrent threads for regression testing (default: 100)
    #[arg(long, default_value = "100")]
    regression_threads: usize,

    /// Maximum concurrent WebSocket connections for regression testing (default: 1)
    #[arg(long, default_value = "1")]
    regression_wss_threads: usize,

    /// Compare against a baseline regression report (UUID from S3)
    #[arg(long)]
    regression_baseline: Option<String>,

    /// Protocols to test in regression mode (comma-separated: https,wss). Default: test both.
    #[arg(long, value_delimiter = ',', num_args = 1..)]
    protos: Option<Vec<String>>,

    /// Run Deepgram SDK API compatibility tests
    #[arg(long)]
    test_deepgram_sdk: bool,

    /// Deepgram host URL for SDK tests and turns/deepgram-compat/deepgram-csv-compat comparison runs
    #[arg(long)]
    deepgram_host: Option<String>,

    /// Capture Redis usage stream entries during the run and attach them to the JSON report/dashboard.
    #[arg(long, env = "ASR_LOAD_REDIS_URL")]
    redis_url: Option<String>,

    /// Redis stream key to read when --redis-url is set.
    #[arg(long, default_value = "usage:stream")]
    redis_stream: String,

    /// Optional org_id filter applied to captured Redis usage entries.
    #[arg(long)]
    redis_org_id: Option<String>,

    /// Maximum number of Redis usage entries to embed in the report per target.
    #[arg(long, default_value_t = 200usize)]
    redis_max_entries: usize,

    /// Dangerous: issue FLUSHALL against the configured local Redis before the run starts.
    #[arg(long)]
    redis_flushall_before_run: bool,

    /// Capture Postgres stt_request_metrics rows during the run and attach them to the JSON report/dashboard.
    #[arg(long, env = "ASR_LOAD_USAGE_DB_URL")]
    usage_db_url: Option<String>,

    /// Optional org_id filter applied to captured Postgres usage rows.
    #[arg(long)]
    usage_db_org_id: Option<String>,

    /// Maximum number of Postgres usage rows to embed in the report per target.
    #[arg(long, default_value_t = 200usize)]
    usage_db_max_rows: usize,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum Strategy {
    Concurrency,
    Duration,
    Turns,
    DeepgramCompat,
    DeepgramCsvCompat,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum UploadFormat {
    Mp3,
}

impl UploadFormat {
    fn as_str(self) -> &'static str {
        match self {
            UploadFormat::Mp3 => "mp3",
        }
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum HttpVersion {
    Auto,
    Http1,
    Http2,
    Http3,
}

const DEFAULT_CURL_UA: &str = "curl/7.81.0";

impl HttpVersion {
    fn from_opts(o: &Opts) -> Self {
        if o.h1 {
            HttpVersion::Http1
        } else if o.h3 {
            HttpVersion::Http3
        } else if o.h2 || o.h2c {
            HttpVersion::Http2
        } else {
            HttpVersion::Auto
        }
    }
}

#[derive(Debug, Clone)]
struct HeadersSpec {
    user_agent: Option<String>,
    accept: Option<String>,
    content_type: Option<String>,
    verbose: bool,
    pretty: bool,
}

impl HeadersSpec {
    fn from_opts(o: &Opts) -> Self {
        // curl compatibility: UA + Accept */* and omit Content-Type
        let ua = if let Some(u) = o.user_agent.clone() {
            Some(u)
        } else {
            Some(DEFAULT_CURL_UA.to_string())
        };

        let accept = if let Some(a) = o.accept.clone() {
            Some(a)
        } else if o.curl_compat {
            Some("*/*".to_string())
        } else {
            Some("application/x-ndjson".to_string())
        };

        let content_type = if let Some(ct) = o.content_type.clone() {
            Some(ct)
        } else if o.curl_compat {
            // mimic curl --data-binary default: omit Content-Type
            None
        } else {
            Some("application/octet-stream".to_string())
        };

        Self {
            user_agent: ua,
            accept,
            content_type,
            verbose: o.verbose,
            pretty: o.pretty,
        }
    }
}

#[derive(Debug, Clone)]
struct AudioPayload {
    name: String,
    bytes: Bytes,
    duration_ms: u64,
    expected: Option<String>,
    /// Individual expected parts (one per file/segment) for sentence-level highlighting
    expected_parts: Vec<String>,
    /// Ground-truth speaker turns for synthetic joined payloads (duration/turns strategies).
    expected_speaker_turns: Vec<ExpectedSpeakerTurn>,
    source_dir: Option<PathBuf>,
    fetch_path: Option<String>,
    pcm_bits_per_sample: Option<u16>,
    pcm_sample_rate: Option<u32>,
}

#[derive(Debug, Clone)]
struct PayloadSource {
    all: Vec<AudioPayload>,
    per_dir: Vec<Vec<AudioPayload>>,
    interleaved: Vec<AudioPayload>,
}

impl PayloadSource {
    fn from_per_dir(per_dir: Vec<Vec<AudioPayload>>) -> Self {
        let all: Vec<AudioPayload> = per_dir.iter().flatten().cloned().collect();
        let interleaved = interleave_payloads(&per_dir);
        Self {
            all,
            per_dir,
            interleaved,
        }
    }

    fn len(&self) -> usize {
        self.all.len()
    }

    fn dir_count(&self) -> usize {
        self.per_dir.len()
    }

    fn is_multi_dir(&self) -> bool {
        self.dir_count() > 1
    }

    fn first(&self) -> Option<&AudioPayload> {
        self.interleaved.first().or_else(|| self.all.first())
    }
}

/// Generate a silence AudioPayload of the specified duration (16-bit PCM at 16kHz)
fn generate_silence(duration_ms: u64) -> AudioPayload {
    // 16kHz, 16-bit mono = 32000 bytes per second
    let bytes_per_second = 32000u64;
    let num_bytes = (duration_ms * bytes_per_second / 1000) as usize;
    // Round to even number of bytes (16-bit samples)
    let num_bytes = num_bytes & !1;
    let silence_bytes = vec![0u8; num_bytes];
    AudioPayload {
        name: format!("silence_{}ms", duration_ms),
        bytes: Bytes::from(silence_bytes),
        duration_ms,
        expected: None,
        expected_parts: Vec::new(),
        expected_speaker_turns: Vec::new(),
        source_dir: None,
        fetch_path: None,
        pcm_bits_per_sample: Some(16),
        pcm_sample_rate: Some(16000),
    }
}

fn select_single_per_format(source: PayloadSource) -> PayloadSource {
    let mut first_by_format: HashMap<String, AudioPayload> = HashMap::new();
    let mut format_order: Vec<String> = Vec::new();

    for p in source.interleaved.iter() {
        let fmt = infer_format_from_payload(p).unwrap_or_else(|| "unknown".to_string());
        if is_silence_name(&p.name) {
            continue;
        }
        if !first_by_format.contains_key(&fmt) {
            format_order.push(fmt.clone());
            first_by_format.insert(fmt, p.clone());
        }
    }

    if first_by_format.is_empty() {
        return source;
    }

    let mut selected: Vec<String> = Vec::new();
    let mut per_dir: Vec<Vec<AudioPayload>> = Vec::new();
    for dir in source.per_dir.into_iter() {
        let mut keep: Vec<AudioPayload> = Vec::new();
        for p in dir.into_iter() {
            let fmt = infer_format_from_payload(&p).unwrap_or_else(|| "unknown".to_string());
            if let Some(sel) = first_by_format.get(&fmt) {
                if payload_identity(&p) == payload_identity(sel) {
                    keep.push(p);
                }
            }
        }
        if !keep.is_empty() {
            per_dir.push(keep);
        }
    }

    if per_dir.is_empty() {
        let mut collapsed: Vec<AudioPayload> = Vec::new();
        for fmt in format_order.iter() {
            if let Some(p) = first_by_format.get(fmt) {
                selected.push(format!("{} ({})", p.name, fmt));
                collapsed.push(p.clone());
            }
        }
        if !selected.is_empty() {
            println!(
                "[single] Using first payload per format: {}",
                selected.join(", ")
            );
        }
        return PayloadSource::from_per_dir(vec![collapsed]);
    }

    for fmt in format_order.iter() {
        if let Some(p) = first_by_format.get(fmt) {
            selected.push(format!("{} ({})", p.name, fmt));
        }
    }
    if !selected.is_empty() {
        println!(
            "[single] Using first payload per format: {}",
            selected.join(", ")
        );
    }

    PayloadSource::from_per_dir(per_dir)
}

#[derive(Clone)]
struct FetchConfig {
    base_url: String,
}

impl FetchConfig {
    fn url_for(&self, payload: &AudioPayload) -> Option<String> {
        payload
            .fetch_path
            .as_ref()
            .map(|p| format!("{}{}", self.base_url, p))
    }
}

fn is_fetch_url_endpoint(url: &str) -> bool {
    url_crate::Url::parse(url)
        .ok()
        .map(|u| {
            let path = u.path().trim_end_matches('/');
            matches!(path, "/v1/listen/url" | "/v1/listen/media/url")
        })
        .unwrap_or(false)
}

struct StaticServerHandle {
    shutdown: Option<oneshot::Sender<()>>,
    addr: SocketAddr,
}

impl StaticServerHandle {
    fn stop(self) {
        if let Some(tx) = self.shutdown {
            let _ = tx.send(());
        }
    }
}

#[derive(Clone)]
struct StaticAsset {
    bytes: Bytes,
    content_type: String,
}

type PayloadKey = (Option<PathBuf>, String, usize);

fn payload_identity(p: &AudioPayload) -> PayloadKey {
    (p.source_dir.clone(), p.name.clone(), p.bytes.len())
}

fn payload_label(p: &AudioPayload) -> String {
    if let Some(dir) = p.source_dir.as_ref() {
        return dir.join(&p.name).display().to_string();
    }
    p.name.clone()
}

fn is_dur_dir(path: &Path) -> bool {
    path.components().any(|c| {
        if let Component::Normal(part) = c {
            return part
                .to_str()
                .map(|s| s.eq_ignore_ascii_case("dur"))
                .unwrap_or(false);
        }
        false
    })
}

fn payload_in_dur_dir(p: &AudioPayload) -> bool {
    p.source_dir.as_deref().map(is_dur_dir).unwrap_or(false)
}

fn guess_content_type(name: &str) -> String {
    let lower = name.to_ascii_lowercase();
    if lower.ends_with(".wav") {
        "audio/wav".to_string()
    } else if lower.ends_with(".mp3") {
        "audio/mpeg".to_string()
    } else if lower.ends_with(".flac") {
        "audio/flac".to_string()
    } else if lower.ends_with(".ogg") {
        "audio/ogg".to_string()
    } else {
        "application/octet-stream".to_string()
    }
}

fn apply_fetch_paths(list: &mut [AudioPayload], path_map: &HashMap<PayloadKey, String>) {
    for p in list.iter_mut() {
        if let Some(path) = path_map.get(&payload_identity(p)) {
            p.fetch_path = Some(path.clone());
        }
    }
}

fn attach_fetch_paths(payloads: &mut PayloadSource) -> HashMap<String, StaticAsset> {
    let mut assets: HashMap<String, StaticAsset> = HashMap::new();
    let mut path_map: HashMap<PayloadKey, String> = HashMap::new();

    for (idx, p) in payloads.all.iter_mut().enumerate() {
        let path = format!("/payload/{}", idx);
        path_map.insert(payload_identity(p), path.clone());
        p.fetch_path = Some(path.clone());
        assets.insert(
            path,
            StaticAsset {
                bytes: p.bytes.clone(),
                content_type: guess_content_type(&p.name),
            },
        );
    }

    for dir in payloads.per_dir.iter_mut() {
        apply_fetch_paths(dir, &path_map);
    }
    apply_fetch_paths(&mut payloads.interleaved, &path_map);

    assets
}

async fn start_static_server(
    payloads: &mut PayloadSource,
) -> Result<(FetchConfig, StaticServerHandle)> {
    let assets = attach_fetch_paths(payloads);
    if assets.is_empty() {
        return Err(anyhow!("No payloads available for static fetch server"));
    }
    let shared = Arc::new(assets);
    let listener = std::net::TcpListener::bind(("0.0.0.0", 0))
        .with_context(|| "binding static server for fetch endpoints")?;
    let addr = listener.local_addr()?;
    let client_base = format!("http://127.0.0.1:{}", addr.port());
    let make_svc = make_service_fn(move |_| {
        let assets = shared.clone();
        async move {
            Ok::<_, Infallible>(service_fn(move |req: HyperRequest<HyperBody>| {
                let assets = assets.clone();
                async move {
                    if req.method() != HyperMethod::GET {
                        let resp = HyperResponse::builder()
                            .status(StatusCode::METHOD_NOT_ALLOWED)
                            .body(HyperBody::from("only GET supported"))
                            .unwrap();
                        return Ok::<_, Infallible>(resp);
                    }
                    let path = req.uri().path().to_string();
                    if let Some(asset) = assets.get(&path) {
                        let resp = HyperResponse::builder()
                            .status(StatusCode::OK)
                            .header("Content-Type", &asset.content_type)
                            .header("Cache-Control", "public, max-age=60")
                            .body(HyperBody::from(asset.bytes.clone()))
                            .unwrap();
                        return Ok::<_, Infallible>(resp);
                    }
                    let resp = HyperResponse::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(HyperBody::from("not found"))
                        .unwrap();
                    Ok::<_, Infallible>(resp)
                }
            }))
        }
    });

    let server = hyper::Server::from_tcp(listener)
        .with_context(|| "starting static server for fetch endpoints")?
        .http1_only(true)
        .serve(make_svc);
    let (tx, rx) = oneshot::channel();
    let graceful = server.with_graceful_shutdown(async {
        let _ = rx.await;
    });
    tokio::spawn(async move {
        if let Err(e) = graceful.await {
            eprintln!("[fetch-url] static server error: {}", e);
        }
    });
    Ok((
        FetchConfig {
            base_url: client_base,
        },
        StaticServerHandle {
            shutdown: Some(tx),
            addr,
        },
    ))
}

fn extract_request_id_from_value(v: &serde_json::Value) -> Option<String> {
    fn grab(v: &serde_json::Value) -> Option<String> {
        if let Some(s) = v.as_str() {
            return Some(s.to_string());
        }
        if let Some(n) = v.as_i64() {
            return Some(n.to_string());
        }
        None
    }

    for key in ["request_id", "requestId", "id"] {
        if let Some(s) = v.get(key).and_then(grab) {
            return Some(s);
        }
    }
    if let Some(meta) = v.get("metadata") {
        for key in ["request_id", "requestId", "id"] {
            if let Some(s) = meta.get(key).and_then(grab) {
                return Some(s);
            }
        }
    }
    None
}

fn parse_callback_request_id(body: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|v| extract_request_id_from_value(&v))
}

#[derive(Debug, Clone)]
struct CallbackReceipt {
    at: Instant,
    path: String,
    request_id: Option<String>,
    transcript: Option<String>,
    timed_words: usize,
    diarized_segments: usize,
    body_preview: String,
}

#[derive(Debug, Clone)]
struct CallbackSummary {
    total: usize,
    latest: Option<CallbackReceipt>,
    any_transcript: bool,
    any_timestamps: bool,
    any_diarization: bool,
}

#[derive(Clone)]
struct CallbackStore {
    start: Instant,
    receipts: Arc<Mutex<Vec<CallbackReceipt>>>,
}

impl CallbackStore {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            receipts: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn record(&self, path: String, body: &str) -> CallbackReceipt {
        let preview: String = body.chars().take(240).collect();
        let parsed_json: Option<serde_json::Value> =
            serde_json::from_str::<serde_json::Value>(body).ok();
        let transcript = parsed_json
            .as_ref()
            .and_then(|v| extract_transcript_from_value(v))
            .map(|t| t.chars().take(512).collect());
        let request_id = parsed_json
            .as_ref()
            .and_then(|v| extract_request_id_from_value(v))
            .or_else(|| parse_callback_request_id(body));
        let timed_words = parsed_json
            .as_ref()
            .map(|v| timed_words_from_value(v).len())
            .unwrap_or(0);
        let diarized_segments = parsed_json
            .as_ref()
            .map(|v| extract_diarized_segments(v).len())
            .unwrap_or(0);
        let receipt = CallbackReceipt {
            at: Instant::now(),
            path,
            request_id,
            transcript,
            timed_words,
            diarized_segments,
            body_preview: if preview.is_empty() {
                "<empty>".to_string()
            } else {
                preview
            },
        };
        if let Ok(mut buf) = self.receipts.lock() {
            buf.push(receipt.clone());
            const MAX: usize = 200;
            if buf.len() > MAX {
                let drop_n = buf.len() - MAX;
                buf.drain(0..drop_n);
            }
        }
        receipt
    }

    fn summary(&self) -> CallbackSummary {
        if let Ok(buf) = self.receipts.lock() {
            let total = buf.len();
            let latest = buf.last().cloned();
            let any_transcript = buf
                .iter()
                .any(|r| r.transcript.as_ref().is_some_and(|t| !t.trim().is_empty()));
            let any_timestamps = buf.iter().any(|r| r.timed_words > 0);
            let any_diarization = buf.iter().any(|r| r.diarized_segments > 0);
            CallbackSummary {
                total,
                latest,
                any_transcript,
                any_timestamps,
                any_diarization,
            }
        } else {
            CallbackSummary {
                total: 0,
                latest: None,
                any_transcript: false,
                any_timestamps: false,
                any_diarization: false,
            }
        }
    }
}

impl Default for CallbackStore {
    fn default() -> Self {
        Self::new()
    }
}

struct CallbackHandle {
    shutdown: Option<oneshot::Sender<()>>,
    addr: SocketAddr,
    store: CallbackStore,
}

impl CallbackHandle {
    fn addr(&self) -> SocketAddr {
        self.addr
    }

    fn stop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }

    fn summary(&self) -> CallbackSummary {
        self.store.summary()
    }
}

fn parse_socket_addr(value: &str) -> Result<SocketAddr> {
    if let Ok(port) = value.parse::<u16>() {
        return Ok(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)));
    }
    value
        .parse::<SocketAddr>()
        .with_context(|| format!("invalid callback listen address: {}", value))
}

async fn start_callback_listener(bind: &str) -> Result<CallbackHandle> {
    let addr = parse_socket_addr(bind)?;
    let listener = std::net::TcpListener::bind(addr)
        .with_context(|| format!("binding callback listener on {}", bind))?;
    let addr = listener.local_addr()?;
    let store = CallbackStore::new();
    let shared_store = store.clone();
    let make_svc = make_service_fn(move |_| {
        let store = shared_store.clone();
        async move {
            Ok::<_, Infallible>(service_fn(move |req: HyperRequest<HyperBody>| {
                let store = store.clone();
                async move {
                    if !matches!(
                        *req.method(),
                        HyperMethod::POST | HyperMethod::PUT | HyperMethod::GET
                    ) {
                        let resp = HyperResponse::builder()
                            .status(StatusCode::METHOD_NOT_ALLOWED)
                            .body(HyperBody::from("only POST/PUT/GET supported"))
                            .unwrap();
                        return Ok::<_, Infallible>(resp);
                    }
                    let path = req.uri().path().to_string();
                    let bytes = match hyper::body::to_bytes(req.into_body()).await {
                        Ok(b) => b,
                        Err(e) => {
                            eprintln!("[callback] failed to read body: {}", e);
                            Bytes::new()
                        }
                    };
                    let body_txt = String::from_utf8_lossy(&bytes).to_string();
                    let rec = store.record(path.clone(), &body_txt);
                    let rid = rec.request_id.as_deref().unwrap_or("<none>");
                    let since_ms = rec.at.saturating_duration_since(store.start).as_millis();
                    let transcript_snip = rec
                        .transcript
                        .as_deref()
                        .map(|t| {
                            let mut s: String = t.chars().take(160).collect();
                            if t.chars().count() > 160 {
                                s.push_str("...");
                            }
                            s
                        })
                        .unwrap_or_else(|| "<none>".to_string());
                    println!(
                        "[callback] +{} ms {} rid={} transcript={} timed_words={} diarized_segments={} body={}",
                        since_ms,
                        path,
                        rid,
                        transcript_snip,
                        rec.timed_words,
                        rec.diarized_segments,
                        rec.body_preview
                    );
                    let resp = HyperResponse::builder()
                        .status(StatusCode::OK)
                        .header("Content-Type", "application/json")
                        .body(HyperBody::from("{}"))
                        .unwrap();
                    Ok::<_, Infallible>(resp)
                }
            }))
        }
    });

    let server = hyper::Server::from_tcp(listener)
        .with_context(|| "starting callback listener")?
        .http1_only(true)
        .serve(make_svc);
    let (tx, rx) = oneshot::channel();
    let graceful = server.with_graceful_shutdown(async {
        let _ = rx.await;
    });
    tokio::spawn(async move {
        if let Err(e) = graceful.await {
            eprintln!("[callback] server error: {}", e);
        }
    });

    Ok(CallbackHandle {
        shutdown: Some(tx),
        addr,
        store,
    })
}

async fn finalize_callbacks(
    handle: &mut Option<CallbackHandle>,
    wait_s: u64,
    require_timestamps: bool,
    require_diarization: bool,
) -> Option<CallbackTestResult> {
    let Some(h) = handle.as_mut() else {
        return None;
    };

    if wait_s > 0 {
        println!(
            "[callback] Waiting up to {}s for callbacks to arrive...",
            wait_s
        );
        tokio::time::sleep(Duration::from_secs(wait_s)).await;
    }

    let summary = h.summary();
    let store_start = h.store.start;
    let result = if summary.total == 0 {
        println!("[callback] No callbacks received");
        CallbackTestResult {
            passed: false,
            callback_received: false,
            transcript_in_callback: false,
            timestamps_in_callback: false,
            diarization_in_callback: false,
            callback_count: 0,
            latency_ms: None,
            error: Some("No callbacks received".to_string()),
        }
    } else if let Some(last) = summary.latest {
        let rid = last.request_id.as_deref().unwrap_or("<none>");
        let has_transcript = summary.any_transcript;
        let has_timestamps = summary.any_timestamps;
        let has_diarization = summary.any_diarization;
        let mut passed = has_transcript;
        if require_timestamps {
            passed &= has_timestamps;
        }
        if require_diarization {
            passed &= has_diarization;
        }
        let latency_ms = last.at.saturating_duration_since(store_start).as_millis() as u64;
        let transcript_snip = last
            .transcript
            .as_deref()
            .map(|t| {
                let mut s: String = t.chars().take(160).collect();
                if t.chars().count() > 160 {
                    s.push_str("...");
                }
                s
            })
            .unwrap_or_else(|| "<none>".to_string());
        println!(
            "[callback] Received {} callback(s); last {} rid={} transcript={} timed_words={} diarized_segments={} body={}",
            summary.total,
            last.path,
            rid,
            transcript_snip,
            last.timed_words,
            last.diarized_segments,
            last.body_preview
        );
        println!(
            "[callback] Validation summary: transcript={} timestamps={} diarization={} (required: timestamps={} diarization={})",
            has_transcript,
            has_timestamps,
            has_diarization,
            require_timestamps,
            require_diarization
        );
        let error = if passed {
            None
        } else {
            let mut missing: Vec<&str> = Vec::new();
            if !has_transcript {
                missing.push("transcript");
            }
            if require_timestamps && !has_timestamps {
                missing.push("timestamps");
            }
            if require_diarization && !has_diarization {
                missing.push("diarization");
            }
            Some(format!(
                "Callback missing required content: {}",
                missing.join(", ")
            ))
        };
        CallbackTestResult {
            passed,
            callback_received: true,
            transcript_in_callback: has_transcript,
            timestamps_in_callback: has_timestamps,
            diarization_in_callback: has_diarization,
            callback_count: summary.total,
            latency_ms: Some(latency_ms),
            error,
        }
    } else {
        println!("[callback] Received {} callback(s)", summary.total);
        CallbackTestResult {
            passed: true,
            callback_received: true,
            transcript_in_callback: false,
            timestamps_in_callback: false,
            diarization_in_callback: false,
            callback_count: summary.total,
            latency_ms: None,
            error: None,
        }
    };

    h.stop();
    Some(result)
}

/// A segment of transcript with timing info for UI rendering
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TimedSegment {
    /// The text content of this segment
    text: String,
    /// Wall-clock time (ms from session start) when this result arrived
    time_ms: u64,
    /// Whether this was a final result (true) or interim (false)
    is_final: bool,
}

/// Per-file transcript detail for edit distance reporting
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TranscriptDetail {
    /// File or segment name
    name: String,
    /// Expected transcript text
    expected: String,
    /// Individual expected parts (one per audio file/segment) for sentence-level highlighting
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    expected_parts: Vec<String>,
    /// Actual transcript from ASR
    transcript: String,
    /// Levenshtein edit distance
    edit_distance: usize,
    /// Word-level diff operations for highlighting
    /// Each tuple is (op, text) where op is "=" (match), "+" (insert), "-" (delete), "~" (substitute)
    diff_ops: Vec<(String, String)>,
    /// Whether this was from a streaming (WebSocket) test
    #[serde(default)]
    is_streaming: bool,
    /// Diarized segments with speaker labels (if diarization was enabled)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    diarized_segments: Vec<DiarizedSegment>,
    /// Last interim transcript before final (for interim_results=true tests)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    interim_transcript: Option<String>,
    /// Diff between interim and final transcripts
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    interim_vs_final_diff: Vec<(String, String)>,
    /// Wall-clock timing (ms from session start) when each server segment was finalized
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    segment_timings_ms: Vec<u64>,
    /// Wall-clock timing (ms from session start) for ALL interim results
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    interim_timings_ms: Vec<u64>,
    /// Structured timed segments for UI rendering with alternating backgrounds
    /// Each segment shows text, when it arrived, and whether it was interim/final
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    timed_segments: Vec<TimedSegment>,
    /// Word-level timestamps (if timestamps were enabled)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    timed_words: Vec<TimedWord>,
}

impl TranscriptDetail {
    fn new(name: String, expected: String, transcript: String, is_streaming: bool) -> Self {
        // Normalize US/UK spelling for comparison
        let norm_expected = Self::normalize_spelling(&expected);
        let norm_transcript = Self::normalize_spelling(&transcript);
        let edit_distance = strsim::levenshtein(&norm_expected, &norm_transcript);
        let diff_ops = Self::compute_diff_ops(&expected, &transcript);
        Self {
            name,
            expected,
            expected_parts: Vec::new(),
            transcript,
            edit_distance,
            diff_ops,
            is_streaming,
            diarized_segments: Vec::new(),
            interim_transcript: None,
            interim_vs_final_diff: Vec::new(),
            segment_timings_ms: Vec::new(),
            interim_timings_ms: Vec::new(),
            timed_segments: Vec::new(),
            timed_words: Vec::new(),
        }
    }

    /// Set expected parts (individual file/segment transcripts for highlighting)
    fn with_expected_parts(mut self, parts: Vec<String>) -> Self {
        self.expected_parts = parts;
        self
    }

    /// Set segment timings (wall-clock ms from session start for finals)
    fn with_segment_timings(mut self, timings: Vec<u64>) -> Self {
        self.segment_timings_ms = timings;
        self
    }

    /// Set interim timings (wall-clock ms from session start for all interims)
    fn with_interim_timings(mut self, timings: Vec<u64>) -> Self {
        self.interim_timings_ms = timings;
        self
    }

    /// Set timed segments from (text, time_ms, is_final) tuples
    fn with_timed_segments(mut self, results: Vec<(String, u64, bool)>) -> Self {
        self.timed_segments = results
            .into_iter()
            .map(|(text, time_ms, is_final)| TimedSegment {
                text,
                time_ms,
                is_final,
            })
            .collect();
        self
    }

    #[allow(dead_code)]
    fn with_diarization(mut self, segments: Vec<DiarizedSegment>) -> Self {
        self.diarized_segments = segments;
        self
    }

    /// Set interim transcript and compute diff against final
    fn with_interim(mut self, interim: String) -> Self {
        if !interim.is_empty() && interim != self.transcript {
            self.interim_vs_final_diff = Self::compute_diff_ops(&interim, &self.transcript);
            self.interim_transcript = Some(interim);
        }
        self
    }

    #[allow(dead_code)]
    fn with_timed_words(mut self, words: Vec<TimedWord>) -> Self {
        self.timed_words = words;
        self
    }

    /// Normalize US/UK spelling variations for fair comparison
    fn normalize_spelling(text: &str) -> String {
        let mut result = text.to_lowercase();
        // UK -> US spelling normalizations
        let replacements = [
            // -ce/-se endings
            ("defence", "defense"),
            ("offence", "offense"),
            ("licence", "license"),
            ("pretence", "pretense"),
            // -our/-or endings
            ("colour", "color"),
            ("favour", "favor"),
            ("honour", "honor"),
            ("labour", "labor"),
            ("neighbour", "neighbor"),
            ("behaviour", "behavior"),
            ("humour", "humor"),
            // -ise/-ize endings (common words)
            ("realise", "realize"),
            ("recognise", "recognize"),
            ("organise", "organize"),
            ("normalise", "normalize"),
            ("apologise", "apologize"),
            ("categorise", "categorize"),
            ("specialise", "specialize"),
            // -re/-er endings
            ("centre", "center"),
            ("metre", "meter"),
            ("theatre", "theater"),
            ("fibre", "fiber"),
            // -ogue/-og endings
            ("catalogue", "catalog"),
            ("dialogue", "dialog"),
            // Other common differences
            ("grey", "gray"),
            ("judgement", "judgment"),
            ("programme", "program"),
            ("travelling", "traveling"),
            ("cancelled", "canceled"),
        ];
        for (uk, us) in replacements {
            result = result.replace(uk, us);
        }
        result
    }

    /// Check if two words are equivalent after spelling normalization
    fn words_match(a: &str, b: &str) -> bool {
        let norm_a = Self::normalize_spelling(a);
        let norm_b = Self::normalize_spelling(b);
        norm_a == norm_b
    }

    /// Compute word-level diff operations for highlighting
    fn compute_diff_ops(expected: &str, actual: &str) -> Vec<(String, String)> {
        let mut ops: Vec<(String, String)> = Vec::new();

        // Use a simple word-level diff for readability
        let exp_words: Vec<&str> = expected.split_whitespace().collect();
        let act_words: Vec<&str> = actual.split_whitespace().collect();

        let mut i = 0;
        let mut j = 0;

        while i < exp_words.len() || j < act_words.len() {
            if i < exp_words.len() && j < act_words.len() {
                if Self::words_match(exp_words[i], act_words[j]) {
                    // Match (case and spelling-insensitive)
                    ops.push(("=".to_string(), act_words[j].to_string()));
                    i += 1;
                    j += 1;
                } else {
                    // Check if expected word appears later in actual (insertion in actual)
                    let mut found_later = false;
                    for k in (j + 1)..act_words.len().min(j + 5) {
                        if Self::words_match(exp_words[i], act_words[k]) {
                            // Words inserted in actual
                            for m in j..k {
                                ops.push(("+".to_string(), act_words[m].to_string()));
                            }
                            j = k;
                            found_later = true;
                            break;
                        }
                    }
                    if !found_later {
                        // Check if actual word appears later in expected (deletion from expected)
                        let mut found_in_exp = false;
                        for k in (i + 1)..exp_words.len().min(i + 5) {
                            if Self::words_match(act_words[j], exp_words[k]) {
                                // Words deleted from expected
                                for m in i..k {
                                    ops.push(("-".to_string(), exp_words[m].to_string()));
                                }
                                i = k;
                                found_in_exp = true;
                                break;
                            }
                        }
                        if !found_in_exp {
                            // Substitution
                            ops.push((
                                "~".to_string(),
                                format!("{}→{}", exp_words[i], act_words[j]),
                            ));
                            i += 1;
                            j += 1;
                        }
                    }
                }
            } else if i < exp_words.len() {
                // Remaining expected words were deleted
                ops.push(("-".to_string(), exp_words[i].to_string()));
                i += 1;
            } else {
                // Extra words in actual (inserted)
                ops.push(("+".to_string(), act_words[j].to_string()));
                j += 1;
            }
        }

        ops
    }
}

/// Collector for per-file transcript details during a run
#[derive(Debug, Clone, Default)]
struct TranscriptDetailCollector {
    details: Arc<tokio::sync::Mutex<Vec<TranscriptDetail>>>,
    seen_names: Arc<tokio::sync::Mutex<std::collections::HashSet<String>>>,
    ok_count: Arc<AtomicUsize>,
}

impl TranscriptDetailCollector {
    fn new() -> Self {
        Self {
            details: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            seen_names: Arc::new(tokio::sync::Mutex::new(std::collections::HashSet::new())),
            ok_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Record a streaming session result (always records, used for final accumulated result)
    #[allow(dead_code)]
    async fn record(&self, name: String, expected: String, transcript: String, is_streaming: bool) {
        let detail = TranscriptDetail::new(name, expected, transcript, is_streaming);
        let mut details = self.details.lock().await;
        details.push(detail);
    }

    /// Record a streaming session with interim results for comparison
    async fn record_with_interim(
        &self,
        name: String,
        expected: String,
        expected_parts: Vec<String>,
        transcript: String,
        interim: String,
        segment_timings: Vec<u64>,
        interim_timings: Vec<u64>,
        timed_results: Vec<(String, u64, bool)>,
        timed_words: Vec<TimedWord>,
    ) {
        let detail = TranscriptDetail::new(name, expected, transcript, true)
            .with_expected_parts(expected_parts)
            .with_interim(interim)
            .with_segment_timings(segment_timings)
            .with_interim_timings(interim_timings)
            .with_timed_segments(timed_results)
            .with_timed_words(timed_words);
        let mut details = self.details.lock().await;
        details.push(detail);
    }

    /// Record a streaming session result with timed words
    #[allow(dead_code)]
    async fn record_with_words(
        &self,
        name: String,
        expected: String,
        transcript: String,
        is_streaming: bool,
        timed_words: Vec<TimedWord>,
    ) {
        let detail = TranscriptDetail::new(name, expected, transcript, is_streaming)
            .with_timed_words(timed_words);
        let mut details = self.details.lock().await;
        details.push(detail);
    }

    /// Record an HTTP test result - only if there's an error (edit_distance > 0) and de-duplicated by filename
    async fn record_http_error(&self, name: String, expected: String, transcript: String) {
        self.record_http_error_with_words(name, expected, transcript, Vec::new())
            .await;
    }

    /// Record an HTTP test result with timed words - only if there's an error (edit_distance > 0) and de-duplicated by filename
    async fn record_http_error_with_words(
        &self,
        name: String,
        expected: String,
        transcript: String,
        timed_words: Vec<TimedWord>,
    ) {
        // Check for errors and de-duplicate
        let mut detail = TranscriptDetail::new(name.clone(), expected, transcript, false);
        if detail.edit_distance == 0 {
            self.ok_count.fetch_add(1, Ordering::Relaxed);
            return; // No error, skip recording but count as OK
        }
        detail.timed_words = timed_words;
        let mut seen = self.seen_names.lock().await;
        if seen.contains(&name) {
            return; // Already recorded this file
        }
        seen.insert(name);
        drop(seen);

        let mut details = self.details.lock().await;
        details.push(detail);
    }

    async fn take_details(&self) -> Vec<TranscriptDetail> {
        let mut details = self.details.lock().await;
        std::mem::take(&mut *details)
    }

    fn get_ok_count(&self) -> usize {
        self.ok_count.load(Ordering::Relaxed)
    }

    /// Generate summary lines for streaming session comparison output
    async fn summary_lines(&self) -> Vec<String> {
        let details = self.details.lock().await;
        let mut lines: Vec<String> = Vec::new();

        // Find streaming sessions (those recorded with record_with_interim)
        for detail in details.iter().filter(|d| d.is_streaming) {
            let exp_display = if detail.expected.is_empty() {
                "<none>".to_string()
            } else {
                detail.expected.replace('\n', " ")
            };
            let transcript_display = if detail.transcript.is_empty() {
                "<empty>".to_string()
            } else {
                detail.transcript.replace('\n', " ")
            };

            lines.push(format!(
                "Transcript comparison [{}]: edit_distance={}",
                detail.name, detail.edit_distance
            ));
            lines.push(format!("  expected: \"{}\"", exp_display));
            lines.push(format!("  final:    \"{}\"", transcript_display));

            // Show interim vs final diff if interim was captured
            if let Some(ref interim) = detail.interim_transcript {
                if !interim.is_empty() && interim != &detail.transcript {
                    let interim_display = interim.replace('\n', " ");
                    lines.push(format!("  interim:  \"{}\"", interim_display));
                }
            }
        }

        lines
    }

    async fn speaker_timeline_lines(&self) -> Vec<String> {
        let details = self.details.lock().await;
        let best_words = details
            .iter()
            .filter_map(|d| {
                let with_speaker = d
                    .timed_words
                    .iter()
                    .filter(|w| {
                        w.speaker
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .is_some()
                    })
                    .count();
                if with_speaker == 0 {
                    None
                } else {
                    Some((with_speaker, d.timed_words.clone()))
                }
            })
            .max_by_key(|(with_speaker, _)| *with_speaker)
            .map(|(_, words)| words)
            .unwrap_or_default();
        drop(details);

        if best_words.is_empty() {
            return Vec::new();
        }

        let ranges = speaker_ranges_from_timed_words(&best_words, 0.35);
        if ranges.is_empty() {
            return Vec::new();
        }

        let mut lines: Vec<String> = Vec::new();
        lines.push("Diarization speaker timeline:".to_string());
        for (speaker, spans) in ranges {
            let joined = spans
                .iter()
                .map(|(start, end)| {
                    format!(
                        "{} -> {}",
                        format_timestamp_mmss(*start),
                        format_timestamp_mmss(*end)
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            lines.push(format!("  {}: {}", speaker, joined));
        }
        lines
    }
}

fn server_label(url: &str) -> String {
    url_crate::Url::parse(url)
        .ok()
        .map(|u| {
            let host = u.host_str().unwrap_or(url);
            match u.port() {
                Some(p) => format!("{}:{}", host, p),
                None => host.to_string(),
            }
        })
        .unwrap_or_else(|| url.to_string())
}

fn merge_payloads_for_ws(source: &PayloadSource) -> AudioPayload {
    let mut name_parts: Vec<String> = Vec::new();
    let mut expected_parts: Vec<String> = Vec::new();
    let mut total_duration: u64 = 0;
    let mut bytes = BytesMut::new();

    for p in source.interleaved.iter() {
        if !p.name.is_empty() {
            name_parts.push(p.name.clone());
        }
        if let Some(exp) = p.expected.as_ref() {
            if !exp.is_empty() {
                expected_parts.push(exp.clone());
            }
        }
        total_duration = total_duration.saturating_add(p.duration_ms);
        bytes.extend_from_slice(&p.bytes);
    }

    let name = if name_parts.is_empty() {
        "ws_joined_stream".to_string()
    } else {
        format!("ws_joined_{}clips", name_parts.len())
    };
    AudioPayload {
        name,
        bytes: bytes.freeze(),
        duration_ms: total_duration,
        expected: if expected_parts.is_empty() {
            None
        } else {
            Some(expected_parts.join(" "))
        },
        expected_parts,
        expected_speaker_turns: Vec::new(),
        source_dir: None,
        fetch_path: None,
        pcm_bits_per_sample: None,
        pcm_sample_rate: None,
    }
}

fn is_silence_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.starts_with("silence")
}

async fn collect_error_sections(
    error_counts: &Arc<tokio::sync::Mutex<HashMap<String, usize>>>,
    failure_log: &Arc<tokio::sync::Mutex<Vec<String>>>,
    format_tracker: &FormatOutcomeTracker,
) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    {
        let map = error_counts.lock().await;
        if !map.is_empty() {
            lines.push("\n=== Error Messages (aggregated) ===".to_string());
            let mut items: Vec<(&String, &usize)> = map.iter().collect();
            items.sort_by(|a, b| b.1.cmp(a.1));
            for (msg, cnt) in items {
                lines.push(format!("{}x: {}", cnt, msg));
            }
        }
    }

    {
        let snapshot = format_tracker.snapshot().await;
        let mut issues: Vec<(String, FormatOutcome)> = snapshot
            .into_iter()
            .filter(|(_, o)| o.errors > 0 || o.empty_results > 0 || o.non_empty_results == 0)
            .collect();
        if !issues.is_empty() {
            issues.sort_by(|a, b| {
                b.1.errors
                    .cmp(&a.1.errors)
                    .then(b.1.empty_results.cmp(&a.1.empty_results))
                    .then(a.0.cmp(&b.0))
            });
            lines.push("\n=== Format issues ===".to_string());
            for (fmt, stats) in issues {
                lines.push(format!(
                    "{}: attempts={}, errors={}, empty_results={}, non_empty_results={}",
                    fmt, stats.attempts, stats.errors, stats.empty_results, stats.non_empty_results
                ));
            }
        }
    }

    {
        let logs = failure_log.lock().await;
        if !logs.is_empty() {
            lines.push(format!("\n=== Failures (last {}) ===", logs.len()));
            for line in logs.iter() {
                lines.push(line.clone());
            }
        }
    }

    lines
}

fn parse_status_code_prefix(key: &str) -> Option<u16> {
    let digit_count = key.chars().take_while(|c| c.is_ascii_digit()).count();
    if digit_count == 0 {
        return None;
    }
    key[..digit_count].parse::<u16>().ok()
}

fn summarize_http_response_code_lines(
    error_counts: &[(String, usize)],
    unavailable_count: usize,
) -> Vec<String> {
    let mut by_code: BTreeMap<u16, usize> = BTreeMap::new();
    for (key, count) in error_counts {
        if let Some(code) = parse_status_code_prefix(key) {
            *by_code.entry(code).or_insert(0) += *count;
        }
    }

    let mut lines = Vec::new();
    if unavailable_count > 0 {
        lines.push(format!(
            "503 Service Unavailable (retried): {}",
            unavailable_count
        ));
        by_code.remove(&503);
    }

    for (code, count) in by_code {
        let reason = StatusCode::from_u16(code)
            .ok()
            .and_then(|status| status.canonical_reason().map(str::to_string))
            .unwrap_or_else(|| "Unknown".to_string());
        lines.push(format!("{} {}: {}", code, reason, count));
    }

    lines
}

fn append_response_code_summary(
    final_lines: &mut Vec<String>,
    error_counts: &[(String, usize)],
    unavailable_count: usize,
) {
    let lines = summarize_http_response_code_lines(error_counts, unavailable_count);
    if lines.is_empty() {
        return;
    }
    final_lines.push("Response codes:".to_string());
    final_lines.extend(lines.into_iter().map(|line| format!("  {}", line)));
}

#[derive(Debug, Clone)]
struct TurnsPayloadArtifact {
    name: String,
    bytes: Bytes,
    duration_ms: u64,
}

impl TurnsPayloadArtifact {
    fn from_payload(payload: &AudioPayload) -> Self {
        Self {
            name: payload.name.clone(),
            bytes: payload.bytes.clone(),
            duration_ms: payload.duration_ms,
        }
    }
}

#[derive(Debug, Clone)]
struct RunReport {
    server: String,
    language: Option<String>,
    error_counts: Vec<(String, usize)>,
    final_lines: Vec<String>,
    chart: Option<ChartSeries>,
    throughput_timeline: Option<ThroughputTimeline>,
    summary: Option<HostSummary>,
    ping_summary: Option<PingSummary>,
    location: Option<HostLocation>,
    transcript_details: Vec<TranscriptDetail>,
    transcript_ok_count: usize,
    regression_id: Option<String>,
    regression_results: Option<Vec<FeatureCombinationResult>>,
    regression_comparison: Option<RegressionComparison>,
    /// Diarized transcript segments (speaker-attributed output) - legacy single field
    diarized_segments: Vec<DiarizedSegment>,
    /// HTTPS diarized segments (batch API)
    https_diarized_segments: Vec<DiarizedSegment>,
    /// WSS diarized segments (streaming API)
    wss_diarized_segments: Vec<DiarizedSegment>,
    /// Whether diarization was requested for this run
    diarize_requested: bool,
    /// Direct diarization service test result (port 4434)
    direct_diarize_test: Option<DirectDiarizeTestResult>,
    /// Callback webhook test result
    callback_test: Option<CallbackTestResult>,
    /// Ground-truth speaker turn boundaries for synthesized turns runs
    expected_speaker_turns: Vec<ExpectedSpeakerTurn>,
    /// Timed words from a representative successful response (used for speaker boundary visuals)
    diarized_timed_words: Vec<TimedWord>,
    /// Synthesized turns payload artifact for speaker-diarization UI publishing.
    turns_payload: Option<TurnsPayloadArtifact>,
    req_log_duration_summary: Option<ReqLogDurationSummary>,
    redis_usage_summary: Option<RedisUsageSummary>,
    redis_usage_entries: Vec<RedisUsageEntry>,
    redis_command_log_summary: Option<RedisCommandLogSummary>,
    redis_command_logs: Vec<RedisCommandLogEntry>,
    postgres_usage_summary: Option<PostgresUsageSummary>,
    postgres_usage_rows: Vec<PostgresUsageRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct ReqLogDurationSummary {
    payloads_tracked: usize,
    expected_total_ms: u64,
    reported_count: u64,
    reported_total_ms: u64,
    delta_observed_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mean_delta_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min_delta_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_delta_ms: Option<i64>,
    missing_req_log: u64,
    missing_field: u64,
    missing_expected: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct RedisUsageEntry {
    id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    org_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    audio_duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    processing_time_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    is_websocket: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    event_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    window_start_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    window_end_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cumulative_audio_duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    flush_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timestamp: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct RedisUsageSummary {
    enabled: bool,
    stream: String,
    redis_url_display: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    org_filter: Option<String>,
    entries_captured: usize,
    entries_embedded: usize,
    entries_truncated: bool,
    unique_request_ids: usize,
    total_audio_duration_ms: u64,
    http_audio_duration_ms: u64,
    ws_audio_duration_ms: u64,
    completed_entries: usize,
    http_entries: usize,
    ws_entries: usize,
    ws_partial_entries: usize,
    ws_final_entries: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    req_log_reported_total_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    req_log_expected_total_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    redis_minus_req_log_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    redis_minus_expected_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct RedisCommandLogEntry {
    raw_line: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timestamp_s: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct RedisCommandLogSummary {
    enabled: bool,
    commands_captured: usize,
    commands_embedded: usize,
    commands_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cli: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct PostgresUsageRow {
    id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    org_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    audio_duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    api_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    endpoint_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    media_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    http_response_code: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    is_websocket: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_timestamp_s: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct PostgresUsageSummary {
    enabled: bool,
    postgres_url_display: String,
    table: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    org_filter: Option<String>,
    rows_captured: usize,
    rows_embedded: usize,
    rows_truncated: bool,
    unique_request_ids: usize,
    total_audio_duration_ms: u64,
    http_audio_duration_ms: u64,
    ws_audio_duration_ms: u64,
    completed_rows: usize,
    http_rows: usize,
    ws_rows: usize,
    ws_partial_rows: usize,
    ws_final_rows: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    req_log_reported_total_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    req_log_expected_total_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    postgres_minus_req_log_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    postgres_minus_expected_ms: Option<i64>,
}

#[derive(Debug, Clone)]
struct RedisCaptureConfig {
    url: String,
    stream: String,
    org_id: Option<String>,
    max_entries: usize,
}

struct RedisMonitorCapture {
    cli: String,
    child: Child,
    lines: Arc<Mutex<Vec<RedisCommandLogEntry>>>,
    dropped_lines: Arc<AtomicUsize>,
    reader_handle: Option<std::thread::JoinHandle<()>>,
}

#[derive(Debug, Clone)]
struct PostgresCaptureConfig {
    url: String,
    org_id: Option<String>,
    max_rows: usize,
}

#[derive(Debug, Clone)]
struct PostgresCaptureCursor {
    config: PostgresCaptureConfig,
    started_after_s: f64,
}

async fn snapshot_error_counts(
    error_counts: &Arc<tokio::sync::Mutex<HashMap<String, usize>>>,
) -> Vec<(String, usize)> {
    let map = error_counts.lock().await;
    let mut items: Vec<(String, usize)> = map.iter().map(|(k, v)| (k.clone(), *v)).collect();
    items.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    items
}

async fn record_run_error(
    error_counts: &Arc<tokio::sync::Mutex<HashMap<String, usize>>>,
    failure_log: &Arc<tokio::sync::Mutex<Vec<String>>>,
    error_key: impl Into<String>,
    line: impl Into<String>,
) {
    let line = line.into();
    ::std::eprintln!("{}", line);
    {
        let mut log = failure_log.lock().await;
        log.push(line);
        if log.len() > 100 {
            let drop = log.len() - 100;
            log.drain(0..drop);
        }
    }
    {
        let mut map = error_counts.lock().await;
        *map.entry(error_key.into()).or_insert(0) += 1;
    }
}

#[derive(Debug, Clone)]
struct RedisCaptureCursor {
    config: RedisCaptureConfig,
    last_id: String,
}

const POSTGRES_USAGE_TABLE: &str = "stt_request_metrics";

fn masked_redis_url(raw: &str) -> String {
    match url_crate::Url::parse(raw) {
        Ok(mut parsed) => {
            if parsed.password().is_some() {
                let _ = parsed.set_password(Some("***"));
            }
            parsed.to_string()
        }
        Err(_) => "<invalid redis url>".to_string(),
    }
}

fn masked_postgres_url(raw: &str) -> String {
    match url_crate::Url::parse(raw) {
        Ok(mut parsed) => {
            if parsed.password().is_some() {
                let _ = parsed.set_password(Some("***"));
            }
            parsed.to_string()
        }
        Err(_) => "<invalid postgres url>".to_string(),
    }
}

fn redis_url_is_loopback(raw: &str) -> bool {
    let Ok(parsed) = url_crate::Url::parse(raw) else {
        return false;
    };
    let Some(host) = parsed.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match host.parse::<IpAddr>() {
        Ok(ip) => ip.is_loopback(),
        Err(_) => false,
    }
}

async fn start_postgres_capture(config: PostgresCaptureConfig) -> Result<PostgresCaptureCursor> {
    let (client, connection) = tokio_postgres::connect(config.url.as_str(), NoTls)
        .await
        .with_context(|| {
            format!(
                "connecting to postgres {}",
                masked_postgres_url(&config.url)
            )
        })?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let row = client
        .query_one(
            "SELECT EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::DOUBLE PRECISION",
            &[],
        )
        .await
        .with_context(|| format!("reading postgres table {}", POSTGRES_USAGE_TABLE))?;
    Ok(PostgresCaptureCursor {
        config,
        started_after_s: row.get::<_, f64>(0),
    })
}

async fn finish_postgres_capture(
    cursor: PostgresCaptureCursor,
    req_log_summary: Option<&ReqLogDurationSummary>,
) -> Result<(PostgresUsageSummary, Vec<PostgresUsageRow>)> {
    let (client, connection) = tokio_postgres::connect(cursor.config.url.as_str(), NoTls)
        .await
        .with_context(|| {
            format!(
                "connecting to postgres {}",
                masked_postgres_url(&cursor.config.url)
            )
        })?;
    tokio::spawn(async move {
        let _ = connection.await;
    });

    let ws_predicate = "(request_payload LIKE '%\"transport\":\"websocket\"%' OR endpoint_url LIKE 'ws://%' OR endpoint_url LIKE 'wss://%')";
    let summary_sql = format!(
        "SELECT \
            COUNT(*)::BIGINT, \
            COUNT(DISTINCT request_id)::BIGINT, \
            COALESCE(SUM(file_duration_ms), 0)::BIGINT, \
            COALESCE(SUM(CASE WHEN {ws_predicate} THEN file_duration_ms ELSE 0 END), 0)::BIGINT, \
            COALESCE(SUM(CASE WHEN NOT {ws_predicate} THEN file_duration_ms ELSE 0 END), 0)::BIGINT, \
            COUNT(*) FILTER (WHERE http_response_code = 200 AND COALESCE(file_duration_ms, 0) > 0)::BIGINT, \
            COUNT(*) FILTER (WHERE {ws_predicate})::BIGINT, \
            COUNT(*) FILTER (WHERE NOT {ws_predicate})::BIGINT, \
            COUNT(*) FILTER (WHERE {ws_predicate} AND request_payload LIKE '%\"event_type\":\"partial\"%')::BIGINT, \
            COUNT(*) FILTER (WHERE {ws_predicate} AND request_payload LIKE '%\"event_type\":\"final\"%')::BIGINT \
         FROM {} \
         WHERE EXTRACT(EPOCH FROM request_started_at)::DOUBLE PRECISION >= $1 \
           AND ($2::TEXT IS NULL OR org_id::TEXT = $2)",
        POSTGRES_USAGE_TABLE
    );
    let summary_row = client
        .query_one(
            &summary_sql,
            &[&cursor.started_after_s, &cursor.config.org_id],
        )
        .await
        .with_context(|| {
            format!(
                "reading postgres usage summary from {}",
                POSTGRES_USAGE_TABLE
            )
        })?;

    let rows_sql = format!(
        "SELECT \
            ROW_NUMBER() OVER (ORDER BY request_started_at ASC, request_id ASC)::BIGINT, \
            org_id::TEXT, \
            request_id::TEXT, \
            api_key, \
            file_duration_ms, \
            request_duration_ms, \
            api_endpoint, \
            endpoint_url, \
            media_type, \
            http_response_code, \
            error_message, \
            CASE WHEN {ws_predicate} THEN TRUE ELSE FALSE END, \
            EXTRACT(EPOCH FROM request_started_at)::DOUBLE PRECISION \
         FROM {} \
         WHERE EXTRACT(EPOCH FROM request_started_at)::DOUBLE PRECISION >= $1 \
           AND ($2::TEXT IS NULL OR org_id::TEXT = $2) \
         ORDER BY request_started_at ASC, request_id ASC \
         LIMIT $3",
        POSTGRES_USAGE_TABLE
    );
    let raw_rows = client
        .query(
            &rows_sql,
            &[
                &cursor.started_after_s,
                &cursor.config.org_id,
                &(cursor.config.max_rows as i64),
            ],
        )
        .await
        .with_context(|| format!("reading postgres usage rows from {}", POSTGRES_USAGE_TABLE))?;

    let rows: Vec<PostgresUsageRow> = raw_rows
        .into_iter()
        .map(|row| PostgresUsageRow {
            id: row.get::<_, i64>(0),
            org_id: row.get::<_, Option<String>>(1),
            request_id: row.get::<_, Option<String>>(2),
            api_key: row.get::<_, Option<String>>(3),
            audio_duration_ms: row
                .get::<_, Option<i64>>(4)
                .and_then(|v| u64::try_from(v).ok()),
            request_duration_ms: row
                .get::<_, Option<i64>>(5)
                .and_then(|v| u64::try_from(v).ok()),
            api_endpoint: row.get::<_, Option<String>>(6),
            endpoint_url: row.get::<_, Option<String>>(7),
            media_type: row.get::<_, Option<String>>(8),
            http_response_code: row
                .get::<_, Option<i32>>(9)
                .and_then(|v| u64::try_from(v).ok()),
            error_message: row.get::<_, Option<String>>(10),
            is_websocket: row.get::<_, Option<bool>>(11),
            request_timestamp_s: row.get::<_, Option<f64>>(12),
        })
        .collect();

    let rows_captured = usize::try_from(summary_row.get::<_, i64>(0).max(0)).unwrap_or(0);
    let unique_request_ids = usize::try_from(summary_row.get::<_, i64>(1).max(0)).unwrap_or(0);
    let total_audio_duration_ms = u64::try_from(summary_row.get::<_, i64>(2).max(0)).unwrap_or(0);
    let ws_audio_duration_ms = u64::try_from(summary_row.get::<_, i64>(3).max(0)).unwrap_or(0);
    let http_audio_duration_ms = u64::try_from(summary_row.get::<_, i64>(4).max(0)).unwrap_or(0);
    let completed_rows = usize::try_from(summary_row.get::<_, i64>(5).max(0)).unwrap_or(0);
    let ws_rows = usize::try_from(summary_row.get::<_, i64>(6).max(0)).unwrap_or(0);
    let http_rows = usize::try_from(summary_row.get::<_, i64>(7).max(0)).unwrap_or(0);
    let ws_partial_rows = usize::try_from(summary_row.get::<_, i64>(8).max(0)).unwrap_or(0);
    let ws_final_rows = usize::try_from(summary_row.get::<_, i64>(9).max(0)).unwrap_or(0);

    let req_log_reported_total_ms = req_log_summary.map(|s| s.reported_total_ms);
    let req_log_expected_total_ms = req_log_summary.map(|s| s.expected_total_ms);
    let postgres_minus_req_log_ms = req_log_reported_total_ms
        .filter(|v| *v > 0)
        .map(|v| total_audio_duration_ms as i64 - v as i64);
    let postgres_minus_expected_ms = req_log_expected_total_ms
        .filter(|v| *v > 0)
        .map(|v| total_audio_duration_ms as i64 - v as i64);

    Ok((
        PostgresUsageSummary {
            enabled: true,
            postgres_url_display: masked_postgres_url(&cursor.config.url),
            table: POSTGRES_USAGE_TABLE.to_string(),
            org_filter: cursor.config.org_id.clone(),
            rows_captured,
            rows_embedded: rows.len(),
            rows_truncated: rows_captured > rows.len(),
            unique_request_ids,
            total_audio_duration_ms,
            http_audio_duration_ms,
            ws_audio_duration_ms,
            completed_rows,
            http_rows,
            ws_rows,
            ws_partial_rows,
            ws_final_rows,
            req_log_reported_total_ms,
            req_log_expected_total_ms,
            postgres_minus_req_log_ms,
            postgres_minus_expected_ms,
        },
        rows,
    ))
}

fn redis_stream_id_to_entry(entry: StreamId) -> RedisUsageEntry {
    fn get_string(map: &HashMap<String, redis::Value>, key: &str) -> Option<String> {
        map.get(key)
            .and_then(|v| String::from_redis_value(v).ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    fn get_u64(map: &HashMap<String, redis::Value>, key: &str) -> Option<u64> {
        get_string(map, key).and_then(|s| s.parse::<u64>().ok())
    }

    fn get_bool(map: &HashMap<String, redis::Value>, key: &str) -> Option<bool> {
        get_string(map, key).and_then(|s| match s.as_str() {
            "1" | "true" | "TRUE" | "True" => Some(true),
            "0" | "false" | "FALSE" | "False" => Some(false),
            _ => None,
        })
    }

    RedisUsageEntry {
        id: entry.id,
        org_id: get_string(&entry.map, "org_id"),
        request_id: get_string(&entry.map, "request_id"),
        audio_duration_ms: get_u64(&entry.map, "audio_duration_ms"),
        status: get_string(&entry.map, "status"),
        processing_time_ms: get_u64(&entry.map, "processing_time_ms"),
        model_id: get_string(&entry.map, "model_id"),
        is_websocket: get_bool(&entry.map, "is_websocket"),
        event_type: get_string(&entry.map, "event_type"),
        sequence: get_u64(&entry.map, "sequence"),
        window_start_ms: get_u64(&entry.map, "window_start_ms"),
        window_end_ms: get_u64(&entry.map, "window_end_ms"),
        cumulative_audio_duration_ms: get_u64(&entry.map, "cumulative_audio_duration_ms"),
        flush_reason: get_string(&entry.map, "flush_reason"),
        event_id: get_string(&entry.map, "event_id"),
        timestamp: get_u64(&entry.map, "timestamp"),
    }
}

fn parse_redis_monitor_line(line: &str) -> RedisCommandLogEntry {
    let trimmed = line.trim().to_string();
    let timestamp_s = trimmed
        .split_whitespace()
        .next()
        .and_then(|part| part.parse::<f64>().ok());
    let command = trimmed.find('"').and_then(|start| {
        let rest = &trimmed[start + 1..];
        rest.find('"')
            .map(|end| rest[..end].trim().to_ascii_uppercase())
            .filter(|value| !value.is_empty())
    });
    RedisCommandLogEntry {
        raw_line: trimmed,
        command,
        timestamp_s,
    }
}

fn resolve_redis_cli_binary() -> Option<String> {
    ["redis-cli", "valkey-cli"].iter().find_map(|candidate| {
        Command::new(candidate)
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .ok()
            .filter(|status| status.success())
            .map(|_| (*candidate).to_string())
    })
}

fn start_redis_monitor_capture(config: &RedisCaptureConfig) -> Result<RedisMonitorCapture> {
    let cli = resolve_redis_cli_binary()
        .ok_or_else(|| anyhow!("unable to find redis-cli or valkey-cli in PATH"))?;
    let max_lines = config.max_entries.saturating_mul(10).clamp(200, 2000);
    let mut child = Command::new(&cli)
        .arg("--raw")
        .arg("-u")
        .arg(&config.url)
        .arg("MONITOR")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .with_context(|| {
            format!(
                "starting {} MONITOR against {}",
                cli,
                masked_redis_url(&config.url)
            )
        })?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("{} monitor stdout unavailable", cli))?;
    let lines: Arc<Mutex<Vec<RedisCommandLogEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let dropped_lines = Arc::new(AtomicUsize::new(0));
    let thread_lines = lines.clone();
    let thread_dropped = dropped_lines.clone();
    let reader_handle = std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines() {
            let Ok(line) = line else {
                break;
            };
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed == "OK" {
                continue;
            }
            let entry = parse_redis_monitor_line(trimmed);
            let mut guard = thread_lines.lock().unwrap();
            if guard.len() < max_lines {
                guard.push(entry);
            } else {
                thread_dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    });

    Ok(RedisMonitorCapture {
        cli,
        child,
        lines,
        dropped_lines,
        reader_handle: Some(reader_handle),
    })
}

fn stop_redis_monitor_capture(
    mut capture: RedisMonitorCapture,
) -> (RedisCommandLogSummary, Vec<RedisCommandLogEntry>) {
    let _ = capture.child.kill();
    let _ = capture.child.wait();
    if let Some(handle) = capture.reader_handle.take() {
        let _ = handle.join();
    }
    let entries = capture.lines.lock().unwrap().clone();
    let dropped = capture.dropped_lines.load(Ordering::Relaxed);
    (
        RedisCommandLogSummary {
            enabled: true,
            commands_captured: entries.len().saturating_add(dropped),
            commands_embedded: entries.len(),
            commands_truncated: dropped > 0,
            cli: Some(capture.cli),
            error: None,
        },
        entries,
    )
}

async fn start_redis_capture(config: RedisCaptureConfig) -> Result<RedisCaptureCursor> {
    let client = redis::Client::open(config.url.as_str())
        .with_context(|| format!("invalid redis url {}", config.url))?;
    let mut conn = client
        .get_multiplexed_tokio_connection()
        .await
        .with_context(|| format!("connecting to redis {}", masked_redis_url(&config.url)))?;
    let reply: StreamRangeReply = redis::cmd("XREVRANGE")
        .arg(&config.stream)
        .arg("+")
        .arg("-")
        .arg("COUNT")
        .arg(1usize)
        .query_async(&mut conn)
        .await
        .with_context(|| format!("reading redis stream {}", config.stream))?;
    let last_id = reply
        .ids
        .into_iter()
        .next()
        .map(|entry| entry.id)
        .unwrap_or_else(|| "0-0".to_string());
    Ok(RedisCaptureCursor { config, last_id })
}

async fn flush_redis_all(config: &RedisCaptureConfig) -> Result<()> {
    let client = redis::Client::open(config.url.as_str())
        .with_context(|| format!("invalid redis url {}", config.url))?;
    let mut conn = client
        .get_multiplexed_tokio_connection()
        .await
        .with_context(|| format!("connecting to redis {}", masked_redis_url(&config.url)))?;
    let _: String = redis::cmd("FLUSHALL")
        .query_async(&mut conn)
        .await
        .with_context(|| format!("issuing FLUSHALL to {}", masked_redis_url(&config.url)))?;
    Ok(())
}

async fn finish_redis_capture(
    cursor: RedisCaptureCursor,
    req_log_summary: Option<&ReqLogDurationSummary>,
) -> Result<(RedisUsageSummary, Vec<RedisUsageEntry>)> {
    let client = redis::Client::open(cursor.config.url.as_str())
        .with_context(|| format!("invalid redis url {}", cursor.config.url))?;
    let mut conn = client
        .get_multiplexed_tokio_connection()
        .await
        .with_context(|| {
            format!(
                "connecting to redis {}",
                masked_redis_url(&cursor.config.url)
            )
        })?;

    let mut next_start = cursor.last_id.clone();
    let mut entries: Vec<RedisUsageEntry> = Vec::new();
    let mut captured = 0usize;
    let mut truncated = false;
    let mut unique_request_ids: HashSet<String> = HashSet::new();
    let mut total_audio_duration_ms = 0u64;
    let mut http_audio_duration_ms = 0u64;
    let mut ws_audio_duration_ms = 0u64;
    let mut completed_entries = 0usize;
    let mut http_entries = 0usize;
    let mut ws_entries = 0usize;
    let mut ws_partial_entries = 0usize;
    let mut ws_final_entries = 0usize;

    loop {
        let reply: StreamRangeReply = redis::cmd("XRANGE")
            .arg(&cursor.config.stream)
            .arg(format!("({}", next_start))
            .arg("+")
            .arg("COUNT")
            .arg(256usize)
            .query_async(&mut conn)
            .await
            .with_context(|| format!("reading redis stream {}", cursor.config.stream))?;
        if reply.ids.is_empty() {
            break;
        }

        let batch_len = reply.ids.len();
        for raw in reply.ids.into_iter() {
            next_start = raw.id.clone();
            let entry = redis_stream_id_to_entry(raw);
            if let Some(filter_org) = cursor.config.org_id.as_deref() {
                if entry.org_id.as_deref() != Some(filter_org) {
                    continue;
                }
            }

            captured = captured.saturating_add(1);
            if let Some(request_id) = entry.request_id.as_ref() {
                unique_request_ids.insert(request_id.clone());
            }
            if let Some(audio_ms) = entry.audio_duration_ms {
                total_audio_duration_ms = total_audio_duration_ms.saturating_add(audio_ms);
                if entry.is_websocket.unwrap_or(false) {
                    ws_audio_duration_ms = ws_audio_duration_ms.saturating_add(audio_ms);
                } else {
                    http_audio_duration_ms = http_audio_duration_ms.saturating_add(audio_ms);
                }
            }
            if entry.status.as_deref() == Some("completed") {
                completed_entries = completed_entries.saturating_add(1);
            }
            if entry.is_websocket.unwrap_or(false) {
                ws_entries = ws_entries.saturating_add(1);
                match entry.event_type.as_deref() {
                    Some("partial") => {
                        ws_partial_entries = ws_partial_entries.saturating_add(1);
                    }
                    Some("final") => {
                        ws_final_entries = ws_final_entries.saturating_add(1);
                    }
                    _ => {}
                }
            } else {
                http_entries = http_entries.saturating_add(1);
            }

            if entries.len() < cursor.config.max_entries {
                entries.push(entry);
            } else {
                truncated = true;
            }
        }

        if batch_len < 256 {
            break;
        }
    }

    let req_log_reported_total_ms = req_log_summary.map(|s| s.reported_total_ms);
    let req_log_expected_total_ms = req_log_summary.map(|s| s.expected_total_ms);
    let redis_minus_req_log_ms = req_log_reported_total_ms
        .filter(|v| *v > 0)
        .map(|v| total_audio_duration_ms as i64 - v as i64);
    let redis_minus_expected_ms = req_log_expected_total_ms
        .filter(|v| *v > 0)
        .map(|v| total_audio_duration_ms as i64 - v as i64);

    Ok((
        RedisUsageSummary {
            enabled: true,
            stream: cursor.config.stream.clone(),
            redis_url_display: masked_redis_url(&cursor.config.url),
            org_filter: cursor.config.org_id.clone(),
            entries_captured: captured,
            entries_embedded: entries.len(),
            entries_truncated: truncated,
            unique_request_ids: unique_request_ids.len(),
            total_audio_duration_ms,
            http_audio_duration_ms,
            ws_audio_duration_ms,
            completed_entries,
            http_entries,
            ws_entries,
            ws_partial_entries,
            ws_final_entries,
            req_log_reported_total_ms,
            req_log_expected_total_ms,
            redis_minus_req_log_ms,
            redis_minus_expected_ms,
        },
        entries,
    ))
}

#[derive(Clone, Default)]
struct PrewarmStatus {
    attempted: Arc<AtomicBool>,
    ok: Arc<AtomicBool>,
    note: Arc<Mutex<Option<String>>>,
}

impl PrewarmStatus {
    fn record(&self, ok: bool, note: impl Into<String>) {
        self.attempted.store(true, Ordering::Relaxed);
        if ok {
            self.ok.store(true, Ordering::Relaxed);
        }
        if let Ok(mut n) = self.note.lock() {
            *n = Some(note.into());
        }
    }

    fn summary(&self) -> (bool, bool, Option<String>) {
        let attempted = self.attempted.load(Ordering::Relaxed);
        let ok = self.ok.load(Ordering::Relaxed);
        let note = self.note.lock().ok().and_then(|n| n.clone());
        (attempted, ok, note)
    }
}

#[derive(Debug, Default, Clone)]
struct StageStats {
    ok: usize,
    fail: usize,
    unavailable: usize,
    elapsed_ms: u128,
    // Audio seconds processed per wall-second
    throughput_audio_s: f64,
    audio_ms: u128,
    // Aggregated client-complete latency stats for successful requests in this stage
    latency_sum_ms: u128,
    latency_min_ms: Option<u64>,
    latency_max_ms: Option<u64>,
    // Aggregated timings for streaming "part" responses (e.g., NDJSON chunks or WS Results)
    parts_count: u128,
    parts_sum_ms: u128,
    parts_min_ms: Option<u64>,
    parts_max_ms: Option<u64>,
    // Aggregated edit distance metrics for successful requests (normalized)
    edit_sum: u128,
    edit_count: u128,
    // Windowed edit distance aggregation for WS mode (across audio windows)
    window_edit_sum: u128,
    window_edit_count: u128,
    // Number of WS send IO issues (e.g., broken pipe) observed in this stage
    #[allow(dead_code)]
    io_issue_count: u128,
    // Earliest IO issue time since stage start (ms) and utterance count at that moment
    #[allow(dead_code)]
    io_issue_earliest_ms: Option<u64>,
    #[allow(dead_code)]
    io_issue_earliest_utts: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChartSample {
    elapsed_ms: u64,
    latency_ms: u64, // time-to-first-byte in ms
    audio_ms: u64,
    bytes: u64,
    ok: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChartSeries {
    label: String,
    samples: Vec<ChartSample>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct ThroughputPoint {
    second: u64,
    audio_s: f64,
    rolling_audio_s: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct ThroughputTimeline {
    label: String,
    window_s: u64,
    points: Vec<ThroughputPoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
struct HostSummary {
    label: String,
    mean_latency_ms: f64,
    best_latency_ms: Option<f64>,
    worst_latency_ms: Option<f64>,
    throughput_mb_s: f64,
    best_throughput_mb_s: Option<f64>,
    worst_throughput_mb_s: Option<f64>,
    throughput_audio_s: f64,
    best_throughput_audio_s: Option<f64>,
    worst_throughput_audio_s: Option<f64>,
    ping_mean_ms: Option<f64>,
    ping_best_ms: Option<f64>,
    ping_worst_ms: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
struct PingSummary {
    mean_ms: f64,
    best_ms: Option<f64>,
    worst_ms: Option<f64>,
}

#[derive(Clone)]
struct ChartRecorder {
    start: Instant,
    samples: Arc<Mutex<Vec<ChartSample>>>,
}

impl ChartRecorder {
    fn new(start: Instant) -> Self {
        Self {
            start,
            samples: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn start_instant(&self) -> Instant {
        self.start
    }

    fn record(&self, latency_ms: u64, audio_ms: u64, bytes: u64, ok: bool) {
        if let Ok(mut buf) = self.samples.lock() {
            buf.push(ChartSample {
                elapsed_ms: self.start.elapsed().as_millis() as u64,
                latency_ms,
                audio_ms,
                bytes,
                ok,
            });
        }
    }

    fn series(&self, label: impl Into<String>) -> ChartSeries {
        let data = self.samples.lock().map(|v| v.clone()).unwrap_or_default();
        ChartSeries {
            label: label.into(),
            samples: data,
        }
    }
}

fn update_atomic_max_u64(target: &AtomicU64, val: u64) {
    let mut cur = target.load(Ordering::Relaxed);
    while val > cur {
        match target.compare_exchange(cur, val, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(prev) => cur = prev,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct IoIssueEvent {
    at_ms_since_start: u64,
    utterances_completed_in_session: u64,
    message: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct NdjsonPiece {
    #[serde(default)]
    event: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    seq: Option<u32>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    metrics: Option<ApiMetrics>,
}

#[derive(Debug, Clone, Default)]
struct ReqLogValidation {
    input_format: Option<String>,
    file_duration_ms: Option<u64>,
}

fn extract_transcript_from_value(v: &serde_json::Value) -> Option<String> {
    fn grab(s: Option<&serde_json::Value>) -> Option<String> {
        s.and_then(|x| x.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    grab(v.get("transcript"))
        // Deepgram-style nested results (HTTP responses)
        .or_else(|| grab(v.pointer("/results/channels/0/alternatives/0/transcript")))
        .or_else(|| grab(v.pointer("/results/alternatives/0/transcript")))
        .or_else(|| grab(v.pointer("/result/alternatives/0/transcript")))
        // Deepgram-style per-message payload (WS/stream)
        .or_else(|| grab(v.pointer("/channel/alternatives/0/transcript")))
        // Fallback: iterate any top-level alternatives array
        .or_else(|| {
            if let Some(alts) = v.get("alternatives").and_then(|a| a.as_array()) {
                for alt in alts {
                    if let Some(t) = grab(alt.get("transcript")) {
                        return Some(t);
                    }
                }
            }
            None
        })
}

fn maybe_pretty_json(input: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(input)
        .ok()
        .and_then(|v| serde_json::to_string_pretty(&v).ok())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DiarizedSegment {
    speaker: String,
    text: String,
}

#[derive(Debug, Clone)]
struct DiarizedWord {
    speaker: String,
    word: String,
}

/// Word with timing information from ASR response
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TimedWord {
    word: String,
    start: f64,
    end: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    speaker: Option<String>,
}

fn format_timestamp_mmss(sec: f64) -> String {
    let total_ms = (sec.max(0.0) * 1000.0).round() as u64;
    let hours = total_ms / 3_600_000;
    let mins = (total_ms % 3_600_000) / 60_000;
    let secs = (total_ms % 60_000) / 1000;
    let millis = total_ms % 1000;
    if hours > 0 {
        format!("{:02}:{:02}:{:02}.{:03}", hours, mins, secs, millis)
    } else {
        format!("{:02}:{:02}.{:03}", mins, secs, millis)
    }
}

fn speaker_ranges_from_timed_words(
    words: &[TimedWord],
    merge_gap_sec: f64,
) -> Vec<(String, Vec<(f64, f64)>)> {
    let mut by_speaker: HashMap<String, Vec<(f64, f64)>> = HashMap::new();
    for w in words {
        let speaker = w
            .speaker
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let Some(speaker) = speaker else {
            continue;
        };
        if !w.start.is_finite() || !w.end.is_finite() {
            continue;
        }
        let start = w.start.min(w.end);
        let end = w.start.max(w.end);
        if end < start {
            continue;
        }
        by_speaker
            .entry(speaker.to_string())
            .or_default()
            .push((start, end));
    }

    let mut speakers: Vec<(String, Vec<(f64, f64)>)> = by_speaker.into_iter().collect();
    for (_, spans) in speakers.iter_mut() {
        spans.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.total_cmp(&b.1)));
        let mut merged: Vec<(f64, f64)> = Vec::new();
        for (start, end) in spans.iter().copied() {
            if let Some(last) = merged.last_mut() {
                if start <= last.1 + merge_gap_sec {
                    if end > last.1 {
                        last.1 = end;
                    }
                    continue;
                }
            }
            merged.push((start, end));
        }
        *spans = merged;
    }

    speakers.sort_by(|a, b| {
        let a_start = a.1.first().map(|(s, _)| *s).unwrap_or(f64::INFINITY);
        let b_start = b.1.first().map(|(s, _)| *s).unwrap_or(f64::INFINITY);
        a_start.total_cmp(&b_start).then_with(|| a.0.cmp(&b.0))
    });
    speakers
}

/// Ground-truth speaker turn in milliseconds for synthesized duration payloads.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ExpectedSpeakerTurn {
    speaker: String,
    start_ms: u64,
    end_ms: u64,
}

#[derive(Debug, Clone, Default)]
struct MidpointDiarizationEval {
    turns_total: u64,
    turns_with_prediction: u64,
    turns_correct: u64,
    predicted_speaker_count: usize,
}

fn canonical_speaker_label(label: &str) -> String {
    label.trim().to_ascii_lowercase()
}

fn predicted_speaker_at_midpoint(
    timed_words: &[TimedWord],
    midpoint_sec: f64,
    tolerance_sec: f64,
) -> Option<String> {
    let mut best: Option<(&str, f64)> = None;
    for w in timed_words {
        let speaker = w.speaker.as_deref().unwrap_or("").trim();
        if speaker.is_empty() {
            continue;
        }
        if !w.start.is_finite() || !w.end.is_finite() {
            continue;
        }
        let start = w.start.min(w.end);
        let end = w.start.max(w.end);
        if end < start {
            continue;
        }
        let dist = if midpoint_sec < start {
            start - midpoint_sec
        } else if midpoint_sec > end {
            midpoint_sec - end
        } else {
            0.0
        };
        match best {
            None => best = Some((speaker, dist)),
            Some((_, best_dist)) if dist < best_dist => best = Some((speaker, dist)),
            _ => {}
        }
        if dist == 0.0 {
            break;
        }
    }
    match best {
        Some((speaker, dist)) if dist <= tolerance_sec => Some(canonical_speaker_label(speaker)),
        _ => None,
    }
}

fn greedy_weight_assignment(counts: &[Vec<u64>]) -> Vec<Option<usize>> {
    let expected_len = counts.len();
    let predicted_len = counts.first().map(|r| r.len()).unwrap_or(0);
    let mut entries: Vec<(u64, usize, usize)> = Vec::new();
    for (i, row) in counts.iter().enumerate() {
        for (j, c) in row.iter().enumerate() {
            if *c > 0 {
                entries.push((*c, i, j));
            }
        }
    }
    entries.sort_by(|a, b| b.0.cmp(&a.0));
    let mut assignment: Vec<Option<usize>> = vec![None; expected_len];
    let mut expected_used = vec![false; expected_len];
    let mut predicted_used = vec![false; predicted_len];
    for (_, i, j) in entries {
        if !expected_used[i] && !predicted_used[j] {
            assignment[i] = Some(j);
            expected_used[i] = true;
            predicted_used[j] = true;
        }
    }
    assignment
}

fn best_weight_assignment(counts: &[Vec<u64>]) -> Vec<Option<usize>> {
    let expected_len = counts.len();
    if expected_len == 0 {
        return Vec::new();
    }
    let predicted_len = counts.first().map(|r| r.len()).unwrap_or(0);
    if predicted_len == 0 {
        return vec![None; expected_len];
    }
    if predicted_len > 63 {
        return greedy_weight_assignment(counts);
    }

    fn solve(
        i: usize,
        used: u64,
        counts: &[Vec<u64>],
        memo: &mut HashMap<(usize, u64), u64>,
        decision: &mut HashMap<(usize, u64), Option<usize>>,
    ) -> u64 {
        if i >= counts.len() {
            return 0;
        }
        if let Some(v) = memo.get(&(i, used)) {
            return *v;
        }
        let mut best = solve(i + 1, used, counts, memo, decision);
        let mut best_choice: Option<usize> = None;
        for j in 0..counts[i].len() {
            let bit = 1u64 << j;
            if (used & bit) != 0 {
                continue;
            }
            let score = counts[i][j] + solve(i + 1, used | bit, counts, memo, decision);
            if score > best {
                best = score;
                best_choice = Some(j);
            }
        }
        memo.insert((i, used), best);
        decision.insert((i, used), best_choice);
        best
    }

    let mut memo: HashMap<(usize, u64), u64> = HashMap::new();
    let mut decision: HashMap<(usize, u64), Option<usize>> = HashMap::new();
    let _ = solve(0, 0, counts, &mut memo, &mut decision);

    let mut assignment: Vec<Option<usize>> = vec![None; expected_len];
    let mut used = 0u64;
    for i in 0..expected_len {
        let choice = decision.get(&(i, used)).copied().unwrap_or(None);
        assignment[i] = choice;
        if let Some(j) = choice {
            used |= 1u64 << j;
        }
    }
    assignment
}

fn evaluate_midpoint_diarization(
    expected_turns: &[ExpectedSpeakerTurn],
    timed_words: &[TimedWord],
) -> Option<MidpointDiarizationEval> {
    let mut midpoint_samples: Vec<(String, Option<String>)> = Vec::new();
    let mut expected_labels: std::collections::HashSet<String> = std::collections::HashSet::new();
    for turn in expected_turns {
        if turn.end_ms <= turn.start_ms {
            continue;
        }
        let expected = canonical_speaker_label(&turn.speaker);
        if expected.is_empty() {
            continue;
        }
        let midpoint_ms = turn
            .start_ms
            .saturating_add((turn.end_ms - turn.start_ms) / 2);
        let midpoint_sec = (midpoint_ms as f64) / 1000.0;
        let predicted = predicted_speaker_at_midpoint(timed_words, midpoint_sec, 0.35);
        expected_labels.insert(expected.clone());
        midpoint_samples.push((expected, predicted));
    }
    if midpoint_samples.is_empty() || expected_labels.len() < 2 {
        return None;
    }

    let turns_total = midpoint_samples.len() as u64;
    let turns_with_prediction = midpoint_samples
        .iter()
        .filter(|(_, pred)| pred.is_some())
        .count() as u64;

    let mut expected_vec: Vec<String> = expected_labels.into_iter().collect();
    expected_vec.sort();
    let mut predicted_set: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (_, pred) in midpoint_samples.iter() {
        if let Some(label) = pred.as_ref() {
            predicted_set.insert(label.clone());
        }
    }
    let mut predicted_vec: Vec<String> = predicted_set.into_iter().collect();
    predicted_vec.sort();

    if predicted_vec.is_empty() {
        return Some(MidpointDiarizationEval {
            turns_total,
            turns_with_prediction,
            turns_correct: 0,
            predicted_speaker_count: 0,
        });
    }

    let mut expected_idx: HashMap<String, usize> = HashMap::new();
    for (idx, label) in expected_vec.iter().enumerate() {
        expected_idx.insert(label.clone(), idx);
    }
    let mut predicted_idx: HashMap<String, usize> = HashMap::new();
    for (idx, label) in predicted_vec.iter().enumerate() {
        predicted_idx.insert(label.clone(), idx);
    }

    let mut counts: Vec<Vec<u64>> = vec![vec![0; predicted_vec.len()]; expected_vec.len()];
    for (expected, predicted) in midpoint_samples.iter() {
        let Some(predicted) = predicted.as_ref() else {
            continue;
        };
        if let (Some(&ei), Some(&pi)) = (expected_idx.get(expected), predicted_idx.get(predicted)) {
            counts[ei][pi] = counts[ei][pi].saturating_add(1);
        }
    }

    let assignment = best_weight_assignment(&counts);
    let mut predicted_to_expected: HashMap<usize, usize> = HashMap::new();
    for (ei, maybe_pi) in assignment.into_iter().enumerate() {
        if let Some(pi) = maybe_pi {
            predicted_to_expected.insert(pi, ei);
        }
    }

    let mut turns_correct = 0u64;
    for (expected, predicted) in midpoint_samples.iter() {
        let Some(predicted) = predicted.as_ref() else {
            continue;
        };
        let (Some(&ei_expected), Some(&pi)) =
            (expected_idx.get(expected), predicted_idx.get(predicted))
        else {
            continue;
        };
        if predicted_to_expected
            .get(&pi)
            .map(|ei| *ei == ei_expected)
            .unwrap_or(false)
        {
            turns_correct = turns_correct.saturating_add(1);
        }
    }

    Some(MidpointDiarizationEval {
        turns_total,
        turns_with_prediction,
        turns_correct,
        predicted_speaker_count: predicted_vec.len(),
    })
}

fn speaker_label_from_value(v: &serde_json::Value) -> Option<String> {
    if let Some(s) = v.as_str() {
        let t = s.trim();
        if !t.is_empty() {
            return Some(t.to_string());
        }
    }
    if let Some(n) = v.as_i64() {
        return Some(format!("SPEAKER_{:02}", n));
    }
    if let Some(n) = v.as_u64() {
        return Some(format!("SPEAKER_{:02}", n));
    }
    None
}

fn append_word_items(val: &serde_json::Value, acc: &mut Vec<DiarizedWord>) {
    let Some(items) = val.as_array() else {
        return;
    };
    for item in items {
        let Some(speaker) = item
            .get("speaker")
            .and_then(|v| speaker_label_from_value(v))
        else {
            continue;
        };
        let word_opt = item
            .get("punctuated_word")
            .and_then(|v| v.as_str())
            .or_else(|| item.get("word").and_then(|v| v.as_str()))
            .or_else(|| item.get("text").and_then(|v| v.as_str()));
        if let Some(w) = word_opt {
            let trimmed = w.trim();
            if !trimmed.is_empty() {
                acc.push(DiarizedWord {
                    speaker: speaker.to_string(),
                    word: trimmed.to_string(),
                });
            }
        }
    }
}

/// Extract timed words (with start/end timestamps) from API response
fn timed_words_from_value(v: &serde_json::Value) -> Vec<TimedWord> {
    let mut words: Vec<TimedWord> = Vec::new();

    fn extract_words(arr: &serde_json::Value, acc: &mut Vec<TimedWord>) {
        let Some(items) = arr.as_array() else { return };
        for item in items {
            let word_text = item
                .get("punctuated_word")
                .and_then(|v| v.as_str())
                .or_else(|| item.get("word").and_then(|v| v.as_str()))
                .or_else(|| item.get("text").and_then(|v| v.as_str()));
            let start = item.get("start").and_then(|v| v.as_f64());
            let end = item.get("end").and_then(|v| v.as_f64());
            if let (Some(w), Some(s), Some(e)) = (word_text, start, end) {
                let trimmed = w.trim();
                if !trimmed.is_empty() {
                    let speaker = item
                        .get("speaker")
                        .and_then(|v| speaker_label_from_value(v));
                    acc.push(TimedWord {
                        word: trimmed.to_string(),
                        start: s,
                        end: e,
                        speaker,
                    });
                }
            }
        }
    }

    // Try batch format: /results/channels/0/alternatives/0/words
    if let Some(results) = v.get("results") {
        if let Some(channels) = results.get("channels").and_then(|c| c.as_array()) {
            for ch in channels {
                if let Some(alts) = ch.get("alternatives").and_then(|a| a.as_array()) {
                    for alt in alts {
                        if let Some(w) = alt.get("words") {
                            extract_words(w, &mut words);
                        }
                    }
                }
            }
            if !words.is_empty() {
                return words;
            }
        }
    }

    // Try streaming format: /channel/alternatives/0/words
    if let Some(channel) = v.get("channel") {
        if let Some(alts) = channel.get("alternatives").and_then(|a| a.as_array()) {
            for alt in alts {
                if let Some(w) = alt.get("words") {
                    extract_words(w, &mut words);
                }
            }
        }
    }

    words
}

fn diarized_words_from_value(v: &serde_json::Value) -> Vec<DiarizedWord> {
    let mut words: Vec<DiarizedWord> = Vec::new();

    if let Some(results) = v.get("results") {
        if let Some(channels) = results.get("channels").and_then(|c| c.as_array()) {
            for ch in channels {
                if let Some(alts) = ch.get("alternatives").and_then(|a| a.as_array()) {
                    for alt in alts {
                        if let Some(w) = alt.get("words") {
                            append_word_items(w, &mut words);
                        }
                    }
                }
            }
            if !words.is_empty() {
                return words;
            }
        }
        if let Some(alts) = results.get("alternatives").and_then(|a| a.as_array()) {
            for alt in alts {
                if let Some(w) = alt.get("words") {
                    append_word_items(w, &mut words);
                }
            }
            if !words.is_empty() {
                return words;
            }
        }
        if let Some(utterances) = results.get("utterances").and_then(|u| u.as_array()) {
            for utt in utterances {
                if let Some(w) = utt.get("words") {
                    append_word_items(w, &mut words);
                }
            }
            if !words.is_empty() {
                return words;
            }
        }
        if let Some(w) = results.get("words") {
            append_word_items(w, &mut words);
            if !words.is_empty() {
                return words;
            }
        }
    }

    if let Some(channel) = v.get("channel") {
        if let Some(alts) = channel.get("alternatives").and_then(|a| a.as_array()) {
            for alt in alts {
                if let Some(w) = alt.get("words") {
                    append_word_items(w, &mut words);
                }
            }
        }
        if !words.is_empty() {
            return words;
        }
    }

    if let Some(alts) = v.get("alternatives").and_then(|a| a.as_array()) {
        for alt in alts {
            if let Some(w) = alt.get("words") {
                append_word_items(w, &mut words);
            }
        }
        if !words.is_empty() {
            return words;
        }
    }

    if let Some(w) = v.get("words") {
        append_word_items(w, &mut words);
    }

    words
}

fn diarized_segments_from_paragraphs(v: &serde_json::Value) -> Vec<DiarizedSegment> {
    let mut segs: Vec<DiarizedSegment> = Vec::new();

    fn collect_from_container(container: &serde_json::Value, segs: &mut Vec<DiarizedSegment>) {
        let para_arr = if let Some(arr) = container.as_array() {
            Some(arr)
        } else if let Some(arr) = container.get("paragraphs").and_then(|p| p.as_array()) {
            Some(arr)
        } else {
            container
                .get("paragraphs")
                .and_then(|p| p.get("paragraphs"))
                .and_then(|p| p.as_array())
        };
        let Some(paragraphs) = para_arr else {
            return;
        };
        for para in paragraphs {
            let Some(speaker) = para
                .get("speaker")
                .and_then(|v| speaker_label_from_value(v))
            else {
                continue;
            };
            let mut text_opt = para
                .get("transcript")
                .and_then(|t| t.as_str())
                .or_else(|| para.get("text").and_then(|t| t.as_str()))
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            if text_opt.is_none() {
                if let Some(sentences) = para.get("sentences").and_then(|s| s.as_array()) {
                    let mut parts: Vec<String> = Vec::new();
                    for s in sentences {
                        if let Some(t) = s
                            .get("text")
                            .or_else(|| s.get("sentence"))
                            .or_else(|| s.get("transcript"))
                            .and_then(|t| t.as_str())
                        {
                            let tt = t.trim();
                            if !tt.is_empty() {
                                parts.push(tt.to_string());
                            }
                        }
                    }
                    if !parts.is_empty() {
                        text_opt = Some(parts.join(" "));
                    }
                }
            }
            if let Some(text) = text_opt {
                segs.push(DiarizedSegment { speaker, text });
            }
        }
    }

    if let Some(results) = v.get("results") {
        if let Some(channels) = results.get("channels").and_then(|c| c.as_array()) {
            for ch in channels {
                if let Some(alts) = ch.get("alternatives").and_then(|a| a.as_array()) {
                    for alt in alts {
                        if let Some(p) = alt.get("paragraphs") {
                            collect_from_container(p, &mut segs);
                        }
                    }
                }
            }
        }
        if let Some(p) = results.get("paragraphs") {
            collect_from_container(p, &mut segs);
        }
    }
    if let Some(p) = v.get("paragraphs") {
        collect_from_container(p, &mut segs);
    }

    segs
}

fn diarized_segments_from_utterances(v: &serde_json::Value) -> Vec<DiarizedSegment> {
    let mut segs: Vec<DiarizedSegment> = Vec::new();
    let mut collect = |src: Option<&serde_json::Value>| {
        if let Some(arr) = src.and_then(|u| u.as_array()) {
            for utt in arr {
                let Some(speaker) = utt.get("speaker").and_then(|v| speaker_label_from_value(v))
                else {
                    continue;
                };
                let text_opt = utt
                    .get("transcript")
                    .and_then(|t| t.as_str())
                    .or_else(|| utt.get("text").and_then(|t| t.as_str()))
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                if let Some(text) = text_opt {
                    segs.push(DiarizedSegment { speaker, text });
                }
            }
        }
    };
    collect(v.pointer("/results/utterances"));
    collect(v.get("utterances"));
    segs
}

fn diarized_segments_from_words(words: Vec<DiarizedWord>) -> Vec<DiarizedSegment> {
    if words.is_empty() {
        return Vec::new();
    }
    let mut segs: Vec<DiarizedSegment> = Vec::new();
    let mut cur_speaker = words[0].speaker.clone();
    let mut cur_text = String::new();
    let append_word = |buf: &mut String, w: &str| {
        if buf.is_empty() {
            buf.push_str(w);
        } else if w
            .chars()
            .next()
            .map(|c| matches!(c, '.' | ',' | '?' | '!' | ';' | ':' | ')'))
            .unwrap_or(false)
        {
            buf.push_str(w);
        } else {
            buf.push(' ');
            buf.push_str(w);
        }
    };
    for w in words {
        if w.speaker != cur_speaker {
            if !cur_text.is_empty() {
                segs.push(DiarizedSegment {
                    speaker: cur_speaker.clone(),
                    text: cur_text.clone(),
                });
            }
            cur_speaker = w.speaker;
            cur_text.clear();
        }
        append_word(&mut cur_text, &w.word);
    }
    if !cur_text.is_empty() {
        segs.push(DiarizedSegment {
            speaker: cur_speaker,
            text: cur_text,
        });
    }
    segs
}

fn extract_diarized_segments(v: &serde_json::Value) -> Vec<DiarizedSegment> {
    let paras = diarized_segments_from_paragraphs(v);
    if !paras.is_empty() {
        eprintln!(
            "[diar-extract] Found {} segments from paragraphs",
            paras.len()
        );
        return paras;
    }
    let utts = diarized_segments_from_utterances(v);
    if !utts.is_empty() {
        eprintln!(
            "[diar-extract] Found {} segments from utterances",
            utts.len()
        );
        return utts;
    }
    let words = diarized_words_from_value(v);
    let segs = diarized_segments_from_words(words.clone());
    if words.is_empty() {
        // Check if words exist but have no valid speakers
        let raw_word_count = v
            .pointer("/channel/alternatives/0/words")
            .or_else(|| v.pointer("/results/channels/0/alternatives/0/words"))
            .and_then(|w| w.as_array())
            .map(|arr| arr.len())
            .unwrap_or(0);
        if raw_word_count > 0 {
            eprintln!(
                "[diar-extract] WARNING: {} raw words but 0 with valid speakers",
                raw_word_count
            );
        }
    }
    eprintln!(
        "[diar-extract] Found {} words -> {} segments",
        words.len(),
        segs.len()
    );
    segs
}

fn format_diarized_segments(segments: &[DiarizedSegment]) -> Option<String> {
    if segments.is_empty() {
        return None;
    }
    let mut lines: Vec<String> = Vec::new();
    for seg in segments {
        let text = seg.text.trim();
        if text.is_empty() {
            continue;
        }
        lines.push(format!("  {}: {}", seg.speaker, text));
    }
    if lines.is_empty() {
        None
    } else {
        Some(lines.join("\n"))
    }
}

fn diarized_plain_text(segments: &[DiarizedSegment]) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    for seg in segments {
        let text = seg.text.trim();
        if !text.is_empty() {
            parts.push(text.to_string());
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(" "))
    }
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
struct ApiMetrics {
    #[serde(default)]
    api_total_ms: Option<f64>,
    #[serde(default)]
    gpu_ms: Option<f64>,
    #[serde(default)]
    total_ms: Option<f64>,
    #[serde(default)]
    stages: Option<ApiStages>,
    // Aggregated metrics from Rust asr-api (when present)
    #[serde(default)]
    mel_gpu_ms: Option<f64>,
    #[serde(default)]
    mel_task_overhead_ms: Option<f64>,
    #[serde(default)]
    asr_gpu_ms: Option<f64>,
    #[serde(default)]
    asr_task_overhead_ms: Option<f64>,
    #[serde(default)]
    mel_total_ms: Option<f64>,
    #[serde(default)]
    asr_total_ms: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
struct ApiStages {
    #[serde(default)]
    body_ms: Option<f64>,
    #[serde(default)]
    queue_ms: Option<f64>,
    #[serde(default)]
    decode_ms: Option<f64>,
    #[serde(default)]
    infer_ms: Option<f64>,
}

#[derive(Debug, Clone)]
struct Sample {
    at: Instant,
    // End-to-end client time from request start to complete response (last byte)
    client_complete_ms: Option<f64>,
    // Audio duration associated with the request (ms)
    audio_ms: Option<f64>,
    // Metrics reported by the server (e.g., nemo-asr)
    api_total_ms: Option<f64>,
    gpu_ms: Option<f64>,
    total_ms: Option<f64>,
    // Stage breakdowns (if provided by server)
    stage_body_ms: Option<f64>,
    stage_queue_ms: Option<f64>,
    stage_decode_ms: Option<f64>,
    stage_infer_ms: Option<f64>,
    // No mel/asr GPU metrics; only nemo-asr
}

#[derive(Debug)]
struct RollingMetrics {
    inner: tokio::sync::Mutex<VecDeque<Sample>>,
    window: Duration,
}

struct RollingSnapshot {
    avg_client_complete_ms: Option<f64>,
    avg_api_total_ms: Option<f64>,
    avg_gpu_ms: Option<f64>,
    avg_total_ms: Option<f64>,
    avg_body_ms: Option<f64>,
    avg_queue_ms: Option<f64>,
    avg_decode_ms: Option<f64>,
    avg_infer_ms: Option<f64>,
    // No mel/asr GPU metrics in snapshot
    throughput_audio_s: f64,
}

impl RollingMetrics {
    fn new(window: Duration) -> Self {
        Self {
            inner: tokio::sync::Mutex::new(VecDeque::new()),
            window,
        }
    }

    async fn record(&self, s: Sample) {
        let mut q = self.inner.lock().await;
        q.push_back(s);
        Self::prune_locked(&mut q, self.window);
    }

    async fn snapshot_avgs(&self) -> RollingSnapshot {
        let mut q = self.inner.lock().await;
        Self::prune_locked(&mut q, self.window);
        let mut client_sum = 0.0;
        let mut client_cnt = 0usize;
        let mut api_sum = 0.0;
        let mut api_cnt = 0usize;
        let mut gpu_sum = 0.0;
        let mut gpu_cnt = 0usize;
        let mut tot_sum = 0.0;
        let mut tot_cnt = 0usize;
        let mut body_sum = 0.0;
        let mut body_cnt = 0usize;
        let mut queue_sum = 0.0;
        let mut queue_cnt = 0usize;
        let mut decode_sum = 0.0;
        let mut decode_cnt = 0usize;
        let mut infer_sum = 0.0;
        let mut infer_cnt = 0usize;
        let mut audio_sum_ms = 0.0;
        // No mel/asr GPU metrics aggregation
        for s in q.iter() {
            if let Some(v) = s.client_complete_ms {
                client_sum += v;
                client_cnt += 1;
            }
            if let Some(v) = s.audio_ms {
                audio_sum_ms += v;
            }
            if let Some(v) = s.api_total_ms {
                api_sum += v;
                api_cnt += 1;
            }
            if let Some(v) = s.gpu_ms {
                gpu_sum += v;
                gpu_cnt += 1;
            }
            if let Some(v) = s.total_ms {
                tot_sum += v;
                tot_cnt += 1;
            }
            if let Some(v) = s.stage_body_ms {
                body_sum += v;
                body_cnt += 1;
            }
            if let Some(v) = s.stage_queue_ms {
                queue_sum += v;
                queue_cnt += 1;
            }
            if let Some(v) = s.stage_decode_ms {
                decode_sum += v;
                decode_cnt += 1;
            }
            if let Some(v) = s.stage_infer_ms {
                infer_sum += v;
                infer_cnt += 1;
            }
        }
        RollingSnapshot {
            avg_client_complete_ms: if client_cnt > 0 {
                Some(client_sum / client_cnt as f64)
            } else {
                None
            },
            avg_api_total_ms: if api_cnt > 0 {
                Some(api_sum / api_cnt as f64)
            } else {
                None
            },
            avg_gpu_ms: if gpu_cnt > 0 {
                Some(gpu_sum / gpu_cnt as f64)
            } else {
                None
            },
            avg_total_ms: if tot_cnt > 0 {
                Some(tot_sum / tot_cnt as f64)
            } else {
                None
            },
            avg_body_ms: if body_cnt > 0 {
                Some(body_sum / body_cnt as f64)
            } else {
                None
            },
            avg_queue_ms: if queue_cnt > 0 {
                Some(queue_sum / queue_cnt as f64)
            } else {
                None
            },
            avg_decode_ms: if decode_cnt > 0 {
                Some(decode_sum / decode_cnt as f64)
            } else {
                None
            },
            avg_infer_ms: if infer_cnt > 0 {
                Some(infer_sum / infer_cnt as f64)
            } else {
                None
            },
            throughput_audio_s: if self.window.as_secs_f64() > 0.0 {
                (audio_sum_ms / 1000.0) / self.window.as_secs_f64()
            } else {
                0.0
            },
        }
    }

    fn prune_locked(q: &mut VecDeque<Sample>, window: Duration) {
        let cutoff = Instant::now() - window;
        while let Some(front) = q.front() {
            if front.at < cutoff {
                q.pop_front();
            } else {
                break;
            }
        }
    }
}

// Text normalization + label resolution (aligns with test-stream.js)
#[derive(Debug, Clone, Default)]
struct Normalizer {
    subs: HashMap<String, String>,
}

impl Normalizer {
    fn new(subs: HashMap<String, String>) -> Self {
        Self { subs }
    }

    fn base_normalize(&self, s: &str) -> String {
        if s.is_empty() {
            return String::new();
        }
        let lowered = s.to_lowercase();
        let decomposed = lowered.nfkd().collect::<String>();
        let mut tmp = String::with_capacity(decomposed.len());
        for ch in decomposed.chars() {
            if ch == '_' {
                tmp.push(' ');
                continue;
            }
            let code = ch as u32;
            if (0x0300..=0x036F).contains(&code) {
                continue;
            }
            if ch.is_alphanumeric() || ch.is_whitespace() {
                tmp.push(ch);
            } else {
                tmp.push(' ');
            }
        }
        let mut out = String::with_capacity(tmp.len());
        let mut prev_space = false;
        for ch in tmp.chars() {
            if ch.is_whitespace() {
                if !prev_space {
                    out.push(' ');
                    prev_space = true;
                }
            } else {
                out.push(ch);
                prev_space = false;
            }
        }
        out.trim().to_string()
    }

    fn canonicalize(&self, s: &str) -> String {
        if s.is_empty() {
            return String::new();
        }
        s.split_whitespace()
            .map(|t| self.subs.get(t).map(|u| u.as_str()).unwrap_or(t))
            .collect::<Vec<&str>>()
            .join(" ")
    }

    fn normalize_numbers(&self, s: &str) -> String {
        if s.is_empty() {
            return String::new();
        }
        let mut map: HashMap<&'static str, i32> = HashMap::new();
        for (k, v) in [
            ("zero", 0),
            ("one", 1),
            ("two", 2),
            ("three", 3),
            ("four", 4),
            ("five", 5),
            ("six", 6),
            ("seven", 7),
            ("eight", 8),
            ("nine", 9),
            ("ten", 10),
            ("eleven", 11),
            ("twelve", 12),
            ("thirteen", 13),
            ("fourteen", 14),
            ("fifteen", 15),
            ("sixteen", 16),
            ("seventeen", 17),
            ("eighteen", 18),
            ("nineteen", 19),
            ("twenty", 20),
            ("thirty", 30),
            ("forty", 40),
            ("fifty", 50),
            ("sixty", 60),
            ("seventy", 70),
            ("eighty", 80),
            ("ninety", 90),
        ] {
            map.insert(k, v);
        }
        let toks: Vec<&str> = s.split_whitespace().collect();
        let mut out: Vec<String> = Vec::with_capacity(toks.len());
        let mut i = 0usize;
        while i < toks.len() {
            let t = toks[i];
            if t.chars().all(|c| c.is_ascii_digit()) {
                out.push(t.to_string());
                i += 1;
                continue;
            }
            if let Some(&v) = map.get(t) {
                if v >= 20 && v % 10 == 0 && i + 1 < toks.len() {
                    if let Some(&u) = map.get(toks[i + 1]) {
                        if (0..10).contains(&u) {
                            out.push((v + u).to_string());
                            i += 2;
                            continue;
                        }
                    }
                }
                out.push(v.to_string());
                i += 1;
                continue;
            }
            out.push(t.to_string());
            i += 1;
        }
        out.join(" ")
    }

    fn normalize_all(&self, s: &str) -> String {
        let base = self.base_normalize(s);
        let canon = self.canonicalize(&base);
        self.normalize_numbers(&canon)
    }
}

#[derive(Debug, Clone, Default)]
struct LabelResolver {
    numeric_join: HashMap<String, String>,
}

impl LabelResolver {
    fn from_harvard_json(text: &str) -> (Self, Normalizer) {
        let mut numeric_join = HashMap::new();
        let mut subs_map: HashMap<String, String> = HashMap::new();
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(text) {
            if let Some(obj) = v.as_object() {
                if let Some(subs) = obj.get("subs").and_then(|x| x.as_object()) {
                    for (k, arr) in subs.iter() {
                        let key = k.to_lowercase();
                        subs_map.insert(key.clone(), key.clone());
                        if let Some(arrv) = arr.as_array() {
                            for a in arrv {
                                if let Some(s) = a.as_str() {
                                    subs_map.insert(s.to_lowercase(), key.clone());
                                }
                            }
                        }
                    }
                }
                for (k, arrv) in obj.iter() {
                    if k == "subs" {
                        continue;
                    }
                    if let Some(arr) = arrv.as_array() {
                        let mut parts: Vec<String> = Vec::with_capacity(arr.len());
                        for item in arr {
                            if let Some(s) = item.as_str() {
                                parts.push(s.to_string());
                            }
                        }
                        if !parts.is_empty() {
                            numeric_join.insert(k.clone(), parts.join(" ").trim().to_string());
                        }
                    }
                }
            }
        }
        (Self { numeric_join }, Normalizer::new(subs_map))
    }

    fn resolve_for_path(&self, p: &Path) -> Option<String> {
        let stem = p.file_stem().and_then(|s| s.to_str())?;
        let digits: String = stem.chars().take_while(|c| c.is_ascii_digit()).collect();
        if !digits.is_empty() {
            if let Some(joined) = self.numeric_join.get(&digits) {
                return Some(joined.clone());
            }
        }
        // fallback: infer from filename
        let mut s = stem.to_string();
        s = s
            .trim_start_matches(|c: char| c.is_ascii_digit() || c == '-' || c == '_' || c == ' ')
            .to_string();
        s = s.replace(['-', '_'], " ");
        let mut collapsed = String::new();
        let mut prev_space = false;
        for ch in s.chars() {
            if ch.is_whitespace() {
                if !prev_space {
                    collapsed.push(' ');
                    prev_space = true;
                }
            } else {
                collapsed.push(ch);
                prev_space = false;
            }
        }
        let out = collapsed.trim().to_string();
        if out.is_empty() { None } else { Some(out) }
    }
}

fn is_testdata_dur(path: &Path) -> bool {
    let mut saw_dur = false;
    for anc in path.ancestors() {
        if let Some(name) = anc.file_name().and_then(|s| s.to_str()) {
            if name.eq_ignore_ascii_case("dur") {
                saw_dur = true;
            } else if saw_dur && name.eq_ignore_ascii_case("testdata") {
                return true;
            }
        }
    }
    false
}

fn parse_dur_transcript_text(text: &str) -> HashMap<String, String> {
    fn flush_current(
        current_name: &mut Option<String>,
        clips: &mut Vec<String>,
        out: &mut HashMap<String, String>,
    ) {
        if let Some(name) = current_name.take() {
            if !clips.is_empty() {
                let joined = clips.join(" ");
                out.insert(name, joined);
            }
            clips.clear();
        }
    }

    let mut out: HashMap<String, String> = HashMap::new();
    let mut current_name: Option<String> = None;
    let mut clips: Vec<String> = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            flush_current(&mut current_name, &mut clips, &mut out);
            continue;
        }
        if let Some((file_part, _rest)) = trimmed.split_once('|') {
            flush_current(&mut current_name, &mut clips, &mut out);
            let fname = file_part.trim();
            if !fname.is_empty() {
                current_name = Some(fname.to_string());
            }
            continue;
        }
        if trimmed.eq_ignore_ascii_case("clips:") {
            continue;
        }
        if current_name.is_some() {
            let sentence = trimmed
                .split_once('.')
                .map(|(_, rest)| rest.trim())
                .unwrap_or(trimmed);
            if !sentence.is_empty() {
                clips.push(sentence.to_string());
            }
        }
    }
    flush_current(&mut current_name, &mut clips, &mut out);
    out
}

fn parse_csv_line_basic(line: &str) -> Vec<String> {
    let mut fields: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut in_quotes = false;
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => {
                if in_quotes && chars.peek() == Some(&'"') {
                    cur.push('"');
                    chars.next();
                } else {
                    in_quotes = !in_quotes;
                }
            }
            ',' if !in_quotes => {
                let field = cur.trim_matches('\r').trim();
                fields.push(field.to_string());
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    let tail = cur.trim_matches('\r').trim();
    fields.push(tail.to_string());
    fields
}

fn parse_ms_csv_field(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(v) = trimmed.parse::<u64>() {
        return Some(v);
    }
    if let Ok(v) = trimmed.parse::<f64>() {
        if v.is_finite() && v >= 0.0 {
            return Some(v.round() as u64);
        }
    }
    None
}

fn merge_expected_turns(mut turns: Vec<ExpectedSpeakerTurn>) -> Vec<ExpectedSpeakerTurn> {
    turns.sort_by(|a, b| {
        a.start_ms
            .cmp(&b.start_ms)
            .then_with(|| a.end_ms.cmp(&b.end_ms))
            .then_with(|| a.speaker.cmp(&b.speaker))
    });
    let mut merged: Vec<ExpectedSpeakerTurn> = Vec::new();
    for turn in turns.into_iter() {
        if turn.end_ms <= turn.start_ms {
            continue;
        }
        if let Some(last) = merged.last_mut() {
            if canonical_speaker_label(&last.speaker) == canonical_speaker_label(&turn.speaker)
                && turn.start_ms <= last.end_ms
            {
                if turn.end_ms > last.end_ms {
                    last.end_ms = turn.end_ms;
                }
                continue;
            }
        }
        merged.push(turn);
    }
    merged
}

async fn load_expected_speaker_turns_from_csv(csv_path: &Path) -> Result<Vec<ExpectedSpeakerTurn>> {
    let text = fs::read_to_string(csv_path)
        .await
        .with_context(|| format!("reading diarization CSV {}", csv_path.display()))?;
    let mut lines = text.lines().filter(|l| !l.trim().is_empty());
    let header = lines
        .next()
        .map(parse_csv_line_basic)
        .unwrap_or_else(Vec::new);
    if header.is_empty() {
        return Ok(Vec::new());
    }

    let find_idx = |names: &[&str]| -> Option<usize> {
        header.iter().position(|c| {
            let normalized = c.trim().to_ascii_lowercase();
            names.iter().any(|n| normalized == *n)
        })
    };

    let speaker_idx = find_idx(&["speaker_label", "speaker", "speaker_id"]).ok_or_else(|| {
        anyhow!(
            "missing speaker column in {} (expected one of: speaker_label,speaker,speaker_id)",
            csv_path.display()
        )
    })?;
    let start_idx = find_idx(&["start_ms", "start"]).ok_or_else(|| {
        anyhow!(
            "missing start column in {} (expected one of: start_ms,start)",
            csv_path.display()
        )
    })?;
    let end_idx = find_idx(&["end_ms", "end"]).ok_or_else(|| {
        anyhow!(
            "missing end column in {} (expected one of: end_ms,end)",
            csv_path.display()
        )
    })?;

    let mut turns: Vec<ExpectedSpeakerTurn> = Vec::new();
    for line in lines {
        let cols = parse_csv_line_basic(line);
        let max_idx = speaker_idx.max(start_idx).max(end_idx);
        if cols.len() <= max_idx {
            continue;
        }
        let speaker = cols[speaker_idx].trim();
        let Some(start_ms) = parse_ms_csv_field(&cols[start_idx]) else {
            continue;
        };
        let Some(end_ms) = parse_ms_csv_field(&cols[end_idx]) else {
            continue;
        };
        if speaker.is_empty() || end_ms <= start_ms {
            continue;
        }
        turns.push(ExpectedSpeakerTurn {
            speaker: speaker.to_string(),
            start_ms,
            end_ms,
        });
    }
    Ok(merge_expected_turns(turns))
}

fn find_matching_csv_in_dir(dir: &Path, stem: &str) -> Option<PathBuf> {
    let entries = stdfs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let ext_ok = path
            .extension()
            .and_then(|s| s.to_str())
            .map(|s| s.eq_ignore_ascii_case("csv"))
            .unwrap_or(false);
        if !ext_ok {
            continue;
        }
        let this_stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        if this_stem.eq_ignore_ascii_case(stem) {
            return Some(path);
        }
    }
    None
}

fn resolve_diarization_csv_for_audio(audio_file: &Path) -> Option<PathBuf> {
    let stem = audio_file.file_stem().and_then(|s| s.to_str())?;
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Some(parent) = audio_file.parent() {
        candidates.push(parent.join(format!("{stem}.csv")));
        candidates.push(parent.join("regression").join(format!("{stem}.csv")));
    }
    candidates.push(PathBuf::from("testdata/regression").join(format!("{stem}.csv")));
    candidates.push(PathBuf::from("asr-load/testdata/regression").join(format!("{stem}.csv")));

    for c in candidates.into_iter() {
        if c.is_file() {
            return Some(c);
        }
    }

    if let Some(parent) = audio_file.parent() {
        if let Some(found) = find_matching_csv_in_dir(parent, stem) {
            return Some(found);
        }
        let reg = parent.join("regression");
        if reg.is_dir() {
            if let Some(found) = find_matching_csv_in_dir(&reg, stem) {
                return Some(found);
            }
        }
    }
    for dir in [
        Path::new("testdata/regression"),
        Path::new("asr-load/testdata/regression"),
    ] {
        if dir.is_dir() {
            if let Some(found) = find_matching_csv_in_dir(dir, stem) {
                return Some(found);
            }
        }
    }
    None
}

async fn maybe_load_diarization_csv_turns(
    audio_file: &Path,
) -> Result<Option<(PathBuf, Vec<ExpectedSpeakerTurn>)>> {
    let Some(csv_path) = resolve_diarization_csv_for_audio(audio_file) else {
        return Ok(None);
    };
    let turns = load_expected_speaker_turns_from_csv(&csv_path).await?;
    if turns.is_empty() {
        return Ok(None);
    }
    Ok(Some((csv_path, turns)))
}

async fn load_transcriptions_csv(dir: &Path) -> HashMap<String, String> {
    let mut out: HashMap<String, String> = HashMap::new();
    let path = dir.join("transcriptions.csv");
    if !path.is_file() {
        return out;
    }
    let text = match fs::read_to_string(&path).await {
        Ok(t) => t,
        Err(e) => {
            eprintln!("[transcript] Failed to read {}: {}", path.display(), e);
            return out;
        }
    };
    let mut lines = text.lines();
    let header = lines
        .next()
        .map(parse_csv_line_basic)
        .unwrap_or_else(Vec::new);
    let audio_idx = header.iter().position(|c| {
        let lower = c.trim().to_ascii_lowercase();
        lower == "audio_file" || lower == "audio file" || lower == "audio"
    });
    let transcript_idx: usize = 2;
    let mut loaded = 0usize;
    for line in lines {
        if line.trim().is_empty() {
            continue;
        }
        let cols = parse_csv_line_basic(line);
        if cols.len() <= transcript_idx {
            continue;
        }
        let transcript = cols[transcript_idx].trim();
        if transcript.is_empty() {
            continue;
        }
        let mut key_idx = audio_idx.unwrap_or(3);
        if key_idx >= cols.len() {
            key_idx = cols.len().saturating_sub(1);
        }
        if key_idx >= cols.len() {
            continue;
        }
        let audio_name = cols[key_idx].trim();
        if audio_name.is_empty() {
            continue;
        }
        out.insert(audio_name.to_string(), transcript.to_string());
        loaded += 1;
    }
    if loaded > 0 {
        println!(
            "[transcript] Loaded {} transcription(s) from {} (using column index 2)",
            loaded,
            path.display()
        );
    }
    out
}

async fn load_dur_expected_map(files: &[PathBuf]) -> HashMap<String, String> {
    let mut out: HashMap<String, String> = HashMap::new();
    for p in files.iter() {
        let Some(name) = p.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !name.eq_ignore_ascii_case("transcript.txt") {
            continue;
        }
        if let Ok(txt) = fs::read_to_string(p).await {
            for (k, v) in parse_dur_transcript_text(&txt) {
                out.insert(k, v);
            }
        }
    }
    out
}

async fn dur_expected_for_file(file: &Path) -> Option<String> {
    if !is_testdata_dur(file) {
        return None;
    }
    let parent = file.parent()?;
    let transcript_path = parent.join("transcript.txt");
    if !transcript_path.is_file() {
        return None;
    }
    match fs::read_to_string(&transcript_path).await {
        Ok(txt) => {
            let map = parse_dur_transcript_text(&txt);
            let key = file.file_name().and_then(|s| s.to_str())?;
            map.get(key).cloned()
        }
        Err(e) => {
            eprintln!("[dur] Failed to read {}: {}", transcript_path.display(), e);
            None
        }
    }
}

fn resolve_target_url(opts: &Opts, url_override: Option<&str>) -> Result<String> {
    if let Some(p) = opts.port {
        if let Some(u) = url_override {
            let mut base = Url::parse(u).with_context(|| format!("invalid --url: {}", u))?;
            // Force http scheme and provided port, preserve host/path/query
            base.set_scheme("http").ok();
            base.set_port(Some(p)).ok();
            return Ok(base.as_str().trim_end_matches('/').to_string());
        }
        // Fall back to hostname/api logic but force http and :<port>
        let host = if let Some(h) = opts.hostname.as_deref() {
            h.trim_end_matches('/').to_string()
        } else {
            "127.0.0.1".to_string()
        };
        let path = if opts.path.starts_with('/') {
            opts.path.clone()
        } else {
            format!("/{}", opts.path)
        };
        return Ok(format!("http://{}:{}{}", host, p, path));
    }

    if let Some(u) = url_override {
        return Ok(u.trim_end_matches('/').to_string());
    }

    // Allow overriding just the hostname while keeping https scheme
    let api = if let Some(host) = opts.hostname.as_deref() {
        format!("https://{}", host.trim_end_matches('/'))
    } else {
        opts.api.trim_end_matches('/').to_string()
    };
    let path = if opts.path.starts_with('/') {
        opts.path.clone()
    } else {
        format!("/{}", opts.path)
    };
    Ok(format!("{}{}", api, path))
}

/// Run regression matrix test: tests each feature combination with a limited set of files
async fn run_regression_matrix(
    opts: Opts,
    base_url: &str,
    languages: &[String],
) -> Result<RunReport> {
    println!("\n=== Regression Matrix Test ===");

    // Determine which protocols to test
    let protocols: Vec<String> = if let Some(ref protos) = opts.protos {
        protos.iter().map(|p| p.to_lowercase()).collect()
    } else {
        // Default: test both https and wss
        vec!["https".to_string(), "wss".to_string()]
    };

    // Build protocol-specific URLs
    let https_url = url_to_https(base_url)?;
    let wss_url = url_to_wss(base_url)?;

    println!("[regression] Protocols: {}", protocols.join(", "));
    println!("[regression] Languages: {}", languages.join(", "));
    println!(
        "[regression] Files per combination: {}",
        opts.regression_files
    );
    println!(
        "[regression] Thread limit: {} HTTPS, {} WSS",
        opts.regression_threads, opts.regression_wss_threads
    );

    // Load payloads - limited to regression_files
    let resolved_dirs = match opts.dir.clone() {
        Some(d) => Some(d),
        None => default_testdata_dir().map(|d| vec![d]),
    };
    let mut payloads = if resolved_dirs.is_some() {
        load_payloads(
            resolved_dirs.clone(),
            None, // s16le_dir not needed for regression
            opts.s16le_rate,
            opts.s16le_bps,
            opts.labels_json.clone(),
        )
        .await?
    } else {
        return Err(anyhow!(
            "No test data directory specified. Use --dir to specify test files."
        ));
    };

    // Sort for deterministic ordering and limit to regression_files
    payloads.all.sort_by(|a, b| a.name.cmp(&b.name));
    let limited_payloads: Vec<AudioPayload> = payloads
        .all
        .iter()
        .take(opts.regression_files)
        .cloned()
        .collect();

    if limited_payloads.is_empty() {
        return Err(anyhow!("No test files found in specified directory."));
    }
    println!("[regression] Loaded {} test files", limited_payloads.len());

    // Find heat.mp4 for diarization tests (expects multiple speakers)
    // First check loaded payloads, then try testdata/mp4/heat.mp4
    let diarization_payload: Option<AudioPayload> = payloads
        .all
        .iter()
        .find(|p| p.name == "heat.mp4")
        .cloned()
        .or_else(|| {
            // Try to load from testdata/mp4/heat.mp4 relative to first dir
            let heat_paths = [
                PathBuf::from("testdata/mp4/heat.mp4"),
                resolved_dirs
                    .as_ref()
                    .and_then(|d| d.first())
                    .map(|p| p.parent().unwrap_or(p).join("mp4/heat.mp4"))
                    .unwrap_or_default(),
            ];
            for path in &heat_paths {
                if path.exists() {
                    if let Ok(bytes) = std::fs::read(path) {
                        return Some(AudioPayload {
                            name: "heat.mp4".to_string(),
                            bytes: Bytes::from(bytes),
                            duration_ms: 0, // Duration not critical for regression
                            expected: None,
                            expected_parts: Vec::new(),
                            expected_speaker_turns: Vec::new(),
                            source_dir: path.parent().map(|p| p.to_path_buf()),
                            fetch_path: None,
                            pcm_bits_per_sample: None,
                            pcm_sample_rate: None,
                        });
                    }
                }
            }
            None
        });
    if diarization_payload.is_none() {
        println!(
            "[regression] Warning: heat.mp4 not found, diarization test will use regular files"
        );
    } else {
        println!("[regression] Using heat.mp4 for HTTPS diarization tests");
    }

    // Load heat.pcm from S3 for WSS diarization tests (WSS needs raw PCM, not container format)
    let diarization_payload_pcm: Option<AudioPayload> = {
        println!("[regression] Downloading heat.pcm from S3...");
        match download_heat_pcm_from_s3().await {
            Ok(bytes) => {
                let duration_ms = (bytes.len() as u64 * 1000) / 32000; // 16kHz mono 16-bit
                println!(
                    "[regression] Downloaded heat.pcm from S3 ({} bytes, {:.1}s)",
                    bytes.len(),
                    duration_ms as f64 / 1000.0
                );
                Some(AudioPayload {
                    name: "heat.pcm".to_string(),
                    bytes: Bytes::from(bytes),
                    duration_ms,
                    expected: None,
                    expected_parts: Vec::new(),
                    expected_speaker_turns: Vec::new(),
                    source_dir: None,
                    fetch_path: Some("s3://asr-load/features/heat.pcm".to_string()),
                    pcm_bits_per_sample: Some(16),
                    pcm_sample_rate: Some(16000),
                })
            }
            Err(e) => {
                eprintln!(
                    "[regression] ERROR: Failed to download heat.pcm from S3: {}",
                    e
                );
                eprintln!("[regression] WSS diarization tests will be skipped");
                None
            }
        }
    };
    if diarization_payload_pcm.is_some() {
        println!("[regression] Using heat.pcm for WSS diarization tests");
    }

    // Generate feature matrix
    let matrix = generate_feature_matrix();
    let total_combinations = matrix.len() * languages.len() * protocols.len();
    println!(
        "[regression] Testing {} feature combinations × {} languages × {} protocols = {} total test sets",
        matrix.len(),
        languages.len(),
        protocols.len(),
        total_combinations
    );

    // Build HTTP client (for https tests)
    let client = build_client(HttpVersion::Auto, base_url.starts_with("http://"))?;
    let bearer = opts
        .token
        .clone()
        .unwrap_or_else(|| std::env::var("TOKEN").unwrap_or_default());
    let chunk_ms = opts.chunk_ms;
    let rtf = opts.rtf;

    // Results collector
    let results: Arc<tokio::sync::Mutex<Vec<FeatureCombinationResult>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));

    // Diarized segments collectors - separate for HTTPS and WSS
    let https_diarized_collector: Arc<tokio::sync::Mutex<Vec<DiarizedSegment>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let wss_diarized_collector: Arc<tokio::sync::Mutex<Vec<DiarizedSegment>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));

    // Diarized words collector for streaming comparison (keyed by combo_name/language/protocol)
    // Key format: "combo_name/language/protocol" -> Vec<DiarizedWord>
    let diarized_words_collector: Arc<tokio::sync::Mutex<HashMap<String, Vec<DiarizedWord>>>> =
        Arc::new(tokio::sync::Mutex::new(HashMap::new()));

    // Transcript detail collector for regression tests
    let transcript_collector = TranscriptDetailCollector::new();

    // Process each protocol × feature combination × language
    for protocol in &protocols {
        let proto_base_url = if protocol == "wss" {
            &wss_url
        } else {
            &https_url
        };
        let is_wss = protocol == "wss";

        for combo in &matrix {
            for language in languages {
                println!(
                    "\n[regression] Testing {} {} / {} (ts={}, sf={}, dl={}, diar={}, interim={}, kw={})",
                    protocol.to_uppercase(),
                    combo.name,
                    language,
                    combo.timestamps,
                    combo.smart_format,
                    combo.detect_language,
                    combo.diarize,
                    combo.interim,
                    combo.keywords.is_some()
                );

                // Build URL with feature flags for this combination
                let mut combo_url = proto_base_url.to_string();
                combo_url = apply_timestamps_override(&combo_url, combo.timestamps)?;
                combo_url = apply_smart_format_override(&combo_url, combo.smart_format)?;
                combo_url = apply_detect_language_override(&combo_url, combo.detect_language)?;
                combo_url = apply_diarization_override(&combo_url, combo.diarize)?;
                combo_url = apply_keywords_override(
                    &combo_url,
                    combo.keywords.as_deref(),
                    combo.keyword_boost.unwrap_or(3.0),
                )?;
                combo_url = apply_language_override(&combo_url, language)?;
                // Interim results only apply to WSS streaming
                if is_wss {
                    combo_url = apply_interim_override(&combo_url, combo.interim)?;
                }

                // Counters for this combination
                let ok_count = Arc::new(AtomicUsize::new(0));
                let fail_count = Arc::new(AtomicUsize::new(0));
                let edit_sum = Arc::new(AtomicU64::new(0));
                let edit_count = Arc::new(AtomicU64::new(0));
                let validations: Arc<tokio::sync::Mutex<Vec<Vec<(String, bool, bool)>>>> =
                    Arc::new(tokio::sync::Mutex::new(Vec::new()));
                let errors: Arc<tokio::sync::Mutex<Vec<String>>> =
                    Arc::new(tokio::sync::Mutex::new(Vec::new()));

                // Semaphore for thread limiting - use lower concurrency for WSS
                let semaphore = if is_wss {
                    Arc::new(tokio::sync::Semaphore::new(opts.regression_wss_threads))
                } else {
                    Arc::new(tokio::sync::Semaphore::new(opts.regression_threads))
                };

                // Choose payloads: use heat.mp4 for HTTPS diarization, heat.pcm for WSS diarization
                let test_payloads: Vec<&AudioPayload> = if combo.diarize {
                    if is_wss {
                        // WSS needs raw PCM, not container format
                        if let Some(ref dp) = diarization_payload_pcm {
                            vec![dp]
                        } else if let Some(ref dp) = diarization_payload {
                            vec![dp] // Fallback to mp4 if pcm not available
                        } else {
                            limited_payloads.iter().collect()
                        }
                    } else {
                        // HTTPS can decode container formats
                        if let Some(ref dp) = diarization_payload {
                            vec![dp]
                        } else {
                            limited_payloads.iter().collect()
                        }
                    }
                } else {
                    limited_payloads.iter().collect()
                };

                // Spawn tasks for each payload
                let mut handles = Vec::new();
                for payload in test_payloads {
                    let client = client.clone();
                    let url = combo_url.clone();
                    let bearer = bearer.clone();
                    let payload = payload.clone();
                    let combo = combo.clone();
                    let ok_count = ok_count.clone();
                    let fail_count = fail_count.clone();
                    let edit_sum = edit_sum.clone();
                    let edit_count = edit_count.clone();
                    let validations = validations.clone();
                    let errors = errors.clone();
                    let semaphore = semaphore.clone();
                    // Use protocol-specific diarization collector
                    let diarized_collector = if is_wss {
                        wss_diarized_collector.clone()
                    } else {
                        https_diarized_collector.clone()
                    };
                    let diarized_words_collector = diarized_words_collector.clone();
                    let transcript_collector = transcript_collector.clone();
                    let language_for_task = language.clone();
                    let protocol_for_task = protocol.clone();

                    if is_wss {
                        // WebSocket test
                        let handle = tokio::spawn(async move {
                            let _permit = semaphore.acquire().await.unwrap();

                            match send_regression_ws(&url, &bearer, &payload, chunk_ms, rtf).await {
                                Ok((_success, transcript, json_value)) => {
                                    ok_count.fetch_add(1, Ordering::Relaxed);

                                    // Extract diarized segments if diarization was enabled
                                    if combo.diarize {
                                        let segs = extract_diarized_segments(&json_value);
                                        eprintln!(
                                            "[diar-collect] WSS {} extracted {} segments",
                                            payload.name,
                                            segs.len()
                                        );
                                        if !segs.is_empty() {
                                            let mut guard = diarized_collector.lock().await;
                                            if guard.is_empty() {
                                                eprintln!(
                                                    "[diar-collect] WSS storing {} segments",
                                                    segs.len()
                                                );
                                                *guard = segs;
                                            }
                                        }
                                        // Collect diarized words for streaming comparison
                                        let words = diarized_words_from_value(&json_value);
                                        if !words.is_empty() {
                                            let key = format!(
                                                "{}/{}/{}",
                                                combo.name, language_for_task, protocol_for_task
                                            );
                                            let mut guard = diarized_words_collector.lock().await;
                                            guard.insert(key, words);
                                        }
                                    }

                                    // Compute edit distance and record transcript
                                    if let Some(expected) = payload.expected.as_ref() {
                                        let norm = Normalizer::default();
                                        let ne = norm.normalize_all(expected);
                                        let na = norm.normalize_all(&transcript);
                                        let dist = strsim::levenshtein(&ne, &na);
                                        edit_sum.fetch_add(dist as u64, Ordering::Relaxed);
                                        edit_count.fetch_add(1, Ordering::Relaxed);

                                        // Extract timed words if available
                                        let timed_words = timed_words_from_value(&json_value);

                                        // Record transcript detail (errors only, de-duplicated)
                                        let detail_name =
                                            format!("[{}] {}", combo.name, payload.name);
                                        transcript_collector
                                            .record_http_error_with_words(
                                                detail_name,
                                                expected.clone(),
                                                transcript.clone(),
                                                timed_words,
                                            )
                                            .await;
                                    }

                                    // Validate features
                                    let validation = validate_response_for_combination(
                                        &combo,
                                        &json_value,
                                        &transcript,
                                    );
                                    validations.lock().await.push(validation);
                                }
                                Err(e) => {
                                    fail_count.fetch_add(1, Ordering::Relaxed);
                                    let err_msg = format!("{}: {}", payload.name, e);
                                    eprintln!("[regression] WSS ERROR: {}", err_msg);
                                    let mut err_lock = errors.lock().await;
                                    if err_lock.len() < 5 {
                                        err_lock.push(err_msg);
                                    }
                                }
                            }
                        });
                        handles.push(handle);
                    } else {
                        // HTTPS test
                        let handle = tokio::spawn(async move {
                            let _permit = semaphore.acquire().await.unwrap();

                            // Make the request
                            let url_with_hints = url_with_payload_hints(&url, &payload)
                                .unwrap_or_else(|_| url.clone());
                            let mut req = client.post(&url_with_hints);
                            if !bearer.is_empty() {
                                req = req.header("Authorization", format!("Bearer {}", bearer));
                            }
                            req = req.body(payload.bytes.clone());

                            match req.send().await {
                                Ok(resp) => {
                                    if resp.status().is_success() {
                                        ok_count.fetch_add(1, Ordering::Relaxed);

                                        // Parse response
                                        if let Ok(body) = resp.text().await {
                                            if let Ok(json_value) =
                                                serde_json::from_str::<serde_json::Value>(&body)
                                            {
                                                // Extract transcript
                                                let transcript =
                                                    extract_transcript_from_value(&json_value)
                                                        .unwrap_or_default();

                                                // Extract diarized segments if diarization was enabled
                                                if combo.diarize {
                                                    let segs =
                                                        extract_diarized_segments(&json_value);
                                                    eprintln!(
                                                        "[diar-collect] HTTPS {} extracted {} segments",
                                                        payload.name,
                                                        segs.len()
                                                    );
                                                    if !segs.is_empty() {
                                                        let mut guard =
                                                            diarized_collector.lock().await;
                                                        if guard.is_empty() {
                                                            eprintln!(
                                                                "[diar-collect] HTTPS storing {} segments",
                                                                segs.len()
                                                            );
                                                            *guard = segs;
                                                        }
                                                    }
                                                    // Collect diarized words for streaming comparison
                                                    let words =
                                                        diarized_words_from_value(&json_value);
                                                    if !words.is_empty() {
                                                        let key = format!(
                                                            "{}/{}/{}",
                                                            combo.name,
                                                            language_for_task,
                                                            protocol_for_task
                                                        );
                                                        let mut guard =
                                                            diarized_words_collector.lock().await;
                                                        guard.insert(key, words);
                                                    }
                                                }

                                                // Compute edit distance and record transcript
                                                if let Some(expected) = payload.expected.as_ref() {
                                                    let norm = Normalizer::default();
                                                    let ne = norm.normalize_all(expected);
                                                    let na = norm.normalize_all(&transcript);
                                                    let dist = strsim::levenshtein(&ne, &na);
                                                    edit_sum
                                                        .fetch_add(dist as u64, Ordering::Relaxed);
                                                    edit_count.fetch_add(1, Ordering::Relaxed);

                                                    // Extract timed words if available
                                                    let timed_words =
                                                        timed_words_from_value(&json_value);

                                                    // Record transcript detail (errors only, de-duplicated)
                                                    let detail_name = format!(
                                                        "[{}] {}",
                                                        combo.name, payload.name
                                                    );
                                                    transcript_collector
                                                        .record_http_error_with_words(
                                                            detail_name,
                                                            expected.clone(),
                                                            transcript.clone(),
                                                            timed_words,
                                                        )
                                                        .await;
                                                }

                                                // Validate features
                                                let validation = validate_response_for_combination(
                                                    &combo,
                                                    &json_value,
                                                    &transcript,
                                                );
                                                validations.lock().await.push(validation);
                                            }
                                        }
                                    } else {
                                        fail_count.fetch_add(1, Ordering::Relaxed);
                                        let status = resp.status();
                                        let err_msg = format!("{}: HTTP {}", payload.name, status);
                                        eprintln!("[regression] HTTPS ERROR: {}", err_msg);
                                        let mut err_lock = errors.lock().await;
                                        if err_lock.len() < 5 {
                                            err_lock.push(err_msg);
                                        }
                                    }
                                }
                                Err(e) => {
                                    fail_count.fetch_add(1, Ordering::Relaxed);
                                    let err_msg = format!("{}: {}", payload.name, e);
                                    eprintln!("[regression] HTTPS ERROR: {}", err_msg);
                                    let mut err_lock = errors.lock().await;
                                    if err_lock.len() < 5 {
                                        err_lock.push(err_msg);
                                    }
                                }
                            }
                        });
                        handles.push(handle);
                    }
                }

                // Wait for all tasks
                for handle in handles {
                    let _ = handle.await;
                }

                // Aggregate validation results
                let all_validations = validations.lock().await;
                let mut feature_validations: HashMap<String, (usize, usize)> = HashMap::new(); // (present, total)

                for v_list in all_validations.iter() {
                    for (feature, expected, actual) in v_list {
                        let entry = feature_validations.entry(feature.clone()).or_insert((0, 0));
                        entry.1 += 1;
                        if *expected == *actual || (*expected && *actual) {
                            entry.0 += 1;
                        }
                    }
                }

                let final_ok = ok_count.load(Ordering::Relaxed);
                let final_fail = fail_count.load(Ordering::Relaxed);
                let final_edit_sum = edit_sum.load(Ordering::Relaxed);
                let final_edit_count = edit_count.load(Ordering::Relaxed);
                let final_errors = errors.lock().await.clone();

                let edit_mean = if final_edit_count > 0 {
                    (final_edit_sum as f64) / (final_edit_count as f64)
                } else {
                    0.0
                };

                // Build feature validation results
                let mut fv_results = Vec::new();
                for (feature, (present, total)) in &feature_validations {
                    let expected_present = match feature.as_str() {
                        "timestamps" => combo.timestamps,
                        "smart_format" => combo.smart_format,
                        "detect_language" => combo.detect_language,
                        "diarize" => combo.diarize,
                        // diar:* subtests are enabled when diarize is enabled
                        f if f.starts_with("diar:") => combo.diarize,
                        // interim validation handled separately via request success
                        "interim" => false,
                        _ => false,
                    };
                    let pass_rate = if *total > 0 {
                        (*present as f64) / (*total as f64)
                    } else {
                        0.0
                    };
                    // For enabled features: pass if present in >90% of responses
                    // For disabled features: always pass (we don't require absence)
                    let passed = if expected_present {
                        pass_rate >= 0.9
                    } else {
                        true // Don't fail for disabled features
                    };

                    fv_results.push(FeatureValidation {
                        feature: feature.clone(),
                        enabled: expected_present,
                        expected_present,
                        actually_present_count: *present,
                        total_checked: *total,
                        pass_rate,
                        passed,
                    });
                }

                let combo_passed = final_fail == 0 && fv_results.iter().all(|f| f.passed);

                println!(
                    "[regression]   Result: {} OK, {} failed, edit_dist_mean={:.2}, passed={}",
                    final_ok, final_fail, edit_mean, combo_passed
                );

                results.lock().await.push(FeatureCombinationResult {
                    combination: combo.clone(),
                    language: language.clone(),
                    protocol: protocol.clone(),
                    total_requests: final_ok + final_fail,
                    successful_requests: final_ok,
                    failed_requests: final_fail,
                    feature_validations: fv_results,
                    edit_distance_mean: edit_mean,
                    passed: combo_passed,
                    errors: final_errors,
                });
            } // end language loop
        } // end combo loop
    } // end protocol loop

    // Dedicated diarization service test - runs when diarize payload is available
    // Tests the diarize backend directly on port 4434
    let mut diarize_direct_passed = true;
    let mut direct_diarize_result: Option<DirectDiarizeTestResult> = None;
    let has_diarize_payload = diarization_payload_pcm.is_some();
    if has_diarize_payload {
        println!("\n");
        println!(
            "╔══════════════════════════════════════════════════════════════════════════════╗"
        );
        println!(
            "║                      DIARIZATION SERVICE TEST                                ║"
        );
        println!(
            "╠══════════════════════════════════════════════════════════════════════════════╣"
        );
        println!(
            "║  Endpoint: port 4434 /diarize (direct service test)                          ║"
        );
        println!(
            "║  ────────────────────────────────────────────────────────────────────────    ║"
        );

        // Use the S3-downloaded heat.pcm if available
        if let Some(ref pcm_payload) = diarization_payload_pcm {
            let pcm_bytes = &pcm_payload.bytes;
            let audio_duration_secs = pcm_bytes.len() as f64 / 32000.0;
            println!(
                "║  Audio: heat.pcm ({} bytes, {:.1}s at 16kHz)",
                pcm_bytes.len(),
                audio_duration_secs
            );

            // Test direct diarize endpoint
            match test_diarize_service_direct(base_url, &bearer, pcm_bytes).await {
                Ok((passed, num_speakers, raw_segments)) => {
                    // Convert raw JSON segments to DiarizeSegment structs
                    let segments: Vec<DiarizeSegment> = raw_segments
                        .iter()
                        .filter_map(|seg| {
                            Some(DiarizeSegment {
                                speaker: seg.get("speaker")?.as_str()?.to_string(),
                                start: seg.get("start")?.as_f64()?,
                                end: seg.get("end")?.as_f64()?,
                                text: seg
                                    .get("text")
                                    .and_then(|t| t.as_str())
                                    .map(|s| s.to_string()),
                            })
                        })
                        .collect();

                    direct_diarize_result = Some(DirectDiarizeTestResult {
                        passed,
                        num_speakers,
                        num_segments: segments.len(),
                        audio_duration_secs,
                        error: None,
                        segments,
                    });
                    if passed {
                        println!(
                            "║  Result: {} speakers, {} segments                                    | PASS",
                            num_speakers,
                            raw_segments.len()
                        );
                    } else {
                        println!(
                            "║  Result: {} speakers (expected >=2), {} segments                     | FAIL",
                            num_speakers,
                            raw_segments.len()
                        );
                        diarize_direct_passed = false;
                    }
                }
                Err(e) => {
                    let err_msg = e.to_string();
                    println!(
                        "║  Error: {}                                                     | FAIL",
                        if err_msg.len() > 50 {
                            &err_msg[..50]
                        } else {
                            &err_msg
                        }
                    );
                    direct_diarize_result = Some(DirectDiarizeTestResult {
                        passed: false,
                        num_speakers: 0,
                        num_segments: 0,
                        audio_duration_secs,
                        error: Some(err_msg),
                        segments: Vec::new(),
                    });
                    diarize_direct_passed = false;
                }
            }
        } else {
            let err_msg =
                "heat.pcm not available from S3 - cannot run direct diarize test".to_string();
            println!(
                "║  Error: heat.pcm not available from S3                              | FAIL"
            );
            direct_diarize_result = Some(DirectDiarizeTestResult {
                passed: false,
                num_speakers: 0,
                num_segments: 0,
                audio_duration_secs: 0.0,
                error: Some(err_msg),
                segments: Vec::new(),
            });
            diarize_direct_passed = false;
        }
        println!(
            "║                                                                              ║"
        );
        println!(
            "╚══════════════════════════════════════════════════════════════════════════════╝"
        );
        println!("");
    }

    // Callback test placeholder - TODO: implement callback test
    let callback_test_result: Option<CallbackTestResult> = None;

    // Generate comprehensive report
    let all_results = results.lock().await.clone();
    let passed_count = all_results.iter().filter(|r| r.passed).count();
    let failed_count = all_results.iter().filter(|r| !r.passed).count();
    let overall_passed = failed_count == 0 && diarize_direct_passed;

    // Generate KSUID for this report
    let report_id = Ksuid::new(None, None).to_string();

    let summary = if overall_passed {
        format!(
            "PASSED: All {} test sets passed ({} features × {} languages × {} protocols)",
            all_results.len(),
            matrix.len(),
            languages.len(),
            protocols.len()
        )
    } else {
        let failed_names: Vec<_> = all_results
            .iter()
            .filter(|r| !r.passed)
            .map(|r| format!("{}/{}/{}", r.protocol, r.combination.name, r.language))
            .collect();
        format!(
            "FAILED: {} of {} test sets failed: {}",
            failed_count,
            all_results.len(),
            failed_names.join(", ")
        )
    };

    // Handle baseline comparison if provided
    // Try run-level baseline first, then fall back to per-target baseline
    let (baseline_id, comparison) = if let Some(baseline_ksuid) = opts.regression_baseline.as_ref()
    {
        println!(
            "\n[regression] Downloading baseline report: {}",
            baseline_ksuid
        );

        // First try as run-level report
        let baseline_result = match download_regression_run_report(baseline_ksuid).await {
            Ok(run_baseline) => {
                println!(
                    "[regression] Found run-level baseline with {} targets",
                    run_baseline.target_reports.len()
                );
                // Find matching target in run-level baseline
                let target_key = base_url.to_string();
                let target_label = server_label(base_url);

                // Try exact match first, then by server label
                let matching_baseline =
                    run_baseline.target_reports.get(&target_key).or_else(|| {
                        run_baseline
                            .target_reports
                            .iter()
                            .find(|(k, _)| server_label(k) == target_label)
                            .map(|(_, v)| v)
                    });

                match matching_baseline {
                    Some(baseline) => {
                        println!(
                            "[regression] Matched target: {} ({})",
                            baseline.target,
                            if baseline.overall_passed {
                                "PASSED"
                            } else {
                                "FAILED"
                            }
                        );
                        Ok(baseline.clone())
                    }
                    None => {
                        eprintln!(
                            "[regression] No matching target found in run-level baseline for {}",
                            target_label
                        );
                        eprintln!(
                            "[regression] Available targets: {:?}",
                            run_baseline
                                .target_reports
                                .keys()
                                .map(|k| server_label(k))
                                .collect::<Vec<_>>()
                        );
                        Err(anyhow!("no matching target in run-level baseline"))
                    }
                }
            }
            Err(_) => {
                // Fall back to per-target baseline
                println!("[regression] Trying per-target baseline...");
                download_regression_report(baseline_ksuid).await
            }
        };

        match baseline_result {
            Ok(baseline) => {
                println!(
                    "[regression] Baseline: {} ({})",
                    baseline.id,
                    if baseline.overall_passed {
                        "PASSED"
                    } else {
                        "FAILED"
                    }
                );
                let cmp = compare_regression_reports(
                    &RegressionMatrixReport {
                        schema_version: REPORT_SCHEMA_VERSION.to_string(),
                        id: report_id.clone(),
                        timestamp: chrono::Utc::now().to_rfc3339(),
                        target: base_url.to_string(),
                        languages: languages.to_vec(),
                        files_per_combination: limited_payloads.len(),
                        thread_limit: opts.regression_threads,
                        combinations_tested: all_results.len(),
                        combinations_passed: passed_count,
                        combinations_failed: failed_count,
                        results: all_results.clone(),
                        overall_passed,
                        summary: summary.clone(),
                        baseline_id: None,
                        comparison: None,
                        direct_diarize_test: direct_diarize_result.clone(),
                        viewer_assets_hash: Some(viewer_assets_hash()),
                        callback_test: callback_test_result.clone(),
                    },
                    &baseline,
                );
                (Some(baseline_ksuid.clone()), Some(cmp))
            }
            Err(e) => {
                eprintln!("[regression] Failed to download baseline: {}", e);
                (Some(baseline_ksuid.clone()), None)
            }
        }
    } else {
        (None, None)
    };

    let report = RegressionMatrixReport {
        schema_version: REPORT_SCHEMA_VERSION.to_string(),
        id: report_id.clone(),
        timestamp: chrono::Utc::now().to_rfc3339(),
        target: base_url.to_string(),
        languages: languages.to_vec(),
        files_per_combination: limited_payloads.len(),
        thread_limit: opts.regression_threads,
        combinations_tested: all_results.len(),
        combinations_passed: passed_count,
        combinations_failed: failed_count,
        results: all_results.clone(),
        overall_passed,
        summary: summary.clone(),
        baseline_id,
        comparison: comparison.clone(),
        direct_diarize_test: direct_diarize_result.clone(),
        viewer_assets_hash: Some(viewer_assets_hash()),
        callback_test: callback_test_result,
    };

    // Output report
    let report_json = serde_json::to_string_pretty(&report).unwrap_or_default();
    println!("\n=== Regression Matrix Report ===");
    println!("ID: {}", report_id);
    println!("{}", report_json);

    // Upload to S3
    println!("\n[regression] Uploading report to S3...");
    match upload_regression_report(&report).await {
        Ok(s3_url) => {
            println!("[regression] Report uploaded: {}", s3_url);
            println!("[regression] Report ID: {}", report_id);
        }
        Err(e) => {
            eprintln!("[regression] Failed to upload to S3: {}", e);
            // Still write locally as fallback
            let report_filename = format!("regression-report-{}.json", report_id);
            if let Err(e) = std::fs::write(&report_filename, &report_json) {
                eprintln!("[regression] Failed to write local report: {}", e);
            } else {
                println!("[regression] Report written locally: {}", report_filename);
            }
        }
    }

    // Print comparison results if baseline was provided
    if let Some(cmp) = comparison.as_ref() {
        println!("\n=== Baseline Comparison ===");
        println!(
            "Baseline: {} ({})",
            cmp.baseline_id,
            if cmp.baseline_passed {
                "PASSED"
            } else {
                "FAILED"
            }
        );
        println!(
            "Current:  {} ({})",
            report_id,
            if cmp.current_passed {
                "PASSED"
            } else {
                "FAILED"
            }
        );

        if !cmp.regressions.is_empty() {
            println!("\nRegressions ({}):", cmp.regressions.len());
            for r in &cmp.regressions {
                println!("  - {}", r);
            }
        }
        if !cmp.improvements.is_empty() {
            println!("\nImprovements ({}):", cmp.improvements.len());
            for i in &cmp.improvements {
                println!("  + {}", i);
            }
        }

        if cmp.comparison_passed {
            println!("\n[regression] COMPARISON PASSED: No regressions detected");
        } else {
            eprintln!(
                "\n[regression] COMPARISON FAILED: {} regression(s) detected",
                cmp.regressions.len()
            );
        }
    }

    // Print summary
    println!("\n[regression] Report ID: {}", report_id);
    if overall_passed {
        println!("[regression] PASSED: {}", summary);
    } else {
        eprintln!("[regression] FAILED: {}", summary);
    }

    // Get collected diarized segments per protocol
    let https_diarized = {
        let guard = https_diarized_collector.lock().await;
        guard.clone()
    };
    let wss_diarized = {
        let guard = wss_diarized_collector.lock().await;
        guard.clone()
    };
    eprintln!(
        "[diar-collect] Final: HTTPS has {} segments, WSS has {} segments",
        https_diarized.len(),
        wss_diarized.len()
    );
    // Legacy field: use HTTPS if available, otherwise WSS
    let collected_diarized = if !https_diarized.is_empty() {
        https_diarized.clone()
    } else {
        wss_diarized.clone()
    };

    // Get collected transcript details
    let transcript_details = transcript_collector.take_details().await;
    let transcript_ok_count = transcript_collector.get_ok_count();
    let mut final_lines = vec![summary];
    append_tls_insecure_note(&mut final_lines, base_url);

    // Return a RunReport for compatibility
    Ok(RunReport {
        server: server_label(base_url),
        language: Some(languages.join(", ")),
        error_counts: Vec::new(),
        final_lines,
        chart: None,
        throughput_timeline: None,
        summary: None,
        ping_summary: None,
        location: None,
        transcript_details,
        transcript_ok_count,
        regression_id: Some(report_id),
        regression_results: Some(all_results),
        regression_comparison: comparison,
        diarized_segments: collected_diarized,
        https_diarized_segments: https_diarized,
        wss_diarized_segments: wss_diarized,
        // Diarization is now via direct_diarize_test, not matrix - set false to hide legacy section
        diarize_requested: false,
        direct_diarize_test: direct_diarize_result,
        // Callback test not run in regression mode
        callback_test: None,
        expected_speaker_turns: Vec::new(),
        diarized_timed_words: Vec::new(),
        turns_payload: None,
        req_log_duration_summary: None,
        redis_usage_summary: None,
        redis_usage_entries: Vec::new(),
        redis_command_log_summary: None,
        redis_command_logs: Vec::new(),
        postgres_usage_summary: None,
        postgres_usage_rows: Vec::new(),
    })
}

async fn run_with_url(
    opts: Opts,
    url_override: Option<&str>,
    language: &str,
    run_idx: usize,
    run_total: usize,
) -> Result<RunReport> {
    if run_total > 1 {
        println!("\n=== Target {}/{} ===", run_idx, run_total);
    }

    let mut final_lines: Vec<String> = Vec::new();
    let mut chart_series: Option<ChartSeries> = None;
    let mut host_summary: Option<HostSummary> = None;
    let req_log_duration_summary: Option<ReqLogDurationSummary> = None;
    let transcript_detail_collector = TranscriptDetailCollector::new();
    let diarized_collector: Arc<tokio::sync::Mutex<Vec<DiarizedSegment>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let mut url = resolve_target_url(&opts, url_override)?;

    // PCM mode: override path to /decode (output format derived per-payload from folder name)
    if opts.pcm {
        let mut parsed =
            Url::parse(&url).with_context(|| format!("invalid URL for PCM: {}", url))?;
        parsed.set_path("/decode");
        url = parsed.as_str().to_string();
        println!("[pcm] Targeting media-api decode endpoint: {}", url);
        println!(
            "[pcm] Output format will be derived from folder name (e.g., linear16_48 -> 16-bit 48kHz)"
        );
    }

    let chart_recorder: Option<Arc<ChartRecorder>> =
        Some(Arc::new(ChartRecorder::new(Instant::now())));

    // Optional callback listener for easy verification (start before URL mutation)
    let mut callback_handle: Option<CallbackHandle> = None;
    let mut callback_url = opts.callback.clone();
    let mut callback_method = opts.callback_method.trim().to_ascii_uppercase();
    let (url_callback, url_callback_method) = callback_params_from_url(&url);
    let mut callback_from_url = false;
    if callback_url.is_none() {
        if let Some(cb) = url_callback {
            callback_url = Some(cb);
            callback_from_url = true;
        }
        if let Some(m) = url_callback_method {
            callback_method = m;
        }
    }
    if let Some(bind) = opts.callback_listen.as_deref() {
        let handle = start_callback_listener(bind).await?;
        println!(
            "[callback] Listening for callbacks on {} (path /callback)",
            handle.addr()
        );
        if callback_url.is_none() {
            let default_url = format!("http://127.0.0.1:{}/callback", handle.addr().port());
            println!(
                "[callback] Using {} as callback URL (override with --callback)",
                default_url
            );
            callback_url = Some(default_url);
            callback_from_url = false;
        }
        callback_handle = Some(handle);
    }

    let enable_timestamps = opts.timestamps || opts.diarize;

    // Append timestamp/diarization/language/model/redact/keywords flags when requested (skip for PCM mode)
    if !opts.pcm {
        url = apply_timestamps_override(&url, enable_timestamps)?;
        url = apply_diarization_override(&url, opts.diarize)?;
        url = apply_interim_override(&url, opts.interim)?;
        url = apply_language_override(&url, language)?;
        url = apply_model_override(&url, opts.model.as_deref())?;
        url = apply_redact_override(&url, &opts.redact)?;
        url = apply_keywords_override(&url, opts.keywords.as_deref(), opts.keyword_boost)?;
        url = apply_smart_format_override(&url, opts.smart_format)?;
        url = apply_punctuate_override(&url, opts.no_punctuate)?;
        url = apply_numerals_override(&url, opts.numerals)?;
        url = apply_detect_language_override(&url, opts.detect_language)?;
    }

    let use_ws = should_use_ws(&url);
    if !use_ws && !opts.pcm {
        url = apply_http_overrides(
            &url,
            opts.chunk_ms,
            callback_url.as_deref(),
            Some(callback_method.as_str()),
        )?;
        if let Some(cb) = callback_url.as_deref() {
            let method_note = if callback_method.is_empty() {
                "<none>"
            } else {
                callback_method.as_str()
            };
            let prefix = if callback_from_url && opts.callback.is_none() {
                "[callback] Detected callback param in target URL"
            } else {
                "[callback] Requests will include"
            };
            println!(
                "{} callback={} (callback_method={})",
                prefix, cb, method_note
            );
        }
    } else if callback_url.is_some() {
        println!("[callback] Skipping callback params for WebSocket targets");
    }
    let callback_enabled_http = !use_ws && callback_url.is_some();
    let requested_http_version = HttpVersion::from_opts(&opts);

    // Resolve audio source: --file takes precedence over --dir
    let (resolved_file, mut resolved_dirs) = if let Some(file) = opts.file.clone() {
        (Some(file), None)
    } else {
        let dir = match opts.dir.clone() {
            Some(d) => Some(d),
            None => default_testdata_dir().map(|d| {
                println!("Using default --dir: {}", d.display());
                vec![d]
            }),
        };
        (None, dir)
    };
    let resolved_s16le_dir = match opts.s16le_dir.clone() {
        Some(d) => Some(d),
        None => default_s16le_dir().map(|d| {
            println!("Using default --s16le-dir: {}", d.display());
            d
        }),
    };

    if matches!(opts.strategy, Strategy::Duration | Strategy::Turns) && resolved_file.is_none() {
        let should_auto_select =
            opts.speakers > 1 || (opts.speakers == 1 && resolved_dirs.is_none());
        if should_auto_select {
            let include_baseline = matches!(opts.strategy, Strategy::Duration);
            let auto_dirs = auto_select_duration_speaker_dirs(
                opts.speakers,
                resolved_s16le_dir.as_ref(),
                include_baseline,
            )?;
            let selected = auto_dirs
                .iter()
                .map(|d| d.display().to_string())
                .collect::<Vec<_>>()
                .join(", ");
            println!(
                "[multi-speaker] Auto speaker selection (--speakers {}): {}",
                opts.speakers, selected
            );
            resolved_dirs = Some(auto_dirs);
        }
    }

    // Per-payload linear PCM hints (encoding/sample_rate) are applied later when sending requests.

    // Select and report protocol policy
    let is_http_target = url.starts_with("http://");
    let is_https_target = url.starts_with("https://");
    let http_version = match requested_http_version {
        HttpVersion::Auto => {
            if is_http_target {
                HttpVersion::Http1
            } else {
                HttpVersion::Http2
            }
        }
        HttpVersion::Http3 if !is_https_target && !use_ws => {
            return Err(anyhow!("HTTP/3 requires an https:// URL"));
        }
        other => other,
    };
    if !use_ws {
        match http_version {
            HttpVersion::Http1 => {
                if opts.port.is_some() && !matches!(requested_http_version, HttpVersion::Http1) {
                    println!("Protocol: forcing HTTP/1.1 (plain HTTP) due to --port");
                } else if matches!(requested_http_version, HttpVersion::Http1) {
                    println!("Protocol: forcing HTTP/1.1 per --h1");
                } else if is_http_target {
                    println!(
                        "Protocol: using HTTP/1.1 for http:// target (enable --h2/--h3 to override)"
                    );
                } else if is_https_target {
                    println!("Protocol: forcing HTTP/1.1 over HTTPS");
                }
            }
            HttpVersion::Http2 => {
                if is_http_target {
                    println!("Protocol: forcing HTTP/2 prior knowledge (h2c) for HTTP target");
                } else if is_https_target {
                    let note = if matches!(requested_http_version, HttpVersion::Http2) {
                        "Protocol: forcing HTTP/2 via ALPN for HTTPS target"
                    } else {
                        "Protocol: requiring HTTP/2 via ALPN for HTTPS target"
                    };
                    println!("{}", note);
                }
            }
            HttpVersion::Http3 => {
                println!("Protocol: forcing HTTP/3 (QUIC) for HTTPS target");
            }
            HttpVersion::Auto => {}
        }
    }
    // Respect provided URL/path exactly; do not auto-switch endpoints.
    println!("Target URL: {}", url);
    if use_ws {
        println!("Mode: WebSocket streaming (ws/wss only)");
    }
    let server_host = url_crate::Url::parse(&url)
        .ok()
        .and_then(|u| u.host_str().map(|s| s.to_string()));
    let server_location: Option<HostLocation> = if let Some(host) = server_host.as_deref() {
        let loc = lookup_target_location(host).await;
        let loc_label = loc
            .display_label()
            .unwrap_or_else(|| "Unknown location".to_string());
        let ip = loc.ip.as_deref().unwrap_or("<unknown ip>");
        println!(
            "[location] Target host {} resolved to {} (ip: {}, source: {})",
            host,
            loc_label,
            ip,
            loc.source()
        );
        Some(loc)
    } else {
        None
    };
    let fetch_url_mode = !use_ws && is_fetch_url_endpoint(&url);
    let client = build_client(http_version, is_http_target)?;
    let mut redis_command_log_summary: Option<RedisCommandLogSummary> = None;
    let mut redis_monitor_capture: Option<RedisMonitorCapture> = None;
    let mut redis_capture_cursor = if let Some(redis_url) = opts.redis_url.as_ref() {
        let redis_config = RedisCaptureConfig {
            url: redis_url.clone(),
            stream: opts.redis_stream.clone(),
            org_id: opts.redis_org_id.clone(),
            max_entries: opts.redis_max_entries.max(1),
        };
        match start_redis_capture(redis_config.clone()).await {
            Ok(cursor) => {
                match start_redis_monitor_capture(&redis_config) {
                    Ok(monitor) => {
                        redis_monitor_capture = Some(monitor);
                    }
                    Err(err) => {
                        redis_command_log_summary = Some(RedisCommandLogSummary {
                            enabled: false,
                            commands_captured: 0,
                            commands_embedded: 0,
                            commands_truncated: false,
                            cli: None,
                            error: Some(err.to_string()),
                        });
                    }
                }
                Some(cursor)
            }
            Err(err) => {
                final_lines.push(format!("Redis usage capture: unable to start ({})", err));
                None
            }
        }
    } else {
        None
    };
    let mut postgres_capture_cursor = if let Some(usage_db_url) = opts.usage_db_url.as_ref() {
        let pg_config = PostgresCaptureConfig {
            url: usage_db_url.clone(),
            org_id: opts.usage_db_org_id.clone(),
            max_rows: opts.usage_db_max_rows.max(1),
        };
        match start_postgres_capture(pg_config).await {
            Ok(cursor) => Some(cursor),
            Err(err) => {
                final_lines.push(format!("Postgres usage capture: unable to start ({})", err));
                None
            }
        }
    } else {
        None
    };
    if opts.redis_flushall_before_run {
        final_lines
            .push("Redis pre-run reset: FLUSHALL completed before target execution".to_string());
    }

    // Build headers behavior once
    let headers = Arc::new(HeadersSpec::from_opts(&opts));
    let ping_samples: Arc<Mutex<Vec<f64>>> = Arc::new(Mutex::new(Vec::new()));
    let ping_stop = Arc::new(AtomicBool::new(false));
    let _ping_guard = PingStopper(ping_stop.clone());
    let mut ping_handle = start_ping_probe(
        client.clone(),
        &url,
        headers.clone(),
        opts.token.clone(),
        ping_samples.clone(),
        ping_stop.clone(),
    );
    if ping_handle.is_none() {
        eprintln!("[ping] Skipping ping probe (unable to build /ha/available URL)");
    }

    // Aggregate error messages across the entire run to print at the end
    let error_counts: Arc<tokio::sync::Mutex<HashMap<String, usize>>> =
        Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    // Capture recent individual failure lines to print after the test
    let failure_log: Arc<tokio::sync::Mutex<Vec<String>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    // Track outcomes by input format for final summaries
    let format_tracker = FormatOutcomeTracker::default();
    let prewarm_status: Option<Arc<PrewarmStatus>> = (opts.deepgram
        || matches!(
            opts.strategy,
            Strategy::DeepgramCompat | Strategy::DeepgramCsvCompat
        ))
    .then(|| Arc::new(PrewarmStatus::default()));
    let mut synthesized_expected_speaker_turns: Vec<ExpectedSpeakerTurn> = Vec::new();
    let mut representative_timed_words: Vec<TimedWord> = Vec::new();
    let mut synthesized_turns_payload: Option<TurnsPayloadArtifact> = None;
    let mut diarization_csv_path: Option<PathBuf> = None;

    match opts.strategy {
        Strategy::Concurrency => {
            let mut payloads = if let Some(file) = resolved_file.clone() {
                // Load single file
                let single = load_single_payload(
                    file,
                    resolved_s16le_dir.clone(),
                    opts.s16le_rate,
                    opts.s16le_bps,
                    opts.labels_json.clone(),
                )
                .await?;
                PayloadSource::from_per_dir(vec![single])
            } else {
                // Load directory/directories
                load_payloads(
                    resolved_dirs.clone(),
                    resolved_s16le_dir.clone(),
                    opts.s16le_rate,
                    opts.s16le_bps,
                    opts.labels_json.clone(),
                )
                .await?
            };
            if opts.single {
                payloads = select_single_per_format(payloads);
            }
            if use_ws && opts.benchmark && payloads.len() > 1 {
                let merged = merge_payloads_for_ws(&payloads);
                println!(
                    "[ws] Benchmark mode: joining {} clips into a single streaming request (expected text concatenated)",
                    payloads.len()
                );
                payloads = PayloadSource::from_per_dir(vec![vec![merged]]);
            }
            if use_ws && !opts.benchmark && payloads.len() > opts.target {
                // For WS runs, honor --target as the number of clips to stream
                let mut clips = payloads.interleaved.clone();
                // Always use deterministic sorted order
                clips.sort_by(|a, b| a.name.cmp(&b.name));
                clips.truncate(opts.target);
                println!(
                    "[ws] Limiting to {} clip(s) for this run (from {} available)",
                    clips.len(),
                    payloads.len()
                );
                payloads = PayloadSource::from_per_dir(vec![clips]);
            }
            if use_ws && !opts.benchmark && opts.gap_ms > 0 {
                // Insert silence padding: gap_ms between clips, 5x gap at the end
                let gap_silence = generate_silence(opts.gap_ms);
                let end_silence = generate_silence(opts.gap_ms * 5);
                let mut seq: Vec<AudioPayload> = Vec::new();
                let mut expanded_count = 0usize;
                let items = payloads.interleaved.clone();
                let total = items.len();
                for (i, clip) in items.into_iter().enumerate() {
                    seq.push(clip);
                    expanded_count += 1;
                    let last = i + 1 == total;
                    if !last {
                        seq.push(gap_silence.clone());
                        expanded_count += 1;
                    } else {
                        seq.push(end_silence.clone());
                        expanded_count += 1;
                    }
                }
                println!(
                    "[ws] Inserted silence padding: {} clips -> {} items (gap={}ms, end={}ms)",
                    total,
                    expanded_count,
                    opts.gap_ms,
                    opts.gap_ms * 5
                );
                payloads = PayloadSource::from_per_dir(vec![seq]);
            }
            if !use_ws {
                let before = payloads.len();
                let filtered_per_dir: Vec<Vec<AudioPayload>> = payloads
                    .per_dir
                    .iter()
                    .map(|group| {
                        group
                            .iter()
                            .filter(|p| !is_silence_name(&p.name))
                            .cloned()
                            .collect()
                    })
                    .collect();
                let after_total: usize = filtered_per_dir.iter().map(|g| g.len()).sum();
                let dropped = before.saturating_sub(after_total);
                if dropped > 0 {
                    if after_total == 0 {
                        return Err(anyhow!(
                            "No non-silence payloads remain after dropping silence clips for HTTP runs"
                        ));
                    }
                    payloads = PayloadSource::from_per_dir(filtered_per_dir);
                    println!(
                        "[http] Dropping {} silence payload(s); {} remaining",
                        dropped,
                        payloads.len()
                    );
                }
            }
            println!(
                "Loaded {} payload(s) from {} dir(s)",
                payloads.len(),
                payloads.dir_count()
            );
            // Note: For streaming, we don't pre-set aggregate expected here because
            // clips may be sent in different order or with duplicates. The transcript
            // details (record_with_interim) correctly track accumulated expected.

            let mut fetch_config: Option<FetchConfig> = None;
            let mut fetch_handle: Option<StaticServerHandle> = None;
            if fetch_url_mode {
                let (cfg, handle) = start_static_server(&mut payloads).await?;
                let example_path = payloads
                    .first()
                    .and_then(|p| p.fetch_path.as_deref())
                    .unwrap_or("/payload/0");
                println!(
                    "[fetch-url] Static server listening on {}, fetch URLs use {}{}",
                    handle.addr, cfg.base_url, example_path
                );
                println!(
                    "[fetch-url] Detected /v1/listen/url endpoint; requests will send ?url=<static> instead of uploading audio bytes"
                );
                fetch_config = Some(cfg);
                fetch_handle = Some(handle);
            }

            if opts.curl {
                if use_ws {
                    println!("[curl] Skipping --curl output for WebSocket target");
                } else if !is_https_target {
                    println!("[curl] Skipping --curl output: target is not https://");
                } else if let Some(example) = payloads.first() {
                    match build_curl_command(
                        &url,
                        opts.token.as_deref(),
                        headers.as_ref(),
                        example,
                        fetch_config.as_ref(),
                    ) {
                        Ok(cmd) => {
                            println!("[curl] Example (payload {}):", example.name);
                            println!("{}", cmd);
                        }
                        Err(err) => {
                            println!("[curl] Unable to build curl example: {}", err);
                        }
                    }
                } else {
                    println!("[curl] No payload available for curl example");
                }
            }

            let duration_tracker =
                Arc::new(DurationDeltaTracker::new(opts.s16le_rate, opts.s16le_bps));
            duration_tracker.ingest_payloads(&payloads.all).await;
            let tracked_payloads = duration_tracker.payloads_tracked().await;
            let total_pcm_ms = duration_tracker.total_expected_ms().await;
            if tracked_payloads > 0 && total_pcm_ms > 0 {
                println!(
                    "[duration] Linear PCM total: {:.3} seconds across {} payload(s)",
                    (total_pcm_ms as f64) / 1000.0,
                    tracked_payloads
                );
            } else {
                println!("[duration] Linear PCM duration not available for loaded payloads");
            }

            let dir_multiplier = if !use_ws {
                payloads.dir_count().max(1)
            } else {
                1
            };
            let per_thread_target = if opts.benchmark {
                payloads.len().max(1)
            } else {
                opts.target.saturating_mul(dir_multiplier)
            };
            let target_note = if !use_ws && dir_multiplier > 1 && !opts.benchmark {
                format!(
                    " ({} dir(s) x {} per dir = {} per thread)",
                    dir_multiplier, opts.target, per_thread_target
                )
            } else if opts.benchmark {
                " (benchmark mode uses all payloads once)".to_string()
            } else {
                String::new()
            };
            println!(
                "Concurrency ramp: {} -> {} (target {} per thread{})",
                opts.start, opts.end, per_thread_target, target_note
            );

            if opts.warmup && !use_ws {
                if let Some(first) = payloads.first() {
                    run_basic_prewarm(
                        &client,
                        &url,
                        opts.token.as_deref(),
                        headers.as_ref(),
                        first,
                        opts.chunk_ms,
                        headers.verbose,
                        headers.pretty,
                        opts.diarize,
                        callback_enabled_http,
                        fetch_config.as_ref(),
                        opts.pcm,
                    )
                    .await;
                }
            }

            if let (Some(first), Some(status)) = (payloads.first(), prewarm_status.clone()) {
                run_deepgram_prewarm(
                    &client,
                    &url,
                    opts.token.as_deref(),
                    headers.as_ref(),
                    first,
                    opts.chunk_ms,
                    headers.verbose,
                    fetch_config.as_ref(),
                    Some(status),
                )
                .await;
            }

            announce_warmup(opts.warmup, use_ws);

            let mut stage = 0usize;
            let mut total_ok: usize = 0;
            let mut total_fail: usize = 0;
            let mut total_unavail: usize = 0;
            let mut total_audio_ms: u128 = 0;
            let mut conc = if opts.benchmark { 1 } else { opts.start };
            let mut records: Vec<(usize, StageStats)> = Vec::new();
            let dir_edit_totals = Arc::new(DirEditAccumulator::default());
            let dir_latency_totals = Arc::new(DirLatencyAccumulator::default());
            let payload_latency_totals: Option<Arc<PayloadLatencyAccumulator>> =
                if opts.benchmark && !use_ws {
                    Some(Arc::new(PayloadLatencyAccumulator::default()))
                } else {
                    None
                };
            if let Some(acc) = payload_latency_totals.as_ref() {
                acc.register_payloads(&payloads.all);
            }
            // Measure entire run time across all stages
            let test_start = Instant::now();

            let end_conc = if opts.benchmark { 1 } else { opts.end };
            while conc <= end_conc {
                stage += 1;
                println!("\n=== Stage {}: concurrency {} ===", stage, conc);
                let st = run_stage(
                    &client,
                    &url,
                    opts.token.as_deref(),
                    headers.clone(),
                    conc,
                    per_thread_target,
                    &payloads,
                    opts.avg_window_s,
                    opts.window_s,
                    error_counts.clone(),
                    failure_log.clone(),
                    format_tracker.clone(),
                    opts.chunk_ms,
                    opts.rtf,
                    fetch_config.clone(),
                    true, // always ordered
                    opts.benchmark,
                    Some(dir_edit_totals.clone()),
                    Some(dir_latency_totals.clone()),
                    payload_latency_totals.clone(),
                    opts.warmup,
                    callback_enabled_http,
                    Some(duration_tracker.clone()),
                    opts.diarize,
                    chart_recorder.clone(),
                    opts.pcm,
                    transcript_detail_collector.clone(),
                    diarized_collector.clone(),
                )
                .await?;
                if st.edit_count > 0 {
                    let avg_edit = (st.edit_sum as f64) / (st.edit_count as f64);
                    println!(
                        "Stage {} results: ok={}, fail={}, 503={}, elapsed={} ms, throughput={:.2} RTFx, avg_edit_dist={:.2} (n={})",
                        stage,
                        st.ok,
                        st.fail,
                        st.unavailable,
                        st.elapsed_ms,
                        st.throughput_audio_s,
                        avg_edit,
                        st.edit_count
                    );
                } else {
                    println!(
                        "Stage {} results: ok={}, fail={}, 503={}, elapsed={} ms, throughput={:.2} RTFx",
                        stage, st.ok, st.fail, st.unavailable, st.elapsed_ms, st.throughput_audio_s
                    );
                }
                if st.parts_count > 0 {
                    let mean_parts = (st.parts_sum_ms as f64) / (st.parts_count as f64);
                    if let (Some(pmin), Some(pmax)) = (st.parts_min_ms, st.parts_max_ms) {
                        println!(
                            "Part response (ms): min={}, max={}, mean={:.2} (n={})",
                            pmin, pmax, mean_parts, st.parts_count
                        );
                    }
                }
                total_ok += st.ok;
                total_fail += st.fail;
                total_unavail += st.unavailable;
                total_audio_ms = total_audio_ms.saturating_add(st.audio_ms);
                records.push((conc, st));

                if conc == opts.end {
                    break;
                }
                let gap = opts.end - conc;
                let step = max(1, (gap as f64 * 0.10).ceil() as usize);
                conc = (conc + step).min(opts.end);
            }

            if let Some(csv_path) = &opts.csv {
                write_csv(csv_path, &records).await?;
                println!("Wrote CSV: {}", csv_path.display());
            }

            // Final summary similar to test-stream.js
            if let Some((final_conc, _final_st)) = records.last() {
                let test_elapsed_ms = test_start.elapsed().as_millis() as u128;
                let completed_total = (total_ok + total_fail) as u128;
                let throughput_avg_audio = if test_elapsed_ms > 0 {
                    (total_audio_ms as f64 / 1000.0) / (test_elapsed_ms as f64 / 1000.0)
                } else {
                    0.0
                };
                // Aggregate latency stats across all stages
                let mut agg_min: Option<u64> = None;
                let mut agg_max: Option<u64> = None;
                let mut agg_sum: u128 = 0;
                let mut edit_sum: u128 = 0;
                let mut edit_count: u128 = 0;
                // Window metrics aggregated across stages (WS only)
                let mut w_sum: u128 = 0;
                let mut w_count: u128 = 0;
                // Aggregate part timing stats across all stages
                let mut parts_min_all: Option<u64> = None;
                let mut parts_max_all: Option<u64> = None;
                let mut parts_sum_all: u128 = 0;
                let mut parts_count_all: u128 = 0;
                for (_, st) in &records {
                    agg_sum = agg_sum.saturating_add(st.latency_sum_ms);
                    if let Some(mn) = st.latency_min_ms {
                        agg_min = Some(match agg_min {
                            Some(v) => v.min(mn),
                            None => mn,
                        });
                    }
                    if let Some(mx) = st.latency_max_ms {
                        agg_max = Some(match agg_max {
                            Some(v) => v.max(mx),
                            None => mx,
                        });
                    }
                    edit_sum = edit_sum.saturating_add(st.edit_sum);
                    edit_count = edit_count.saturating_add(st.edit_count);
                    w_sum = w_sum.saturating_add(st.window_edit_sum);
                    w_count = w_count.saturating_add(st.window_edit_count);
                    if let Some(pm) = st.parts_min_ms {
                        parts_min_all = Some(match parts_min_all {
                            Some(v) => v.min(pm),
                            None => pm,
                        });
                    }
                    if let Some(px) = st.parts_max_ms {
                        parts_max_all = Some(match parts_max_all {
                            Some(v) => v.max(px),
                            None => px,
                        });
                    }
                    parts_sum_all = parts_sum_all.saturating_add(st.parts_sum_ms);
                    parts_count_all = parts_count_all.saturating_add(st.parts_count);
                }
                let mean_ms = if total_ok > 0 {
                    (agg_sum as f64) / (total_ok as f64)
                } else {
                    0.0
                };
                if run_total > 1 {
                    final_lines.push(format!(
                        "\n=== FINAL RESULTS (target {}/{}: {}) ===",
                        run_idx, run_total, url
                    ));
                } else {
                    final_lines.push("\n=== FINAL RESULTS ===".to_string());
                }
                append_tls_insecure_note(&mut final_lines, &url);
                let total_target = per_thread_target.saturating_mul(*final_conc);
                let dir_factor_note = if !use_ws && dir_multiplier > 1 && !opts.benchmark {
                    format!(" ({} dir(s) x {} per dir)", dir_multiplier, opts.target)
                } else if opts.benchmark {
                    " (benchmark mode)".to_string()
                } else {
                    String::new()
                };
                final_lines.push(format!(
                    "Target: {} per thread{} (total {})",
                    per_thread_target, dir_factor_note, total_target
                ));
                final_lines.push(format!("Concurrency: {}", final_conc));
                final_lines.push(format!(
                    "Completed: {} (OK {} + Fail {})",
                    completed_total, total_ok, total_fail
                ));
                let error_snapshot = snapshot_error_counts(&error_counts).await;
                append_response_code_summary(&mut final_lines, &error_snapshot, total_unavail);
                final_lines.push(format!("Elapsed ms (entire test): {}", test_elapsed_ms));
                final_lines.push(format!(
                    "Average throughput (entire run, RTFx): {:.2}",
                    throughput_avg_audio
                ));
                if let Some(status) = prewarm_status.as_ref() {
                    let (attempted, ok, note) = status.summary();
                    if attempted {
                        final_lines.push(format!(
                            "Deepgram validation: {}{}",
                            if ok { "passed" } else { "failed" },
                            note.as_deref()
                                .map(|s| format!(" ({})", s))
                                .unwrap_or_default()
                        ));
                    } else {
                        final_lines.push("Deepgram validation: not run".to_string());
                    }
                } else {
                    final_lines.push(
                        "Deepgram validation: disabled (enable --deepgram to run)".to_string(),
                    );
                }
                if let (Some(min_v), Some(max_v)) = (agg_min, agg_max) {
                    final_lines.push(format!(
                        "TTFB (ms): min={}, max={}, mean={:.2}",
                        min_v, max_v, mean_ms
                    ));
                } else {
                    final_lines.push("TTFB (ms): insufficient data".to_string());
                }
                if edit_count > 0 {
                    let avg = (edit_sum as f64) / (edit_count as f64);
                    final_lines.push(format!(
                        "Average edit distance (normalized) over {} results: {:.2}",
                        edit_count, avg
                    ));
                }
                if !use_ws && payloads.dir_count() > 0 {
                    let mut dirs: Vec<String> = payloads
                        .per_dir
                        .iter()
                        .filter_map(|group| {
                            group.first().and_then(|p| {
                                p.source_dir.as_ref().map(|d| d.display().to_string())
                            })
                        })
                        .collect();
                    dirs.sort();
                    dirs.dedup();
                    let dir_snapshot = dir_edit_totals.snapshot();
                    let dir_latency_snapshot = dir_latency_totals.snapshot();
                    if !dirs.is_empty() {
                        final_lines.push("Per-directory edit distance (overall):".to_string());
                        for dir in dirs.iter() {
                            if let Some((sum, cnt)) = dir_snapshot.get(dir) {
                                if *cnt > 0 {
                                    let avg = (*sum as f64) / (*cnt as f64);
                                    final_lines.push(format!(
                                        "  {}: avg_edit={:.2} (n={})",
                                        dir, avg, cnt
                                    ));
                                } else {
                                    final_lines.push(format!(
                                        "  {}: no edit distances collected (n=0)",
                                        dir
                                    ));
                                }
                            } else {
                                final_lines
                                    .push(format!("  {}: no edit distances collected (n=0)", dir));
                            }
                        }
                        final_lines.push("Per-directory TTFB (ms):".to_string());
                        for dir in dirs.iter() {
                            if let Some(stats) = dir_latency_snapshot.get(dir) {
                                if stats.count > 0 {
                                    let avg = (stats.sum_ms as f64) / (stats.count as f64);
                                    final_lines.push(format!(
                                        "  {}: min={}, max={}, mean={:.2} (n={})",
                                        dir, stats.min_ms, stats.max_ms, avg, stats.count
                                    ));
                                } else {
                                    final_lines.push(format!("  {}: insufficient data (n=0)", dir));
                                }
                            } else {
                                final_lines.push(format!("  {}: insufficient data (n=0)", dir));
                            }
                        }
                    }
                }
                if let Some(accum) = payload_latency_totals.as_ref() {
                    let mut stats = accum.snapshot();
                    stats.retain(|s| s.in_dur_dir);
                    if !stats.is_empty() {
                        stats.sort_by(|a, b| a.label.cmp(&b.label));
                        final_lines.push("Per-file TTFB (ms, dur only):".to_string());
                        for s in stats.into_iter() {
                            if s.count == 0 {
                                final_lines.push(format!("  {}: insufficient data (n=0)", s.label));
                                continue;
                            }
                            let mean = (s.sum_ms as f64) / (s.count as f64);
                            final_lines.push(format!(
                                "  {}: min={}, max={}, mean={:.2} (n={})",
                                s.label, s.min_ms, s.max_ms, mean, s.count
                            ));
                        }
                    }
                }
                if w_count > 0 {
                    let avg = (w_sum as f64) / (w_count as f64);
                    final_lines.push(format!(
                        "Window edit distance (normalized, window={}s): avg={:.2} (n={})",
                        opts.window_s, avg, w_count
                    ));
                }
                if let (Some(pmin), Some(pmax)) = (parts_min_all, parts_max_all) {
                    let mean_parts = if parts_count_all > 0 {
                        (parts_sum_all as f64) / (parts_count_all as f64)
                    } else {
                        0.0
                    };
                    final_lines.push(format!(
                        "Part response (ms) across stages: min={}, max={}, mean={:.2} (n={})",
                        pmin, pmax, mean_parts, parts_count_all
                    ));
                }

                final_lines.extend(duration_tracker.summary_lines().await);

                // Add transcript comparison summary for streaming sessions
                if use_ws {
                    final_lines.extend(transcript_detail_collector.summary_lines().await);
                }

                let error_lines =
                    collect_error_sections(&error_counts, &failure_log, &format_tracker).await;
                final_lines.extend(error_lines);
            }
            if let Some(rec) = chart_recorder.as_ref() {
                let base_label = server_label(&url);
                let series = rec.series(base_label.clone());
                if !series.samples.is_empty() {
                    chart_series = Some(series);
                }
            }
            if host_summary.is_none() {
                if let Some(series) = chart_series.as_ref() {
                    host_summary = Some(host_summary_from_series(series));
                }
            }
            if let Some(handle) = fetch_handle {
                handle.stop();
            }
        }
        Strategy::Duration => {
            println!(
                "Duration ramp: {}s -> {}s (concurrency {}, target {} per thread)",
                opts.min_dur_s, opts.max_dur_s, opts.start, opts.target
            );

            // For duration strategy, we use chunking to create payloads of the desired duration
            // The --file option is used to specify a source file to chunk

            // Prepare linear PCM segments and 1s silence
            let mut segments = if let Some(file) = resolved_file.clone() {
                // Check if there's a 16kHz mono version available
                let mono_version = file.with_file_name(
                    file.file_name()
                        .and_then(|n| n.to_str())
                        .map(|s| s.replace(".wav", "_16k_mono.wav"))
                        .unwrap_or_else(|| "file_16k_mono.wav".to_string()),
                );

                let file_to_use = if mono_version.exists() {
                    println!("Using 16kHz mono version: {:?}", mono_version);
                    mono_version
                } else {
                    println!("Using original file: {:?}", file);
                    file
                };

                // For duration strategy with --file, send the whole file
                let payloads = load_single_payload(
                    file_to_use,
                    resolved_s16le_dir.clone(),
                    opts.s16le_rate,
                    opts.s16le_bps,
                    opts.labels_json.clone(),
                )
                .await?;
                let duration_tracker =
                    Arc::new(DurationDeltaTracker::new(opts.s16le_rate, opts.s16le_bps));
                duration_tracker.ingest_payloads(&payloads).await;
                let tracked_payloads = duration_tracker.payloads_tracked().await;
                let total_pcm_ms = duration_tracker.total_expected_ms().await;
                if tracked_payloads > 0 && total_pcm_ms > 0 {
                    println!(
                        "[duration] Linear PCM total: {:.3} seconds across {} payload(s)",
                        (total_pcm_ms as f64) / 1000.0,
                        tracked_payloads
                    );
                } else {
                    println!("[duration] Linear PCM duration not available for loaded payloads");
                }
                if opts.curl {
                    if use_ws {
                        println!("[curl] Skipping --curl output for WebSocket target");
                    } else if !is_https_target {
                        println!("[curl] Skipping --curl output: target is not https://");
                    } else if let Some(first) = payloads.first() {
                        match build_curl_command(
                            &url,
                            opts.token.as_deref(),
                            headers.as_ref(),
                            first,
                            None,
                        ) {
                            Ok(cmd) => {
                                println!("[curl] Example (payload {}):", first.name);
                                println!("{}", cmd);
                            }
                            Err(err) => {
                                println!("[curl] Unable to build curl example: {}", err);
                            }
                        }
                    } else {
                        println!("[curl] No payload available for curl example");
                    }
                }
                if opts.warmup && !use_ws {
                    if let Some(first) = payloads.first() {
                        run_basic_prewarm(
                            &client,
                            &url,
                            opts.token.as_deref(),
                            headers.as_ref(),
                            first,
                            opts.chunk_ms,
                            headers.verbose,
                            headers.pretty,
                            opts.diarize,
                            callback_enabled_http,
                            None,
                            opts.pcm,
                        )
                        .await;
                    }
                }
                if let (Some(first), Some(status)) = (payloads.first(), prewarm_status.clone()) {
                    run_deepgram_prewarm(
                        &client,
                        &url,
                        opts.token.as_deref(),
                        headers.as_ref(),
                        first,
                        opts.chunk_ms,
                        headers.verbose,
                        None,
                        Some(status),
                    )
                    .await;
                }
                announce_warmup(opts.warmup, use_ws);
                // Run the stage with the single payload
                let st = run_stage_fixed_payload(
                    &client,
                    &url,
                    opts.token.as_deref(),
                    headers.clone(),
                    opts.start,
                    opts.target,
                    &payloads[0],
                    opts.avg_window_s,
                    opts.warmup,
                    callback_enabled_http,
                    error_counts.clone(),
                    failure_log.clone(),
                    format_tracker.clone(),
                    opts.chunk_ms,
                    Some(duration_tracker.clone()),
                    opts.diarize,
                    chart_recorder.clone(),
                    opts.pcm,
                    transcript_detail_collector.clone(),
                    diarized_collector.clone(),
                )
                .await?;
                println!(
                    "Stage {} results: ok={}, fail={}, 503={}, elapsed={} ms, avg_TTFB={:.2} ms, TTFB ratio={:.3}x",
                    1,
                    st.base.ok,
                    st.base.fail,
                    st.base.unavailable,
                    st.base.elapsed_ms,
                    st.avg_latency_ms,
                    st.relative_time
                );
                if st.base.parts_count > 0 {
                    let mean_parts = (st.base.parts_sum_ms as f64) / (st.base.parts_count as f64);
                    if let (Some(pmin), Some(pmax)) = (st.base.parts_min_ms, st.base.parts_max_ms) {
                        println!(
                            "Part response (ms): min={}, max={}, mean={:.2} (n={})",
                            pmin, pmax, mean_parts, st.base.parts_count
                        );
                    }
                }
                if run_total > 1 {
                    final_lines.push(format!(
                        "\n=== FINAL RESULTS (target {}/{}: {}) ===",
                        run_idx, run_total, url
                    ));
                } else {
                    final_lines.push("\n=== FINAL RESULTS ===".to_string());
                }
                append_tls_insecure_note(&mut final_lines, &url);
                final_lines.push(format!(
                    "Stage {} results: ok={}, fail={}, 503={}, elapsed={} ms, avg_TTFB={:.2} ms, TTFB ratio={:.3}x",
                    1,
                    st.base.ok,
                    st.base.fail,
                    st.base.unavailable,
                    st.base.elapsed_ms,
                    st.avg_latency_ms,
                    st.relative_time
                ));
                if st.base.parts_count > 0 {
                    let mean_parts = (st.base.parts_sum_ms as f64) / (st.base.parts_count as f64);
                    if let (Some(pmin), Some(pmax)) = (st.base.parts_min_ms, st.base.parts_max_ms) {
                        final_lines.push(format!(
                            "Part response (ms): min={}, max={}, mean={:.2} (n={})",
                            pmin, pmax, mean_parts, st.base.parts_count
                        ));
                    }
                }
                final_lines.extend(duration_tracker.summary_lines().await);

                // Add transcript comparison summary for streaming sessions
                if use_ws {
                    final_lines.extend(transcript_detail_collector.summary_lines().await);
                }

                let error_lines =
                    collect_error_sections(&error_counts, &failure_log, &format_tracker).await;
                final_lines.extend(error_lines);
                let callback_test_result = finalize_callbacks(
                    &mut callback_handle,
                    opts.callback_wait_s,
                    enable_timestamps,
                    opts.diarize,
                )
                .await;
                if let Some(cb) = callback_test_result.as_ref() {
                    final_lines.push(callback_result_line(cb));
                    if callback_enabled_http {
                        if enable_timestamps && !cb.timestamps_in_callback {
                            record_run_error(
                                &error_counts,
                                &failure_log,
                                "callback: missing timestamps in callback payload",
                                "FAIL callback validation missing timestamps",
                            )
                            .await;
                        }
                        if opts.diarize && !cb.diarization_in_callback {
                            record_run_error(
                                &error_counts,
                                &failure_log,
                                "callback: missing diarization in callback payload",
                                "FAIL callback validation missing diarization",
                            )
                            .await;
                        }
                    }
                }
                if chart_series.is_none() {
                    if let Some(rec) = chart_recorder.as_ref() {
                        let base_label = server_label(&url);
                        let series = rec.series(base_label);
                        if !series.samples.is_empty() {
                            chart_series = Some(series);
                        }
                    }
                }
                let error_snapshot = snapshot_error_counts(&error_counts).await;
                let ping_summary =
                    finish_ping_probe(&ping_stop, ping_handle.take(), &ping_samples).await;
                let server = server_label(&url);
                let throughput_timeline = chart_series.as_ref().and_then(|series| {
                    build_throughput_timeline(series, THROUGHPUT_ROLLING_WINDOW_S)
                });
                let mut summary = chart_series
                    .as_ref()
                    .map(host_summary_from_series)
                    .unwrap_or_else(|| HostSummary {
                        label: server.clone(),
                        mean_latency_ms: st.avg_latency_ms,
                        best_latency_ms: None,
                        worst_latency_ms: None,
                        throughput_mb_s: 0.0,
                        best_throughput_mb_s: None,
                        worst_throughput_mb_s: None,
                        throughput_audio_s: 0.0,
                        best_throughput_audio_s: None,
                        worst_throughput_audio_s: None,
                        ping_mean_ms: None,
                        ping_best_ms: None,
                        ping_worst_ms: None,
                    });
                if let Some(ping) = ping_summary.as_ref() {
                    summary.ping_mean_ms = Some(ping.mean_ms);
                    summary.ping_best_ms = ping.best_ms;
                    summary.ping_worst_ms = ping.worst_ms;
                }
                return finalize_run_report(
                    RunReport {
                        server,
                        language: Some(language.to_string()),
                        error_counts: error_snapshot,
                        final_lines,
                        chart: chart_series.clone(),
                        throughput_timeline,
                        summary: Some(summary),
                        ping_summary,
                        location: server_location.clone(),
                        transcript_details: Vec::new(),
                        transcript_ok_count: 0,
                        regression_id: None,
                        regression_results: None,
                        regression_comparison: None,
                        diarized_segments: Vec::new(),
                        https_diarized_segments: Vec::new(),
                        wss_diarized_segments: Vec::new(),
                        diarize_requested: opts.diarize,
                        direct_diarize_test: None,
                        callback_test: callback_test_result,
                        expected_speaker_turns: Vec::new(),
                        diarized_timed_words: Vec::new(),
                        turns_payload: None,
                        req_log_duration_summary: None,
                        redis_usage_summary: None,
                        redis_usage_entries: Vec::new(),
                        redis_command_log_summary: None,
                        redis_command_logs: Vec::new(),
                        postgres_usage_summary: None,
                        postgres_usage_rows: Vec::new(),
                    },
                    redis_capture_cursor.take(),
                    redis_monitor_capture.take(),
                    redis_command_log_summary.clone(),
                    postgres_capture_cursor.take(),
                    req_log_duration_summary.clone(),
                )
                .await;
            } else {
                println!("DEBUG: Loading segments from directory");
                // Load directory segments
                load_s16le_segments(
                    resolved_dirs.clone(),
                    resolved_s16le_dir.clone(),
                    opts.s16le_rate,
                    opts.s16le_bps,
                    true,
                )
                .await?
            };
            let duration_tracker =
                Arc::new(DurationDeltaTracker::new(opts.s16le_rate, opts.s16le_bps));
            let total_segments_ms: u64 = segments
                .iter()
                .fold(0u64, |acc, seg| acc.saturating_add(seg.duration_ms));
            if total_segments_ms > 0 {
                println!(
                    "[duration] Linear PCM total (segments): {:.3} seconds across {} segment(s)",
                    (total_segments_ms as f64) / 1000.0,
                    segments.len()
                );
            } else {
                println!("[duration] Linear PCM duration not available for loaded segments");
            }
            if segments.is_empty() {
                return Err(anyhow!(
                    "No linear PCM segments (.s16le/.s32le) found in --dir or matching files in --s16le-dir. Provide segments to run duration strategy."
                ));
            }
            // Always use deterministic order by segment name
            segments.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.speaker.cmp(&b.speaker)));
            println!(
                "Loaded {} linear PCM segment(s) for joining",
                segments.len()
            );
            if opts.curl {
                if use_ws {
                    println!("[curl] Skipping --curl output for WebSocket target");
                } else if !is_https_target {
                    println!("[curl] Skipping --curl output: target is not https://");
                } else {
                    println!(
                        "[curl] Skipping --curl output: joined duration payloads are synthesized in memory"
                    );
                }
            }
            if opts.join_silence_ms > 0 {
                println!(
                    "[duration] Inter-segment silence padding: {} ms",
                    opts.join_silence_ms
                );
            }
            announce_warmup(opts.warmup, use_ws);
            let format_override = opts.format;
            if let Some(fmt) = format_override {
                println!(
                    "[duration] Upload format pair mode: linear16 then {} ({} kbps)",
                    fmt.as_str(),
                    opts.mp3_bitrate_kbps
                );
            }

            let dur_start_s = opts.dur_start_s.unwrap_or(opts.min_dur_s);
            let dur_max_s = opts.dur_max_s.unwrap_or(opts.max_dur_s);
            let dur_increment_s = opts.dur_increment_s;
            if let Some(step_s) = dur_increment_s {
                println!(
                    "[duration] Ramp: start={}s, increment={}s, max={}s",
                    dur_start_s, step_s, dur_max_s
                );
            } else {
                println!(
                    "[duration] Ramp: start={}s, max={}s (auto step: 10% of remaining gap)",
                    dur_start_s, dur_max_s
                );
            }

            let mut stage = 0usize;
            let mut total_ok: usize = 0;
            let mut total_fail: usize = 0;
            let mut total_unavail: usize = 0;
            let mut total_audio_ms: u128 = 0;
            let mut dur_ms = dur_start_s.saturating_mul(1000) as usize;
            let end_ms = dur_max_s.saturating_mul(1000) as usize;
            let mut records: Vec<(u64, DurationStageStats)> = Vec::new();
            let mut format_records: Vec<(u64, DurationStageStats)> = Vec::new();
            let test_start = Instant::now();

            // Duration strategy always derives expected text from segment filenames.
            let resolver = LabelResolver::default();
            println!("[duration] Expected transcript source: filenames");

            while dur_ms <= end_ms {
                stage += 1;
                println!(
                    "\n=== Stage {}: duration {} ms ({:.2} min) (conc {}) ===",
                    stage,
                    dur_ms,
                    (dur_ms as f64) / 60000.0,
                    opts.start
                );
                let linear_payload = build_joined_payload(
                    dur_ms as u64,
                    &segments,
                    opts.s16le_rate,
                    opts.s16le_bps,
                    opts.join_silence_ms,
                    Some(&resolver),
                    true, // always ordered
                    None,
                    None,
                    opts.mp3_bitrate_kbps,
                )?;
                let format_payload = if let Some(fmt) = format_override {
                    Some(build_joined_payload(
                        dur_ms as u64,
                        &segments,
                        opts.s16le_rate,
                        opts.s16le_bps,
                        opts.join_silence_ms,
                        Some(&resolver),
                        true, // always ordered
                        None,
                        Some(fmt),
                        opts.mp3_bitrate_kbps,
                    )?)
                } else {
                    None
                };
                duration_tracker.register_payload(&linear_payload).await;
                if let Some(payload) = format_payload.as_ref() {
                    duration_tracker.register_payload(payload).await;
                }
                if stage == 1 && opts.warmup && !use_ws {
                    run_basic_prewarm(
                        &client,
                        &url,
                        opts.token.as_deref(),
                        headers.as_ref(),
                        &linear_payload,
                        opts.chunk_ms,
                        headers.verbose,
                        headers.pretty,
                        opts.diarize,
                        callback_enabled_http,
                        None,
                        opts.pcm,
                    )
                    .await;
                }
                if stage == 1 {
                    if let Some(status) = prewarm_status.clone() {
                        run_deepgram_prewarm(
                            &client,
                            &url,
                            opts.token.as_deref(),
                            headers.as_ref(),
                            &linear_payload,
                            opts.chunk_ms,
                            headers.verbose,
                            None,
                            Some(status),
                        )
                        .await;
                    }
                }
                let linear_st = run_stage_fixed_payload(
                    &client,
                    &url,
                    opts.token.as_deref(),
                    headers.clone(),
                    opts.start,
                    opts.target,
                    &linear_payload,
                    opts.avg_window_s,
                    opts.warmup,
                    callback_enabled_http,
                    error_counts.clone(),
                    failure_log.clone(),
                    format_tracker.clone(),
                    opts.chunk_ms,
                    Some(duration_tracker.clone()),
                    opts.diarize,
                    chart_recorder.clone(),
                    opts.pcm,
                    transcript_detail_collector.clone(),
                    diarized_collector.clone(),
                )
                .await?;

                println!(
                    "Stage {} [linear16] results: ok={}, fail={}, 503={}, elapsed={} ms, avg_TTFB={:.2} ms, TTFB ratio={:.3}x",
                    stage,
                    linear_st.base.ok,
                    linear_st.base.fail,
                    linear_st.base.unavailable,
                    linear_st.base.elapsed_ms,
                    linear_st.avg_latency_ms,
                    linear_st.relative_time
                );
                if linear_st.base.edit_count > 0 {
                    let avg = (linear_st.base.edit_sum as f64) / (linear_st.base.edit_count as f64);
                    println!(
                        "Avg edit distance [linear16] (normalized): {:.2} (n={})",
                        avg, linear_st.base.edit_count
                    );
                } else {
                    println!("Avg edit distance [linear16] (normalized): n/a (n=0)");
                }
                if opts.diarize {
                    if linear_st.diarized_speaker_count > 0 {
                        println!(
                            "Diarization [linear16]: speakers={}, segments={}, responses_with_speakers={}",
                            linear_st.diarized_speaker_count,
                            linear_st.diarized_segment_count,
                            linear_st.diarized_response_count
                        );
                        if linear_st.midpoint_eval_enabled {
                            if let (Some(acc), Some(cov)) = (
                                linear_st.midpoint_accuracy_pct(),
                                linear_st.midpoint_coverage_pct(),
                            ) {
                                println!(
                                    "Diarization midpoint [linear16]: acc={:.2}% coverage={:.2}% (correct={}/{}, responses={}, expected_speakers={}, predicted_speakers_max={})",
                                    acc,
                                    cov,
                                    linear_st.midpoint_turn_correct,
                                    linear_st.midpoint_turn_total,
                                    linear_st.midpoint_response_count,
                                    linear_st.midpoint_expected_speaker_count,
                                    linear_st.midpoint_predicted_speaker_count_max
                                );
                            } else {
                                println!(
                                    "Diarization midpoint [linear16]: n/a (responses={}, expected_speakers={})",
                                    linear_st.midpoint_response_count,
                                    linear_st.midpoint_expected_speaker_count
                                );
                            }
                        }
                    } else {
                        println!("Diarization [linear16]: ERROR speakers=0 (no speakers detected)");
                        record_run_error(
                            &error_counts,
                            &failure_log,
                            "diarization: zero speakers detected",
                            format!(
                                "FAIL diarization duration_ms={} format=linear16 speakers=0",
                                linear_payload.duration_ms
                            ),
                        )
                        .await;
                    }
                }
                if linear_st.base.parts_count > 0 {
                    let mean_parts =
                        (linear_st.base.parts_sum_ms as f64) / (linear_st.base.parts_count as f64);
                    if let (Some(pmin), Some(pmax)) =
                        (linear_st.base.parts_min_ms, linear_st.base.parts_max_ms)
                    {
                        println!(
                            "Part response [linear16] (ms): min={}, max={}, mean={:.2} (n={})",
                            pmin, pmax, mean_parts, linear_st.base.parts_count
                        );
                    }
                }
                total_ok += linear_st.base.ok;
                total_fail += linear_st.base.fail;
                total_unavail += linear_st.base.unavailable;
                total_audio_ms = total_audio_ms.saturating_add(linear_st.base.audio_ms);
                records.push((linear_payload.duration_ms, linear_st));

                if let Some(payload) = format_payload.as_ref() {
                    let st = run_stage_fixed_payload(
                        &client,
                        &url,
                        opts.token.as_deref(),
                        headers.clone(),
                        opts.start,
                        opts.target,
                        payload,
                        opts.avg_window_s,
                        opts.warmup,
                        callback_enabled_http,
                        error_counts.clone(),
                        failure_log.clone(),
                        format_tracker.clone(),
                        opts.chunk_ms,
                        Some(duration_tracker.clone()),
                        opts.diarize,
                        chart_recorder.clone(),
                        opts.pcm,
                        transcript_detail_collector.clone(),
                        diarized_collector.clone(),
                    )
                    .await?;

                    let fmt_label = format_override.map(|f| f.as_str()).unwrap_or("formatted");
                    println!(
                        "Stage {} [{}] results: ok={}, fail={}, 503={}, elapsed={} ms, avg_TTFB={:.2} ms, TTFB ratio={:.3}x",
                        stage,
                        fmt_label,
                        st.base.ok,
                        st.base.fail,
                        st.base.unavailable,
                        st.base.elapsed_ms,
                        st.avg_latency_ms,
                        st.relative_time
                    );
                    if st.base.edit_count > 0 {
                        let avg = (st.base.edit_sum as f64) / (st.base.edit_count as f64);
                        println!(
                            "Avg edit distance [{}] (normalized): {:.2} (n={})",
                            fmt_label, avg, st.base.edit_count
                        );
                    } else {
                        println!("Avg edit distance [{}] (normalized): n/a (n=0)", fmt_label);
                    }
                    if opts.diarize {
                        if st.diarized_speaker_count > 0 {
                            println!(
                                "Diarization [{}]: speakers={}, segments={}, responses_with_speakers={}",
                                fmt_label,
                                st.diarized_speaker_count,
                                st.diarized_segment_count,
                                st.diarized_response_count
                            );
                            if st.midpoint_eval_enabled {
                                if let (Some(acc), Some(cov)) =
                                    (st.midpoint_accuracy_pct(), st.midpoint_coverage_pct())
                                {
                                    println!(
                                        "Diarization midpoint [{}]: acc={:.2}% coverage={:.2}% (correct={}/{}, responses={}, expected_speakers={}, predicted_speakers_max={})",
                                        fmt_label,
                                        acc,
                                        cov,
                                        st.midpoint_turn_correct,
                                        st.midpoint_turn_total,
                                        st.midpoint_response_count,
                                        st.midpoint_expected_speaker_count,
                                        st.midpoint_predicted_speaker_count_max
                                    );
                                } else {
                                    println!(
                                        "Diarization midpoint [{}]: n/a (responses={}, expected_speakers={})",
                                        fmt_label,
                                        st.midpoint_response_count,
                                        st.midpoint_expected_speaker_count
                                    );
                                }
                            }
                        } else {
                            println!(
                                "Diarization [{}]: ERROR speakers=0 (no speakers detected)",
                                fmt_label
                            );
                            record_run_error(
                                &error_counts,
                                &failure_log,
                                "diarization: zero speakers detected",
                                format!(
                                    "FAIL diarization duration_ms={} format={} speakers=0",
                                    payload.duration_ms, fmt_label
                                ),
                            )
                            .await;
                        }
                    }
                    if st.base.parts_count > 0 {
                        let mean_parts =
                            (st.base.parts_sum_ms as f64) / (st.base.parts_count as f64);
                        if let (Some(pmin), Some(pmax)) =
                            (st.base.parts_min_ms, st.base.parts_max_ms)
                        {
                            println!(
                                "Part response [{}] (ms): min={}, max={}, mean={:.2} (n={})",
                                fmt_label, pmin, pmax, mean_parts, st.base.parts_count
                            );
                        }
                    }
                    total_ok += st.base.ok;
                    total_fail += st.base.fail;
                    total_unavail += st.base.unavailable;
                    total_audio_ms = total_audio_ms.saturating_add(st.base.audio_ms);
                    format_records.push((payload.duration_ms, st));
                }

                if dur_ms == end_ms {
                    break;
                }
                if let Some(step_s) = dur_increment_s {
                    let step_ms = step_s.saturating_mul(1000) as usize;
                    dur_ms = dur_ms.saturating_add(step_ms).min(end_ms);
                } else {
                    let gap = end_ms - dur_ms;
                    let step = max(1, (gap as f64 * 0.10).ceil() as usize);
                    dur_ms = (dur_ms + step).min(end_ms);
                }
            }

            if chart_series.is_none() {
                if let Some(rec) = chart_recorder.as_ref() {
                    let base_label = server_label(&url);
                    let series = rec.series(base_label);
                    if !series.samples.is_empty() {
                        chart_series = Some(series);
                    }
                }
            }

            if let Some(csv_path) = &opts.csv {
                write_csv_duration(csv_path, &records).await?;
                println!("Wrote CSV: {}", csv_path.display());
            }

            // Final summary for duration strategy as well
            if let Some((dur_ms, final_st)) = records.last() {
                let test_elapsed_ms = test_start.elapsed().as_millis() as u128;
                let completed_total = (total_ok + total_fail) as u128;
                let throughput_avg_audio = if test_elapsed_ms > 0 {
                    (total_audio_ms as f64 / 1000.0) / (test_elapsed_ms as f64 / 1000.0)
                } else {
                    0.0
                };
                // Aggregate latency stats across all stages
                let mut agg_min: Option<u64> = None;
                let mut agg_max: Option<u64> = None;
                let mut agg_sum: u128 = 0;
                let mut edit_sum_all: u128 = 0;
                let mut edit_count_all: u128 = 0;
                let mut edit_sum_linear: u128 = 0;
                let mut edit_count_linear: u128 = 0;
                let mut edit_sum_formatted: u128 = 0;
                let mut edit_count_formatted: u128 = 0;
                for (_, st) in &records {
                    let b = &st.base;
                    agg_sum = agg_sum.saturating_add(b.latency_sum_ms);
                    if let Some(mn) = b.latency_min_ms {
                        agg_min = Some(match agg_min {
                            Some(v) => v.min(mn),
                            None => mn,
                        });
                    }
                    if let Some(mx) = b.latency_max_ms {
                        agg_max = Some(match agg_max {
                            Some(v) => v.max(mx),
                            None => mx,
                        });
                    }
                    edit_sum_all = edit_sum_all.saturating_add(b.edit_sum);
                    edit_count_all = edit_count_all.saturating_add(b.edit_count);
                    edit_sum_linear = edit_sum_linear.saturating_add(b.edit_sum);
                    edit_count_linear = edit_count_linear.saturating_add(b.edit_count);
                }
                for (_, st) in &format_records {
                    let b = &st.base;
                    agg_sum = agg_sum.saturating_add(b.latency_sum_ms);
                    if let Some(mn) = b.latency_min_ms {
                        agg_min = Some(match agg_min {
                            Some(v) => v.min(mn),
                            None => mn,
                        });
                    }
                    if let Some(mx) = b.latency_max_ms {
                        agg_max = Some(match agg_max {
                            Some(v) => v.max(mx),
                            None => mx,
                        });
                    }
                    edit_sum_all = edit_sum_all.saturating_add(b.edit_sum);
                    edit_count_all = edit_count_all.saturating_add(b.edit_count);
                    edit_sum_formatted = edit_sum_formatted.saturating_add(b.edit_sum);
                    edit_count_formatted = edit_count_formatted.saturating_add(b.edit_count);
                }
                let mean_ms = if total_ok > 0 {
                    (agg_sum as f64) / (total_ok as f64)
                } else {
                    0.0
                };
                if run_total > 1 {
                    final_lines.push(format!(
                        "\n=== FINAL RESULTS (target {}/{}: {}) ===",
                        run_idx, run_total, url
                    ));
                } else {
                    final_lines.push("\n=== FINAL RESULTS ===".to_string());
                }
                append_tls_insecure_note(&mut final_lines, &url);
                final_lines.push(format!(
                    "Target: {} per thread (total {})",
                    opts.target,
                    opts.target.saturating_mul(opts.start)
                ));
                if let Some(step_s) = dur_increment_s {
                    final_lines.push(format!(
                        "Duration ramp (s): start={}, increment={}, max={}",
                        dur_start_s, step_s, dur_max_s
                    ));
                } else {
                    final_lines.push(format!(
                        "Duration ramp (s): start={}, max={} (auto step)",
                        dur_start_s, dur_max_s
                    ));
                }
                if let Some(fmt) = format_override {
                    final_lines.push(format!(
                        "Upload sequence per stage: linear16 then {}",
                        fmt.as_str()
                    ));
                    if fmt == UploadFormat::Mp3 {
                        final_lines.push(format!("MP3 bitrate: {} kbps", opts.mp3_bitrate_kbps));
                    }
                    let per_variant_total = opts.target.saturating_mul(opts.start);
                    final_lines.push(format!(
                        "Requests per duration stage: {} (linear16) + {} ({})",
                        per_variant_total,
                        per_variant_total,
                        fmt.as_str()
                    ));
                }
                final_lines.push(format!(
                    "Duration: {} ms ({:.2} min)",
                    dur_ms,
                    (*dur_ms as f64) / 60000.0
                ));
                final_lines.push(format!("Concurrency: {}", opts.start));
                final_lines.push(format!(
                    "Completed: {} (OK {} + Fail {})",
                    completed_total, total_ok, total_fail
                ));
                let error_snapshot = snapshot_error_counts(&error_counts).await;
                append_response_code_summary(&mut final_lines, &error_snapshot, total_unavail);
                final_lines.push(format!("Elapsed ms (entire test): {}", test_elapsed_ms));
                final_lines.push(format!(
                    "Average throughput (entire run, RTFx): {:.2}",
                    throughput_avg_audio
                ));
                if let Some(status) = prewarm_status.as_ref() {
                    let (attempted, ok, note) = status.summary();
                    if attempted {
                        final_lines.push(format!(
                            "Deepgram validation: {}{}",
                            if ok { "passed" } else { "failed" },
                            note.as_deref()
                                .map(|s| format!(" ({})", s))
                                .unwrap_or_default()
                        ));
                    } else {
                        final_lines.push("Deepgram validation: not run".to_string());
                    }
                } else {
                    final_lines.push(
                        "Deepgram validation: disabled (enable --deepgram to run)".to_string(),
                    );
                }
                if let Some(fmt) = format_override {
                    if let Some((_, linear_final_st)) = records.last() {
                        final_lines.push(format!(
                            "Average TTFB linear16 (ms): {:.2}, TTFB ratio (x): {:.3}",
                            linear_final_st.avg_latency_ms, linear_final_st.relative_time
                        ));
                    }
                    if let Some((_, format_final_st)) = format_records.last() {
                        final_lines.push(format!(
                            "Average TTFB {} (ms): {:.2}, TTFB ratio (x): {:.3}",
                            fmt.as_str(),
                            format_final_st.avg_latency_ms,
                            format_final_st.relative_time
                        ));
                    }
                } else {
                    final_lines.push(format!(
                        "Average TTFB (ms): {:.2}, TTFB ratio (x): {:.3}",
                        final_st.avg_latency_ms, final_st.relative_time
                    ));
                }
                if let (Some(min_v), Some(max_v)) = (agg_min, agg_max) {
                    final_lines.push(format!(
                        "TTFB (ms): min={}, max={}, mean={:.2}",
                        min_v, max_v, mean_ms
                    ));
                } else {
                    final_lines.push("TTFB (ms): insufficient data".to_string());
                }
                if edit_count_all > 0 {
                    let avg = (edit_sum_all as f64) / (edit_count_all as f64);
                    final_lines.push(format!(
                        "Average edit distance (normalized) over {} results: {:.2}",
                        edit_count_all, avg
                    ));
                }
                if let Some(fmt) = format_override {
                    if edit_count_linear > 0 {
                        let avg = (edit_sum_linear as f64) / (edit_count_linear as f64);
                        final_lines.push(format!(
                            "Average edit distance linear16 (normalized) over {} results: {:.2}",
                            edit_count_linear, avg
                        ));
                    }
                    if edit_count_formatted > 0 {
                        let avg = (edit_sum_formatted as f64) / (edit_count_formatted as f64);
                        final_lines.push(format!(
                            "Average edit distance {} (normalized) over {} results: {:.2}",
                            fmt.as_str(),
                            edit_count_formatted,
                            avg
                        ));
                    }
                    final_lines
                        .push("Per-duration edit distance (normalized), linear16:".to_string());
                    for (dur_ms, st) in &records {
                        if st.base.edit_count > 0 {
                            let avg = (st.base.edit_sum as f64) / (st.base.edit_count as f64);
                            final_lines.push(format!(
                                "  {} ms ({:.2} min): {:.2} (n={})",
                                dur_ms,
                                (*dur_ms as f64) / 60000.0,
                                avg,
                                st.base.edit_count
                            ));
                        } else {
                            final_lines.push(format!(
                                "  {} ms ({:.2} min): n/a (n=0)",
                                dur_ms,
                                (*dur_ms as f64) / 60000.0
                            ));
                        }
                    }
                    final_lines.push(format!(
                        "Per-duration edit distance (normalized), {}:",
                        fmt.as_str()
                    ));
                    for (dur_ms, st) in &format_records {
                        if st.base.edit_count > 0 {
                            let avg = (st.base.edit_sum as f64) / (st.base.edit_count as f64);
                            final_lines.push(format!(
                                "  {} ms ({:.2} min): {:.2} (n={})",
                                dur_ms,
                                (*dur_ms as f64) / 60000.0,
                                avg,
                                st.base.edit_count
                            ));
                        } else {
                            final_lines.push(format!(
                                "  {} ms ({:.2} min): n/a (n=0)",
                                dur_ms,
                                (*dur_ms as f64) / 60000.0
                            ));
                        }
                    }
                    if opts.diarize {
                        let mut linear_mid_total: u128 = 0;
                        let mut linear_mid_covered: u128 = 0;
                        let mut linear_mid_correct: u128 = 0;
                        let mut linear_mid_responses: u128 = 0;
                        let mut linear_mid_enabled = false;
                        let mut linear_expected_speakers: usize = 0;
                        for (_, st) in &records {
                            if st.midpoint_eval_enabled {
                                linear_mid_enabled = true;
                                linear_expected_speakers = linear_expected_speakers
                                    .max(st.midpoint_expected_speaker_count);
                                linear_mid_total =
                                    linear_mid_total.saturating_add(st.midpoint_turn_total);
                                linear_mid_covered =
                                    linear_mid_covered.saturating_add(st.midpoint_turn_covered);
                                linear_mid_correct =
                                    linear_mid_correct.saturating_add(st.midpoint_turn_correct);
                                linear_mid_responses =
                                    linear_mid_responses.saturating_add(st.midpoint_response_count);
                            }
                        }
                        if linear_mid_enabled {
                            if linear_mid_total > 0 {
                                let acc =
                                    (linear_mid_correct as f64 * 100.0) / (linear_mid_total as f64);
                                let cov =
                                    (linear_mid_covered as f64 * 100.0) / (linear_mid_total as f64);
                                final_lines.push(format!(
                                    "Diarization midpoint linear16: acc={:.2}% coverage={:.2}% (correct={}/{}, responses={}, expected_speakers={})",
                                    acc,
                                    cov,
                                    linear_mid_correct,
                                    linear_mid_total,
                                    linear_mid_responses,
                                    linear_expected_speakers
                                ));
                            } else {
                                final_lines.push(format!(
                                    "Diarization midpoint linear16: n/a (responses={}, expected_speakers={})",
                                    linear_mid_responses, linear_expected_speakers
                                ));
                            }
                        }
                        final_lines.push("Per-duration diarization, linear16:".to_string());
                        for (dur_ms, st) in &records {
                            if st.diarized_speaker_count > 0 {
                                let mut line = format!(
                                    "  {} ms ({:.2} min): speakers={} (segments={}, responses_with_speakers={})",
                                    dur_ms,
                                    (*dur_ms as f64) / 60000.0,
                                    st.diarized_speaker_count,
                                    st.diarized_segment_count,
                                    st.diarized_response_count
                                );
                                if st.midpoint_eval_enabled {
                                    if let (Some(acc), Some(cov)) =
                                        (st.midpoint_accuracy_pct(), st.midpoint_coverage_pct())
                                    {
                                        line.push_str(&format!(
                                            ", midpoint_acc={:.2}% midpoint_cov={:.2}% (mid_correct={}/{}, mid_responses={})",
                                            acc,
                                            cov,
                                            st.midpoint_turn_correct,
                                            st.midpoint_turn_total,
                                            st.midpoint_response_count
                                        ));
                                    } else {
                                        line.push_str(", midpoint=n/a");
                                    }
                                }
                                final_lines.push(line);
                            } else {
                                final_lines.push(format!(
                                    "  {} ms ({:.2} min): ERROR speakers=0 (no speakers detected)",
                                    dur_ms,
                                    (*dur_ms as f64) / 60000.0
                                ));
                            }
                        }
                        let mut fmt_mid_total: u128 = 0;
                        let mut fmt_mid_covered: u128 = 0;
                        let mut fmt_mid_correct: u128 = 0;
                        let mut fmt_mid_responses: u128 = 0;
                        let mut fmt_mid_enabled = false;
                        let mut fmt_expected_speakers: usize = 0;
                        for (_, st) in &format_records {
                            if st.midpoint_eval_enabled {
                                fmt_mid_enabled = true;
                                fmt_expected_speakers =
                                    fmt_expected_speakers.max(st.midpoint_expected_speaker_count);
                                fmt_mid_total =
                                    fmt_mid_total.saturating_add(st.midpoint_turn_total);
                                fmt_mid_covered =
                                    fmt_mid_covered.saturating_add(st.midpoint_turn_covered);
                                fmt_mid_correct =
                                    fmt_mid_correct.saturating_add(st.midpoint_turn_correct);
                                fmt_mid_responses =
                                    fmt_mid_responses.saturating_add(st.midpoint_response_count);
                            }
                        }
                        if fmt_mid_enabled {
                            if fmt_mid_total > 0 {
                                let acc = (fmt_mid_correct as f64 * 100.0) / (fmt_mid_total as f64);
                                let cov = (fmt_mid_covered as f64 * 100.0) / (fmt_mid_total as f64);
                                final_lines.push(format!(
                                    "Diarization midpoint {}: acc={:.2}% coverage={:.2}% (correct={}/{}, responses={}, expected_speakers={})",
                                    fmt.as_str(),
                                    acc,
                                    cov,
                                    fmt_mid_correct,
                                    fmt_mid_total,
                                    fmt_mid_responses,
                                    fmt_expected_speakers
                                ));
                            } else {
                                final_lines.push(format!(
                                    "Diarization midpoint {}: n/a (responses={}, expected_speakers={})",
                                    fmt.as_str(),
                                    fmt_mid_responses,
                                    fmt_expected_speakers
                                ));
                            }
                        }
                        final_lines.push(format!("Per-duration diarization, {}:", fmt.as_str()));
                        for (dur_ms, st) in &format_records {
                            if st.diarized_speaker_count > 0 {
                                let mut line = format!(
                                    "  {} ms ({:.2} min): speakers={} (segments={}, responses_with_speakers={})",
                                    dur_ms,
                                    (*dur_ms as f64) / 60000.0,
                                    st.diarized_speaker_count,
                                    st.diarized_segment_count,
                                    st.diarized_response_count
                                );
                                if st.midpoint_eval_enabled {
                                    if let (Some(acc), Some(cov)) =
                                        (st.midpoint_accuracy_pct(), st.midpoint_coverage_pct())
                                    {
                                        line.push_str(&format!(
                                            ", midpoint_acc={:.2}% midpoint_cov={:.2}% (mid_correct={}/{}, mid_responses={})",
                                            acc,
                                            cov,
                                            st.midpoint_turn_correct,
                                            st.midpoint_turn_total,
                                            st.midpoint_response_count
                                        ));
                                    } else {
                                        line.push_str(", midpoint=n/a");
                                    }
                                }
                                final_lines.push(line);
                            } else {
                                final_lines.push(format!(
                                    "  {} ms ({:.2} min): ERROR speakers=0 (no speakers detected)",
                                    dur_ms,
                                    (*dur_ms as f64) / 60000.0
                                ));
                            }
                        }
                    }
                } else {
                    final_lines.push("Per-duration edit distance (normalized):".to_string());
                    for (dur_ms, st) in &records {
                        if st.base.edit_count > 0 {
                            let avg = (st.base.edit_sum as f64) / (st.base.edit_count as f64);
                            final_lines.push(format!(
                                "  {} ms ({:.2} min): {:.2} (n={})",
                                dur_ms,
                                (*dur_ms as f64) / 60000.0,
                                avg,
                                st.base.edit_count
                            ));
                        } else {
                            final_lines.push(format!(
                                "  {} ms ({:.2} min): n/a (n=0)",
                                dur_ms,
                                (*dur_ms as f64) / 60000.0
                            ));
                        }
                    }
                    if opts.diarize {
                        let mut mid_total: u128 = 0;
                        let mut mid_covered: u128 = 0;
                        let mut mid_correct: u128 = 0;
                        let mut mid_responses: u128 = 0;
                        let mut mid_enabled = false;
                        let mut expected_speakers: usize = 0;
                        for (_, st) in &records {
                            if st.midpoint_eval_enabled {
                                mid_enabled = true;
                                expected_speakers =
                                    expected_speakers.max(st.midpoint_expected_speaker_count);
                                mid_total = mid_total.saturating_add(st.midpoint_turn_total);
                                mid_covered = mid_covered.saturating_add(st.midpoint_turn_covered);
                                mid_correct = mid_correct.saturating_add(st.midpoint_turn_correct);
                                mid_responses =
                                    mid_responses.saturating_add(st.midpoint_response_count);
                            }
                        }
                        if mid_enabled {
                            if mid_total > 0 {
                                let acc = (mid_correct as f64 * 100.0) / (mid_total as f64);
                                let cov = (mid_covered as f64 * 100.0) / (mid_total as f64);
                                final_lines.push(format!(
                                    "Diarization midpoint: acc={:.2}% coverage={:.2}% (correct={}/{}, responses={}, expected_speakers={})",
                                    acc, cov, mid_correct, mid_total, mid_responses, expected_speakers
                                ));
                            } else {
                                final_lines.push(format!(
                                    "Diarization midpoint: n/a (responses={}, expected_speakers={})",
                                    mid_responses, expected_speakers
                                ));
                            }
                        }
                        final_lines.push("Per-duration diarization:".to_string());
                        for (dur_ms, st) in &records {
                            if st.diarized_speaker_count > 0 {
                                let mut line = format!(
                                    "  {} ms ({:.2} min): speakers={} (segments={}, responses_with_speakers={})",
                                    dur_ms,
                                    (*dur_ms as f64) / 60000.0,
                                    st.diarized_speaker_count,
                                    st.diarized_segment_count,
                                    st.diarized_response_count
                                );
                                if st.midpoint_eval_enabled {
                                    if let (Some(acc), Some(cov)) =
                                        (st.midpoint_accuracy_pct(), st.midpoint_coverage_pct())
                                    {
                                        line.push_str(&format!(
                                            ", midpoint_acc={:.2}% midpoint_cov={:.2}% (mid_correct={}/{}, mid_responses={})",
                                            acc,
                                            cov,
                                            st.midpoint_turn_correct,
                                            st.midpoint_turn_total,
                                            st.midpoint_response_count
                                        ));
                                    } else {
                                        line.push_str(", midpoint=n/a");
                                    }
                                }
                                final_lines.push(line);
                            } else {
                                final_lines.push(format!(
                                    "  {} ms ({:.2} min): ERROR speakers=0 (no speakers detected)",
                                    dur_ms,
                                    (*dur_ms as f64) / 60000.0
                                ));
                            }
                        }
                    }
                }

                // Part response timings across stages
                {
                    let mut parts_min_all: Option<u64> = None;
                    let mut parts_max_all: Option<u64> = None;
                    let mut parts_sum_all: u128 = 0;
                    let mut parts_count_all: u128 = 0;
                    for (_, st) in &records {
                        let b = &st.base;
                        if let Some(pm) = b.parts_min_ms {
                            parts_min_all = Some(match parts_min_all {
                                Some(v) => v.min(pm),
                                None => pm,
                            });
                        }
                        if let Some(px) = b.parts_max_ms {
                            parts_max_all = Some(match parts_max_all {
                                Some(v) => v.max(px),
                                None => px,
                            });
                        }
                        parts_sum_all = parts_sum_all.saturating_add(b.parts_sum_ms);
                        parts_count_all = parts_count_all.saturating_add(b.parts_count);
                    }
                    for (_, st) in &format_records {
                        let b = &st.base;
                        if let Some(pm) = b.parts_min_ms {
                            parts_min_all = Some(match parts_min_all {
                                Some(v) => v.min(pm),
                                None => pm,
                            });
                        }
                        if let Some(px) = b.parts_max_ms {
                            parts_max_all = Some(match parts_max_all {
                                Some(v) => v.max(px),
                                None => px,
                            });
                        }
                        parts_sum_all = parts_sum_all.saturating_add(b.parts_sum_ms);
                        parts_count_all = parts_count_all.saturating_add(b.parts_count);
                    }
                    if let (Some(pmin), Some(pmax)) = (parts_min_all, parts_max_all) {
                        let mean_parts = if parts_count_all > 0 {
                            (parts_sum_all as f64) / (parts_count_all as f64)
                        } else {
                            0.0
                        };
                        final_lines.push(format!(
                            "Part response (ms) across stages: min={}, max={}, mean={:.2} (n={})",
                            pmin, pmax, mean_parts, parts_count_all
                        ));
                    }
                }

                final_lines.extend(duration_tracker.summary_lines().await);

                // Add transcript comparison summary for streaming sessions
                if use_ws {
                    final_lines.extend(transcript_detail_collector.summary_lines().await);
                }

                let error_lines =
                    collect_error_sections(&error_counts, &failure_log, &format_tracker).await;
                final_lines.extend(error_lines);
            }
        }
        Strategy::DeepgramCompat | Strategy::DeepgramCsvCompat => {
            let use_csv_ground_truth = matches!(opts.strategy, Strategy::DeepgramCsvCompat);
            let strategy_tag = if use_csv_ground_truth {
                "[deepgram-csv-compat]"
            } else {
                "[deepgram-compat]"
            };
            let fixed_concurrency = 1usize;
            let fixed_target = 1usize;
            let file = resolved_file.clone().ok_or_else(|| {
                anyhow!(
                    "--strategy {} requires --file with an existing audio file",
                    if use_csv_ground_truth {
                        "deepgram-csv-compat"
                    } else {
                        "deepgram-compat"
                    }
                )
            })?;
            let payloads = load_single_payload(
                file.clone(),
                resolved_s16le_dir.clone(),
                opts.s16le_rate,
                opts.s16le_bps,
                opts.labels_json.clone(),
            )
            .await?;
            let mut payload = payloads
                .into_iter()
                .next()
                .ok_or_else(|| anyhow!("No payload produced from --file"))?;
            if use_csv_ground_truth {
                if let Some((csv_path, turns)) = maybe_load_diarization_csv_turns(&file).await? {
                    println!(
                        "{} Loaded {} expected speaker turn(s) from {}",
                        strategy_tag,
                        turns.len(),
                        csv_path.display()
                    );
                    diarization_csv_path = Some(csv_path.clone());
                    synthesized_expected_speaker_turns = turns.clone();
                    payload.expected_speaker_turns = turns;
                } else {
                    println!(
                        "{} No matching diarization CSV found for {}. Midpoint accuracy will be unavailable.",
                        strategy_tag, payload.name
                    );
                }
            }
            let duration_tracker =
                Arc::new(DurationDeltaTracker::new(opts.s16le_rate, opts.s16le_bps));
            duration_tracker.register_payload(&payload).await;
            if run_idx == 1 {
                synthesized_turns_payload = Some(TurnsPayloadArtifact::from_payload(&payload));
            }

            println!(
                "{} Loaded payload {} (duration {:.3}s)",
                strategy_tag,
                payload.name,
                (payload.duration_ms as f64) / 1000.0
            );
            println!(
                "{} Fixed execution mode: concurrency={}, target={} (ignoring --start/--end/--target)",
                strategy_tag, fixed_concurrency, fixed_target
            );
            if opts.curl {
                if use_ws {
                    println!("[curl] Skipping --curl output for WebSocket target");
                } else if !is_https_target {
                    println!("[curl] Skipping --curl output: target is not https://");
                } else {
                    match build_curl_command(
                        &url,
                        opts.token.as_deref(),
                        headers.as_ref(),
                        &payload,
                        None,
                    ) {
                        Ok(cmd) => {
                            println!("[curl] Example (payload {}):", payload.name);
                            println!("{}", cmd);
                        }
                        Err(err) => {
                            println!("[curl] Unable to build curl example: {}", err);
                        }
                    }
                }
            }
            announce_warmup(opts.warmup, use_ws);
            if opts.warmup && !use_ws {
                run_basic_prewarm(
                    &client,
                    &url,
                    opts.token.as_deref(),
                    headers.as_ref(),
                    &payload,
                    opts.chunk_ms,
                    headers.verbose,
                    headers.pretty,
                    opts.diarize,
                    callback_enabled_http,
                    None,
                    opts.pcm,
                )
                .await;
            }
            if let Some(status) = prewarm_status.clone() {
                run_deepgram_prewarm(
                    &client,
                    &url,
                    opts.token.as_deref(),
                    headers.as_ref(),
                    &payload,
                    opts.chunk_ms,
                    headers.verbose,
                    None,
                    Some(status),
                )
                .await;
            }

            let st = run_stage_fixed_payload(
                &client,
                &url,
                opts.token.as_deref(),
                headers.clone(),
                fixed_concurrency,
                fixed_target,
                &payload,
                opts.avg_window_s,
                opts.warmup,
                callback_enabled_http,
                error_counts.clone(),
                failure_log.clone(),
                format_tracker.clone(),
                opts.chunk_ms,
                Some(duration_tracker.clone()),
                opts.diarize,
                chart_recorder.clone(),
                opts.pcm,
                transcript_detail_collector.clone(),
                diarized_collector.clone(),
            )
            .await?;
            representative_timed_words = st.sample_timed_words.clone();

            println!(
                "Deepgram-compat results: ok={}, fail={}, 503={}, elapsed={} ms, avg_TTFB={:.2} ms, TTFB ratio={:.3}x",
                st.base.ok,
                st.base.fail,
                st.base.unavailable,
                st.base.elapsed_ms,
                st.avg_latency_ms,
                st.relative_time
            );
            if st.base.edit_count > 0 {
                let avg = (st.base.edit_sum as f64) / (st.base.edit_count as f64);
                println!(
                    "Avg edit distance (normalized): {:.2} (n={})",
                    avg, st.base.edit_count
                );
            } else {
                println!("Avg edit distance (normalized): n/a (n=0)");
            }
            if opts.diarize {
                if st.diarized_speaker_count > 0 {
                    println!(
                        "Diarization: speakers={}, segments={}, responses_with_speakers={}",
                        st.diarized_speaker_count,
                        st.diarized_segment_count,
                        st.diarized_response_count
                    );
                    if st.midpoint_eval_enabled {
                        if let (Some(acc), Some(cov)) =
                            (st.midpoint_accuracy_pct(), st.midpoint_coverage_pct())
                        {
                            println!(
                                "Diarization midpoint: acc={:.2}% coverage={:.2}% (correct={}/{}, responses={}, expected_speakers={}, predicted_speakers_max={})",
                                acc,
                                cov,
                                st.midpoint_turn_correct,
                                st.midpoint_turn_total,
                                st.midpoint_response_count,
                                st.midpoint_expected_speaker_count,
                                st.midpoint_predicted_speaker_count_max
                            );
                        } else {
                            println!(
                                "Diarization midpoint: n/a (responses={}, expected_speakers={})",
                                st.midpoint_response_count, st.midpoint_expected_speaker_count
                            );
                        }
                    }
                } else if callback_enabled_http {
                    println!(
                        "Diarization: inline speakers=0 (callback mode; validating diarization via callback payload)"
                    );
                } else {
                    println!("Diarization: ERROR speakers=0 (no speakers detected)");
                    record_run_error(
                        &error_counts,
                        &failure_log,
                        "diarization: zero speakers detected",
                        format!(
                            "FAIL diarization {} file={} speakers=0",
                            if use_csv_ground_truth {
                                "deepgram_csv_compat"
                            } else {
                                "deepgram_compat"
                            },
                            payload.name
                        ),
                    )
                    .await;
                }
            }
            if st.base.parts_count > 0 {
                let mean_parts = (st.base.parts_sum_ms as f64) / (st.base.parts_count as f64);
                if let (Some(pmin), Some(pmax)) = (st.base.parts_min_ms, st.base.parts_max_ms) {
                    println!(
                        "Part response (ms): min={}, max={}, mean={:.2} (n={})",
                        pmin, pmax, mean_parts, st.base.parts_count
                    );
                }
            }

            if chart_series.is_none() {
                if let Some(rec) = chart_recorder.as_ref() {
                    let base_label = server_label(&url);
                    let series = rec.series(base_label);
                    if !series.samples.is_empty() {
                        chart_series = Some(series);
                    }
                }
            }

            let completed_total = (st.base.ok + st.base.fail) as u128;
            if run_total > 1 {
                final_lines.push(format!(
                    "\n=== FINAL RESULTS (target {}/{}: {}) ===",
                    run_idx, run_total, url
                ));
            } else {
                final_lines.push("\n=== FINAL RESULTS ===".to_string());
            }
            append_tls_insecure_note(&mut final_lines, &url);
            final_lines.push("Target: fixed single-shot run (concurrency=1, target=1)".to_string());
            final_lines.push(format!(
                "Deepgram compatibility input file: {}",
                payload.name
            ));
            final_lines.push(format!(
                "Input duration: {} ms ({:.2} min)",
                payload.duration_ms,
                (payload.duration_ms as f64) / 60000.0
            ));
            if opts.diarize {
                if use_csv_ground_truth {
                    final_lines.push(
                        "Baseline scoring mode: local CSV diarization boundaries treated as reference"
                            .to_string(),
                    );
                    if let Some(csv_path) = diarization_csv_path.as_ref() {
                        final_lines.push(format!("CSV ground truth file: {}", csv_path.display()));
                    } else {
                        final_lines.push(
                            "CSV ground truth file: not found (midpoint accuracy unavailable)"
                                .to_string(),
                        );
                    }
                } else {
                    final_lines.push(
                        "Baseline scoring mode: Deepgram diarization treated as 100% reference"
                            .to_string(),
                    );
                }
            }
            final_lines.push(format!(
                "Completed: {} (OK {} + Fail {})",
                completed_total, st.base.ok, st.base.fail
            ));
            let error_snapshot = snapshot_error_counts(&error_counts).await;
            append_response_code_summary(&mut final_lines, &error_snapshot, st.base.unavailable);
            final_lines.push(format!("Elapsed ms (stage): {}", st.base.elapsed_ms));
            final_lines.push(format!(
                "Average throughput (stage, RTFx): {:.2}",
                st.base.throughput_audio_s
            ));
            if let Some(status) = prewarm_status.as_ref() {
                let (attempted, ok, note) = status.summary();
                if attempted {
                    final_lines.push(format!(
                        "Deepgram validation: {}{}",
                        if ok { "passed" } else { "failed" },
                        note.as_deref()
                            .map(|s| format!(" ({})", s))
                            .unwrap_or_default()
                    ));
                } else {
                    final_lines.push("Deepgram validation: not run".to_string());
                }
            } else {
                final_lines
                    .push("Deepgram validation: disabled (enable --deepgram to run)".to_string());
            }
            final_lines.push(format!(
                "Average TTFB (ms): {:.2}, TTFB ratio (x): {:.3}",
                st.avg_latency_ms, st.relative_time
            ));
            if let (Some(min_v), Some(max_v)) = (st.base.latency_min_ms, st.base.latency_max_ms) {
                let mean_ms = if st.base.ok > 0 {
                    (st.base.latency_sum_ms as f64) / (st.base.ok as f64)
                } else {
                    0.0
                };
                final_lines.push(format!(
                    "TTFB (ms): min={}, max={}, mean={:.2}",
                    min_v, max_v, mean_ms
                ));
            } else {
                final_lines.push("TTFB (ms): insufficient data".to_string());
            }
            if st.base.edit_count > 0 {
                let avg = (st.base.edit_sum as f64) / (st.base.edit_count as f64);
                final_lines.push(format!(
                    "Average edit distance (normalized) over {} results: {:.2}",
                    st.base.edit_count, avg
                ));
            } else {
                final_lines.push("Average edit distance (normalized): n/a (n=0)".to_string());
            }
            if opts.diarize {
                if st.diarized_speaker_count > 0 {
                    final_lines.push(format!(
                        "Diarization: speakers={} (segments={}, responses_with_speakers={})",
                        st.diarized_speaker_count,
                        st.diarized_segment_count,
                        st.diarized_response_count
                    ));
                    if st.midpoint_eval_enabled {
                        if let (Some(acc), Some(cov)) =
                            (st.midpoint_accuracy_pct(), st.midpoint_coverage_pct())
                        {
                            final_lines.push(format!(
                                "Diarization midpoint: acc={:.2}% coverage={:.2}% (correct={}/{}, responses={}, expected_speakers={}, predicted_speakers_max={})",
                                acc,
                                cov,
                                st.midpoint_turn_correct,
                                st.midpoint_turn_total,
                                st.midpoint_response_count,
                                st.midpoint_expected_speaker_count,
                                st.midpoint_predicted_speaker_count_max
                            ));
                        } else {
                            final_lines.push(format!(
                                "Diarization midpoint: n/a (responses={}, expected_speakers={})",
                                st.midpoint_response_count, st.midpoint_expected_speaker_count
                            ));
                        }
                    }
                } else if callback_enabled_http {
                    final_lines.push(
                        "Diarization: inline speakers=0 (callback mode; see callback validation)"
                            .to_string(),
                    );
                } else {
                    final_lines
                        .push("Diarization: ERROR speakers=0 (no speakers detected)".to_string());
                }
            }
            if st.base.parts_count > 0 {
                let mean_parts = (st.base.parts_sum_ms as f64) / (st.base.parts_count as f64);
                if let (Some(pmin), Some(pmax)) = (st.base.parts_min_ms, st.base.parts_max_ms) {
                    final_lines.push(format!(
                        "Part response (ms): min={}, max={}, mean={:.2} (n={})",
                        pmin, pmax, mean_parts, st.base.parts_count
                    ));
                }
            }

            final_lines.extend(duration_tracker.summary_lines().await);
            if use_ws {
                final_lines.extend(transcript_detail_collector.summary_lines().await);
            }
            let error_lines =
                collect_error_sections(&error_counts, &failure_log, &format_tracker).await;
            final_lines.extend(error_lines);
        }
        Strategy::Turns => {
            let turns = opts
                .turns
                .ok_or_else(|| anyhow!("--strategy turns requires --turns"))?;
            let min_turn_ms = seconds_to_ms_rounded(opts.turn_min_s, "--turn-min-s")?;
            let max_turn_ms = seconds_to_ms_rounded(opts.turn_max_s, "--turn-max-s")?;
            let turn_cfg = TurnSynthesisConfig {
                turns,
                min_turn_ms,
                max_turn_ms,
                seed: opts.seed,
            };
            println!(
                "Turns synthesis: turns={}, turn_range=[{:.3}s, {:.3}s], seed={}, concurrency={}, target={} per thread",
                turns, opts.turn_min_s, opts.turn_max_s, opts.seed, opts.start, opts.target
            );

            let mut segments = load_s16le_segments(
                resolved_dirs.clone(),
                resolved_s16le_dir.clone(),
                opts.s16le_rate,
                opts.s16le_bps,
                false,
            )
            .await?;
            let duration_tracker =
                Arc::new(DurationDeltaTracker::new(opts.s16le_rate, opts.s16le_bps));
            let total_segments_ms: u64 = segments
                .iter()
                .fold(0u64, |acc, seg| acc.saturating_add(seg.duration_ms));
            if total_segments_ms > 0 {
                println!(
                    "[turns] Source segment pool: {:.3} seconds across {} segment(s)",
                    (total_segments_ms as f64) / 1000.0,
                    segments.len()
                );
            } else {
                println!("[turns] Source segment duration not available");
            }
            if segments.is_empty() {
                return Err(anyhow!(
                    "No linear PCM segments (.s16le/.s32le) found in --dir or matching files in --s16le-dir. Provide segments to run turns strategy."
                ));
            }

            segments.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.speaker.cmp(&b.speaker)));
            println!(
                "Loaded {} linear PCM segment(s) for seeded turn synthesis",
                segments.len()
            );

            if opts.curl {
                if use_ws {
                    println!("[curl] Skipping --curl output for WebSocket target");
                } else if !is_https_target {
                    println!("[curl] Skipping --curl output: target is not https://");
                } else {
                    println!(
                        "[curl] Skipping --curl output: turns payload is synthesized in memory"
                    );
                }
            }
            if opts.join_silence_ms > 0 {
                println!(
                    "[turns] Inter-segment silence padding: {} ms",
                    opts.join_silence_ms
                );
            }

            let resolver = LabelResolver::default();
            println!("[turns] Expected transcript source: filenames");
            announce_warmup(opts.warmup, use_ws);

            let payload = build_joined_payload(
                0,
                &segments,
                opts.s16le_rate,
                opts.s16le_bps,
                opts.join_silence_ms,
                Some(&resolver),
                true, // deterministic segment ordering before seeded turn selection
                Some(turn_cfg),
                None,
                opts.mp3_bitrate_kbps,
            )?;
            synthesized_expected_speaker_turns = payload.expected_speaker_turns.clone();
            if run_idx == 1 {
                synthesized_turns_payload = Some(TurnsPayloadArtifact::from_payload(&payload));
            }
            duration_tracker.register_payload(&payload).await;

            println!(
                "[turns] Built payload {} (duration {:.3}s)",
                payload.name,
                (payload.duration_ms as f64) / 1000.0
            );

            if opts.warmup && !use_ws {
                run_basic_prewarm(
                    &client,
                    &url,
                    opts.token.as_deref(),
                    headers.as_ref(),
                    &payload,
                    opts.chunk_ms,
                    headers.verbose,
                    headers.pretty,
                    opts.diarize,
                    callback_enabled_http,
                    None,
                    opts.pcm,
                )
                .await;
            }
            if let Some(status) = prewarm_status.clone() {
                run_deepgram_prewarm(
                    &client,
                    &url,
                    opts.token.as_deref(),
                    headers.as_ref(),
                    &payload,
                    opts.chunk_ms,
                    headers.verbose,
                    None,
                    Some(status),
                )
                .await;
            }

            let st = run_stage_fixed_payload(
                &client,
                &url,
                opts.token.as_deref(),
                headers.clone(),
                opts.start,
                opts.target,
                &payload,
                opts.avg_window_s,
                opts.warmup,
                callback_enabled_http,
                error_counts.clone(),
                failure_log.clone(),
                format_tracker.clone(),
                opts.chunk_ms,
                Some(duration_tracker.clone()),
                opts.diarize,
                chart_recorder.clone(),
                opts.pcm,
                transcript_detail_collector.clone(),
                diarized_collector.clone(),
            )
            .await?;
            representative_timed_words = st.sample_timed_words.clone();

            println!(
                "Turns results: ok={}, fail={}, 503={}, elapsed={} ms, avg_TTFB={:.2} ms, TTFB ratio={:.3}x",
                st.base.ok,
                st.base.fail,
                st.base.unavailable,
                st.base.elapsed_ms,
                st.avg_latency_ms,
                st.relative_time
            );
            if st.base.edit_count > 0 {
                let avg = (st.base.edit_sum as f64) / (st.base.edit_count as f64);
                println!(
                    "Avg edit distance (normalized): {:.2} (n={})",
                    avg, st.base.edit_count
                );
            } else {
                println!("Avg edit distance (normalized): n/a (n=0)");
            }
            if opts.diarize {
                if st.diarized_speaker_count > 0 {
                    println!(
                        "Diarization: speakers={}, segments={}, responses_with_speakers={}",
                        st.diarized_speaker_count,
                        st.diarized_segment_count,
                        st.diarized_response_count
                    );
                    if st.midpoint_eval_enabled {
                        if let (Some(acc), Some(cov)) =
                            (st.midpoint_accuracy_pct(), st.midpoint_coverage_pct())
                        {
                            println!(
                                "Diarization midpoint: acc={:.2}% coverage={:.2}% (correct={}/{}, responses={}, expected_speakers={}, predicted_speakers_max={})",
                                acc,
                                cov,
                                st.midpoint_turn_correct,
                                st.midpoint_turn_total,
                                st.midpoint_response_count,
                                st.midpoint_expected_speaker_count,
                                st.midpoint_predicted_speaker_count_max
                            );
                        } else {
                            println!(
                                "Diarization midpoint: n/a (responses={}, expected_speakers={})",
                                st.midpoint_response_count, st.midpoint_expected_speaker_count
                            );
                        }
                    }
                } else if callback_enabled_http {
                    println!(
                        "Diarization: inline speakers=0 (callback mode; validating diarization via callback payload)"
                    );
                } else {
                    println!("Diarization: ERROR speakers=0 (no speakers detected)");
                    record_run_error(
                        &error_counts,
                        &failure_log,
                        "diarization: zero speakers detected",
                        format!(
                            "FAIL diarization turns={} seed={} format=linear16 speakers=0",
                            turns, opts.seed
                        ),
                    )
                    .await;
                }
            }
            if st.base.parts_count > 0 {
                let mean_parts = (st.base.parts_sum_ms as f64) / (st.base.parts_count as f64);
                if let (Some(pmin), Some(pmax)) = (st.base.parts_min_ms, st.base.parts_max_ms) {
                    println!(
                        "Part response (ms): min={}, max={}, mean={:.2} (n={})",
                        pmin, pmax, mean_parts, st.base.parts_count
                    );
                }
            }

            if chart_series.is_none() {
                if let Some(rec) = chart_recorder.as_ref() {
                    let base_label = server_label(&url);
                    let series = rec.series(base_label);
                    if !series.samples.is_empty() {
                        chart_series = Some(series);
                    }
                }
            }

            let completed_total = (st.base.ok + st.base.fail) as u128;
            if run_total > 1 {
                final_lines.push(format!(
                    "\n=== FINAL RESULTS (target {}/{}: {}) ===",
                    run_idx, run_total, url
                ));
            } else {
                final_lines.push("\n=== FINAL RESULTS ===".to_string());
            }
            append_tls_insecure_note(&mut final_lines, &url);
            final_lines.push(format!(
                "Target: {} per thread (total {})",
                opts.target,
                opts.target.saturating_mul(opts.start)
            ));
            final_lines.push(format!(
                "Turn synthesis: turns={}, turn_min_s={:.3}, turn_max_s={:.3}, seed={}",
                turns, opts.turn_min_s, opts.turn_max_s, opts.seed
            ));
            if opts.join_silence_ms > 0 {
                final_lines.push(format!(
                    "Inter-segment silence padding: {} ms",
                    opts.join_silence_ms
                ));
            }
            final_lines.push(format!(
                "Synthesized duration: {} ms ({:.2} min)",
                payload.duration_ms,
                (payload.duration_ms as f64) / 60000.0
            ));
            final_lines.push(format!("Concurrency: {}", opts.start));
            final_lines.push(format!(
                "Completed: {} (OK {} + Fail {})",
                completed_total, st.base.ok, st.base.fail
            ));
            let error_snapshot = snapshot_error_counts(&error_counts).await;
            append_response_code_summary(&mut final_lines, &error_snapshot, st.base.unavailable);
            final_lines.push(format!("Elapsed ms (stage): {}", st.base.elapsed_ms));
            final_lines.push(format!(
                "Average throughput (stage, RTFx): {:.2}",
                st.base.throughput_audio_s
            ));
            if let Some(status) = prewarm_status.as_ref() {
                let (attempted, ok, note) = status.summary();
                if attempted {
                    final_lines.push(format!(
                        "Deepgram validation: {}{}",
                        if ok { "passed" } else { "failed" },
                        note.as_deref()
                            .map(|s| format!(" ({})", s))
                            .unwrap_or_default()
                    ));
                } else {
                    final_lines.push("Deepgram validation: not run".to_string());
                }
            } else {
                final_lines
                    .push("Deepgram validation: disabled (enable --deepgram to run)".to_string());
            }
            final_lines.push(format!(
                "Average TTFB (ms): {:.2}, TTFB ratio (x): {:.3}",
                st.avg_latency_ms, st.relative_time
            ));
            if let (Some(min_v), Some(max_v)) = (st.base.latency_min_ms, st.base.latency_max_ms) {
                let mean_ms = if st.base.ok > 0 {
                    (st.base.latency_sum_ms as f64) / (st.base.ok as f64)
                } else {
                    0.0
                };
                final_lines.push(format!(
                    "TTFB (ms): min={}, max={}, mean={:.2}",
                    min_v, max_v, mean_ms
                ));
            } else {
                final_lines.push("TTFB (ms): insufficient data".to_string());
            }
            if st.base.edit_count > 0 {
                let avg = (st.base.edit_sum as f64) / (st.base.edit_count as f64);
                final_lines.push(format!(
                    "Average edit distance (normalized) over {} results: {:.2}",
                    st.base.edit_count, avg
                ));
            } else {
                final_lines.push("Average edit distance (normalized): n/a (n=0)".to_string());
            }
            if opts.diarize {
                if st.diarized_speaker_count > 0 {
                    let mut line = format!(
                        "Diarization: speakers={} (segments={}, responses_with_speakers={})",
                        st.diarized_speaker_count,
                        st.diarized_segment_count,
                        st.diarized_response_count
                    );
                    if st.midpoint_eval_enabled {
                        if let (Some(acc), Some(cov)) =
                            (st.midpoint_accuracy_pct(), st.midpoint_coverage_pct())
                        {
                            line.push_str(&format!(
                                ", midpoint_acc={:.2}% midpoint_cov={:.2}% (mid_correct={}/{}, mid_responses={}, expected_speakers={}, predicted_speakers_max={})",
                                acc,
                                cov,
                                st.midpoint_turn_correct,
                                st.midpoint_turn_total,
                                st.midpoint_response_count,
                                st.midpoint_expected_speaker_count,
                                st.midpoint_predicted_speaker_count_max
                            ));
                        } else {
                            line.push_str(", midpoint=n/a");
                        }
                    }
                    final_lines.push(line);
                } else if callback_enabled_http {
                    final_lines.push(
                        "Diarization: inline speakers=0 (callback mode; see callback validation)"
                            .to_string(),
                    );
                } else {
                    final_lines
                        .push("Diarization: ERROR speakers=0 (no speakers detected)".to_string());
                }
            }
            if st.base.parts_count > 0 {
                let mean_parts = (st.base.parts_sum_ms as f64) / (st.base.parts_count as f64);
                if let (Some(pmin), Some(pmax)) = (st.base.parts_min_ms, st.base.parts_max_ms) {
                    final_lines.push(format!(
                        "Part response (ms): min={}, max={}, mean={:.2} (n={})",
                        pmin, pmax, mean_parts, st.base.parts_count
                    ));
                }
            }

            final_lines.extend(duration_tracker.summary_lines().await);
            if use_ws {
                final_lines.extend(transcript_detail_collector.summary_lines().await);
            }
            let error_lines =
                collect_error_sections(&error_counts, &failure_log, &format_tracker).await;
            final_lines.extend(error_lines);
        }
    }

    let callback_test_result = finalize_callbacks(
        &mut callback_handle,
        opts.callback_wait_s,
        enable_timestamps,
        opts.diarize,
    )
    .await;
    if let Some(cb) = callback_test_result.as_ref() {
        final_lines.push(callback_result_line(cb));
        if callback_enabled_http {
            if enable_timestamps && !cb.timestamps_in_callback {
                record_run_error(
                    &error_counts,
                    &failure_log,
                    "callback: missing timestamps in callback payload",
                    "FAIL callback validation missing timestamps",
                )
                .await;
            }
            if opts.diarize && !cb.diarization_in_callback {
                record_run_error(
                    &error_counts,
                    &failure_log,
                    "callback: missing diarization in callback payload",
                    "FAIL callback validation missing diarization",
                )
                .await;
            }
        }
    }

    if host_summary.is_none() {
        if let Some(series) = chart_series.as_ref() {
            host_summary = Some(host_summary_from_series(series));
        }
    }

    let ping_summary = finish_ping_probe(&ping_stop, ping_handle.take(), &ping_samples).await;
    if let (Some(summary), Some(ping)) = (host_summary.as_mut(), ping_summary.as_ref()) {
        summary.ping_mean_ms = Some(ping.mean_ms);
        summary.ping_best_ms = ping.best_ms;
        summary.ping_worst_ms = ping.worst_ms;
    }

    let throughput_timeline = chart_series
        .as_ref()
        .and_then(|series| build_throughput_timeline(series, THROUGHPUT_ROLLING_WINDOW_S));

    let collected_diarized = {
        let guard = diarized_collector.lock().await;
        guard.clone()
    };

    // Report diarization results
    if opts.diarize {
        let diarization_confirmed_via_callback = callback_enabled_http
            && callback_test_result
                .as_ref()
                .map(|c| c.diarization_in_callback)
                .unwrap_or(false);
        if collected_diarized.is_empty() {
            if diarization_confirmed_via_callback {
                let msg = "[diarize] No inline speaker segments (callback mode); diarization confirmed via callback payload".to_string();
                println!("{}", msg);
                final_lines.push(msg);
            } else {
                let msg = "[diarize] ERROR no speaker segments found in responses".to_string();
                println!("{}", msg);
                final_lines.push(msg.clone());
                record_run_error(
                    &error_counts,
                    &failure_log,
                    "diarization: no speaker segments in run",
                    "FAIL diarization run speakers=0",
                )
                .await;
            }
        } else {
            let speakers: std::collections::HashSet<_> =
                collected_diarized.iter().map(|s| &s.speaker).collect();
            println!(
                "[diarize] Collected {} segments from {} speaker(s)",
                collected_diarized.len(),
                speakers.len()
            );
        }

        let timeline_lines = transcript_detail_collector.speaker_timeline_lines().await;
        if !timeline_lines.is_empty() {
            for line in timeline_lines.iter() {
                println!("{}", line);
            }
            final_lines.extend(timeline_lines);
        }
    }

    let error_snapshot = snapshot_error_counts(&error_counts).await;

    finalize_run_report(
        RunReport {
            server: server_label(&url),
            language: Some(language.to_string()),
            error_counts: error_snapshot,
            final_lines,
            chart: chart_series,
            throughput_timeline,
            summary: host_summary,
            ping_summary,
            location: server_location,
            transcript_details: transcript_detail_collector.take_details().await,
            transcript_ok_count: transcript_detail_collector.get_ok_count(),
            regression_id: None,
            regression_results: None,
            regression_comparison: None,
            diarized_segments: collected_diarized,
            https_diarized_segments: Vec::new(),
            wss_diarized_segments: Vec::new(),
            diarize_requested: opts.diarize,
            direct_diarize_test: None,
            callback_test: callback_test_result,
            expected_speaker_turns: synthesized_expected_speaker_turns,
            diarized_timed_words: representative_timed_words,
            turns_payload: synthesized_turns_payload,
            req_log_duration_summary: None,
            redis_usage_summary: None,
            redis_usage_entries: Vec::new(),
            redis_command_log_summary: None,
            redis_command_logs: Vec::new(),
            postgres_usage_summary: None,
            postgres_usage_rows: Vec::new(),
        },
        redis_capture_cursor.take(),
        redis_monitor_capture.take(),
        redis_command_log_summary,
        postgres_capture_cursor.take(),
        req_log_duration_summary,
    )
    .await
}

fn print_server_error_summary(reports: &[RunReport]) {
    if reports.is_empty() {
        return;
    }
    let mut aggregate: HashMap<String, HashMap<String, usize>> = HashMap::new();
    for r in reports {
        let entry = aggregate.entry(r.server.clone()).or_default();
        if r.error_counts.is_empty() {
            continue;
        }
        for (msg, cnt) in r.error_counts.iter() {
            *entry.entry(msg.clone()).or_insert(0) += *cnt;
        }
    }
    let mut items: Vec<(String, Vec<(String, usize)>)> = aggregate
        .into_iter()
        .map(|(srv, errs)| {
            let mut pairs: Vec<(String, usize)> = errs.into_iter().collect();
            pairs.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
            (srv, pairs)
        })
        .collect();
    items.sort_by(|a, b| a.0.cmp(&b.0));
    println!("\n=== Server error summary ===");
    let any_errors = items.iter().any(|(_, errs)| !errs.is_empty());
    if !any_errors {
        for (srv, _) in items {
            println!("{}: no errors recorded", srv);
        }
        return;
    }
    for (srv, errs) in items {
        if errs.is_empty() {
            println!("{}: no errors recorded", srv);
        } else {
            println!("{}:", srv);
            for (msg, cnt) in errs {
                println!("  {}x {}", cnt, msg);
            }
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
struct IpInfoResponse {
    city: Option<String>,
    region: Option<String>,
    country: Option<String>,
    ip: Option<String>,
    loc: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct HostLocation {
    city: Option<String>,
    region: Option<String>,
    country: Option<String>,
    ip: Option<String>,
    latitude: Option<f64>,
    longitude: Option<f64>,
    source: String,
}

impl HostLocation {
    fn label(&self) -> String {
        let mut parts: Vec<String> = Vec::new();
        if let Some(city) = self.city.as_ref().filter(|s| !s.is_empty()) {
            parts.push(city.clone());
        }
        if let Some(region) = self.region.as_ref().filter(|s| !s.is_empty()) {
            parts.push(region.clone());
        }
        if let Some(country) = self.country.as_ref().filter(|s| !s.is_empty()) {
            parts.push(country.clone());
        }
        if parts.is_empty() {
            "Unknown location".to_string()
        } else {
            parts.join(", ")
        }
    }

    fn display_label(&self) -> Option<String> {
        let label = self.label();
        if label.eq_ignore_ascii_case("unknown location") {
            None
        } else {
            Some(label)
        }
    }

    fn source(&self) -> &str {
        if self.source.is_empty() {
            "unknown"
        } else {
            &self.source
        }
    }
}

/// A single hop in a traceroute
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TracerouteHop {
    hop: u8,
    ip: String,
    rtt_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    location: Option<HostLocation>,
}

/// Traceroute result for a single host
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TracerouteResult {
    host: String,
    labels: Vec<String>,
    hops: Vec<TracerouteHop>,
}

/// Run traceroute to a host and return parsed hops
async fn run_traceroute(host: &str) -> Result<Vec<TracerouteHop>> {
    use regex::Regex;
    use std::process::Command;

    // Run traceroute command (macOS/Linux compatible)
    let output = tokio::task::spawn_blocking({
        let host = host.to_string();
        move || {
            Command::new("traceroute")
                .args(["-n", "-q", "1", "-w", "2", &host])
                .output()
        }
    })
    .await??;

    if !output.status.success() {
        anyhow::bail!(
            "traceroute failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut hops = Vec::new();

    // Parse traceroute output: "1  192.168.1.1  0.123 ms"
    // or "1  * * *" for timeouts
    let hop_re = Regex::new(r"^\s*(\d+)\s+(\d+\.\d+\.\d+\.\d+)\s+(\d+\.?\d*)\s*ms")?;
    let timeout_re = Regex::new(r"^\s*(\d+)\s+\*")?;

    for line in stdout.lines().skip(1) {
        // Skip header line
        if let Some(caps) = hop_re.captures(line) {
            let hop_num: u8 = caps[1].parse().unwrap_or(0);
            let ip = caps[2].to_string();
            let rtt: f64 = caps[3].parse().unwrap_or(0.0);
            hops.push(TracerouteHop {
                hop: hop_num,
                ip,
                rtt_ms: rtt,
                location: None,
            });
        } else if timeout_re.is_match(line) {
            // Skip timeout hops (no response)
            continue;
        }
    }

    Ok(hops)
}

/// Run traceroute to all target hosts and geolocate hops
async fn run_traceroutes_for_targets(urls: &[String]) -> Vec<TracerouteResult> {
    use std::collections::{HashMap, HashSet};

    // Extract unique hosts from URLs
    let mut host_to_labels: HashMap<String, Vec<String>> = HashMap::new();
    for url in urls {
        if is_aws_transcribe_url(url) {
            continue;
        }
        if let Ok(parsed) = url_crate::Url::parse(url) {
            if let Some(host) = parsed.host_str() {
                host_to_labels
                    .entry(host.to_string())
                    .or_default()
                    .push(url.clone());
            }
        }
    }

    if host_to_labels.is_empty() {
        return Vec::new();
    }

    println!(
        "[traceroute] Running traceroute to {} host(s)...",
        host_to_labels.len()
    );

    let mut results = Vec::new();
    let mut all_ips: HashSet<String> = HashSet::new();

    // Run traceroutes sequentially to avoid overwhelming the network
    for (host, labels) in &host_to_labels {
        print!("[traceroute] {} ... ", host);
        std::io::Write::flush(&mut std::io::stdout()).ok();

        match run_traceroute(host).await {
            Ok(hops) => {
                println!("{} hops", hops.len());
                for hop in &hops {
                    all_ips.insert(hop.ip.clone());
                }
                results.push(TracerouteResult {
                    host: host.clone(),
                    labels: labels.clone(),
                    hops,
                });
            }
            Err(e) => {
                println!("failed: {}", e);
            }
        }
    }

    // Geolocate all unique IPs in parallel
    if !all_ips.is_empty() {
        println!(
            "[traceroute] Geolocating {} unique hop IPs...",
            all_ips.len()
        );

        let ip_locations: HashMap<String, HostLocation> = {
            let futures: Vec<_> = all_ips
                .iter()
                .map(|ip| {
                    let ip = ip.clone();
                    async move {
                        let loc = lookup_ip_location(&ip).await;
                        (ip, loc)
                    }
                })
                .collect();

            futures_util::future::join_all(futures)
                .await
                .into_iter()
                .collect()
        };

        // Update hop locations
        for result in &mut results {
            for hop in &mut result.hops {
                if let Some(loc) = ip_locations.get(&hop.ip) {
                    // Only include location if it has useful data
                    if loc.city.is_some() || loc.region.is_some() || loc.country.is_some() {
                        hop.location = Some(loc.clone());
                    }
                }
            }
        }
    }

    results
}

fn parse_lat_lon(raw: Option<&str>) -> Option<(f64, f64)> {
    let raw = raw?;
    let mut parts = raw.split(',');
    let lat = parts.next()?.trim().parse::<f64>().ok()?;
    let lon = parts.next()?.trim().parse::<f64>().ok()?;
    Some((lat, lon))
}

fn build_location_client() -> Option<Client> {
    match reqwest::Client::builder()
        .timeout(Duration::from_secs(4))
        .build()
    {
        Ok(c) => Some(c),
        Err(err) => {
            eprintln!("[location] Unable to build HTTP client: {}", err);
            None
        }
    }
}

async fn lookup_host_location() -> HostLocation {
    let mut result = HostLocation {
        source: "unknown".to_string(),
        ..Default::default()
    };
    let client = match build_location_client() {
        Some(c) => c,
        None => return result,
    };
    let resp = match client.get("https://ipinfo.io/json").send().await {
        Ok(r) => r,
        Err(err) => {
            eprintln!("[location] Failed to reach ipinfo.io: {}", err);
            return result;
        }
    };
    if !resp.status().is_success() {
        eprintln!("[location] ipinfo.io returned status {}", resp.status());
        return result;
    }
    match resp.json::<IpInfoResponse>().await {
        Ok(data) => {
            result.city = data.city;
            result.region = data.region;
            result.country = data.country;
            result.ip = data.ip;
            if let Some((lat, lon)) = parse_lat_lon(data.loc.as_deref()) {
                result.latitude = Some(lat);
                result.longitude = Some(lon);
            }
            result.source = "ipinfo.io".to_string();
            result
        }
        Err(err) => {
            eprintln!("[location] Unable to parse ipinfo.io response: {}", err);
            result
        }
    }
}

async fn lookup_ip_location(ip: &str) -> HostLocation {
    let mut result = HostLocation {
        ip: Some(ip.to_string()),
        source: "unknown".to_string(),
        ..Default::default()
    };
    let client = match build_location_client() {
        Some(c) => c,
        None => return result,
    };
    let url = format!("https://ipinfo.io/{}/json", ip);
    let resp = match client.get(&url).send().await {
        Ok(r) => r,
        Err(err) => {
            eprintln!("[location] Failed to reach ipinfo.io for {}: {}", ip, err);
            return result;
        }
    };
    if !resp.status().is_success() {
        eprintln!(
            "[location] ipinfo.io returned status {} for {}",
            resp.status(),
            ip
        );
        return result;
    }
    match resp.json::<IpInfoResponse>().await {
        Ok(data) => {
            result.city = data.city;
            result.region = data.region;
            result.country = data.country;
            result.ip = data.ip.or_else(|| Some(ip.to_string()));
            if let Some((lat, lon)) = parse_lat_lon(data.loc.as_deref()) {
                result.latitude = Some(lat);
                result.longitude = Some(lon);
            }
            result.source = "ipinfo.io".to_string();
            result
        }
        Err(err) => {
            eprintln!(
                "[location] Unable to parse ipinfo.io response for {}: {}",
                ip, err
            );
            result
        }
    }
}

async fn resolve_host_ip(host: &str) -> Option<String> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Some(ip.to_string());
    }
    let lookup_target = if host.contains(':') {
        format!("[{}]:0", host)
    } else {
        format!("{}:0", host)
    };
    match tokio::net::lookup_host(lookup_target).await {
        Ok(mut addrs) => addrs.next().map(|addr| addr.ip().to_string()),
        Err(err) => {
            eprintln!("[location] Unable to resolve {}: {}", host, err);
            None
        }
    }
}

static HOST_LOCATION_CACHE: OnceLock<Mutex<HashMap<String, HostLocation>>> = OnceLock::new();

async fn lookup_target_location(host: &str) -> HostLocation {
    let cache = HOST_LOCATION_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(cache_guard) = cache.lock() {
        if let Some(hit) = cache_guard.get(host) {
            return hit.clone();
        }
    }
    let mut result = HostLocation {
        source: "unknown".to_string(),
        ..Default::default()
    };
    let Some(ip) = resolve_host_ip(host).await else {
        return result;
    };
    result = lookup_ip_location(&ip).await;
    if result.ip.is_none() {
        result.ip = Some(ip);
    }
    if let Ok(mut cache_guard) = cache.lock() {
        cache_guard.insert(host.to_string(), result.clone());
    }
    result
}

fn collect_host_locations(reports: &[RunReport]) -> HashMap<String, HostLocation> {
    let mut map = HashMap::new();
    for r in reports {
        if let Some(loc) = r.location.as_ref() {
            map.entry(r.server.clone()).or_insert_with(|| loc.clone());
        }
    }
    map
}

fn capture_invocation_command() -> String {
    let args: Vec<String> = env::args().collect();
    let bin = args
        .first()
        .and_then(|p| Path::new(p).file_name().and_then(|n| n.to_str()))
        .unwrap_or("asr-load");
    let mut cleaned: Vec<String> = Vec::new();
    let mut skip_next = false;
    for arg in args.iter().skip(1) {
        if skip_next {
            cleaned.push("<redacted>".to_string());
            skip_next = false;
            continue;
        }
        if arg == "--token" {
            cleaned.push("--token".to_string());
            skip_next = true;
            continue;
        }
        if let Some(rest) = arg.strip_prefix("--token=") {
            let placeholder = if rest.is_empty() {
                "--token".to_string()
            } else {
                "--token=<redacted>".to_string()
            };
            cleaned.push(placeholder);
            continue;
        }
        cleaned.push(arg.clone());
    }
    if cleaned.is_empty() {
        bin.to_string()
    } else {
        format!("{} {}", bin, cleaned.join(" "))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredReport {
    timestamp: String,
    key: String,
    location: String,
    command: String,
    targets: Vec<String>,
    #[serde(default)]
    report_json: Option<String>,
    /// Content hash of viewer assets (for content-addressed loading)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    viewer_assets_hash: Option<String>,
}

// Feature test data structures
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct PiiBreakdown {
    name_redacted: bool,
    account_redacted: bool,
    phone_redacted: bool,
    address_redacted: bool,
    credit_card_redacted: bool,
    cvv_redacted: bool,
    order_redacted: bool,
    tracking_redacted: bool,
    dob_redacted: bool,
    ssn_redacted: bool,
    policy_redacted: bool,
    license_plate_redacted: bool,
    email_redacted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct LoadTestBreakdown {
    ok_count: u32,
    fail_count: u32,
    total_count: u32,
    short_transcript_count: u32,
    empty_transcript_count: u32,
    has_timestamps: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    per_test_statuses: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    per_test_transcripts: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct FeatureTestResult {
    name: String,
    environment: String,
    status: String,
    details: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pii_breakdown: Option<PiiBreakdown>,
    #[serde(skip_serializing_if = "Option::is_none")]
    load_breakdown: Option<LoadTestBreakdown>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transcript: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FeatureTestReport {
    schema_version: u32,
    timestamp: String,
    environments: Vec<String>,
    results: Vec<FeatureTestResult>,
    summary: FeatureTestSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FeatureTestSummary {
    passed: u32,
    failed: u32,
    warnings: u32,
    skipped: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FeatureTestManifestEntry {
    timestamp: String,
    environments: Vec<String>,
    report_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReportView {
    server: String,
    language: Option<String>,
    error_counts: Vec<(String, usize)>,
    final_lines: Vec<String>,
    #[serde(default)]
    throughput_timeline: Option<ThroughputTimeline>,
    summary: Option<HostSummary>,
    #[serde(default)]
    ping_summary: Option<PingSummary>,
    location: Option<HostLocation>,
    #[serde(default)]
    transcript_details: Vec<TranscriptDetail>,
    #[serde(default)]
    transcript_ok_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    regression_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    regression_results: Option<Vec<FeatureCombinationResult>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    regression_comparison: Option<RegressionComparison>,
    /// Diarized transcript segments (speaker-attributed output) - legacy single field
    #[serde(default)]
    diarized_segments: Vec<DiarizedSegment>,
    /// HTTPS diarized segments (batch API)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    https_diarized_segments: Vec<DiarizedSegment>,
    /// WSS diarized segments (streaming API)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    wss_diarized_segments: Vec<DiarizedSegment>,
    /// Whether diarization was requested
    #[serde(default)]
    diarize_requested: bool,
    /// Direct diarization service test result (port 4434)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    direct_diarize_test: Option<DirectDiarizeTestResult>,
    /// Callback webhook test result
    #[serde(default, skip_serializing_if = "Option::is_none")]
    callback_test: Option<CallbackTestResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    req_log_duration_summary: Option<ReqLogDurationSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    redis_usage_summary: Option<RedisUsageSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    redis_usage_entries: Vec<RedisUsageEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    redis_command_log_summary: Option<RedisCommandLogSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    redis_command_logs: Vec<RedisCommandLogEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    postgres_usage_summary: Option<PostgresUsageSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    postgres_usage_rows: Vec<PostgresUsageRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReportDocument {
    schema_version: u8,
    timestamp: String,
    command: String,
    targets: Vec<String>,
    location: HostLocation,
    #[serde(default)]
    host_locations: HashMap<String, HostLocation>,
    #[serde(default)]
    host_summaries: Vec<HostSummary>,
    #[serde(default)]
    reports: Vec<ReportView>,
    #[serde(default)]
    merge_by_host: bool,
    /// Per-backend metrics from X-Backend-Label header
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    backend_stats: Vec<BackendStatsView>,
    /// Traceroute results to target hosts
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    traceroutes: Vec<TracerouteResult>,
    /// Run-level regression summary (when multiple hosts tested)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    regression_run_summary: Option<RegressionRunSummary>,
    /// Content hash of viewer assets (for content-addressed loading)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    viewer_assets_hash: Option<String>,
}

/// Per-backend stats for JSON serialization
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BackendStatsView {
    label: String,
    requests: usize,
    ok: usize,
    fail: usize,
    throughput_audio_s: Option<f64>,
    ttfb_min_ms: Option<f64>,
    ttfb_max_ms: Option<f64>,
    ttfb_mean_ms: Option<f64>,
    avg_edit_distance: Option<f64>,
}

fn collect_backend_stats() -> Vec<BackendStatsView> {
    let Ok(tracker) = get_backend_tracker().lock() else {
        return Vec::new();
    };
    if tracker.is_empty() {
        return Vec::new();
    }
    let mut results: Vec<BackendStatsView> = tracker
        .iter()
        .map(|(label, stats)| {
            let throughput = if stats.latency_sum_ms > 0 && stats.audio_ms > 0 {
                Some((stats.audio_ms as f64 / 1000.0) / (stats.latency_sum_ms as f64 / 1000.0))
            } else {
                None
            };
            let (ttfb_min, ttfb_max, ttfb_mean) = if stats.latency_count > 0 {
                (
                    stats.latency_min_ms.map(|v| v as f64),
                    stats.latency_max_ms.map(|v| v as f64),
                    Some(stats.latency_sum_ms as f64 / stats.latency_count as f64),
                )
            } else {
                (None, None, None)
            };
            let avg_edit = if stats.edit_count > 0 {
                Some(stats.edit_sum as f64 / stats.edit_count as f64)
            } else {
                None
            };
            BackendStatsView {
                label: label.clone(),
                requests: stats.requests,
                ok: stats.ok,
                fail: stats.fail,
                throughput_audio_s: throughput,
                ttfb_min_ms: ttfb_min,
                ttfb_max_ms: ttfb_max,
                ttfb_mean_ms: ttfb_mean,
                avg_edit_distance: avg_edit,
            }
        })
        .collect();
    // Sort by requests descending
    results.sort_by(|a, b| b.requests.cmp(&a.requests));
    results
}

/// Summary of regression run across all hosts
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RegressionRunSummary {
    run_id: String,
    overall_passed: bool,
    hosts_consistent: bool,
    total_hosts: usize,
    passed_hosts: usize,
    failed_hosts: Vec<String>,
    host_inconsistencies: Vec<HostInconsistency>,
    summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SpeakerBoundary {
    speaker: String,
    start_s: f64,
    end_s: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SpeakerDiarizationHostResult {
    server: String,
    language: Option<String>,
    source: String,
    speaker_count: usize,
    speaker_order: Vec<String>,
    boundaries: Vec<SpeakerBoundary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SpeakerDiarizationReport {
    schema_version: u8,
    timestamp: String,
    command: String,
    turns: usize,
    turn_min_s: f64,
    turn_max_s: f64,
    seed: u64,
    expected_speaker_count: usize,
    expected_speaker_order: Vec<String>,
    expected_boundaries: Vec<SpeakerBoundary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    audio_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    audio_mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    audio_duration_s: Option<f64>,
    results: Vec<SpeakerDiarizationHostResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SpeakerDiarizationManifestEntry {
    timestamp: String,
    key: String,
    command: String,
    turns: usize,
    seed: u64,
    expected_speaker_count: usize,
    targets: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    audio_url: Option<String>,
}

fn render_report_app_html() -> String {
    let manifest_url = format!("/{}", MANIFEST_KEY);
    // Smart loader that always uses versioned assets (content-addressed)
    let template = r##"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>ASR load reports</title>
  <link id="app-css" rel="stylesheet" href="">
  <style>
    /* Minimal loading styles */
    body { font-family: system-ui, sans-serif; background: #0a0f1a; color: #e2e8f0; margin: 0; }
    .loading { display: flex; align-items: center; justify-content: center; height: 100vh; }
    .loading-text { font-size: 1.2rem; opacity: 0.7; }
    .error { color: #ef4444; padding: 2rem; text-align: center; }
  </style>
</head>
<body>
  <div id="app-root" data-manifest="__MANIFEST_URL__">
    <div class="loading"><span class="loading-text">Loading...</span></div>
  </div>
  <script>
    window.REPORT_CONFIG = { manifestUrl: "__MANIFEST_URL__" };

    // Smart asset loader: always use versioned assets (content-addressed)
    (async function() {
      const params = new URLSearchParams(window.location.search);
      const runId = params.get('run');

      const loadVersionedAssets = (hash, preloadedReport) => {
        if (preloadedReport) {
          window.PRELOADED_REPORT = preloadedReport;
        }

        // Load versioned CSS
        const cssLink = document.getElementById('app-css');
        cssLink.href = `/reports/assets/app-${hash}.css`;

        // Load versioned JS
        const script = document.createElement('script');
        script.src = `/reports/assets/app-${hash}.js`;
        script.defer = true;
        document.body.appendChild(script);
      };

      const showError = (msg) => {
        document.getElementById('app-root').innerHTML = `<p class="error">${msg}</p>`;
      };

      if (runId) {
        // Viewing a specific report - load its versioned assets
        try {
          const reportUrl = `/reports/${runId}.json`;
          const resp = await fetch(`${reportUrl}?t=${Date.now()}`, { cache: 'no-store' });
          if (!resp.ok) throw new Error(`Report not found: ${resp.status}`);
          const report = await resp.json();
          const hash = report.viewer_assets_hash;
          if (!hash) throw new Error('Report missing viewer_assets_hash');
          loadVersionedAssets(hash, report);
        } catch (e) {
          showError(`Failed to load report: ${e.message}`);
        }
      } else {
        // Index view - get hash from latest manifest entry
        try {
          const manifestUrl = '__MANIFEST_URL__';
          const resp = await fetch(`${manifestUrl}?t=${Date.now()}`, { cache: 'no-store' });
          if (!resp.ok) throw new Error(`Manifest not found: ${resp.status}`);
          const manifest = await resp.json();
          if (!Array.isArray(manifest) || manifest.length === 0) {
            throw new Error('No reports in manifest');
          }
          // Use the hash from the most recent report
          const latestHash = manifest[0].viewer_assets_hash;
          if (!latestHash) throw new Error('Latest report missing viewer_assets_hash');
          loadVersionedAssets(latestHash, null);
        } catch (e) {
          showError(`Failed to load manifest: ${e.message}`);
        }
      }
    })();
  </script>
</body>
</html>
"##;
    template.replace("__MANIFEST_URL__", &manifest_url)
}
async fn load_manifest(client: &S3Client) -> Result<Vec<StoredReport>> {
    match client
        .get_object()
        .bucket(REPORT_BUCKET)
        .key(MANIFEST_KEY)
        .send()
        .await
    {
        Ok(obj) => {
            let data = obj.body.collect().await?;
            let bytes = data.into_bytes();
            let manifest: Vec<StoredReport> = serde_json::from_slice(&bytes)?;
            Ok(manifest)
        }
        Err(err) => {
            if let SdkError::ServiceError(ref se) = err {
                if se.err().is_no_such_key() {
                    return Ok(Vec::new());
                }
            }
            Err(err.into())
        }
    }
}

fn merged_chart_series(reports: &[RunReport], merge_by_host: bool) -> Vec<ChartSeries> {
    if !merge_by_host {
        let mut series: Vec<ChartSeries> = reports.iter().filter_map(|r| r.chart.clone()).collect();
        series.sort_by(|a, b| a.label.cmp(&b.label));
        return series;
    }
    let mut grouped: HashMap<String, Vec<ChartSeries>> = HashMap::new();
    for r in reports.iter() {
        if let Some(series) = r.chart.as_ref() {
            grouped
                .entry(r.server.clone())
                .or_default()
                .push(series.clone());
        }
    }
    let mut merged: Vec<ChartSeries> = Vec::new();
    for (label, list) in grouped.into_iter() {
        if list.len() == 1 {
            merged.push(list.into_iter().next().unwrap());
            continue;
        }
        let mut samples: Vec<ChartSample> = list.into_iter().flat_map(|s| s.samples).collect();
        samples.sort_by_key(|p| p.elapsed_ms);
        merged.push(ChartSeries { label, samples });
    }
    merged.sort_by(|a, b| a.label.cmp(&b.label));
    merged
}

fn build_host_summaries_for_json(
    reports: &[RunReport],
    series: &[ChartSeries],
) -> Vec<HostSummary> {
    #[derive(Default)]
    struct HostAgg {
        latencies: Vec<f64>,
        latency_means: Vec<f64>,
        latency_best: Vec<f64>,
        latency_worst: Vec<f64>,
        throughput: Vec<f64>,
        throughput_means: Vec<f64>,
        throughput_best: Vec<f64>,
        throughput_worst: Vec<f64>,
        audio_throughput: Vec<f64>,
        audio_throughput_means: Vec<f64>,
        audio_throughput_best: Vec<f64>,
        audio_throughput_worst: Vec<f64>,
        ping_means: Vec<f64>,
        ping_best: Vec<f64>,
        ping_worst: Vec<f64>,
    }

    let mut map: HashMap<String, HostAgg> = HashMap::new();
    for s in series.iter() {
        let entry = map.entry(s.label.clone()).or_default();
        entry.latencies.extend(
            s.samples
                .iter()
                .filter(|p| p.ok)
                .map(|p| p.latency_ms as f64),
        );
        entry.throughput.extend(throughput_buckets_mb(s));
        let (audio_points, _, _) = per_second_audio_throughput(s);
        entry
            .audio_throughput
            .extend(audio_points.into_iter().map(|(_, v)| v));
    }
    for r in reports.iter() {
        if let Some(summary) = r
            .summary
            .clone()
            .or_else(|| r.chart.as_ref().map(host_summary_from_series))
        {
            let entry = map.entry(summary.label.clone()).or_default();
            entry.latency_means.push(summary.mean_latency_ms);
            if let Some(v) = summary.best_latency_ms {
                entry.latency_best.push(v);
            }
            if let Some(v) = summary.worst_latency_ms {
                entry.latency_worst.push(v);
            }
            entry.throughput_means.push(summary.throughput_mb_s);
            if let Some(v) = summary.best_throughput_mb_s {
                entry.throughput_best.push(v);
            }
            if let Some(v) = summary.worst_throughput_mb_s {
                entry.throughput_worst.push(v);
            }
            entry
                .audio_throughput_means
                .push(summary.throughput_audio_s);
            if let Some(v) = summary.best_throughput_audio_s {
                entry.audio_throughput_best.push(v);
            }
            if let Some(v) = summary.worst_throughput_audio_s {
                entry.audio_throughput_worst.push(v);
            }
        }
        if let Some(ping) = r.ping_summary.as_ref() {
            let entry = map.entry(r.server.clone()).or_default();
            entry.ping_means.push(ping.mean_ms);
            if let Some(v) = ping.best_ms {
                entry.ping_best.push(v);
            }
            if let Some(v) = ping.worst_ms {
                entry.ping_worst.push(v);
            }
        } else if let Some(summary) = r.summary.as_ref() {
            if let Some(v) = summary.ping_mean_ms {
                let entry = map.entry(summary.label.clone()).or_default();
                entry.ping_means.push(v);
                if let Some(b) = summary.ping_best_ms {
                    entry.ping_best.push(b);
                }
                if let Some(w) = summary.ping_worst_ms {
                    entry.ping_worst.push(w);
                }
            }
        }
    }

    let mut out: Vec<HostSummary> = map
        .into_iter()
        .map(|(label, agg)| {
            let (mean_latency_ms, best_latency_ms, worst_latency_ms) = if !agg.latencies.is_empty()
            {
                summarize_metric(&agg.latencies, false)
            } else if !agg.latency_means.is_empty() {
                let mean = agg.latency_means.iter().sum::<f64>() / agg.latency_means.len() as f64;
                let best = if !agg.latency_best.is_empty() {
                    Some(
                        agg.latency_best.iter().sum::<f64>() / agg.latency_best.len().max(1) as f64,
                    )
                } else {
                    None
                };
                let worst = if !agg.latency_worst.is_empty() {
                    Some(
                        agg.latency_worst.iter().sum::<f64>()
                            / agg.latency_worst.len().max(1) as f64,
                    )
                } else {
                    None
                };
                (mean, best, worst)
            } else {
                (0.0, None, None)
            };

            let (throughput_mb_s, best_throughput_mb_s, worst_throughput_mb_s) =
                if !agg.throughput.is_empty() {
                    summarize_metric(&agg.throughput, true)
                } else if !agg.throughput_means.is_empty() {
                    let mean = agg.throughput_means.iter().sum::<f64>()
                        / agg.throughput_means.len().max(1) as f64;
                    let best = if !agg.throughput_best.is_empty() {
                        Some(
                            agg.throughput_best.iter().sum::<f64>()
                                / agg.throughput_best.len().max(1) as f64,
                        )
                    } else {
                        None
                    };
                    let worst = if !agg.throughput_worst.is_empty() {
                        Some(
                            agg.throughput_worst.iter().sum::<f64>()
                                / agg.throughput_worst.len().max(1) as f64,
                        )
                    } else {
                        None
                    };
                    (mean, best, worst)
                } else {
                    (0.0, None, None)
                };

            let (throughput_audio_s, best_throughput_audio_s, worst_throughput_audio_s) =
                if !agg.audio_throughput.is_empty() {
                    summarize_metric(&agg.audio_throughput, true)
                } else if !agg.audio_throughput_means.is_empty() {
                    let mean = agg.audio_throughput_means.iter().sum::<f64>()
                        / agg.audio_throughput_means.len().max(1) as f64;
                    let best = if !agg.audio_throughput_best.is_empty() {
                        Some(
                            agg.audio_throughput_best.iter().sum::<f64>()
                                / agg.audio_throughput_best.len().max(1) as f64,
                        )
                    } else {
                        None
                    };
                    let worst = if !agg.audio_throughput_worst.is_empty() {
                        Some(
                            agg.audio_throughput_worst.iter().sum::<f64>()
                                / agg.audio_throughput_worst.len().max(1) as f64,
                        )
                    } else {
                        None
                    };
                    (mean, best, worst)
                } else {
                    (0.0, None, None)
                };

            let ping_mean_ms = if !agg.ping_means.is_empty() {
                Some(agg.ping_means.iter().sum::<f64>() / agg.ping_means.len().max(1) as f64)
            } else {
                None
            };
            let ping_best_ms = if !agg.ping_best.is_empty() {
                Some(agg.ping_best.iter().sum::<f64>() / agg.ping_best.len().max(1) as f64)
            } else {
                None
            };
            let ping_worst_ms = if !agg.ping_worst.is_empty() {
                Some(agg.ping_worst.iter().sum::<f64>() / agg.ping_worst.len().max(1) as f64)
            } else {
                None
            };

            HostSummary {
                label,
                mean_latency_ms,
                best_latency_ms,
                worst_latency_ms,
                throughput_mb_s,
                best_throughput_mb_s,
                worst_throughput_mb_s,
                throughput_audio_s,
                best_throughput_audio_s,
                worst_throughput_audio_s,
                ping_mean_ms,
                ping_best_ms,
                ping_worst_ms,
            }
        })
        .collect();
    out.sort_by(|a, b| a.mean_latency_ms.total_cmp(&b.mean_latency_ms));
    out
}

fn views_from_reports(reports: &[RunReport]) -> Vec<ReportView> {
    reports
        .iter()
        .map(|r| ReportView {
            server: r.server.clone(),
            language: r.language.clone(),
            error_counts: r.error_counts.clone(),
            final_lines: r.final_lines.clone(),
            throughput_timeline: r.throughput_timeline.clone(),
            summary: r.summary.clone(),
            ping_summary: r.ping_summary.clone(),
            location: r.location.clone(),
            transcript_details: r.transcript_details.clone(),
            transcript_ok_count: r.transcript_ok_count,
            regression_id: r.regression_id.clone(),
            regression_results: r.regression_results.clone(),
            regression_comparison: r.regression_comparison.clone(),
            diarized_segments: r.diarized_segments.clone(),
            https_diarized_segments: r.https_diarized_segments.clone(),
            wss_diarized_segments: r.wss_diarized_segments.clone(),
            diarize_requested: r.diarize_requested,
            direct_diarize_test: r.direct_diarize_test.clone(),
            callback_test: r.callback_test.clone(),
            req_log_duration_summary: r.req_log_duration_summary.clone(),
            redis_usage_summary: r.redis_usage_summary.clone(),
            redis_usage_entries: r.redis_usage_entries.clone(),
            redis_command_log_summary: r.redis_command_log_summary.clone(),
            redis_command_logs: r.redis_command_logs.clone(),
            postgres_usage_summary: r.postgres_usage_summary.clone(),
            postgres_usage_rows: r.postgres_usage_rows.clone(),
        })
        .collect()
}

async fn finalize_run_report(
    mut report: RunReport,
    redis_capture_cursor: Option<RedisCaptureCursor>,
    redis_monitor_capture: Option<RedisMonitorCapture>,
    redis_command_log_summary: Option<RedisCommandLogSummary>,
    postgres_capture_cursor: Option<PostgresCaptureCursor>,
    req_log_duration_summary: Option<ReqLogDurationSummary>,
) -> Result<RunReport> {
    let _ = req_log_duration_summary;
    report.req_log_duration_summary = None;
    report.redis_command_log_summary = redis_command_log_summary;
    if let Some(monitor) = redis_monitor_capture {
        let (summary, entries) = stop_redis_monitor_capture(monitor);
        report.final_lines.push(format!(
            "Redis command log capture: commands={} embedded={} cli={}",
            summary.commands_captured,
            summary.commands_embedded,
            summary.cli.as_deref().unwrap_or("<unknown>")
        ));
        if summary.commands_truncated {
            report.final_lines.push(format!(
                "Redis command log capture: truncated after {} embedded line(s)",
                summary.commands_embedded
            ));
        }
        report.redis_command_log_summary = Some(summary);
        report.redis_command_logs = entries;
    } else if let Some(summary) = report.redis_command_log_summary.as_ref() {
        if let Some(err) = summary.error.as_deref() {
            report.final_lines.push(format!(
                "Redis command log capture: unable to start ({})",
                err
            ));
        }
    }
    if let Some(cursor) = redis_capture_cursor {
        match finish_redis_capture(cursor, None).await {
            Ok((summary, entries)) => {
                report.final_lines.push(format!(
                    "Redis usage capture: stream={} org={} entries={} requests={} total_audio_ms={} http_ms={} ws_ms={} ws_partials={} ws_finals={} url={}",
                    summary.stream,
                    summary
                        .org_filter
                        .as_deref()
                        .unwrap_or("<any>"),
                    summary.entries_captured,
                    summary.unique_request_ids,
                    summary.total_audio_duration_ms,
                    summary.http_audio_duration_ms,
                    summary.ws_audio_duration_ms,
                    summary.ws_partial_entries,
                    summary.ws_final_entries,
                    summary.redis_url_display
                ));
                report.redis_usage_summary = Some(summary);
                report.redis_usage_entries = entries;
            }
            Err(err) => {
                report
                    .final_lines
                    .push(format!("Redis usage capture: error={}", err));
            }
        }
    }
    if let Some(cursor) = postgres_capture_cursor {
        match finish_postgres_capture(cursor, None).await {
            Ok((summary, rows)) => {
                report.final_lines.push(format!(
                    "Postgres usage capture: table={} org={} rows={} requests={} total_audio_ms={} http_ms={} ws_ms={} ws_partials={} ws_finals={} url={}",
                    summary.table,
                    summary.org_filter.as_deref().unwrap_or("<any>"),
                    summary.rows_captured,
                    summary.unique_request_ids,
                    summary.total_audio_duration_ms,
                    summary.http_audio_duration_ms,
                    summary.ws_audio_duration_ms,
                    summary.ws_partial_rows,
                    summary.ws_final_rows,
                    summary.postgres_url_display
                ));
                report.postgres_usage_summary = Some(summary);
                report.postgres_usage_rows = rows;
            }
            Err(err) => {
                report
                    .final_lines
                    .push(format!("Postgres usage capture: error={}", err));
            }
        }
    }
    Ok(report)
}

fn speaker_boundaries_from_expected_turns(turns: &[ExpectedSpeakerTurn]) -> Vec<SpeakerBoundary> {
    let mut out: Vec<SpeakerBoundary> = turns
        .iter()
        .filter_map(|t| {
            if t.end_ms <= t.start_ms {
                return None;
            }
            Some(SpeakerBoundary {
                speaker: t.speaker.clone(),
                start_s: (t.start_ms as f64) / 1000.0,
                end_s: (t.end_ms as f64) / 1000.0,
            })
        })
        .collect();
    out.sort_by(|a, b| {
        a.start_s
            .total_cmp(&b.start_s)
            .then_with(|| a.end_s.total_cmp(&b.end_s))
    });
    out
}

fn speaker_boundaries_from_timed_words(words: &[TimedWord]) -> Vec<SpeakerBoundary> {
    let mut rows: Vec<(String, f64, f64)> = words
        .iter()
        .filter_map(|w| {
            let speaker = w
                .speaker
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())?
                .to_string();
            if !w.start.is_finite() || !w.end.is_finite() {
                return None;
            }
            let start = w.start.min(w.end).max(0.0);
            let end = w.start.max(w.end).max(0.0);
            if end <= start {
                return None;
            }
            Some((speaker, start, end))
        })
        .collect();
    if rows.is_empty() {
        return Vec::new();
    }
    rows.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.2.total_cmp(&b.2)));

    let mut out: Vec<SpeakerBoundary> = Vec::new();
    let merge_gap_s = 0.20f64;
    for (speaker, start, end) in rows.into_iter() {
        if let Some(last) = out.last_mut() {
            if canonical_speaker_label(&last.speaker) == canonical_speaker_label(&speaker)
                && start <= last.end_s + merge_gap_s
            {
                if end > last.end_s {
                    last.end_s = end;
                }
                continue;
            }
        }
        out.push(SpeakerBoundary {
            speaker,
            start_s: start,
            end_s: end,
        });
    }
    out
}

fn speaker_order_from_boundaries(boundaries: &[SpeakerBoundary]) -> Vec<String> {
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut order: Vec<String> = Vec::new();
    for b in boundaries.iter() {
        let canon = canonical_speaker_label(&b.speaker);
        if seen.insert(canon) {
            order.push(b.speaker.clone());
        }
    }
    order
}

fn boundary_duration_range_s(boundaries: &[SpeakerBoundary]) -> (f64, f64) {
    let mut min_dur = f64::INFINITY;
    let mut max_dur = 0.0f64;
    for b in boundaries {
        let dur = (b.end_s - b.start_s).max(0.0);
        if dur <= 0.0 {
            continue;
        }
        min_dur = min_dur.min(dur);
        max_dur = max_dur.max(dur);
    }
    if min_dur.is_finite() {
        (min_dur, max_dur)
    } else {
        (0.0, 0.0)
    }
}

fn source_label_for_server(server: &str, deepgram_server_hint: Option<&str>) -> String {
    if deepgram_server_hint
        .map(|h| h.eq_ignore_ascii_case(server))
        .unwrap_or(false)
        || is_deepgram_url(server)
    {
        "deepgram".to_string()
    } else {
        "api".to_string()
    }
}

fn speaker_diarization_report(
    timestamp: &str,
    command_line: &str,
    opts: &Opts,
    reports: &[RunReport],
) -> Option<SpeakerDiarizationReport> {
    let is_turns = matches!(opts.strategy, Strategy::Turns);
    let is_deepgram_compat = matches!(opts.strategy, Strategy::DeepgramCompat);
    let is_deepgram_csv_compat = matches!(opts.strategy, Strategy::DeepgramCsvCompat);
    if !(is_turns || is_deepgram_compat || is_deepgram_csv_compat) {
        return None;
    }
    let deepgram_server_hint = if opts.deepgram || is_deepgram_compat || is_deepgram_csv_compat {
        resolve_deepgram_compare_url(opts)
            .ok()
            .map(|u| server_label(&u))
    } else {
        None
    };
    let (turns, turn_min_s, turn_max_s, seed, expected_boundaries) = if is_turns {
        let turns = opts.turns?;
        let expected_turns = reports
            .iter()
            .find(|r| !r.expected_speaker_turns.is_empty())
            .map(|r| r.expected_speaker_turns.clone())?;
        (
            turns,
            opts.turn_min_s,
            opts.turn_max_s,
            opts.seed,
            speaker_boundaries_from_expected_turns(&expected_turns),
        )
    } else if is_deepgram_csv_compat {
        let expected_turns = reports
            .iter()
            .find(|r| !r.expected_speaker_turns.is_empty())
            .map(|r| r.expected_speaker_turns.clone())?;
        let expected = speaker_boundaries_from_expected_turns(&expected_turns);
        if expected.is_empty() {
            return None;
        }
        let (min_turn_s, max_turn_s) = boundary_duration_range_s(&expected);
        (expected.len(), min_turn_s, max_turn_s, opts.seed, expected)
    } else {
        let deepgram_report = reports
            .iter()
            .find(|r| {
                source_label_for_server(&r.server, deepgram_server_hint.as_deref()) == "deepgram"
            })
            .or_else(|| reports.iter().find(|r| is_deepgram_url(&r.server)))?;
        let expected = speaker_boundaries_from_timed_words(&deepgram_report.diarized_timed_words);
        if expected.is_empty() {
            return None;
        }
        let (min_turn_s, max_turn_s) = boundary_duration_range_s(&expected);
        (expected.len(), min_turn_s, max_turn_s, opts.seed, expected)
    };
    let expected_order = speaker_order_from_boundaries(&expected_boundaries);

    let mut results: Vec<SpeakerDiarizationHostResult> = reports
        .iter()
        .map(|r| {
            let boundaries = speaker_boundaries_from_timed_words(&r.diarized_timed_words);
            let speaker_order = speaker_order_from_boundaries(&boundaries);
            let speaker_count = if !speaker_order.is_empty() {
                speaker_order.len()
            } else {
                r.diarized_segments
                    .iter()
                    .map(|s| canonical_speaker_label(&s.speaker))
                    .collect::<std::collections::HashSet<_>>()
                    .len()
            };
            SpeakerDiarizationHostResult {
                server: r.server.clone(),
                language: r.language.clone(),
                source: source_label_for_server(&r.server, deepgram_server_hint.as_deref()),
                speaker_count,
                speaker_order,
                boundaries,
            }
        })
        .collect();

    results.sort_by(|a, b| {
        let rank = |src: &str| if src == "api" { 0 } else { 1 };
        rank(&a.source)
            .cmp(&rank(&b.source))
            .then_with(|| a.server.cmp(&b.server))
            .then_with(|| a.language.cmp(&b.language))
    });

    Some(SpeakerDiarizationReport {
        schema_version: 3,
        timestamp: timestamp.to_string(),
        command: command_line.to_string(),
        turns,
        turn_min_s,
        turn_max_s,
        seed,
        expected_speaker_count: expected_order.len(),
        expected_speaker_order: expected_order,
        expected_boundaries,
        audio_url: None,
        audio_mime_type: None,
        audio_duration_s: None,
        results,
    })
}

fn render_speaker_diarization_html() -> String {
    r##"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Speaker Diarization Reports</title>
  <link rel="stylesheet" href="/speaker-diarization/speaker-diarization-app.css">
</head>
<body>
  <div id="speaker-diarization-root" data-manifest="/speaker-diarization/manifest.json">
    <div class="loading">Loading speaker diarization reports...</div>
  </div>
  <script src="/speaker-diarization/speaker-diarization-app.js"></script>
</body>
</html>
"##
    .to_string()
}

async fn load_speaker_diarization_manifest(
    client: &S3Client,
) -> Result<Vec<SpeakerDiarizationManifestEntry>> {
    match client
        .get_object()
        .bucket(REPORT_BUCKET)
        .key(SPEAKER_DIAR_MANIFEST_KEY)
        .send()
        .await
    {
        Ok(obj) => {
            let data = obj.body.collect().await?;
            let bytes = data.into_bytes();
            let manifest: Vec<SpeakerDiarizationManifestEntry> = serde_json::from_slice(&bytes)?;
            Ok(manifest)
        }
        Err(err) => {
            if let SdkError::ServiceError(ref se) = err {
                if se.err().is_no_such_key() {
                    return Ok(Vec::new());
                }
            }
            Err(err.into())
        }
    }
}

fn speaker_diarization_local_output_path(output_path: &Path) -> PathBuf {
    let parent = output_path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let stem = output_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("report");
    parent.join(format!("{stem}.speaker-diarization.json"))
}

fn speaker_diarization_local_audio_output_path(output_path: &Path) -> PathBuf {
    let parent = output_path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let stem = output_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("report");
    parent.join(format!("{stem}.speaker-diarization.mp3"))
}

fn turns_payload_from_reports(reports: &[RunReport]) -> Option<TurnsPayloadArtifact> {
    reports.iter().find_map(|r| r.turns_payload.clone())
}

fn turns_payload_to_mp3(payload: &TurnsPayloadArtifact, bitrate_kbps: u32) -> Result<Bytes> {
    let ext = Path::new(&payload.name)
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    match ext.as_str() {
        "mp3" => Ok(payload.bytes.clone()),
        "wav" => transcode_wav_to_mp3_ffmpeg(payload.bytes.as_ref(), bitrate_kbps),
        _ => Err(anyhow!(
            "unsupported turns payload format for audio publish: {}",
            payload.name
        )),
    }
}

async fn publish_speaker_diarization_bundle(
    timestamp: &str,
    command_line: &str,
    opts: &Opts,
    reports: &[RunReport],
    output_path: Option<&std::path::Path>,
) -> Result<Option<String>> {
    let Some(mut report) = speaker_diarization_report(timestamp, command_line, opts, reports)
    else {
        return Ok(None);
    };
    let report_key = format!("{}/reports/{}.json", SPEAKER_DIAR_PREFIX, timestamp);
    let mut mp3_audio: Option<Bytes> = None;
    let mut remote_audio_key: Option<String> = None;

    let mut local_audio_url: Option<String> = None;

    if let Some(turns_payload) = turns_payload_from_reports(reports) {
        match turns_payload_to_mp3(&turns_payload, opts.mp3_bitrate_kbps) {
            Ok(bytes) => {
                report.audio_mime_type = Some("audio/mpeg".to_string());
                report.audio_duration_s = Some((turns_payload.duration_ms as f64) / 1000.0);
                let audio_key = format!("{}/{}.mp3", SPEAKER_DIAR_AUDIO_PREFIX, timestamp);
                report.audio_url = Some(format!("/{}", audio_key));
                remote_audio_key = Some(audio_key);
                mp3_audio = Some(bytes.clone());
                if let Some(path) = output_path {
                    let audio_out = speaker_diarization_local_audio_output_path(path);
                    tokio::fs::write(&audio_out, bytes.as_ref())
                        .await
                        .with_context(|| {
                            format!(
                                "writing speaker diarization audio to {}",
                                audio_out.display()
                            )
                        })?;
                    println!(
                        "[speaker-diarization] Wrote local run audio to {}",
                        audio_out.display()
                    );
                    local_audio_url = Some(audio_out.display().to_string());
                }
            }
            Err(err) => {
                eprintln!(
                    "[speaker-diarization] Unable to prepare run audio for inline playback: {}",
                    err
                );
            }
        }
    } else {
        eprintln!(
            "[speaker-diarization] Turns payload artifact unavailable; skipping audio publish"
        );
    }

    if let Some(path) = output_path {
        let mut local_report = report.clone();
        if local_audio_url.is_some() {
            local_report.audio_url = local_audio_url.clone();
        }
        let report_json = serde_json::to_vec_pretty(&local_report)?;
        let out_path = speaker_diarization_local_output_path(path);
        tokio::fs::write(&out_path, &report_json)
            .await
            .with_context(|| {
                format!(
                    "writing speaker diarization report to {}",
                    out_path.display()
                )
            })?;
        println!(
            "[speaker-diarization] Wrote local report JSON to {}",
            out_path.display()
        );
    }

    let shared_config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(REPORT_REGION))
        .load()
        .await;
    let client = S3Client::new(&shared_config);

    if let (Some(audio_key), Some(audio_bytes)) = (remote_audio_key.as_ref(), mp3_audio.as_ref()) {
        if let Err(err) = client
            .put_object()
            .bucket(REPORT_BUCKET)
            .key(audio_key)
            .body(ByteStream::from(audio_bytes.clone()))
            .content_type("audio/mpeg")
            .send()
            .await
        {
            eprintln!(
                "[speaker-diarization] Unable to upload run audio {}; continuing without audio: {}",
                audio_key, err
            );
            report.audio_url = None;
            report.audio_mime_type = None;
            report.audio_duration_s = None;
        }
    }

    let report_json = serde_json::to_vec_pretty(&report)?;

    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(&report_key)
        .body(ByteStream::from(report_json))
        .content_type("application/json")
        .send()
        .await
        .with_context(|| format!("uploading speaker diarization report {}", report_key))?;

    let mut manifest = match load_speaker_diarization_manifest(&client).await {
        Ok(m) => m,
        Err(err) => {
            eprintln!(
                "[speaker-diarization] Unable to fetch existing manifest; recreating it: {}",
                err
            );
            Vec::new()
        }
    };

    let mut targets: Vec<String> = report.results.iter().map(|r| r.server.clone()).collect();
    targets.sort();
    targets.dedup();
    manifest.push(SpeakerDiarizationManifestEntry {
        timestamp: timestamp.to_string(),
        key: report_key.clone(),
        command: command_line.to_string(),
        turns: report.turns,
        seed: report.seed,
        expected_speaker_count: report.expected_speaker_count,
        targets,
        audio_url: report.audio_url.clone(),
    });
    manifest.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));
    if manifest.len() > 200 {
        manifest.truncate(200);
    }

    let manifest_json = serde_json::to_vec_pretty(&manifest)?;
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(SPEAKER_DIAR_MANIFEST_KEY)
        .body(ByteStream::from(manifest_json))
        .content_type("application/json")
        .send()
        .await
        .with_context(|| "uploading speaker diarization manifest")?;

    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(SPEAKER_DIAR_JS_KEY)
        .body(ByteStream::from(SPEAKER_DIAR_JS.as_bytes().to_vec()))
        .content_type("application/javascript")
        .send()
        .await
        .with_context(|| format!("uploading {}", SPEAKER_DIAR_JS_KEY))?;

    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(SPEAKER_DIAR_CSS_KEY)
        .body(ByteStream::from(SPEAKER_DIAR_CSS.as_bytes().to_vec()))
        .content_type("text/css; charset=utf-8")
        .send()
        .await
        .with_context(|| format!("uploading {}", SPEAKER_DIAR_CSS_KEY))?;

    let index_html = render_speaker_diarization_html();
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(SPEAKER_DIAR_INDEX_KEY)
        .body(ByteStream::from(index_html.into_bytes()))
        .content_type("text/html; charset=utf-8")
        .send()
        .await
        .with_context(|| format!("uploading {}", SPEAKER_DIAR_INDEX_KEY))?;

    Ok(Some(format!(
        "s3://{}/{}",
        REPORT_BUCKET, SPEAKER_DIAR_INDEX_KEY
    )))
}

#[derive(Debug)]
struct UploadOutcome {
    report_key: String,
    index_key: String,
    manifest_entries: usize,
}

async fn publish_report_bundle(
    timestamp: &str,
    command_line: &str,
    location: &HostLocation,
    reports: &[RunReport],
    host_locations: &HashMap<String, HostLocation>,
    merge_by_host: bool,
    traceroutes: Vec<TracerouteResult>,
    regression_run_summary: Option<RegressionRunSummary>,
    output_path: Option<&std::path::Path>,
    publish: bool,
) -> Result<Option<UploadOutcome>> {
    if reports.is_empty() {
        return Err(anyhow!("No reports available to publish"));
    }
    let mut targets: Vec<String> = reports.iter().map(|r| r.server.clone()).collect();
    targets.sort();
    targets.dedup();

    let combined_series = merged_chart_series(reports, merge_by_host);
    let host_summaries = build_host_summaries_for_json(reports, &combined_series);
    let report_views = views_from_reports(reports);

    let assets_hash = viewer_assets_hash();
    let report_doc = ReportDocument {
        schema_version: 3,
        timestamp: timestamp.to_string(),
        command: command_line.to_string(),
        targets: targets.clone(),
        location: location.clone(),
        host_locations: host_locations.clone(),
        host_summaries,
        reports: report_views,
        merge_by_host,
        backend_stats: collect_backend_stats(),
        traceroutes,
        regression_run_summary,
        viewer_assets_hash: Some(assets_hash.clone()),
    };
    let report_json = serde_json::to_vec_pretty(&report_doc)?;
    let report_key = format!("{}/{}.json", REPORT_PREFIX, timestamp);

    // If local output path is specified, write a local copy as well.
    if let Some(path) = output_path {
        tokio::fs::write(path, &report_json)
            .await
            .with_context(|| format!("writing report to {}", path.display()))?;
        println!("[report] Wrote report JSON to {}", path.display());
    }

    if !publish {
        println!("[report] Publishing disabled (default; use --publish-report to upload)");
        return Ok(None);
    }

    let shared_config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(REPORT_REGION))
        .load()
        .await;
    let client = S3Client::new(&shared_config);

    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(&report_key)
        .body(ByteStream::from(report_json))
        .content_type("application/json")
        .send()
        .await
        .with_context(|| format!("uploading report {}", report_key))?;

    let mut manifest = match load_manifest(&client).await {
        Ok(m) => m,
        Err(err) => {
            eprintln!(
                "[report] Unable to fetch existing manifest; recreating it: {}",
                err
            );
            Vec::new()
        }
    };
    manifest.push(StoredReport {
        timestamp: timestamp.to_string(),
        key: report_key.clone(),
        location: location.label(),
        command: command_line.to_string(),
        targets,
        report_json: Some(report_key.clone()),
        viewer_assets_hash: Some(assets_hash.clone()),
    });
    manifest.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));

    let manifest_json = serde_json::to_vec_pretty(&manifest)?;
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(MANIFEST_KEY)
        .body(ByteStream::from(manifest_json))
        .content_type("application/json")
        .cache_control("no-store, max-age=0")
        .send()
        .await
        .with_context(|| "uploading manifest")?;

    // Upload versioned assets with content hash (content-addressed)
    let versioned_js_key = format!("reports/assets/app-{}.js", assets_hash);
    let versioned_css_key = format!("reports/assets/app-{}.css", assets_hash);

    // Upload versioned JS
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(&versioned_js_key)
        .body(ByteStream::from(DETAIL_JS.as_bytes().to_vec()))
        .content_type("application/javascript")
        .send()
        .await
        .with_context(|| format!("uploading versioned JS {}", versioned_js_key))?;

    // Upload versioned CSS
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(&versioned_css_key)
        .body(ByteStream::from(DETAIL_CSS.as_bytes().to_vec()))
        .content_type("text/css; charset=utf-8")
        .send()
        .await
        .with_context(|| format!("uploading versioned CSS {}", versioned_css_key))?;

    let index_html = render_report_app_html();
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(INDEX_KEY)
        .body(ByteStream::from(index_html.into_bytes()))
        .content_type("text/html; charset=utf-8")
        .cache_control("no-store, max-age=0")
        .send()
        .await
        .with_context(|| "uploading index page")?;

    Ok(Some(UploadOutcome {
        report_key,
        index_key: INDEX_KEY.to_string(),
        manifest_entries: manifest.len(),
    }))
}

// Parse feature test result from .result file content
fn parse_feature_result(
    content: &str,
    name: &str,
    env: &str,
    transcript: Option<String>,
) -> FeatureTestResult {
    let parts: Vec<&str> = content.trim().split('|').collect();
    let status_raw = parts.first().unwrap_or(&"SKIP").to_string();

    // Clean up transcript: trim whitespace, return None if empty
    let cleaned_transcript = transcript
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty());

    // Extract duration_ms from the last part if present (format: duration_ms=123)
    let duration_ms = parts
        .last()
        .and_then(|s| s.strip_prefix("duration_ms="))
        .and_then(|s| s.parse::<u64>().ok());

    if status_raw == "WSTS" {
        // WS Timestamp Transcription test format:
        // WSTS|status|ok|fail|total|short|empty|has_ts|statuses_json|transcripts_json|duration_ms=X
        let status = parts.get(1).unwrap_or(&"FAIL").to_string();
        let ok_count = parts
            .get(2)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let fail_count = parts
            .get(3)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let total_count = parts
            .get(4)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let short_count = parts
            .get(5)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let empty_count = parts
            .get(6)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let has_timestamps = parts.get(7) == Some(&"true");

        // Parse JSON arrays for per-test results
        let statuses_json = parts.get(8).unwrap_or(&"[]");
        let transcripts_json = parts.get(9).unwrap_or(&"[]");

        let per_test_statuses: Vec<String> =
            serde_json::from_str(statuses_json).unwrap_or_default();
        let per_test_transcripts: Vec<String> =
            serde_json::from_str(transcripts_json).unwrap_or_default();

        let details = format!(
            "{}/{} OK{}{}{}",
            ok_count,
            total_count,
            if short_count > 0 {
                format!("; {} short", short_count)
            } else {
                String::new()
            },
            if empty_count > 0 {
                format!("; {} empty", empty_count)
            } else {
                String::new()
            },
            if !has_timestamps {
                "; no timestamps"
            } else {
                ""
            }
        );

        return FeatureTestResult {
            name: name.to_string(),
            environment: env.to_string(),
            status,
            details,
            pii_breakdown: None,
            load_breakdown: Some(LoadTestBreakdown {
                ok_count,
                fail_count,
                total_count,
                short_transcript_count: short_count,
                empty_transcript_count: empty_count,
                has_timestamps,
                per_test_statuses,
                per_test_transcripts,
            }),
            transcript: cleaned_transcript,
            duration_ms,
        };
    }

    if status_raw == "LOAD" {
        // Legacy load test format (kept for backwards compatibility):
        // LOAD|status|ok_count|fail_count|total|throughput|ttfb|short_count|empty_count|has_timestamps|duration_ms=X
        let status = parts.get(1).unwrap_or(&"FAIL").to_string();
        let ok_count = parts
            .get(2)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let fail_count = parts
            .get(3)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let total_count = parts
            .get(4)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let short_count = parts
            .get(7)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let empty_count = parts
            .get(8)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let has_timestamps = parts.get(9) == Some(&"true");

        let details = format!(
            "{}/{} OK; {} short, {} empty",
            ok_count, total_count, short_count, empty_count
        );

        return FeatureTestResult {
            name: name.to_string(),
            environment: env.to_string(),
            status,
            details,
            pii_breakdown: None,
            load_breakdown: Some(LoadTestBreakdown {
                ok_count,
                fail_count,
                total_count,
                short_transcript_count: short_count,
                empty_transcript_count: empty_count,
                has_timestamps,
                per_test_statuses: Vec::new(),
                per_test_transcripts: Vec::new(),
            }),
            transcript: cleaned_transcript,
            duration_ms,
        };
    }

    if status_raw == "TREE" {
        // PII format:
        // TREE|status|name|account|phone|address|cc|cvv|order|tracking|dob|ssn|policy|license|email|passed|total|duration_ms=X
        let overall_status = parts.get(1).unwrap_or(&"FAIL").to_string();
        let name_ok = parts.get(2) == Some(&"true");
        let account_ok = parts.get(3) == Some(&"true");
        let phone_ok = parts.get(4) == Some(&"true");
        let address_ok = parts.get(5) == Some(&"true");
        let credit_card_ok = parts.get(6) == Some(&"true");
        let cvv_ok = parts.get(7) == Some(&"true");
        let order_ok = parts.get(8) == Some(&"true");
        let tracking_ok = parts.get(9) == Some(&"true");
        let dob_ok = parts.get(10) == Some(&"true");
        let ssn_ok = parts.get(11) == Some(&"true");
        let policy_ok = parts.get(12) == Some(&"true");
        let license_ok = parts.get(13) == Some(&"true");
        let email_ok = parts.get(14) == Some(&"true");
        let passed = parts
            .get(15)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        let total = parts
            .get(16)
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(13);

        FeatureTestResult {
            name: name.to_string(),
            environment: env.to_string(),
            status: overall_status,
            details: format!("{}/{} PII types redacted", passed, total),
            pii_breakdown: Some(PiiBreakdown {
                name_redacted: name_ok,
                account_redacted: account_ok,
                phone_redacted: phone_ok,
                address_redacted: address_ok,
                credit_card_redacted: credit_card_ok,
                cvv_redacted: cvv_ok,
                order_redacted: order_ok,
                tracking_redacted: tracking_ok,
                dob_redacted: dob_ok,
                ssn_redacted: ssn_ok,
                policy_redacted: policy_ok,
                license_plate_redacted: license_ok,
                email_redacted: email_ok,
            }),
            load_breakdown: None,
            transcript: cleaned_transcript,
            duration_ms,
        }
    } else {
        // Filter out the duration_ms part from details
        let details = parts
            .get(1..)
            .map(|p| {
                p.iter()
                    .filter(|s| !s.starts_with("duration_ms="))
                    .copied()
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .unwrap_or_default();
        FeatureTestResult {
            name: name.to_string(),
            environment: env.to_string(),
            status: status_raw,
            details,
            pii_breakdown: None,
            load_breakdown: None,
            transcript: cleaned_transcript,
            duration_ms,
        }
    }
}

fn render_feature_dashboard_html() -> String {
    let manifest_url = format!("/{}", FEATURE_TESTS_MANIFEST_KEY);
    let app_js_url = format!("/{}", FEATURE_DASHBOARD_JS_KEY);
    let app_css_url = format!("/{}", FEATURE_DASHBOARD_CSS_KEY);
    let template = stdfs::read_to_string("feature-dashboard.html").unwrap_or_else(|_| {
        r##"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>STT API Feature Tests</title>
  <link rel="stylesheet" href="__APP_CSS__">
</head>
<body>
  <div id="app-root" data-manifest="__MANIFEST_URL__"></div>
  <script>
    window.FEATURE_CONFIG = { manifestUrl: "__MANIFEST_URL__" };
  </script>
  <script src="__APP_JS__" defer></script>
</body>
</html>
"##
        .to_string()
    });
    template
        .replace("__MANIFEST_URL__", &manifest_url)
        .replace("__APP_JS__", &app_js_url)
        .replace("__APP_CSS__", &app_css_url)
}

async fn load_feature_manifest(client: &S3Client) -> Result<Vec<FeatureTestManifestEntry>> {
    match client
        .get_object()
        .bucket(REPORT_BUCKET)
        .key(FEATURE_TESTS_MANIFEST_KEY)
        .send()
        .await
    {
        Ok(obj) => {
            let data = obj.body.collect().await?;
            let bytes = data.into_bytes();
            let manifest: Vec<FeatureTestManifestEntry> = serde_json::from_slice(&bytes)?;
            Ok(manifest)
        }
        Err(err) => {
            if let SdkError::ServiceError(ref se) = err {
                if se.err().is_no_such_key() {
                    return Ok(Vec::new());
                }
            }
            Err(err.into())
        }
    }
}

async fn publish_feature_tests(results_dir: &Path) -> Result<()> {
    println!("[feature-tests] Publishing from: {}", results_dir.display());

    if !results_dir.exists() {
        return Err(anyhow!(
            "Results directory does not exist: {}",
            results_dir.display()
        ));
    }

    // Find all environment subdirectories
    let mut environments: Vec<String> = Vec::new();
    let mut all_results: Vec<FeatureTestResult> = Vec::new();

    for entry in stdfs::read_dir(results_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            let env_name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("unknown")
                .to_string();
            environments.push(env_name.clone());

            // Read all .result files in this environment directory
            for result_entry in stdfs::read_dir(&path)? {
                let result_entry = result_entry?;
                let result_path = result_entry.path();
                if result_path
                    .extension()
                    .map(|e| e == "result")
                    .unwrap_or(false)
                {
                    let test_name = result_path
                        .file_stem()
                        .and_then(|n| n.to_str())
                        .unwrap_or("unknown")
                        .replace('_', " ");

                    let content = stdfs::read_to_string(&result_path)
                        .unwrap_or_else(|_| "SKIP|file read error".to_string());

                    // Try to read corresponding .transcript file
                    let transcript_path = result_path.with_extension("transcript");
                    let transcript = stdfs::read_to_string(&transcript_path).ok();

                    let result = parse_feature_result(&content, &test_name, &env_name, transcript);
                    all_results.push(result);
                }
            }
        }
    }

    if environments.is_empty() {
        return Err(anyhow!(
            "No environment directories found in {}",
            results_dir.display()
        ));
    }

    environments.sort();
    println!("[feature-tests] Found environments: {:?}", environments);
    println!("[feature-tests] Total test results: {}", all_results.len());

    // Calculate summary
    let mut passed = 0u32;
    let mut failed = 0u32;
    let mut warnings = 0u32;
    let mut skipped = 0u32;

    for r in &all_results {
        match r.status.to_uppercase().as_str() {
            "PASS" => passed += 1,
            "FAIL" => failed += 1,
            "WARN" => {
                warnings += 1;
                passed += 1;
            }
            _ => skipped += 1,
        }
    }

    // Extract timestamp from directory name (e.g., feature_tests_20260120_013657)
    let dir_name = results_dir
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("unknown");
    let timestamp = dir_name
        .strip_prefix("feature_tests_")
        .unwrap_or(dir_name)
        .to_string();

    let report = FeatureTestReport {
        schema_version: 1,
        timestamp: timestamp.clone(),
        environments: environments.clone(),
        results: all_results,
        summary: FeatureTestSummary {
            passed,
            failed,
            warnings,
            skipped,
        },
    };

    // Upload to S3
    let shared_config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(REPORT_REGION))
        .load()
        .await;
    let client = S3Client::new(&shared_config);

    let report_json = serde_json::to_vec_pretty(&report)?;
    let report_key = format!("{}/{}.json", FEATURE_TESTS_PREFIX, timestamp);

    println!("[feature-tests] Uploading report to {}", report_key);
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(&report_key)
        .body(ByteStream::from(report_json))
        .content_type("application/json")
        .send()
        .await
        .with_context(|| format!("uploading feature test report {}", report_key))?;

    // Update manifest
    let mut manifest = match load_feature_manifest(&client).await {
        Ok(m) => m,
        Err(err) => {
            eprintln!(
                "[feature-tests] Unable to fetch existing manifest; recreating: {}",
                err
            );
            Vec::new()
        }
    };

    manifest.push(FeatureTestManifestEntry {
        timestamp: timestamp.clone(),
        environments,
        report_json: report_key.clone(),
    });
    manifest.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));

    let manifest_json = serde_json::to_vec_pretty(&manifest)?;
    println!(
        "[feature-tests] Updating manifest ({} entries)",
        manifest.len()
    );
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(FEATURE_TESTS_MANIFEST_KEY)
        .body(ByteStream::from(manifest_json))
        .content_type("application/json")
        .send()
        .await
        .with_context(|| "uploading feature test manifest")?;

    // Upload dashboard files
    let app_js =
        stdfs::read("feature-dashboard.js").with_context(|| "reading feature-dashboard.js")?;
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(FEATURE_DASHBOARD_JS_KEY)
        .body(ByteStream::from(app_js))
        .content_type("application/javascript")
        .send()
        .await
        .with_context(|| format!("uploading {}", FEATURE_DASHBOARD_JS_KEY))?;

    let app_css =
        stdfs::read("feature-dashboard.css").with_context(|| "reading feature-dashboard.css")?;
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(FEATURE_DASHBOARD_CSS_KEY)
        .body(ByteStream::from(app_css))
        .content_type("text/css; charset=utf-8")
        .send()
        .await
        .with_context(|| format!("uploading {}", FEATURE_DASHBOARD_CSS_KEY))?;

    let index_html = render_feature_dashboard_html();
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(FEATURE_DASHBOARD_HTML_KEY)
        .body(ByteStream::from(index_html.into_bytes()))
        .content_type("text/html; charset=utf-8")
        .send()
        .await
        .with_context(|| "uploading feature dashboard index")?;

    println!("[feature-tests] Published successfully!");
    println!("[feature-tests]   Report: {}", report_key);
    println!(
        "[feature-tests]   Dashboard: {}",
        FEATURE_DASHBOARD_HTML_KEY
    );
    println!(
        "[feature-tests]   Summary: {} passed, {} failed, {} warnings, {} skipped",
        report.summary.passed,
        report.summary.failed,
        report.summary.warnings,
        report.summary.skipped
    );

    Ok(())
}

async fn sync_dashboard_only() -> Result<()> {
    println!("[sync] Syncing dashboard files to S3...");

    let shared_config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(REPORT_REGION))
        .load()
        .await;
    let client = S3Client::new(&shared_config);

    // Upload JS
    let app_js =
        stdfs::read("feature-dashboard.js").with_context(|| "reading feature-dashboard.js")?;
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(FEATURE_DASHBOARD_JS_KEY)
        .body(ByteStream::from(app_js))
        .content_type("application/javascript")
        .send()
        .await
        .with_context(|| format!("uploading {}", FEATURE_DASHBOARD_JS_KEY))?;
    println!("[sync] Uploaded {}", FEATURE_DASHBOARD_JS_KEY);

    // Upload CSS
    let app_css =
        stdfs::read("feature-dashboard.css").with_context(|| "reading feature-dashboard.css")?;
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(FEATURE_DASHBOARD_CSS_KEY)
        .body(ByteStream::from(app_css))
        .content_type("text/css; charset=utf-8")
        .send()
        .await
        .with_context(|| format!("uploading {}", FEATURE_DASHBOARD_CSS_KEY))?;
    println!("[sync] Uploaded {}", FEATURE_DASHBOARD_CSS_KEY);

    // Upload HTML
    let index_html = render_feature_dashboard_html();
    client
        .put_object()
        .bucket(REPORT_BUCKET)
        .key(FEATURE_DASHBOARD_HTML_KEY)
        .body(ByteStream::from(index_html.into_bytes()))
        .content_type("text/html; charset=utf-8")
        .send()
        .await
        .with_context(|| "uploading feature dashboard index")?;
    println!("[sync] Uploaded {}", FEATURE_DASHBOARD_HTML_KEY);

    println!("[sync] Dashboard synced successfully!");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let opts = Opts::parse();
    let quiet_mode = opts.quiet;
    QUIET.store(quiet_mode, Ordering::Relaxed);

    // Enable tracing/logging when RUST_LOG is set (reqwest/hyper/h2 can emit useful details)
    let _ = {
        #[allow(unused_imports)]
        use tracing_subscriber::{EnvFilter, fmt};
        if quiet_mode {
            fmt::fmt()
                .with_env_filter(EnvFilter::from_default_env())
                .with_target(false)
                .with_writer(std::io::sink)
                .try_init()
        } else {
            fmt::fmt()
                .with_env_filter(EnvFilter::from_default_env())
                .with_target(false)
                .try_init()
        }
    };

    // Handle --publish-feature-tests before anything else
    if let Some(results_dir) = opts.publish_feature_tests {
        return publish_feature_tests(&results_dir).await;
    }

    // Handle --sync-dashboard-only
    if opts.sync_dashboard_only {
        return sync_dashboard_only().await;
    }

    // Handle --test-deepgram-sdk
    if opts.test_deepgram_sdk {
        // Determine host URL
        let host = if let Some(ref custom_host) = opts.deepgram_host {
            custom_host.clone()
        } else if let Some(ref urls) = opts.url {
            urls.first()
                .ok_or_else(|| anyhow!("No URL provided for SDK tests"))?
                .clone()
        } else {
            opts.api.clone()
        };

        // Get token (optional - use empty string if not provided)
        let token = opts.token.as_deref().unwrap_or("");

        // Load test audio
        let payload = if let Some(ref file_path) = opts.file {
            load_payload(file_path).await?
        } else if let Some(ref dirs) = opts.dir {
            // Load first audio file from first directory
            let dir = dirs
                .first()
                .ok_or_else(|| anyhow!("No directories provided"))?;
            let files = find_audio_files(dir).await?;
            let file = files
                .first()
                .ok_or_else(|| anyhow!("No audio files found in {}", dir.display()))?;
            load_payload(file).await?
        } else {
            return Err(anyhow!(
                "--file or --dir is required for SDK compatibility tests"
            ));
        };

        // Run tests
        let results = run_deepgram_sdk_tests(&host, token, &payload, opts.verbose).await?;

        // Print summary
        let passed = results.iter().filter(|r| r.passed).count();
        let total = results.len();

        if passed == total {
            println!("\n✓ All SDK compatibility tests passed!");
            return Ok(());
        } else {
            println!(
                "\n✗ {}/{} SDK compatibility tests failed",
                total - passed,
                total
            );
            for result in &results {
                if !result.passed {
                    println!("  - {}: {:?}", result.name, result.error);
                }
            }
            return Err(anyhow!("{}/{} tests failed", total - passed, total));
        }
    }

    match opts.strategy {
        Strategy::Concurrency => {
            if opts.format.is_some() {
                return Err(anyhow!(
                    "--format is currently supported only with --strategy duration"
                ));
            }
            if opts.turns.is_some() {
                return Err(anyhow!("--turns is supported only with --strategy turns"));
            }
            if opts.speakers == 0 {
                return Err(anyhow!("--speakers must be >= 1"));
            }
            if opts.start == 0 || opts.end == 0 {
                return Err(anyhow!("start and end concurrency must be > 0"));
            }
            if opts.end < opts.start {
                return Err(anyhow!("end concurrency must be >= start concurrency"));
            }
            if opts.target == 0 {
                return Err(anyhow!("target must be > 0"));
            }
        }
        Strategy::Duration => {
            if opts.speakers == 0 {
                return Err(anyhow!("--speakers must be >= 1"));
            }
            if opts.turns.is_some() {
                return Err(anyhow!("--turns is supported only with --strategy turns"));
            }
            if opts.file.is_some() && opts.speakers > 1 {
                return Err(anyhow!(
                    "--speakers > 1 is not supported with --file in duration strategy; use speaker directories"
                ));
            }
            let dur_start_s = opts.dur_start_s.unwrap_or(opts.min_dur_s);
            let dur_max_s = opts.dur_max_s.unwrap_or(opts.max_dur_s);
            if opts.start == 0 {
                return Err(anyhow!(
                    "--start (concurrency) must be > 0 for duration strategy"
                ));
            }
            if dur_start_s == 0 || dur_max_s == 0 {
                return Err(anyhow!(
                    "duration start/max must be > 0 (use --dur-start-s/--dur-max-s or --min-dur-s/--max-dur-s)"
                ));
            }
            if dur_max_s < dur_start_s {
                return Err(anyhow!(
                    "duration max must be >= start (resolved start={}s, max={}s)",
                    dur_start_s,
                    dur_max_s
                ));
            }
            if let Some(step_s) = opts.dur_increment_s {
                if step_s == 0 {
                    return Err(anyhow!("--dur-increment-s must be > 0"));
                }
            }
            if opts.target == 0 {
                return Err(anyhow!("target must be > 0"));
            }
        }
        Strategy::Turns => {
            if opts.format.is_some() {
                return Err(anyhow!(
                    "--format is currently supported only with --strategy duration"
                ));
            }
            if opts.speakers == 0 {
                return Err(anyhow!("--speakers must be >= 1"));
            }
            let Some(turns) = opts.turns else {
                return Err(anyhow!("--strategy turns requires --turns"));
            };
            if turns == 0 {
                return Err(anyhow!("--turns must be >= 1"));
            }
            if !opts.turn_min_s.is_finite() || opts.turn_min_s <= 0.0 {
                return Err(anyhow!("--turn-min-s must be a finite value > 0"));
            }
            if !opts.turn_max_s.is_finite() || opts.turn_max_s <= 0.0 {
                return Err(anyhow!("--turn-max-s must be a finite value > 0"));
            }
            if opts.turn_max_s < opts.turn_min_s {
                return Err(anyhow!(
                    "--turn-max-s must be >= --turn-min-s (got {} < {})",
                    opts.turn_max_s,
                    opts.turn_min_s
                ));
            }
            if opts.file.is_some() {
                return Err(anyhow!(
                    "--strategy turns does not support --file; use speaker directories"
                ));
            }
            if opts.deepgram && !opts.diarize {
                return Err(anyhow!(
                    "--deepgram with --strategy turns requires --diarize"
                ));
            }
            if opts.start == 0 {
                return Err(anyhow!(
                    "--start (concurrency) must be > 0 for turns strategy"
                ));
            }
            if opts.target == 0 {
                return Err(anyhow!("target must be > 0"));
            }
        }
        Strategy::DeepgramCompat => {
            if opts.format.is_some() {
                return Err(anyhow!(
                    "--format is currently supported only with --strategy duration"
                ));
            }
            if opts.turns.is_some() {
                return Err(anyhow!("--turns is supported only with --strategy turns"));
            }
            if opts.speakers == 0 {
                return Err(anyhow!("--speakers must be >= 1"));
            }
            if opts.file.is_none() {
                return Err(anyhow!(
                    "--strategy deepgram-compat requires --file; synthesized generation is not used"
                ));
            }
            if !opts.diarize {
                return Err(anyhow!(
                    "--strategy deepgram-compat requires --diarize to score against Deepgram speaker boundaries"
                ));
            }
        }
        Strategy::DeepgramCsvCompat => {
            if opts.format.is_some() {
                return Err(anyhow!(
                    "--format is currently supported only with --strategy duration"
                ));
            }
            if opts.turns.is_some() {
                return Err(anyhow!("--turns is supported only with --strategy turns"));
            }
            if opts.speakers == 0 {
                return Err(anyhow!("--speakers must be >= 1"));
            }
            if opts.file.is_none() {
                return Err(anyhow!(
                    "--strategy deepgram-csv-compat requires --file; synthesized generation is not used"
                ));
            }
            if !opts.diarize {
                return Err(anyhow!(
                    "--strategy deepgram-csv-compat requires --diarize to score against CSV speaker boundaries"
                ));
            }
        }
    }

    if opts.redis_flushall_before_run && opts.redis_url.is_none() {
        return Err(anyhow!(
            "--redis-flushall-before-run requires --redis-url (or ASR_LOAD_REDIS_URL)"
        ));
    }
    if opts.redis_flushall_before_run {
        let redis_url = opts.redis_url.as_deref().unwrap_or_default();
        if !redis_url_is_loopback(redis_url) {
            return Err(anyhow!(
                "--redis-flushall-before-run only allows loopback Redis URLs; got {}",
                masked_redis_url(redis_url)
            ));
        }
    }

    let run_timestamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let command_line = capture_invocation_command();
    let host_location = lookup_host_location().await;
    println!(
        "[location] Testing host: {} (source: {})",
        host_location.label(),
        host_location.source()
    );
    if opts.redis_flushall_before_run {
        let flush_config = RedisCaptureConfig {
            url: opts.redis_url.clone().unwrap_or_default(),
            stream: opts.redis_stream.clone(),
            org_id: opts.redis_org_id.clone(),
            max_entries: opts.redis_max_entries.max(1),
        };
        flush_redis_all(&flush_config).await?;
        println!(
            "[redis] FLUSHALL completed before run on {}",
            masked_redis_url(&flush_config.url)
        );
    }

    let target_urls: Vec<Option<String>> = match opts.url.clone() {
        Some(v) if !v.is_empty() => v.into_iter().map(Some).collect(),
        _ => vec![None],
    };
    let languages = if opts.languages.is_empty() {
        vec!["en_US".to_string()]
    } else {
        opts.languages.clone()
    };

    // Start traceroute in background (runs by default, use --no-traceroute to disable)
    let traceroute_handle: Option<tokio::task::JoinHandle<Vec<TracerouteResult>>> =
        if !opts.no_traceroute {
            let urls_for_traceroute: Vec<String> =
                target_urls.iter().filter_map(|u| u.clone()).collect();
            let default_url = if urls_for_traceroute.is_empty() {
                resolve_target_url(&opts, None).ok()
            } else {
                None
            };
            Some(tokio::spawn(async move {
                if urls_for_traceroute.is_empty() {
                    if let Some(url) = default_url {
                        run_traceroutes_for_targets(&[url]).await
                    } else {
                        Vec::new()
                    }
                } else {
                    run_traceroutes_for_targets(&urls_for_traceroute).await
                }
            }))
        } else {
            None
        };

    let mut reports: Vec<RunReport> = Vec::new();
    let mut regression_run_summary: Option<RegressionRunSummary> = None;

    // Regression mode: run once per URL with all languages combined
    if opts.regression {
        // Generate run-level KSUID upfront
        let run_id = Ksuid::new(None, None).to_string();
        println!("\n[regression] Run ID: {}", run_id);

        let total = target_urls.len();
        let mut target_report_map: HashMap<String, RegressionMatrixReport> = HashMap::new();

        for (idx, url) in target_urls.iter().enumerate() {
            let resolved_url = resolve_target_url(&opts, url.as_deref())?;
            if total > 1 {
                println!("\n=== Target {}/{} ===", idx + 1, total);
            }
            let report = run_regression_matrix(opts.clone(), &resolved_url, &languages).await?;

            // Collect the per-target regression report for the run-level report
            if let Some(ref reg_id) = report.regression_id {
                // Download the per-target report we just uploaded
                if let Ok(target_report) = download_regression_report(reg_id).await {
                    target_report_map.insert(resolved_url.clone(), target_report);
                }
            }

            reports.push(report);
        }

        // Create and upload run-level report
        if !target_report_map.is_empty() {
            let all_passed = target_report_map.values().all(|r| r.overall_passed);
            let failed_targets: Vec<_> = target_report_map
                .iter()
                .filter(|(_, r)| !r.overall_passed)
                .map(|(t, _)| server_label(t))
                .collect();

            // Detect host inconsistencies - same test passing on some hosts but failing on others
            let mut host_inconsistencies: Vec<HostInconsistency> = Vec::new();
            let mut all_test_names: std::collections::HashSet<String> =
                std::collections::HashSet::new();

            // Collect all test names across all hosts
            for report in target_report_map.values() {
                for result in &report.results {
                    let test_name = format!(
                        "{}/{}/{}",
                        result.protocol, result.combination.name, result.language
                    );
                    all_test_names.insert(test_name);
                }
            }

            // Check each test for consistency across hosts
            for test_name in &all_test_names {
                let mut passed_hosts: Vec<String> = Vec::new();
                let mut failed_hosts: Vec<String> = Vec::new();

                for (url, report) in &target_report_map {
                    let host_label = server_label(url);
                    for result in &report.results {
                        let result_test_name = format!(
                            "{}/{}/{}",
                            result.protocol, result.combination.name, result.language
                        );
                        if &result_test_name == test_name {
                            if result.passed {
                                passed_hosts.push(host_label.clone());
                            } else {
                                failed_hosts.push(host_label.clone());
                            }
                        }
                    }
                }

                // If some hosts passed and some failed, that's an inconsistency
                if !passed_hosts.is_empty() && !failed_hosts.is_empty() {
                    host_inconsistencies.push(HostInconsistency {
                        test_name: test_name.clone(),
                        passed_hosts,
                        failed_hosts,
                    });
                }
            }

            let hosts_consistent = host_inconsistencies.is_empty();

            let run_summary = if all_passed {
                format!("PASSED: All {} target(s) passed", target_report_map.len())
            } else if hosts_consistent {
                format!(
                    "FAILED: {} of {} target(s) failed (consistent): {}",
                    failed_targets.len(),
                    target_report_map.len(),
                    failed_targets.join(", ")
                )
            } else {
                format!(
                    "FAILED: {} of {} target(s) failed, {} inconsistencies detected",
                    failed_targets.len(),
                    target_report_map.len(),
                    host_inconsistencies.len()
                )
            };

            let run_report = RegressionRunReport {
                id: run_id.clone(),
                timestamp: chrono::Utc::now().to_rfc3339(),
                command: command_line.clone(),
                targets: target_report_map.keys().cloned().collect(),
                target_reports: target_report_map,
                overall_passed: all_passed,
                summary: run_summary.clone(),
                hosts_consistent,
                host_inconsistencies: host_inconsistencies.clone(),
            };

            // Upload run-level report
            if let Err(e) = upload_regression_run_report(&run_report).await {
                eprintln!("[regression] Failed to upload run report: {}", e);
            } else {
                println!("\n[regression] Run report uploaded");
            }

            // Store run summary for UI
            let passed_host_count = run_report
                .target_reports
                .values()
                .filter(|r| r.overall_passed)
                .count();
            regression_run_summary = Some(RegressionRunSummary {
                run_id: run_id.clone(),
                overall_passed: all_passed,
                hosts_consistent,
                total_hosts: run_report.target_reports.len(),
                passed_hosts: passed_host_count,
                failed_hosts: failed_targets.clone(),
                host_inconsistencies: host_inconsistencies.clone(),
                summary: run_summary.clone(),
            });

            println!("\n=== Regression Run Summary ===");
            println!("Run ID: {}", run_id);
            if all_passed {
                println!("Status: PASSED - All hosts passed all tests");
            } else if hosts_consistent {
                println!("Status: FAILED (consistent) - Same tests failed on all hosts");
            } else {
                println!("Status: FAILED (INCONSISTENT) - Different results across hosts!");
                for inc in &host_inconsistencies {
                    println!(
                        "  {} - passed: [{}], failed: [{}]",
                        inc.test_name,
                        inc.passed_hosts.join(", "),
                        inc.failed_hosts.join(", ")
                    );
                }
            }
            println!("\nTo compare against this run:");
            println!(
                "  asr-load --regression --regression-baseline {} ...",
                run_id
            );
        }
    } else {
        // Normal mode: create (url, language) pairs
        #[derive(Clone)]
        struct RunSpec {
            url: Option<String>,
            language: String,
            token_override: Option<String>,
        }

        let mut run_specs: Vec<RunSpec> = Vec::new();
        for url in target_urls.iter() {
            for lang in languages.iter() {
                run_specs.push(RunSpec {
                    url: url.clone(),
                    language: lang.clone(),
                    token_override: None,
                });
            }
        }

        let needs_deepgram_compare = matches!(
            opts.strategy,
            Strategy::DeepgramCompat | Strategy::DeepgramCsvCompat
        ) || (matches!(opts.strategy, Strategy::Turns)
            && opts.deepgram);
        if needs_deepgram_compare {
            let deepgram_url = resolve_deepgram_compare_url(&opts)?;
            let deepgram_token = opts
                .deepgram_token
                .clone()
                .or_else(|| opts.token.clone())
                .ok_or_else(|| {
                    if matches!(
                        opts.strategy,
                        Strategy::DeepgramCompat | Strategy::DeepgramCsvCompat
                    ) {
                        anyhow!(
                            "--strategy {} requires --deepgram-token (or --token)",
                            if matches!(opts.strategy, Strategy::DeepgramCsvCompat) {
                                "deepgram-csv-compat"
                            } else {
                                "deepgram-compat"
                            }
                        )
                    } else {
                        anyhow!(
                            "--deepgram with --strategy turns requires --deepgram-token (or --token)"
                        )
                    }
                })?;
            let strategy_tag = if matches!(opts.strategy, Strategy::DeepgramCompat) {
                "[deepgram-compat]"
            } else if matches!(opts.strategy, Strategy::DeepgramCsvCompat) {
                "[deepgram-csv-compat]"
            } else {
                "[turns]"
            };
            println!(
                "{} Adding automatic Deepgram comparison target: {}",
                strategy_tag, deepgram_url
            );

            for lang in languages.iter() {
                let exists = run_specs.iter().any(|s| {
                    s.language == *lang && s.url.as_deref() == Some(deepgram_url.as_str())
                });
                if !exists {
                    run_specs.push(RunSpec {
                        url: Some(deepgram_url.clone()),
                        language: lang.clone(),
                        token_override: Some(deepgram_token.clone()),
                    });
                }
            }
        }
        let total = run_specs.len();

        for (idx, spec) in run_specs.iter().enumerate() {
            let mut run_opts = opts.clone();
            if let Some(token) = spec.token_override.as_ref() {
                run_opts.token = Some(token.clone());
            }
            let report = run_with_url(
                run_opts,
                spec.url.as_deref(),
                spec.language.as_str(),
                idx + 1,
                total,
            )
            .await?;
            reports.push(report);
        }
    }
    let host_locations = collect_host_locations(&reports);

    let merge_by_host = opts.merge && opts.languages.len() > 1;

    if quiet_mode {
        QUIET.store(false, Ordering::Relaxed);
    }
    for report in &reports {
        for line in report.final_lines.iter() {
            println!("{}", line);
        }
    }

    print_server_error_summary(&reports);
    print_backend_summary();

    // Print regression index if any reports have regression IDs
    let regression_reports: Vec<_> = reports
        .iter()
        .filter_map(|r| r.regression_id.as_ref().map(|id| (&r.server, id)))
        .collect();
    if !regression_reports.is_empty() {
        println!("\n=== Regression Index ===");
        for (server, id) in &regression_reports {
            println!("  {} -> {}", server, id);
        }
    }

    // Await traceroute results (should be complete by now since tests take longer)
    let traceroutes: Vec<TracerouteResult> = match traceroute_handle {
        Some(handle) => handle.await.unwrap_or_default(),
        None => Vec::new(),
    };

    match publish_report_bundle(
        &run_timestamp,
        &command_line,
        &host_location,
        &reports,
        &host_locations,
        merge_by_host,
        traceroutes,
        regression_run_summary,
        opts.output.as_deref(),
        opts.publish_report,
    )
    .await
    {
        Ok(Some(outcome)) => {
            println!(
                "[report] Uploaded run report JSON to s3://{bucket}/{report} (index shell: s3://{bucket}/{index}, entries={count})",
                bucket = REPORT_BUCKET,
                report = outcome.report_key,
                index = outcome.index_key,
                count = outcome.manifest_entries
            );
        }
        Ok(None) => {}
        Err(err) => eprintln!("[report] Unable to publish report bundle: {}", err),
    };

    if opts.publish_report
        && matches!(
            opts.strategy,
            Strategy::Turns | Strategy::DeepgramCompat | Strategy::DeepgramCsvCompat
        )
    {
        match publish_speaker_diarization_bundle(
            &run_timestamp,
            &command_line,
            &opts,
            &reports,
            opts.output.as_deref(),
        )
        .await
        {
            Ok(Some(loc)) => {
                println!(
                    "[speaker-diarization] Uploaded Speaker Diarization UI to {}",
                    loc
                );
            }
            Ok(None) => {}
            Err(err) => eprintln!(
                "[speaker-diarization] Unable to publish speaker diarization bundle: {}",
                err
            ),
        }
    }

    Ok(())
}

fn build_client(http_version: HttpVersion, is_http_target: bool) -> Result<Client> {
    let mut builder = reqwest::Client::builder()
        .pool_idle_timeout(Some(Duration::from_secs(30)))
        .pool_max_idle_per_host(200)
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(120));

    // Accept invalid certificates/hostnames for HTTPS (insecure)
    if !is_http_target {
        builder = builder
            .danger_accept_invalid_certs(true)
            .danger_accept_invalid_hostnames(true);
    }

    // Keep native TLS for HTTP/1.1 and HTTP/2 to preserve existing behavior;
    // switch to rustls for HTTP/3.
    if !matches!(http_version, HttpVersion::Http3) {
        builder = builder.use_native_tls();
    }
    if matches!(http_version, HttpVersion::Http3) {
        builder = builder.use_rustls_tls();
    }

    match http_version {
        HttpVersion::Http1 => {
            builder = builder.http1_only();
        }
        HttpVersion::Http2 => {
            // Prefer HTTP/2 when available. For cleartext HTTP targets, use
            // h2c prior-knowledge. For HTTPS targets, rely on ALPN (do NOT
            // enable prior-knowledge under TLS, as some servers won’t negotiate
            // h2 and requests can stall).
            builder = builder
                .http2_adaptive_window(true)
                .http2_keep_alive_interval(Some(Duration::from_secs(30)));
            if is_http_target {
                builder = builder.http2_prior_knowledge();
            }
        }
        HttpVersion::Http3 => {
            #[cfg(feature = "http3")]
            {
                builder = builder
                    .http3_prior_knowledge()
                    .http3_max_idle_timeout(Duration::from_secs(30));
            }
            #[cfg(not(feature = "http3"))]
            {
                return Err(anyhow!(
                    "HTTP/3 support is not enabled in this build; rebuild with --features http3"
                ));
            }
        }
        HttpVersion::Auto => {}
    };

    Ok(builder.build()?)
}

fn default_testdata_dir() -> Option<PathBuf> {
    // Prefer nemo-asr testdata if present, else asr-api
    let candidates = [
        Path::new("../nemo-asr/testdata"),
        Path::new("../asr-api/testdata"),
        Path::new("../nemo-asr/testdata/HARVARD_16k"),
        Path::new("../asr-api/testdata/HARVARD_16k"),
    ];
    for p in candidates.iter() {
        if p.is_dir() {
            return Some(p.to_path_buf());
        }
    }
    None
}

fn default_s16le_dir() -> Option<PathBuf> {
    for p in [
        Path::new("testdata/linear16"),
        Path::new("../nemo-asr/testdata/linear16"),
        Path::new("../asr-api/testdata/linear16"),
        Path::new("../nemo-asr/testdata/s16le"),
        Path::new("../asr-api/testdata/s16le"),
    ] {
        if p.is_dir() {
            return Some(p.to_path_buf());
        }
    }
    None
}

fn list_linear_segment_names(dir: &Path) -> Result<Vec<String>> {
    let mut names: Vec<String> = Vec::new();
    let entries =
        stdfs::read_dir(dir).with_context(|| format!("reading speaker dir {}", dir.display()))?;
    for entry in entries {
        let ent = entry.with_context(|| format!("reading entry in {}", dir.display()))?;
        let p = ent.path();
        if !p.is_file() {
            continue;
        }
        let ext = p
            .extension()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        if linear_pcm_bits_from_ext(&ext).is_none() {
            continue;
        }
        if let Some(name) = p.file_name().and_then(|s| s.to_str()) {
            names.push(name.to_string());
        }
    }
    names.sort();
    names.dedup();
    Ok(names)
}

fn auto_select_duration_speaker_dirs(
    requested_speakers: usize,
    baseline_dir_hint: Option<&PathBuf>,
    include_baseline: bool,
) -> Result<Vec<PathBuf>> {
    if requested_speakers == 0 {
        return Err(anyhow!("--speakers must be >= 1"));
    }

    let baseline_dir = baseline_dir_hint
        .cloned()
        .or_else(default_s16le_dir)
        .ok_or_else(|| anyhow!("unable to locate baseline linear16 directory for --speakers"))?;
    if !baseline_dir.is_dir() {
        return Err(anyhow!(
            "baseline linear16 directory does not exist: {}",
            baseline_dir.display()
        ));
    }

    let baseline_names = list_linear_segment_names(&baseline_dir)?;
    if baseline_names.is_empty() {
        return Err(anyhow!(
            "baseline linear16 directory has no linear PCM sentence files: {}",
            baseline_dir.display()
        ));
    }
    let baseline_set: std::collections::HashSet<String> = baseline_names.into_iter().collect();

    let speakers_root = baseline_dir.join("speakers");
    if !speakers_root.is_dir() {
        return Err(anyhow!(
            "speaker pool directory not found for --speakers {}: {}",
            requested_speakers,
            speakers_root.display()
        ));
    }

    let mut candidates: Vec<PathBuf> = Vec::new();
    let mut dirs: Vec<PathBuf> = stdfs::read_dir(&speakers_root)
        .with_context(|| format!("reading {}", speakers_root.display()))?
        .filter_map(|entry| entry.ok().map(|ent| ent.path()))
        .filter(|p| p.is_dir())
        .collect();
    dirs.sort_by(|a, b| a.file_name().cmp(&b.file_name()));

    for dir in dirs {
        let seg_names = match list_linear_segment_names(&dir) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if seg_names.is_empty() {
            continue;
        }
        let seg_set: std::collections::HashSet<String> = seg_names.into_iter().collect();
        let complete = baseline_set.iter().all(|name| seg_set.contains(name));
        if complete {
            candidates.push(dir);
        }
    }

    if include_baseline {
        if requested_speakers == 1 {
            return Ok(vec![baseline_dir]);
        }
        let needed_extra = requested_speakers.saturating_sub(1);
        if candidates.len() < needed_extra {
            return Err(anyhow!(
                "--speakers {} requested but only {} additional complete speaker directory/directories were found under {}",
                requested_speakers,
                candidates.len(),
                speakers_root.display()
            ));
        }
        let mut selected: Vec<PathBuf> = Vec::with_capacity(requested_speakers);
        selected.push(baseline_dir);
        selected.extend(candidates.into_iter().take(needed_extra));
        return Ok(selected);
    }

    if candidates.len() < requested_speakers {
        return Err(anyhow!(
            "--speakers {} requested but only {} complete speaker directory/directories were found under {}",
            requested_speakers,
            candidates.len(),
            speakers_root.display()
        ));
    }

    Ok(candidates.into_iter().take(requested_speakers).collect())
}

fn default_labels_json() -> Option<PathBuf> {
    for p in [
        Path::new("testdata/harvard.json"),
        Path::new("../nemo-asr/testdata/harvard.json"),
        Path::new("../asr-api/testdata/harvard.json"),
    ] {
        if p.is_file() {
            return Some(p.to_path_buf());
        }
    }
    None
}

fn should_use_ws(url: &str) -> bool {
    let us = url.to_ascii_lowercase();
    us.starts_with("ws://") || us.starts_with("wss://")
}

fn is_aws_transcribe_url(url: &str) -> bool {
    url.trim()
        .to_ascii_lowercase()
        .starts_with("aws-transcribe://")
}

fn linear_pcm_bits_from_ext(ext: &str) -> Option<u16> {
    match ext.to_ascii_lowercase().as_str() {
        "s16le" | "linear16" | "pcm" => Some(16),
        "s32le" | "linear32" => Some(32),
        _ => None,
    }
}

fn linear_pcm_bits_from_dir(path: &Path) -> Option<u16> {
    path.file_name().and_then(|s| s.to_str()).and_then(|name| {
        let lower = name.to_ascii_lowercase();
        if lower.contains("linear32") || lower == "s32le" {
            Some(32)
        } else if lower.contains("linear16") || lower == "s16le" {
            Some(16)
        } else {
            None
        }
    })
}

fn sample_rate_hint_from_name(name: &str) -> Option<u32> {
    let lower = name.to_ascii_lowercase();
    for token in lower
        .split(|c: char| !c.is_ascii_digit())
        .filter(|t| !t.is_empty())
    {
        if let Ok(val) = token.parse::<u32>() {
            if val == 48 || val == 48_000 {
                return Some(48_000);
            }
        }
    }
    None
}

fn linear_pcm_dir_hint(path: &Path) -> Option<(u16, Option<u32>)> {
    let bits = linear_pcm_bits_from_dir(path)?;
    let rate = path
        .file_name()
        .and_then(|s| s.to_str())
        .and_then(sample_rate_hint_from_name);
    Some((bits, rate))
}

fn linear_pcm_source_hint(
    file: Option<&PathBuf>,
    dirs: Option<&Vec<PathBuf>>,
) -> Option<(u16, Option<u32>)> {
    if let Some(f) = file {
        if let Some(bits) = is_linear_pcm_path(f.as_path()) {
            let rate = f
                .file_name()
                .and_then(|s| s.to_str())
                .and_then(sample_rate_hint_from_name)
                .or_else(|| {
                    f.parent()
                        .and_then(|p| linear_pcm_dir_hint(p))
                        .and_then(|(_, r)| r)
                });
            return Some((bits, rate));
        }
    }
    if let Some(ds) = dirs {
        return ds.iter().find_map(|d| linear_pcm_dir_hint(d.as_path()));
    }
    None
}

fn derive_pcm_hints_for_path(path: &Path, default_rate: u32) -> (Option<u16>, Option<u32>) {
    let hints = linear_pcm_source_hint(Some(&path.to_path_buf()), None);
    let bits = hints.map(|h| h.0);
    let rate_hint = hints
        .and_then(|h| h.1)
        .or_else(|| bits.map(|_| default_rate));
    (bits, rate_hint)
}

fn is_linear_pcm_path(path: &Path) -> Option<u16> {
    path.extension()
        .and_then(|s| s.to_str())
        .and_then(linear_pcm_bits_from_ext)
}

fn bytes_per_sample(bits_per_sample: u16) -> usize {
    std::cmp::max(1usize, ((bits_per_sample as usize) + 7) / 8)
}

fn bytes_per_ms(rate: u32, channels: u16, bits_per_sample: u16) -> u64 {
    let bps = bytes_per_sample(bits_per_sample) as u64;
    ((rate as u64) * (channels as u64) * bps) / 1000
}

fn to_ws_url(input: &str) -> Result<String> {
    let u =
        url_crate::Url::parse(input).with_context(|| format!("invalid URL for WS: {}", input))?;
    match u.scheme() {
        "ws" | "wss" => Ok(u.as_str().to_string()),
        other => Err(anyhow!(
            "WebSocket URL must start with ws:// or wss:// (got {})",
            other
        )),
    }
}

fn has_query_param(u: &url_crate::Url, key: &str) -> bool {
    u.query_pairs().any(|(k, _)| k.eq_ignore_ascii_case(key))
}

fn callback_params_from_url(input: &str) -> (Option<String>, Option<String>) {
    let parsed = url_crate::Url::parse(input);
    if parsed.is_err() {
        return (None, None);
    }
    let mut callback_url: Option<String> = None;
    let mut callback_method: Option<String> = None;
    for (k, v) in parsed.unwrap().query_pairs() {
        if k.eq_ignore_ascii_case("callback") && callback_url.is_none() {
            callback_url = Some(v.into_owned());
        } else if k.eq_ignore_ascii_case("callback_method") && callback_method.is_none() {
            callback_method = Some(v.into_owned().to_ascii_uppercase());
        }
    }
    (callback_url, callback_method)
}

fn apply_diarization_override(base_url: &str, enable: bool) -> Result<String> {
    if !enable {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for diarization: {}", base_url))?;
    let already = has_query_param(&u, "diarize") || has_query_param(&u, "diarization");
    if !already {
        u.query_pairs_mut().append_pair("diarize", "true");
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_interim_override(base_url: &str, enable: bool) -> Result<String> {
    if !enable {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for interim_results: {}", base_url))?;
    if !has_query_param(&u, "interim_results") {
        u.query_pairs_mut().append_pair("interim_results", "true");
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_timestamps_override(base_url: &str, enable: bool) -> Result<String> {
    if !enable {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for timestamps: {}", base_url))?;
    if !has_query_param(&u, "timestamps") {
        u.query_pairs_mut().append_pair("timestamps", "true");
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_language_override(base_url: &str, language: &str) -> Result<String> {
    let lang = language.trim();
    if lang.is_empty() {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for language: {}", base_url))?;
    if !has_query_param(&u, "language") {
        u.query_pairs_mut().append_pair("language", lang);
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_model_override(base_url: &str, model: Option<&str>) -> Result<String> {
    let model = match model {
        Some(model) if !model.trim().is_empty() => model.trim(),
        _ => return Ok(base_url.to_string()),
    };
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for model: {}", base_url))?;
    if !has_query_param(&u, "model") {
        u.query_pairs_mut().append_pair("model", model);
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_redact_override(base_url: &str, redact_types: &[String]) -> Result<String> {
    if redact_types.is_empty() {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for redact: {}", base_url))?;
    for redact_type in redact_types {
        let rt = redact_type.trim();
        if !rt.is_empty() && !has_query_param(&u, "redact") {
            u.query_pairs_mut().append_pair("redact", rt);
        }
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_smart_format_override(base_url: &str, enable: bool) -> Result<String> {
    if !enable {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for smart_format: {}", base_url))?;
    if !has_query_param(&u, "smart_format") {
        u.query_pairs_mut().append_pair("smart_format", "true");
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_keywords_override(base_url: &str, keywords: Option<&str>, boost: f64) -> Result<String> {
    let kw = match keywords {
        Some(k) if !k.trim().is_empty() => k.trim(),
        _ => return Ok(base_url.to_string()),
    };
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for keywords: {}", base_url))?;
    if !has_query_param(&u, "keywords") {
        u.query_pairs_mut().append_pair("keywords", kw);
    }
    if !has_query_param(&u, "keyword_boost") {
        u.query_pairs_mut()
            .append_pair("keyword_boost", &boost.to_string());
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_punctuate_override(base_url: &str, disable: bool) -> Result<String> {
    if !disable {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for punctuate: {}", base_url))?;
    if !has_query_param(&u, "punctuate") {
        u.query_pairs_mut().append_pair("punctuate", "false");
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_numerals_override(base_url: &str, enable: bool) -> Result<String> {
    if !enable {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for numerals: {}", base_url))?;
    if !has_query_param(&u, "numerals") {
        u.query_pairs_mut().append_pair("numerals", "true");
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_detect_language_override(base_url: &str, enable: bool) -> Result<String> {
    if !enable {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL for detect_language: {}", base_url))?;
    if !has_query_param(&u, "detect_language") {
        u.query_pairs_mut().append_pair("detect_language", "true");
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn apply_http_overrides(
    base_url: &str,
    chunk_ms: Option<u64>,
    callback_url: Option<&str>,
    callback_method: Option<&str>,
) -> Result<String> {
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid target URL: {}", base_url))?;
    if let Some(ms) = chunk_ms {
        if !has_query_param(&u, "chunk_ms") {
            u.query_pairs_mut().append_pair("chunk_ms", &ms.to_string());
        }
    }
    if let Some(cb) = callback_url {
        url_crate::Url::parse(cb).with_context(|| format!("invalid --callback URL: {}", cb))?;
        if !has_query_param(&u, "callback") {
            u.query_pairs_mut().append_pair("callback", cb);
        }
        if let Some(method) = callback_method {
            if !has_query_param(&u, "callback_method") && !method.is_empty() {
                u.query_pairs_mut().append_pair("callback_method", method);
            }
        }
    }
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn url_with_payload_hints(base_url: &str, payload: &AudioPayload) -> Result<String> {
    // Only add hints for linear PCM payloads when the caller has not already provided them.
    if payload.pcm_bits_per_sample.is_none() && payload.pcm_sample_rate.is_none() {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid URL for payload {}: {}", payload.name, base_url))?;
    let has_encoding = has_query_param(&u, "encoding")
        || has_query_param(&u, "format")
        || has_query_param(&u, "codec");
    let has_rate = has_query_param(&u, "sample_rate") || has_query_param(&u, "sample_rate_hertz");
    let has_channels = has_query_param(&u, "channels") || has_query_param(&u, "channel_count");
    if !has_encoding {
        if let Some(bits) = payload.pcm_bits_per_sample {
            let enc = match bits {
                16 => Some("linear16"),
                24 => Some("linear24"),
                32 => Some("linear32"),
                _ => None,
            };
            if let Some(e) = enc {
                u.query_pairs_mut().append_pair("encoding", e);
            }
        }
    }
    if !has_rate {
        if let Some(sr) = payload.pcm_sample_rate {
            u.query_pairs_mut()
                .append_pair("sample_rate", &sr.to_string());
        }
    }
    if !has_channels {
        u.query_pairs_mut().append_pair("channels", "1");
    }
    Ok(u.as_str().to_string())
}

/// Add media-api /decode output format hints based on payload metadata.
/// Uses sample_rate, bits, channels params (not encoding=linear16 style).
fn url_with_pcm_decode_hints(base_url: &str, payload: &AudioPayload) -> Result<String> {
    // Only add hints when payload has PCM metadata from folder name
    if payload.pcm_bits_per_sample.is_none() && payload.pcm_sample_rate.is_none() {
        return Ok(base_url.to_string());
    }
    let mut u = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid URL for PCM decode {}: {}", payload.name, base_url))?;

    if !has_query_param(&u, "sample_rate") && !has_query_param(&u, "output_sample_rate") {
        if let Some(sr) = payload.pcm_sample_rate {
            u.query_pairs_mut()
                .append_pair("sample_rate", &sr.to_string());
        }
    }
    if !has_query_param(&u, "bits") && !has_query_param(&u, "output_bits") {
        if let Some(bits) = payload.pcm_bits_per_sample {
            u.query_pairs_mut().append_pair("bits", &bits.to_string());
        }
    }
    // channels=1 (mono) is the common case for speech; no folder-based hint for this
    if !has_query_param(&u, "channels") && !has_query_param(&u, "output_channels") {
        u.query_pairs_mut().append_pair("channels", "1");
    }
    Ok(u.as_str().to_string())
}

fn format_authorization_header(bearer: Option<&str>) -> Option<String> {
    let raw = bearer?.trim();
    if raw.is_empty() {
        return None;
    }
    // Preserve explicit auth schemes (e.g. "Bearer ...", "Token ...", "Basic ...").
    // If only a bare token value is provided, default to Bearer for backwards compatibility.
    if raw.contains(' ') {
        Some(raw.to_string())
    } else {
        Some(format!("Bearer {}", raw))
    }
}

fn shell_escape(arg: &str) -> String {
    if arg.is_empty() {
        return "''".to_string();
    }
    let simple = arg.bytes().all(|b| {
        matches!(
            b,
            b'A'..=b'Z'
                | b'a'..=b'z'
                | b'0'..=b'9'
                | b'_'
                | b'-'
                | b'.'
                | b'/'
                | b':'
                | b'@'
                | b'%'
                | b'+'
        )
    });
    if simple {
        return arg.to_string();
    }
    let mut out = String::from("'");
    for ch in arg.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

fn build_curl_command(
    base_url: &str,
    bearer: Option<&str>,
    headers: &HeadersSpec,
    payload: &AudioPayload,
    fetch_config: Option<&FetchConfig>,
) -> Result<String, String> {
    let mut final_url =
        url_with_payload_hints(base_url, payload).map_err(|e| format!("invalid URL: {}", e))?;
    if let Some(cfg) = fetch_config {
        let fetch_target = cfg
            .url_for(payload)
            .ok_or_else(|| "missing fetch URL for payload".to_string())?;
        let mut parsed = url_crate::Url::parse(&final_url)
            .map_err(|e| format!("invalid final URL {}: {}", final_url, e))?;
        parsed.query_pairs_mut().append_pair("url", &fetch_target);
        final_url = parsed.to_string();
    }

    let payload_path = payload.source_dir.as_ref().map(|d| d.join(&payload.name));
    let data_flag = if fetch_config.is_some() {
        "--data-binary ''".to_string()
    } else if let Some(path) = payload_path {
        if !path.is_file() {
            return Err(format!("payload path {} not found", path.display()));
        }
        let path_str = path.to_string_lossy().to_string();
        format!("--data-binary @{}", shell_escape(&path_str))
    } else {
        return Err("payload path not available for binary upload".to_string());
    };

    let mut lines: Vec<String> = Vec::new();
    lines.push(format!("curl -X POST {}", shell_escape(&final_url)));

    let mut header_lines: Vec<String> = Vec::new();
    if let Some(auth) = format_authorization_header(bearer) {
        header_lines.push(format!("Authorization: {}", auth));
    }
    header_lines.push("API_METRICS_LOG_LEVEL: trace".to_string());
    if let Some(ua) = headers.user_agent.as_deref() {
        header_lines.push(format!("User-Agent: {}", ua));
    }
    if let Some(acc) = headers.accept.as_deref() {
        header_lines.push(format!("Accept: {}", acc));
    }
    if let Some(ct) = headers.content_type.as_deref() {
        let mut final_ct = ct;
        if ct.eq_ignore_ascii_case("application/octet-stream")
            && payload.name.to_ascii_lowercase().ends_with(".wav")
        {
            final_ct = "audio/wav";
        }
        header_lines.push(format!("Content-Type: {}", final_ct));
    }

    for h in header_lines {
        lines.push(format!("  -H {}", shell_escape(&h)));
    }
    lines.push(format!("  {}", data_flag));

    let cmd = lines
        .iter()
        .enumerate()
        .map(|(idx, line)| {
            if idx + 1 == lines.len() {
                line.clone()
            } else {
                format!("{} \\", line)
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    Ok(cmd)
}

fn extract_linear_pcm_from_payload(payload: &AudioPayload) -> Result<(Bytes, u32, u16, u16)> {
    // Treat payload bytes as linear PCM; pace using per-payload hints when available.
    let bits = payload.pcm_bits_per_sample.unwrap_or(16);
    let rate = payload.pcm_sample_rate.unwrap_or(LINEAR_PCM_RATE);
    Ok((payload.bytes.clone(), rate, 1, bits))
}

/// Convert s16le PCM bytes to numpy .npy format with float32 data.
/// The diarization API expects float32 waveform shaped [1, num_samples] at 16kHz.
fn pcm_s16le_to_npy_float32(pcm_bytes: &[u8]) -> Vec<u8> {
    // Convert s16le samples to float32 in range [-1.0, 1.0]
    let num_samples = pcm_bytes.len() / 2;
    let mut float_samples: Vec<f32> = Vec::with_capacity(num_samples);

    for chunk in pcm_bytes.chunks_exact(2) {
        let sample = i16::from_le_bytes([chunk[0], chunk[1]]);
        let float_val = (sample as f32) / 32768.0;
        float_samples.push(float_val);
    }

    // Build numpy .npy header
    // Format: magic + version + header_len + header + data
    let shape_str = format!("(1, {})", num_samples);
    let header = format!(
        "{{'descr': '<f4', 'fortran_order': False, 'shape': {}, }}",
        shape_str
    );

    // Pad header to 64-byte alignment (header_len + 10 bytes for magic/version/len)
    let header_bytes = header.as_bytes();
    let total_header_len = header_bytes.len() + 1; // +1 for newline
    let padding_needed = (64 - ((10 + total_header_len) % 64)) % 64;
    let padded_header_len = total_header_len + padding_needed;

    let mut npy: Vec<u8> = Vec::with_capacity(10 + padded_header_len + num_samples * 4);

    // Magic string
    npy.extend_from_slice(b"\x93NUMPY");
    // Version 1.0
    npy.push(1);
    npy.push(0);
    // Header length (little-endian u16)
    npy.extend_from_slice(&(padded_header_len as u16).to_le_bytes());
    // Header content
    npy.extend_from_slice(header_bytes);
    // Padding spaces
    for _ in 0..padding_needed {
        npy.push(b' ');
    }
    // Newline
    npy.push(b'\n');

    // Float32 data (little-endian)
    for &sample in &float_samples {
        npy.extend_from_slice(&sample.to_le_bytes());
    }

    npy
}

/// Test the diarization service directly on port 4434 (or specified port).
/// Returns (passed, num_speakers, segments) for validation.
async fn test_diarize_service_direct(
    base_url: &str,
    bearer: &str,
    pcm_bytes: &[u8],
) -> Result<(bool, usize, Vec<serde_json::Value>)> {
    // Convert PCM to numpy format
    let npy_data = pcm_s16le_to_npy_float32(pcm_bytes);

    // Build diarize URL - use port 4434 for direct diarize access
    let mut parsed = url_crate::Url::parse(base_url)
        .with_context(|| format!("invalid base URL: {}", base_url))?;
    parsed.set_port(Some(4434)).ok();
    parsed.set_path("/diarize");
    let diarize_url = parsed.to_string();

    println!(
        "[diarize-test] Testing direct diarize endpoint: {}",
        diarize_url
    );
    println!(
        "[diarize-test] PCM bytes: {}, NPY bytes: {}",
        pcm_bytes.len(),
        npy_data.len()
    );

    // Build HTTP client that accepts self-signed certs
    let client = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .danger_accept_invalid_hostnames(true)
        .timeout(std::time::Duration::from_secs(120))
        .build()?;

    let mut req = client
        .post(&diarize_url)
        .header("Content-Type", "application/x-npy");

    if !bearer.is_empty() {
        req = req.header("Authorization", format!("Bearer {}", bearer));
    }

    let resp = req
        .body(npy_data)
        .send()
        .await
        .with_context(|| "sending diarize request")?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(anyhow!("Diarize request failed: {} - {}", status, body));
    }

    let body = resp.text().await?;
    let json: serde_json::Value =
        serde_json::from_str(&body).with_context(|| "parsing diarize response")?;

    // Extract segments and count unique speakers
    let segments = json
        .get("segments")
        .and_then(|s| s.as_array())
        .cloned()
        .unwrap_or_default();

    let mut speakers: std::collections::HashSet<String> = std::collections::HashSet::new();
    for seg in &segments {
        if let Some(speaker) = seg.get("speaker").and_then(|s| s.as_str()) {
            speakers.insert(speaker.to_string());
        }
    }

    let num_speakers = speakers.len();
    let passed = num_speakers >= 2; // Expect at least 2 speakers for heat.mp4

    println!(
        "[diarize-test] Result: {} segments, {} unique speakers, passed: {}",
        segments.len(),
        num_speakers,
        passed
    );

    Ok((passed, num_speakers, segments))
}

fn ws_chunk_bytes(
    chunk_ms: Option<u64>,
    rate: u32,
    channels: u16,
    bytes_per_sample: usize,
) -> (u64, usize) {
    let chunk_ms_val = chunk_ms.unwrap_or(40);
    let bytes_per_ms = ((rate as usize) * (channels as usize) * bytes_per_sample) / 1000;
    let raw = (chunk_ms_val as usize).saturating_mul(bytes_per_ms);
    let mut chunk_bytes = std::cmp::max(bytes_per_sample, raw);
    if bytes_per_sample > 0 {
        let rem = chunk_bytes % bytes_per_sample;
        if rem != 0 {
            chunk_bytes += bytes_per_sample - rem;
        }
    }
    (chunk_ms_val, chunk_bytes)
}

fn even_chunk_end(sent: usize, proposed_end: usize, total_len: usize, align_bytes: usize) -> usize {
    // Align chunk boundaries to sample-sized offsets when possible; never stall progress.
    let align = align_bytes.max(1);
    let mut end = std::cmp::min(proposed_end, total_len);
    if end < sent {
        end = sent;
    }
    let rem = (end - sent) % align;
    if rem != 0 && end < total_len {
        end = end.saturating_sub(rem);
    }
    if end <= sent {
        end = std::cmp::min(total_len, sent.saturating_add(align));
        if end <= sent {
            end = total_len;
        }
    }
    end
}

fn append_final_transcript_segment(segments: &mut Vec<String>, incoming: String) {
    let next = incoming.trim();
    if next.is_empty() {
        return;
    }

    let current = segments.join(" ");
    if current.is_empty() {
        segments.push(next.to_string());
        return;
    }

    // Some backends emit cumulative finals, others emit independent segments.
    // Collapse cumulative repeats while preserving true new segments.
    if next == current || next.starts_with(current.as_str()) {
        segments.clear();
        segments.push(next.to_string());
        return;
    }
    if current.starts_with(next) {
        return;
    }

    segments.push(next.to_string());
}

/// Simplified WebSocket test for regression testing.
/// Returns (success, transcript, json_value) for validation.
async fn send_regression_ws(
    url: &str,
    bearer: &str,
    payload: &AudioPayload,
    chunk_ms: Option<u64>,
    rtf: u64,
) -> Result<(bool, String, serde_json::Value)> {
    use tokio::time::{Duration, timeout};

    // Don't add interim_results - let server send only final results with better speaker context
    let url_with_interim = url.to_string();
    eprintln!(
        "[wss-debug] send_regression_ws called for: {}",
        url_with_interim
    );

    let final_url = url_with_payload_hints(&url_with_interim, payload)
        .unwrap_or_else(|_| url_with_interim.clone());
    let ws_url = to_ws_url(&final_url)?;

    // Build connector for WSS with insecure TLS (None for ws://)
    let connector = build_ws_connector(&ws_url);
    let use_insecure_wss = ws_url.starts_with("wss://") && connector.is_some();

    // Build request with auth
    let mut request = ws_url
        .into_client_request()
        .with_context(|| "building WS request")?;
    {
        let headers = request.headers_mut();
        if !bearer.is_empty() {
            if let Ok(val) = format!("Bearer {}", bearer).parse() {
                headers.insert("Authorization", val);
            }
        }
    }

    // Connect with timeout (5 seconds to avoid long waits in regression tests)
    eprint!("[wss] Connecting... ");
    let connect_result = if use_insecure_wss {
        timeout(
            Duration::from_secs(5),
            connect_async_tls_with_config(request, None, false, connector),
        )
        .await
    } else {
        timeout(Duration::from_secs(5), connect_async(request)).await
    };
    let (mut ws_stream, _resp) = match connect_result {
        Ok(Ok(conn)) => conn,
        Ok(Err(e)) => return Err(anyhow!("WebSocket connect failed: {}", e)),
        Err(_) => return Err(anyhow!("WebSocket connect timeout")),
    };
    eprintln!("connected");

    // Extract PCM and send in chunks
    let (pcm, rate, ch, bps) = extract_linear_pcm_from_payload(payload)?;
    let sample_bytes = bytes_per_sample(bps);
    let (chunk_ms_val, chunk_bytes) = ws_chunk_bytes(chunk_ms, rate, ch, sample_bytes);

    let total_audio_ms =
        (pcm.len() as f64 / (rate as f64 * ch as f64 * sample_bytes as f64)) * 1000.0;
    eprintln!(
        "[wss] Streaming {:.1}s of audio...",
        total_audio_ms / 1000.0
    );

    let mut sent = 0usize;
    let start_time = std::time::Instant::now();
    let mut last_progress = 0usize;
    // Pace at Nx realtime (--rtf controls factor, default 10x)
    let pace_factor = if rtf > 0 { 1000 / rtf } else { 100 };
    let frame_interval = tokio::time::Duration::from_micros((chunk_ms_val as u64) * pace_factor);
    let mut next_due = std::time::Instant::now();

    while sent < pcm.len() {
        let proposed_end = sent.saturating_add(chunk_bytes);
        let end = even_chunk_end(sent, proposed_end, pcm.len(), sample_bytes);
        let slice = &pcm[sent..end];
        ws_stream
            .send(WsMessage::Binary(slice.to_vec()))
            .await
            .with_context(|| "sending WS binary frame")?;
        sent = end;

        // Pace streaming
        next_due += frame_interval;
        let now = std::time::Instant::now();
        if next_due > now {
            tokio::time::sleep(next_due - now).await;
        }

        // Print progress every 10%
        let progress_pct = (sent * 100) / pcm.len();
        if progress_pct / 10 > last_progress / 10 {
            let elapsed = start_time.elapsed().as_secs_f64();
            let audio_sent_s = sent as f64 / (rate as f64 * ch as f64 * sample_bytes as f64);
            eprint!(
                "\r[wss] Sent {:.0}% ({:.1}s audio in {:.1}s)   ",
                progress_pct, audio_sent_s, elapsed
            );
            last_progress = progress_pct;
        }
    }
    let send_elapsed = start_time.elapsed();
    eprintln!(
        "\r[wss] Sent 100% ({:.1}s audio in {:.1}s, {:.1}x realtime)   ",
        total_audio_ms / 1000.0,
        send_elapsed.as_secs_f64(),
        total_audio_ms / 1000.0 / send_elapsed.as_secs_f64()
    );

    // Request finalization - send proper CloseStream message
    ws_stream
        .send(WsMessage::Text("{\"type\":\"CloseStream\"}".into()))
        .await
        .ok();
    eprintln!("[wss-debug] Sent CloseStream, waiting for final results...");
    // Key: i=interim F=final S=speech_final f=from_finalize |=has_speakers w=words
    eprint!("[wss-stream] ");
    let _ = std::io::Write::flush(&mut std::io::stderr());

    // Collect response
    // Longer timeout needed since we send audio faster than realtime - server needs time to diarize
    let mut final_segs: Vec<String> = Vec::new();
    let mut last_json: serde_json::Value = serde_json::Value::Null;
    // Aggregate all words from all final Results (streaming returns segmented results)
    let mut all_words: Vec<serde_json::Value> = Vec::new();
    let req_start = std::time::Instant::now();
    let receive_deadline_ms: u64 = 30000; // 30s to allow for diarization processing
    let mut last_msg_ms = 0u64;

    loop {
        let now_ms = req_start.elapsed().as_millis() as u64;
        if now_ms.saturating_sub(last_msg_ms) >= receive_deadline_ms {
            eprintln!(
                "[wss-debug] Breaking due to receive deadline ({}ms since last msg)",
                now_ms.saturating_sub(last_msg_ms)
            );
            break;
        }

        let maybe_msg = timeout(Duration::from_millis(250), ws_stream.next()).await;
        let opt = match maybe_msg {
            Ok(x) => x,
            Err(_) => None,
        };
        let Some(msg) = opt else { continue };

        match msg {
            Ok(WsMessage::Text(txt)) => {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                    let ty = v.get("type").and_then(|x| x.as_str()).unwrap_or("");
                    eprintln!("[wss-debug] Received message type: {}", ty);
                    last_json = v.clone();

                    if ty == "Results" {
                        let is_final = v.get("is_final").and_then(|x| x.as_bool()).unwrap_or(false);
                        let speech_final = v
                            .get("speech_final")
                            .and_then(|x| x.as_bool())
                            .unwrap_or(false);
                        let from_finalize = v
                            .get("from_finalize")
                            .and_then(|x| x.as_bool())
                            .unwrap_or(false);

                        // Aggregate words from all final Results (streaming returns segmented results)
                        let (word_count, words_with_speakers) = if is_final || from_finalize {
                            if let Some(words_arr) = v
                                .get("channel")
                                .and_then(|c| c.get("alternatives"))
                                .and_then(|a| a.get(0))
                                .and_then(|a0| a0.get("words"))
                                .and_then(|w| w.as_array())
                            {
                                let wc = words_arr.len();
                                let ws = words_arr
                                    .iter()
                                    .filter(|w| w.get("speaker").is_some())
                                    .count();
                                // Add all words to aggregated collection
                                all_words.extend(words_arr.iter().cloned());
                                (wc, ws)
                            } else {
                                (0, 0)
                            }
                        } else {
                            (0, 0)
                        };

                        // Compact indicator: i=interim F=final S=speech_final f=from_finalize |=has_speakers
                        let mut indicator = String::new();
                        if from_finalize {
                            indicator.push('f');
                        } else if is_final {
                            indicator.push('F');
                        } else if speech_final {
                            indicator.push('S');
                        } else {
                            indicator.push('i');
                        }
                        if words_with_speakers > 0 {
                            indicator.push_str(&format!("|{}w", words_with_speakers));
                        } else if word_count > 0 {
                            indicator.push_str(&format!("({}w)", word_count));
                        }
                        eprint!("{} ", indicator);
                        let _ = std::io::Write::flush(&mut std::io::stderr());

                        if let Some(t) = v
                            .get("channel")
                            .and_then(|c| c.get("alternatives"))
                            .and_then(|a| a.get(0))
                            .and_then(|a0| a0.get("transcript"))
                            .and_then(|t| t.as_str())
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                        {
                            if is_final || from_finalize {
                                append_final_transcript_segment(&mut final_segs, t);
                            }
                        }

                        // Don't break early - keep collecting until connection closes
                        // The comprehensive final result with all words comes last
                        last_msg_ms = now_ms;
                    } else if ty == "Error" {
                        let msg = v
                            .get("error")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string();
                        let _ = ws_stream.close(None).await;
                        return Err(anyhow!("WebSocket error: {}", msg));
                    } else {
                        last_msg_ms = now_ms;
                    }
                }
            }
            Ok(WsMessage::Close(_)) => {
                eprintln!(); // End the indicator line
                eprintln!("[wss-debug] Received Close frame");
                break;
            }
            Ok(_) => {}
            Err(e) => {
                let _ = ws_stream.close(None).await;
                return Err(anyhow!("WebSocket receive error: {}", e));
            }
        }
    }

    eprintln!(); // End indicator line if not ended by Close frame
    let _ = ws_stream.close(None).await;

    let assembled = final_segs.join(" ").trim().to_string();

    // Build aggregated JSON with all words from streaming results
    let words_with_speakers = all_words
        .iter()
        .filter(|w| w.get("speaker").is_some())
        .count();
    let validation_json = if !all_words.is_empty() {
        eprintln!(
            "[wss-debug] Final: {} words total, {} with speakers",
            all_words.len(),
            words_with_speakers
        );
        // Build a Results-like JSON structure with all aggregated words
        serde_json::json!({
            "type": "Results",
            "channel": {
                "alternatives": [{
                    "transcript": assembled.clone(),
                    "words": all_words
                }]
            },
            "is_final": true,
            "from_finalize": true
        })
    } else {
        eprintln!("[wss-debug] Final: no words aggregated, using last_json");
        last_json
    };
    Ok((true, assembled, validation_json))
}

async fn send_once_ws(
    url: &str,
    bearer: Option<&str>,
    user_agent: Option<&str>,
    payload: &AudioPayload,
    expected_label: Option<&str>,
    chunk_ms: Option<u64>,
    rolling: Option<Arc<RollingMetrics>>,
    verbose: bool,
    pretty: bool,
    diarize: bool,
) -> Result<(
    SendOutcome,
    Option<FailDetail>,
    Option<usize>,
    Vec<u64>,
    Option<String>,
    ReqLogValidation,
    Option<u64>,
    Option<String>,               // backend_label (always None for WebSocket)
    Option<Vec<DiarizedSegment>>, // diarized segments
    Option<Vec<TimedWord>>,       // timed words if available
)> {
    use tracing::info;
    if verbose {
        println!(
            "WS Sending {} ({} bytes)",
            payload.name,
            payload.bytes.len()
        );
    }
    let req_log_meta = ReqLogValidation {
        input_format: infer_format_from_payload(payload),
        file_duration_ms: None,
    };
    let req_start = Instant::now();
    let mut first_byte_ms: Option<u64> = None;
    let final_url = url_with_payload_hints(url, payload).unwrap_or_else(|_| url.to_string());
    let ws_url = to_ws_url(&final_url)?;

    // Build connector for WSS with insecure TLS (None for ws://)
    let connector = build_ws_connector(&ws_url);
    let use_insecure_wss = ws_url.starts_with("wss://") && connector.is_some();

    // Build client request to set Authorization header (optional for server)
    let mut request = ws_url
        .into_client_request()
        .with_context(|| "building WS request")?;
    {
        let headers = request.headers_mut();
        if let Some(auth) = format_authorization_header(bearer) {
            if let Ok(val) = auth.parse() {
                headers.insert("Authorization", val);
            }
        }
        if let Some(ua) = user_agent {
            if let Ok(val) = ua.parse() {
                headers.insert("User-Agent", val);
            }
        }
    }
    let (mut ws_stream, _resp) = if use_insecure_wss {
        connect_async_tls_with_config(request, None, false, connector)
            .await
            .with_context(|| "connecting WS")?
    } else {
        connect_async(request)
            .await
            .with_context(|| "connecting WS")?
    };

    // Prepare PCM
    let (pcm, rate, ch, bps) = extract_linear_pcm_from_payload(payload)?;
    if !(rate == LINEAR_PCM_RATE && ch == 1 && bps == 16) && verbose {
        println!(
            "[WS] Non-16k/mono/16b payload ({} Hz, {} ch, {} bps); streaming anyway with 16k/mono/16b pacing and even byte chunks.",
            rate, ch, bps
        );
    }
    let sample_bytes = bytes_per_sample(bps);
    let (chunk_ms_val, chunk_bytes) = ws_chunk_bytes(chunk_ms, rate, ch, sample_bytes);
    if chunk_bytes >= pcm.len() {
        if verbose {
            println!(
                "[WS] Note: chunk_ms={}ms yields {} bytes/frame, >= total PCM {} bytes; sending as a single frame. Use smaller --chunk-ms (e.g., 20–40) for incremental streaming.",
                chunk_ms_val,
                chunk_bytes,
                pcm.len()
            );
        }
    }
    // Send PCM in chunks (no pacing)
    let mut sent = 0usize;
    while sent < pcm.len() {
        let proposed_end = sent.saturating_add(chunk_bytes);
        let end = even_chunk_end(sent, proposed_end, pcm.len(), sample_bytes);
        let slice = &pcm[sent..end];
        info!(
            "ws_send_chunk payload={} bytes={} start={} end={} total={}",
            payload.name,
            slice.len(),
            sent,
            end,
            pcm.len()
        );
        ws_stream
            .send(WsMessage::Binary(slice.to_vec()))
            .await
            .with_context(|| "sending WS binary frame")?;
        sent = end;
    }
    // Request graceful finalization immediately after audio is sent
    ws_stream
        .send(WsMessage::Text("{\"type\":\"CloseStream\"}".into()))
        .await
        .ok();
    // Receive messages until server closes or a timeout elapses
    let mut final_segs: Vec<String> = Vec::new();
    let mut last_interim: Option<String> = None;
    let mut part_times_ms: Vec<u64> = Vec::new();
    let mut diarized_segments: Option<Vec<DiarizedSegment>> = None;
    let mut timed_words: Vec<TimedWord> = Vec::new();
    // Allow up to this much total quiet time after last message
    let receive_deadline_ms: u64 = 2000;
    let mut last_msg_ms = req_start.elapsed().as_millis() as u64;
    loop {
        // Break if we've been quiet for too long
        let now_ms = req_start.elapsed().as_millis() as u64;
        if now_ms.saturating_sub(last_msg_ms) >= receive_deadline_ms {
            break;
        }
        // Poll next message with a short timeout
        use tokio::time::{Duration, timeout};
        let maybe_msg = timeout(Duration::from_millis(250), ws_stream.next()).await;
        let opt = match maybe_msg {
            Ok(x) => x,
            Err(_) => None, // no message within 250ms; continue to check deadline
        };
        let Some(msg) = opt else { continue };
        match msg {
            Ok(WsMessage::Text(txt)) => {
                if verbose {
                    if pretty {
                        if let Some(pretty_txt) = maybe_pretty_json(&txt) {
                            println!("ws text (pretty):\n{}", pretty_txt);
                        } else {
                            println!("ws text: {}", txt);
                        }
                    } else {
                        println!("ws text: {}", txt);
                    }
                }
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                    let ty = v.get("type").and_then(|x| x.as_str()).unwrap_or("");
                    if ty == "Results" {
                        let is_final = v.get("is_final").and_then(|x| x.as_bool()).unwrap_or(false);
                        let speech_final = v
                            .get("speech_final")
                            .and_then(|x| x.as_bool())
                            .unwrap_or(false);
                        let from_finalize = v
                            .get("from_finalize")
                            .and_then(|x| x.as_bool())
                            .unwrap_or(false);
                        let is_text_final = is_final || from_finalize;
                        let transcript_opt = v
                            .get("channel")
                            .and_then(|c| c.get("alternatives"))
                            .and_then(|a| a.get(0))
                            .and_then(|a0| a0.get("transcript"))
                            .and_then(|t| t.as_str())
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty());
                        let ms_since = req_start.elapsed().as_millis() as u64;
                        first_byte_ms.get_or_insert(ms_since);
                        part_times_ms.push(ms_since);
                        if verbose {
                            if let Some(ref t) = transcript_opt {
                                println!(
                                    "ws part (+{} ms) final={} speech_final={} from_finalize={} idx=1/1: {}",
                                    ms_since, is_final, speech_final, from_finalize, t
                                );
                            } else {
                                println!(
                                    "ws part (+{} ms) final={} speech_final={} from_finalize={} idx=1/1",
                                    ms_since, is_final, speech_final, from_finalize
                                );
                            }
                        }
                        if let Some(t) = transcript_opt.clone() {
                            // Only track interim when NOT final - we want the last partial before final
                            if !is_text_final {
                                let replace = last_interim
                                    .as_ref()
                                    .map(|prev| t.len() >= prev.len())
                                    .unwrap_or(true);
                                if replace {
                                    last_interim = Some(t.clone());
                                }
                            }
                            if is_text_final {
                                append_final_transcript_segment(&mut final_segs, t);
                            }
                        }
                        last_msg_ms = ms_since;
                        if diarize {
                            let segs = extract_diarized_segments(&v);
                            if !segs.is_empty() && (is_text_final || diarized_segments.is_none()) {
                                diarized_segments = Some(segs);
                            }
                            let words = timed_words_from_value(&v);
                            if !words.is_empty() {
                                if is_text_final || timed_words.is_empty() {
                                    timed_words = words;
                                } else {
                                    timed_words.extend(words);
                                }
                            }
                        }
                    } else if ty == "Error" {
                        let msg = v
                            .get("error")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string();
                        return Ok((
                            SendOutcome::Fail,
                            Some(FailDetail {
                                status: None,
                                message: Some(msg),
                                body_preview: None,
                                response_headers: Vec::new(),
                            }),
                            None,
                            part_times_ms,
                            None,
                            req_log_meta.clone(),
                            Some(
                                first_byte_ms
                                    .unwrap_or_else(|| req_start.elapsed().as_millis() as u64),
                            ),
                            None, // backend_label (WebSocket)
                            None, // no diarization on error
                            None, // no timed words on error
                        ));
                    } else {
                        // Metadata or other events
                        let ms_since = req_start.elapsed().as_millis() as u64;
                        first_byte_ms.get_or_insert(ms_since);
                        part_times_ms.push(ms_since);
                        last_msg_ms = ms_since;
                    }
                }
            }
            Ok(WsMessage::Close(_)) => {
                break;
            }
            Ok(WsMessage::Binary(_)) => { /* ignore */ }
            Ok(_) => {}
            Err(e) => {
                return Ok((
                    SendOutcome::Fail,
                    Some(FailDetail {
                        status: None,
                        message: Some(e.to_string()),
                        body_preview: None,
                        response_headers: Vec::new(),
                    }),
                    None,
                    part_times_ms,
                    None,
                    req_log_meta.clone(),
                    Some(first_byte_ms.unwrap_or_else(|| req_start.elapsed().as_millis() as u64)),
                    None, // backend_label (WebSocket)
                    None, // no diarization on error
                    None, // no timed words on error
                ));
            }
        }
    }
    // Connection should be closing server-side after finalize; ask for close to avoid lingering
    let _ = ws_stream.close(None).await;

    // Final assembled transcript
    let assembled_final = final_segs.join(" ").trim().to_string();
    let interim_best = last_interim.unwrap_or_default();
    let mut assembled =
        if !assembled_final.is_empty() && assembled_final.len() >= interim_best.len() {
            assembled_final
        } else {
            interim_best
        };
    if diarize {
        if let Some(segs) = diarized_segments.as_ref() {
            if assembled.is_empty() {
                if let Some(flat) = diarized_plain_text(segs) {
                    assembled = flat;
                }
            }
        }
    }
    if assembled.is_empty() {
        println!("final transcript ({}): <empty>", payload.name);
    } else {
        println!("final transcript ({}): {}", payload.name, assembled);
    }
    // Compute edit distance if expected provided
    let mut dist_opt: Option<usize> = None;
    if let Some(expected) = expected_label {
        let norm = Normalizer::default();
        let ne = norm.normalize_all(expected);
        let na = norm.normalize_all(&assembled);
        if !ne.is_empty() || !na.is_empty() {
            dist_opt = Some(strsim::levenshtein(&ne, &na));
        }
    }
    if diarize {
        if let Some(segs) = diarized_segments.as_ref() {
            if let Some(block) = format_diarized_segments(segs) {
                println!("diarized transcript ({}):\n{}", payload.name, block);
            }
        }
    }
    let client_complete_ms = req_start.elapsed().as_millis() as f64;
    info!(
        "event=instant outcome=ok_ws client_complete_ms={:.6} rtt_ms={:.6}",
        client_complete_ms, client_complete_ms
    );
    if let Some(roll) = rolling {
        roll.record(Sample {
            at: Instant::now(),
            client_complete_ms: Some(client_complete_ms),
            audio_ms: Some(payload.duration_ms as f64),
            api_total_ms: None,
            gpu_ms: None,
            total_ms: None,
            stage_body_ms: None,
            stage_queue_ms: None,
            stage_decode_ms: None,
            stage_infer_ms: None,
        })
        .await;
    }
    Ok((
        SendOutcome::Ok,
        None,
        dist_opt,
        part_times_ms,
        Some(assembled),
        req_log_meta,
        Some(first_byte_ms.unwrap_or_else(|| req_start.elapsed().as_millis() as u64)),
        None,              // backend_label (WebSocket)
        diarized_segments, // include diarization if available
        if diarize { Some(timed_words) } else { None },
    ))
}

// Persistent WebSocket session: stream clips back-to-back at real-time cadence
// and finalize after each clip without closing the connection. Updates rolling
// metrics via `rolling` and returns only when `done` is set by the caller.
async fn ws_session_worker(
    url: &str,
    bearer: Option<&str>,
    user_agent: Option<&str>,
    payloads: Arc<Vec<AudioPayload>>,
    expected_labels: bool,
    chunk_ms: Option<u64>,
    rtf: u64,
    rolling: Arc<RollingMetrics>,
    // Stage-wide counters/controls
    t0: Instant,
    target: usize,
    benchmark: bool,
    done: Arc<AtomicBool>,
    completed: Arc<AtomicUsize>,
    ok: Arc<AtomicUsize>,
    fail: Arc<AtomicUsize>,
    audio_ms_sum: Arc<AtomicU64>,
    latency_sum_ms: Arc<AtomicU64>,
    latency_min_ms: Arc<AtomicU64>,
    latency_max_ms: Arc<AtomicU64>,
    parts_count: Arc<AtomicU64>,
    parts_sum_ms: Arc<AtomicU64>,
    parts_min_ms: Arc<AtomicU64>,
    parts_max_ms: Arc<AtomicU64>,
    edit_sum: Arc<AtomicU64>,
    edit_count: Arc<AtomicU64>,
    error_counts: Arc<tokio::sync::Mutex<HashMap<String, usize>>>,
    failure_log: Arc<tokio::sync::Mutex<Vec<String>>>,
    window_started: Arc<AtomicBool>,
    window_start_ms_since: Arc<AtomicU64>,
    // Window aggregation (WS only)
    window_ms: u64,
    window_edit_sum: Arc<AtomicU64>,
    window_edit_count: Arc<AtomicU64>,
    order_index: Option<Arc<AtomicUsize>>,
    // IO issue event sink (for summary)
    io_issues: Arc<tokio::sync::Mutex<Vec<IoIssueEvent>>>,
    duration_tracker: Option<Arc<DurationDeltaTracker>>,
    format_tracker: FormatOutcomeTracker,
    verbose: bool,
    pretty: bool,
    diarize: bool,
    chart_recorder: Option<Arc<ChartRecorder>>,
    diarized_collector: Arc<tokio::sync::Mutex<Vec<DiarizedSegment>>>,
    transcript_detail_collector: TranscriptDetailCollector,
) {
    use tracing::info;
    let base_ws_url = if let Some(first) = payloads.get(0) {
        url_with_payload_hints(url, first).unwrap_or_else(|_| url.to_string())
    } else {
        url.to_string()
    };
    let ws_url = match to_ws_url(&base_ws_url) {
        Ok(s) => s,
        Err(_) => return,
    };

    struct PendingUtterance {
        payload: AudioPayload,
        req_start: Instant,
        last_progress_ms: u64,
        clip_idx: Option<usize>,
        clip_total: usize,
    }

    struct ActiveUtterance {
        payload: AudioPayload,
        req_start: Instant,
        part_times_ms: Vec<u64>,
        last_interim: Option<String>,
        final_segs: Vec<String>,
        saw_final: bool,
        last_msg_ms: u64,
        clip_idx: Option<usize>,
        clip_total: usize,
        diarized_segments: Option<Vec<DiarizedSegment>>,
        req_log_meta: ReqLogValidation,
    }

    impl ActiveUtterance {
        fn from_pending(p: PendingUtterance) -> Self {
            let req_log_meta = ReqLogValidation {
                input_format: infer_format_from_payload(&p.payload),
                file_duration_ms: None,
            };
            Self {
                payload: p.payload,
                req_start: p.req_start,
                part_times_ms: Vec::new(),
                last_interim: None,
                final_segs: Vec::new(),
                saw_final: false,
                last_msg_ms: p.last_progress_ms,
                clip_idx: p.clip_idx,
                clip_total: p.clip_total,
                diarized_segments: None,
                req_log_meta,
            }
        }
    }

    fn fmt_idx(idx: Option<usize>, total: usize) -> String {
        match idx {
            Some(i) => format!("{}/{}", i + 1, total),
            None => format!("-/{}", total),
        }
    }

    // Build client request with headers
    let mut request = match ws_url.clone().into_client_request() {
        Ok(r) => r,
        Err(_) => return,
    };
    {
        let headers = request.headers_mut();
        if let Some(auth) = format_authorization_header(bearer) {
            if let Ok(val) = auth.parse() {
                headers.insert("Authorization", val);
            }
        }
        if let Some(ua) = user_agent {
            if let Ok(val) = ua.parse() {
                headers.insert("User-Agent", val);
            }
        }
    }
    // Build connector for WSS with insecure TLS (None for ws://)
    let connector = build_ws_connector(&ws_url);
    let use_insecure_wss = ws_url.starts_with("wss://") && connector.is_some();
    let (ws_stream, _resp) = match if use_insecure_wss {
        connect_async_tls_with_config(request, None, false, connector).await
    } else {
        connect_async(request).await
    } {
        Ok(x) => x,
        Err(e) => {
            eprintln!("WS connect failed: {}", e);
            if !window_started.swap(true, Ordering::Relaxed) {
                let ms_since = Instant::now().duration_since(t0).as_millis() as u64;
                window_start_ms_since.store(ms_since, Ordering::Relaxed);
            }
            fail.fetch_add(1, Ordering::Relaxed);
            let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
            let msg = e.to_string();
            {
                let mut map = error_counts.lock().await;
                let key = format!("ws_connect_error: {}", msg);
                *map.entry(key).or_insert(0) += 1;
            }
            {
                let line = format!("FAIL ws_connect msg={}", msg);
                let mut log = failure_log.lock().await;
                log.push(line);
                if log.len() > 100 {
                    let drop = log.len() - 100;
                    log.drain(0..drop);
                }
            }
            done.store(true, Ordering::Relaxed);
            return;
        }
    };

    let (mut ws_write, ws_read) = ws_stream.split();
    let (inflight_tx, inflight_rx) = tokio::sync::mpsc::unbounded_channel::<PendingUtterance>();
    let utts_in_session = Arc::new(AtomicU64::new(0));

    let receiver = tokio::spawn({
        let rolling = rolling.clone();
        let latency_sum_ms = latency_sum_ms.clone();
        let latency_min_ms = latency_min_ms.clone();
        let latency_max_ms = latency_max_ms.clone();
        let parts_count = parts_count.clone();
        let parts_sum_ms = parts_sum_ms.clone();
        let parts_min_ms = parts_min_ms.clone();
        let parts_max_ms = parts_max_ms.clone();
        let edit_sum = edit_sum.clone();
        let edit_count = edit_count.clone();
        let ok = ok.clone();
        let fail = fail.clone();
        let completed = completed.clone();
        let audio_ms_sum = audio_ms_sum.clone();
        let window_edit_sum = window_edit_sum.clone();
        let window_edit_count = window_edit_count.clone();
        let window_started = window_started.clone();
        let window_start_ms_since = window_start_ms_since.clone();
        let mut ws_read = ws_read;
        let mut inflight_rx = inflight_rx;
        let window_ms = window_ms;
        let expected_labels = expected_labels;
        let error_counts = error_counts.clone();
        let failure_log = failure_log.clone();
        let t0 = t0;
        let verbose = verbose;
        let pretty = pretty;
        let diarize = diarize;
        let utts_in_session = utts_in_session.clone();
        let format_tracker = format_tracker.clone();
        let chart_recorder = chart_recorder.clone();
        let diarized_collector = diarized_collector.clone();
        let duration_tracker = duration_tracker.clone();

        async move {
            let receive_deadline_ms: u64 = 10_000;
            let final_idle_ms: u64 = 2_000;
            let mut inflight: VecDeque<ActiveUtterance> = VecDeque::new();
            let mut agg_exp_norm = String::new();
            let mut agg_rec_norm = String::new();
            let mut agg_audio_ms: u64 = 0;
            let mut starts_closed = false;
            let mut ws_closed = false;
            // For streaming: track accumulated expected, transcript, and interim results
            let mut stream_accumulated_expected = String::new();
            let mut stream_expected_parts: Vec<String> = Vec::new();
            let mut stream_last_transcript = String::new();
            let mut stream_accumulated_interim = String::new();
            let mut stream_file_names: Vec<String> = Vec::new();
            // Track timing for each server-finalized segment (wall clock from session start)
            let mut stream_segment_timings_ms: Vec<u64> = Vec::new();
            // Track ALL interim result timestamps (wall clock from session start)
            let mut stream_interim_timings_ms: Vec<u64> = Vec::new();
            // Track (text, timestamp_ms, is_final) for building timed transcript
            let mut stream_timed_results: Vec<(String, u64, bool)> = Vec::new();
            // Track word-level timestamps from all final results
            let mut stream_timed_words: Vec<TimedWord> = Vec::new();
            let session_start = Instant::now();

            async fn process_success(
                mut active: ActiveUtterance,
                expected_labels: bool,
                rolling: &Arc<RollingMetrics>,
                window_started: &Arc<AtomicBool>,
                window_start_ms_since: &Arc<AtomicU64>,
                t0: Instant,
                latency_sum_ms: &Arc<AtomicU64>,
                latency_min_ms: &Arc<AtomicU64>,
                latency_max_ms: &Arc<AtomicU64>,
                parts_count: &Arc<AtomicU64>,
                parts_sum_ms: &Arc<AtomicU64>,
                parts_min_ms: &Arc<AtomicU64>,
                parts_max_ms: &Arc<AtomicU64>,
                _edit_sum: &Arc<AtomicU64>,
                _edit_count: &Arc<AtomicU64>,
                window_edit_sum: &Arc<AtomicU64>,
                window_edit_count: &Arc<AtomicU64>,
                window_ms: u64,
                ok: &Arc<AtomicUsize>,
                completed: &Arc<AtomicUsize>,
                audio_ms_sum: &Arc<AtomicU64>,
                utts_in_session: &Arc<AtomicU64>,
                agg_exp_norm: &mut String,
                agg_rec_norm: &mut String,
                agg_audio_ms: &mut u64,
                diarize: bool,
                diarized_collector: &Arc<tokio::sync::Mutex<Vec<DiarizedSegment>>>,
                format_tracker: &FormatOutcomeTracker,
                chart_recorder: Option<Arc<ChartRecorder>>,
                duration_tracker: &Option<Arc<DurationDeltaTracker>>,
                _error_counts: &Arc<tokio::sync::Mutex<HashMap<String, usize>>>,
                // Streaming aggregates: accumulate expected, transcript, and interim
                stream_accumulated_expected: &mut String,
                stream_expected_parts: &mut Vec<String>,
                stream_last_transcript: &mut String,
                stream_accumulated_interim: &mut String,
                stream_file_names: &mut Vec<String>,
                // Timing for each server-finalized segment
                session_start: Instant,
                stream_segment_timings_ms: &mut Vec<u64>,
            ) {
                // Record wall-clock time when this segment was finalized
                let segment_time_ms = session_start.elapsed().as_millis() as u64;
                stream_segment_timings_ms.push(segment_time_ms);
                let assembled_final = active.final_segs.join(" ").trim().to_string();
                let interim_best = active.last_interim.take().unwrap_or_default();
                // Clone interim_best before potential move for later accumulation
                let interim_for_tracking = interim_best.clone();
                // With interim_results=true, we get both interim AND final messages
                // Final messages are authoritative - only use interim as fallback when no final content
                let mut assembled = if !assembled_final.is_empty() {
                    assembled_final
                } else {
                    interim_best
                };
                if diarize {
                    if let Some(segs) = active.diarized_segments.as_ref() {
                        if assembled.is_empty() {
                            if let Some(flat) = diarized_plain_text(segs) {
                                assembled = flat;
                            }
                        }
                    }
                }
                let idx_str = format!(" idx={}", fmt_idx(active.clip_idx, active.clip_total));
                if assembled.is_empty() {
                    println!(
                        "final transcript ({}{}): <empty>",
                        active.payload.name, idx_str
                    );
                } else {
                    println!(
                        "final transcript ({}{}): {}",
                        active.payload.name, idx_str, assembled
                    );
                }
                let client_complete_ms = active.req_start.elapsed().as_millis() as f64;
                info!(
                    "event=instant outcome=ok_ws client_complete_ms={:.6} rtt_ms={:.6}",
                    client_complete_ms, client_complete_ms
                );
                rolling
                    .record(Sample {
                        at: Instant::now(),
                        client_complete_ms: Some(client_complete_ms),
                        audio_ms: Some(active.payload.duration_ms as f64),
                        api_total_ms: None,
                        gpu_ms: None,
                        total_ms: None,
                        stage_body_ms: None,
                        stage_queue_ms: None,
                        stage_decode_ms: None,
                        stage_infer_ms: None,
                    })
                    .await;

                if !window_started.swap(true, Ordering::Relaxed) {
                    let ms_since = Instant::now().duration_since(t0).as_millis() as u64;
                    window_start_ms_since.store(ms_since, Ordering::Relaxed);
                }
                let req_elapsed = active.req_start.elapsed().as_millis() as u64;
                latency_sum_ms.fetch_add(req_elapsed, Ordering::Relaxed);
                loop {
                    let cur_min = latency_min_ms.load(Ordering::Relaxed);
                    if req_elapsed >= cur_min {
                        break;
                    }
                    if latency_min_ms
                        .compare_exchange(
                            cur_min,
                            req_elapsed,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                    {
                        break;
                    }
                }
                loop {
                    let cur_max = latency_max_ms.load(Ordering::Relaxed);
                    if req_elapsed <= cur_max {
                        break;
                    }
                    if latency_max_ms
                        .compare_exchange(
                            cur_max,
                            req_elapsed,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                    {
                        break;
                    }
                }

                if !active.part_times_ms.is_empty() {
                    for t in active.part_times_ms {
                        parts_count.fetch_add(1, Ordering::Relaxed);
                        parts_sum_ms.fetch_add(t, Ordering::Relaxed);
                        loop {
                            let cur_min = parts_min_ms.load(Ordering::Relaxed);
                            if t >= cur_min {
                                break;
                            }
                            if parts_min_ms
                                .compare_exchange(cur_min, t, Ordering::Relaxed, Ordering::Relaxed)
                                .is_ok()
                            {
                                break;
                            }
                        }
                        loop {
                            let cur_max = parts_max_ms.load(Ordering::Relaxed);
                            if t <= cur_max {
                                break;
                            }
                            if parts_max_ms
                                .compare_exchange(cur_max, t, Ordering::Relaxed, Ordering::Relaxed)
                                .is_ok()
                            {
                                break;
                            }
                        }
                    }
                }

                if expected_labels {
                    if let Some(expected) = active.payload.expected.as_deref() {
                        let norm = Normalizer::default();
                        let ne = norm.normalize_all(expected);
                        let na = norm.normalize_all(&assembled);

                        // For streaming: accumulate both expected and transcript the same way
                        stream_file_names.push(active.payload.name.clone());
                        if !ne.is_empty() {
                            if !stream_accumulated_expected.is_empty() {
                                stream_accumulated_expected.push(' ');
                            }
                            stream_accumulated_expected.push_str(&ne);
                            // Track individual parts for sentence-level highlighting
                            // Use expected_parts if available (merged payload), otherwise use the single expected
                            if !active.payload.expected_parts.is_empty() {
                                for part in &active.payload.expected_parts {
                                    let norm_part = norm.normalize_all(part);
                                    if !norm_part.is_empty() {
                                        stream_expected_parts.push(norm_part);
                                    }
                                }
                            } else {
                                stream_expected_parts.push(ne.clone());
                            }
                        }
                        // Accumulate transcript the same way as expected (don't rely on server accumulation)
                        if !na.is_empty() {
                            if !stream_last_transcript.is_empty() {
                                stream_last_transcript.push(' ');
                            }
                            stream_last_transcript.push_str(&na);
                        }
                        // Accumulate interim results (last interim before final for each segment)
                        let ni = norm.normalize_all(&interim_for_tracking);
                        if !ni.is_empty() {
                            if !stream_accumulated_interim.is_empty() {
                                stream_accumulated_interim.push(' ');
                            }
                            stream_accumulated_interim.push_str(&ni);
                        }

                        // Still track for windowed aggregation (legacy behavior)
                        if !ne.is_empty() || !na.is_empty() {
                            if !ne.is_empty() {
                                if !agg_exp_norm.is_empty() {
                                    agg_exp_norm.push(' ');
                                }
                                agg_exp_norm.push_str(&ne);
                            }
                            if !na.is_empty() {
                                if !agg_rec_norm.is_empty() {
                                    agg_rec_norm.push(' ');
                                }
                                agg_rec_norm.push_str(&na);
                            }
                            *agg_audio_ms = agg_audio_ms.saturating_add(active.payload.duration_ms);
                            if window_ms > 0 && *agg_audio_ms >= window_ms {
                                let wd = strsim::levenshtein(&agg_exp_norm, &agg_rec_norm) as u64;
                                window_edit_sum.fetch_add(wd, Ordering::Relaxed);
                                window_edit_count.fetch_add(1, Ordering::Relaxed);
                                agg_exp_norm.clear();
                                agg_rec_norm.clear();
                                *agg_audio_ms = 0;
                            }
                        }
                    }
                }
                if diarize {
                    if let Some(segs) = active.diarized_segments.as_ref() {
                        if !segs.is_empty() {
                            let mut guard = diarized_collector.lock().await;
                            if guard.is_empty() || segs.len() > guard.len() {
                                *guard = segs.clone();
                            }
                        }
                        if let Some(block) = format_diarized_segments(segs) {
                            println!(
                                "diarized transcript ({}{}):\n{}",
                                active.payload.name, idx_str, block
                            );
                        }
                    }
                }

                if let Some(tracker) = duration_tracker.as_ref() {
                    tracker
                        .record(&active.payload, active.req_log_meta.file_duration_ms)
                        .await;
                }
                let fmt_label = format_label_from_meta(&active.payload, &active.req_log_meta);
                format_tracker
                    .record_success(&fmt_label, !assembled.is_empty())
                    .await;
                if let Some(rec) = chart_recorder.as_ref() {
                    rec.record(
                        req_elapsed,
                        active.payload.duration_ms,
                        active.payload.bytes.len() as u64,
                        true,
                    );
                }
                ok.fetch_add(1, Ordering::Relaxed);
                audio_ms_sum.fetch_add(active.payload.duration_ms, Ordering::Relaxed);
                let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
                utts_in_session.fetch_add(1, Ordering::Relaxed);
            }

            async fn process_failure(
                active: ActiveUtterance,
                reason: String,
                window_started: &Arc<AtomicBool>,
                window_start_ms_since: &Arc<AtomicU64>,
                t0: Instant,
                failure_log: &Arc<tokio::sync::Mutex<Vec<String>>>,
                error_counts: &Arc<tokio::sync::Mutex<HashMap<String, usize>>>,
                completed: &Arc<AtomicUsize>,
                fail: &Arc<AtomicUsize>,
                audio_ms_sum: &Arc<AtomicU64>,
                format_tracker: &FormatOutcomeTracker,
                chart_recorder: Option<Arc<ChartRecorder>>,
            ) {
                if !window_started.swap(true, Ordering::Relaxed) {
                    let ms_since = Instant::now().duration_since(t0).as_millis() as u64;
                    window_start_ms_since.store(ms_since, Ordering::Relaxed);
                }
                let line = format!("FAIL payload={} msg={}", active.payload.name, reason);
                eprintln!("{}", &line);
                {
                    let mut log = failure_log.lock().await;
                    log.push(line);
                    if log.len() > 100 {
                        let drop = log.len() - 100;
                        log.drain(0..drop);
                    }
                }
                {
                    let mut map = error_counts.lock().await;
                    let key = format!("ws_fail: {}", reason);
                    *map.entry(key).or_insert(0) += 1;
                }
                let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
                fail.fetch_add(1, Ordering::Relaxed);
                audio_ms_sum.fetch_add(active.payload.duration_ms, Ordering::Relaxed);
                let fallback_meta = ReqLogValidation {
                    input_format: infer_format_from_payload(&active.payload),
                    file_duration_ms: None,
                };
                let fmt_label = format_label_from_meta(&active.payload, &fallback_meta);
                format_tracker.record_error(&fmt_label).await;
                if let Some(rec) = chart_recorder.as_ref() {
                    let elapsed = active.req_start.elapsed().as_millis() as u64;
                    rec.record(elapsed, 0, active.payload.bytes.len() as u64, false);
                }
            }

            loop {
                while let Ok(p) = inflight_rx.try_recv() {
                    inflight.push_back(ActiveUtterance::from_pending(p));
                }
                if inflight_rx.is_closed() {
                    starts_closed = true;
                }

                let msg_opt =
                    tokio::time::timeout(Duration::from_millis(500), ws_read.next()).await;
                match msg_opt {
                    Ok(Some(Ok(WsMessage::Text(txt)))) => {
                        if let Some(active) = inflight.front_mut() {
                            if verbose {
                                if pretty {
                                    if let Some(pretty_txt) = maybe_pretty_json(&txt) {
                                        println!("ws text (pretty):\n{}", pretty_txt);
                                    } else {
                                        println!("ws text: {}", txt);
                                    }
                                } else {
                                    println!("ws text: {}", txt);
                                }
                            }
                            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                                let ty = v.get("type").and_then(|x| x.as_str()).unwrap_or("");
                                if ty == "Results" {
                                    let is_final = v
                                        .get("is_final")
                                        .and_then(|x| x.as_bool())
                                        .unwrap_or(false);
                                    let speech_final = v
                                        .get("speech_final")
                                        .and_then(|x| x.as_bool())
                                        .unwrap_or(false);
                                    let from_finalize = v
                                        .get("from_finalize")
                                        .and_then(|x| x.as_bool())
                                        .unwrap_or(false);
                                    let is_text_final = is_final || from_finalize;
                                    let transcript_opt = v
                                        .get("channel")
                                        .and_then(|c| c.get("alternatives"))
                                        .and_then(|a| a.get(0))
                                        .and_then(|a0| a0.get("transcript"))
                                        .and_then(|t| t.as_str())
                                        .map(|s| s.trim().to_string())
                                        .filter(|s| !s.is_empty());
                                    let ms_since = active.req_start.elapsed().as_millis() as u64;
                                    active.part_times_ms.push(ms_since);
                                    if is_text_final {
                                        active.saw_final = true;
                                    }
                                    if let Some(t) = transcript_opt.clone() {
                                        if verbose {
                                            let idx_str = format!(
                                                " idx={}",
                                                fmt_idx(active.clip_idx, active.clip_total)
                                            );
                                            println!(
                                                "ws part (+{} ms) final={} speech_final={} from_finalize={}{}: {}",
                                                ms_since,
                                                is_final,
                                                speech_final,
                                                from_finalize,
                                                idx_str,
                                                t
                                            );
                                        }
                                        // Only track interim when NOT final - we want the last partial before final
                                        let result_time_ms =
                                            session_start.elapsed().as_millis() as u64;
                                        if !is_text_final {
                                            // Record timestamp for this interim result
                                            stream_interim_timings_ms.push(result_time_ms);
                                            // Record text+timing for timed transcript
                                            stream_timed_results.push((
                                                t.clone(),
                                                result_time_ms,
                                                false,
                                            ));
                                            let replace = active
                                                .last_interim
                                                .as_ref()
                                                .map(|prev| t.len() >= prev.len())
                                                .unwrap_or(true);
                                            if replace {
                                                active.last_interim = Some(t.clone());
                                            }
                                        } else {
                                            // Record text+timing for final
                                            stream_timed_results.push((
                                                t.clone(),
                                                result_time_ms,
                                                true,
                                            ));
                                            // Extract word-level timestamps from this final result
                                            let words = timed_words_from_value(&v);
                                            stream_timed_words.extend(words);
                                            append_final_transcript_segment(
                                                &mut active.final_segs,
                                                t,
                                            );
                                        }
                                    } else if verbose {
                                        let idx_str = format!(
                                            " idx={}",
                                            fmt_idx(active.clip_idx, active.clip_total)
                                        );
                                        println!(
                                            "ws part (+{} ms) final={} speech_final={} from_finalize={}{}",
                                            ms_since,
                                            is_final,
                                            speech_final,
                                            from_finalize,
                                            idx_str
                                        );
                                    }
                                    active.last_msg_ms = ms_since;
                                    if diarize {
                                        let segs = extract_diarized_segments(&v);
                                        if !segs.is_empty()
                                            && (is_text_final || active.diarized_segments.is_none())
                                        {
                                            active.diarized_segments = Some(segs);
                                        }
                                    }
                                    // In persistent WS mode we track one merged in-flight session.
                                    // Only finalize/pop after all payload starts are closed.
                                    let is_session_final =
                                        starts_closed && (from_finalize || is_final);
                                    if is_session_final {
                                        // Pop session once complete - transcript was appended above.
                                        let mut finished = inflight.pop_front().unwrap();
                                        finished.last_msg_ms = ms_since;
                                        process_success(
                                            finished,
                                            expected_labels,
                                            &rolling,
                                            &window_started,
                                            &window_start_ms_since,
                                            t0,
                                            &latency_sum_ms,
                                            &latency_min_ms,
                                            &latency_max_ms,
                                            &parts_count,
                                            &parts_sum_ms,
                                            &parts_min_ms,
                                            &parts_max_ms,
                                            &edit_sum,
                                            &edit_count,
                                            &window_edit_sum,
                                            &window_edit_count,
                                            window_ms,
                                            &ok,
                                            &completed,
                                            &audio_ms_sum,
                                            &utts_in_session,
                                            &mut agg_exp_norm,
                                            &mut agg_rec_norm,
                                            &mut agg_audio_ms,
                                            diarize,
                                            &diarized_collector,
                                            &format_tracker,
                                            chart_recorder.clone(),
                                            &duration_tracker,
                                            &error_counts,
                                            &mut stream_accumulated_expected,
                                            &mut stream_expected_parts,
                                            &mut stream_last_transcript,
                                            &mut stream_accumulated_interim,
                                            &mut stream_file_names,
                                            session_start,
                                            &mut stream_segment_timings_ms,
                                        )
                                        .await;
                                        // If all audio sent and we got a final, we're done - drain remaining
                                        if starts_closed {
                                            break;
                                        }
                                        continue;
                                    }
                                } else if ty == "Error" {
                                    let msg = v
                                        .get("error")
                                        .and_then(|x| x.as_str())
                                        .unwrap_or("")
                                        .to_string();
                                    if let Some(failed) = inflight.pop_front() {
                                        process_failure(
                                            failed,
                                            msg,
                                            &window_started,
                                            &window_start_ms_since,
                                            t0,
                                            &failure_log,
                                            &error_counts,
                                            &completed,
                                            &fail,
                                            &audio_ms_sum,
                                            &format_tracker,
                                            chart_recorder.clone(),
                                        )
                                        .await;
                                    }
                                    continue;
                                } else {
                                    let ms_since = active.req_start.elapsed().as_millis() as u64;
                                    active.last_msg_ms = ms_since;
                                }
                            }
                        }
                    }
                    Ok(Some(Ok(WsMessage::Close(_)))) => {
                        ws_closed = true;
                        break;
                    }
                    Ok(Some(Ok(WsMessage::Binary(_)))) => {}
                    Ok(Some(Ok(_))) => {}
                    Ok(Some(Err(e))) => {
                        let msg = e.to_string();
                        if let Some(failed) = inflight.pop_front() {
                            process_failure(
                                failed,
                                format!("ws_recv_error: {}", msg),
                                &window_started,
                                &window_start_ms_since,
                                t0,
                                &failure_log,
                                &error_counts,
                                &completed,
                                &fail,
                                &audio_ms_sum,
                                &format_tracker,
                                chart_recorder.clone(),
                            )
                            .await;
                        }
                        ws_closed = true;
                        break;
                    }
                    Ok(None) => {
                        ws_closed = true;
                        break;
                    }
                    Err(_) => {}
                }

                if let Some(front) = inflight.front() {
                    if starts_closed {
                        let elapsed = front.req_start.elapsed().as_millis() as u64;
                        let idle_limit = if front.saw_final {
                            final_idle_ms
                        } else {
                            receive_deadline_ms
                        };
                        if elapsed.saturating_sub(front.last_msg_ms) >= idle_limit {
                            let finished = inflight.pop_front().unwrap();
                            process_success(
                                finished,
                                expected_labels,
                                &rolling,
                                &window_started,
                                &window_start_ms_since,
                                t0,
                                &latency_sum_ms,
                                &latency_min_ms,
                                &latency_max_ms,
                                &parts_count,
                                &parts_sum_ms,
                                &parts_min_ms,
                                &parts_max_ms,
                                &edit_sum,
                                &edit_count,
                                &window_edit_sum,
                                &window_edit_count,
                                window_ms,
                                &ok,
                                &completed,
                                &audio_ms_sum,
                                &utts_in_session,
                                &mut agg_exp_norm,
                                &mut agg_rec_norm,
                                &mut agg_audio_ms,
                                diarize,
                                &diarized_collector,
                                &format_tracker,
                                chart_recorder.clone(),
                                &duration_tracker,
                                &error_counts,
                                &mut stream_accumulated_expected,
                                &mut stream_expected_parts,
                                &mut stream_last_transcript,
                                &mut stream_accumulated_interim,
                                &mut stream_file_names,
                                session_start,
                                &mut stream_segment_timings_ms,
                            )
                            .await;
                            continue;
                        }
                    }
                }

                if inflight.is_empty() && starts_closed {
                    break;
                }
            }

            if ws_closed {
                while let Some(f) = inflight.pop_front() {
                    process_success(
                        f,
                        expected_labels,
                        &rolling,
                        &window_started,
                        &window_start_ms_since,
                        t0,
                        &latency_sum_ms,
                        &latency_min_ms,
                        &latency_max_ms,
                        &parts_count,
                        &parts_sum_ms,
                        &parts_min_ms,
                        &parts_max_ms,
                        &edit_sum,
                        &edit_count,
                        &window_edit_sum,
                        &window_edit_count,
                        window_ms,
                        &ok,
                        &completed,
                        &audio_ms_sum,
                        &utts_in_session,
                        &mut agg_exp_norm,
                        &mut agg_rec_norm,
                        &mut agg_audio_ms,
                        diarize,
                        &diarized_collector,
                        &format_tracker,
                        chart_recorder.clone(),
                        &duration_tracker,
                        &error_counts,
                        &mut stream_accumulated_expected,
                        &mut stream_expected_parts,
                        &mut stream_last_transcript,
                        &mut stream_accumulated_interim,
                        &mut stream_file_names,
                        session_start,
                        &mut stream_segment_timings_ms,
                    )
                    .await;
                }
            }

            // Compute final edit distance for streaming session
            // Compare accumulated expected (all files concatenated) vs last transcript (server accumulates)
            if !stream_accumulated_expected.is_empty() || !stream_last_transcript.is_empty() {
                let d = strsim::levenshtein(&stream_accumulated_expected, &stream_last_transcript)
                    as u64;
                edit_sum.fetch_add(d, Ordering::Relaxed);
                edit_count.fetch_add(1, Ordering::Relaxed);

                // Record ONE transcript detail for the entire streaming session
                let session_name = if stream_file_names.len() > 3 {
                    format!("streaming_session_{}files", stream_file_names.len())
                } else if stream_file_names.is_empty() {
                    "streaming_session".to_string()
                } else {
                    stream_file_names.join("+")
                };
                transcript_detail_collector
                    .record_with_interim(
                        session_name,
                        stream_accumulated_expected,
                        stream_expected_parts,
                        stream_last_transcript,
                        stream_accumulated_interim,
                        stream_segment_timings_ms,
                        stream_interim_timings_ms,
                        stream_timed_results,
                        stream_timed_words,
                    )
                    .await;
            }
        }
    });

    // Build a merged payload with concatenated expected text for the whole streaming session
    let merged_payload = {
        let mut total_duration: u64 = 0;
        let mut expected_parts: Vec<String> = Vec::new();
        let mut name_parts: Vec<String> = Vec::new();
        for p in payloads.iter() {
            if !is_silence_name(&p.name) {
                if let Some(exp) = p.expected.as_ref() {
                    if !exp.is_empty() {
                        expected_parts.push(exp.clone());
                    }
                }
                name_parts.push(p.name.clone());
                total_duration = total_duration.saturating_add(p.duration_ms);
            }
        }
        AudioPayload {
            name: format!("streaming_{}clips", name_parts.len()),
            bytes: bytes::Bytes::new(), // Empty - we don't need the bytes for tracking
            duration_ms: total_duration,
            expected: if expected_parts.is_empty() {
                None
            } else {
                Some(expected_parts.join(" "))
            },
            expected_parts,
            expected_speaker_turns: Vec::new(),
            source_dir: None,
            fetch_path: None,
            pcm_bits_per_sample: None,
            pcm_sample_rate: None,
        }
    };
    let mut session_tracked = false;

    let mut local_started: usize = 0;
    let mut abort = false;
    while local_started < target && !done.load(Ordering::Relaxed) {
        let total_payloads = payloads.len();
        let sel_opt: Option<(AudioPayload, usize)> = if let Some(rr) = order_index.as_ref() {
            if payloads.is_empty() {
                None
            } else {
                let idx = rr.fetch_add(1, Ordering::Relaxed);
                if benchmark && idx >= payloads.len() {
                    break;
                }
                Some((payloads[idx % payloads.len()].clone(), idx % total_payloads))
            }
        } else {
            let mut rng = thread_rng();
            if payloads.is_empty() {
                None
            } else {
                let idx = rng.gen_range(0..payloads.len());
                Some((payloads[idx].clone(), idx))
            }
        };
        let Some((payload, idx_sel)) = sel_opt else {
            break;
        };

        let req_start = Instant::now();
        let is_silence = is_silence_name(&payload.name);
        let real_total = payloads
            .iter()
            .filter(|p| !is_silence_name(&p.name))
            .count()
            .max(1);
        let clip_idx = if is_silence {
            None
        } else {
            let mut count = 0usize;
            for (i, p) in payloads.iter().enumerate() {
                if i > idx_sel {
                    break;
                }
                if !is_silence_name(&p.name) {
                    count += 1;
                }
            }
            Some(count.saturating_sub(1))
        };
        println!(
            "WS Streaming {} ({} bytes) idx={}{}",
            payload.name,
            payload.bytes.len(),
            fmt_idx(clip_idx, real_total),
            if is_silence { " [silence]" } else { "" }
        );
        if is_silence {
            println!(
                "[ws] Streaming silence clip idx={} ({})",
                fmt_idx(clip_idx, real_total),
                payload.name
            );
        }
        let (pcm, rate, ch, bps) = match extract_linear_pcm_from_payload(&payload) {
            Ok(v) => v,
            Err(e) => {
                let line = format!("FAIL payload={} msg={}", payload.name, e);
                eprintln!("{}", &line);
                {
                    let mut log = failure_log.lock().await;
                    log.push(line);
                    if log.len() > 100 {
                        let drop = log.len() - 100;
                        log.drain(0..drop);
                    }
                }
                fail.fetch_add(1, Ordering::Relaxed);
                let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
                audio_ms_sum.fetch_add(payload.duration_ms, Ordering::Relaxed);
                local_started = local_started.saturating_add(1);
                continue;
            }
        };
        if !(rate == LINEAR_PCM_RATE && ch == 1 && bps == 16) && verbose {
            println!(
                "[WS] {}: non-16k/mono/16b payload ({} Hz, {} ch, {} bps); streaming with 16k/mono/16b pacing and even byte chunks.",
                payload.name, rate, ch, bps
            );
        }

        // Track the whole session as one result with concatenated expected text
        // IMPORTANT: Send PendingUtterance BEFORE streaming audio so receiver can track incoming messages
        if !session_tracked && !is_silence {
            let _ = inflight_tx.send(PendingUtterance {
                payload: merged_payload.clone(),
                req_start,
                last_progress_ms: 0,
                clip_idx: Some(1),
                clip_total: 1,
            });
            session_tracked = true;
        }

        let sample_bytes = bytes_per_sample(bps);
        let (chunk_ms_val, chunk_bytes) = ws_chunk_bytes(chunk_ms, rate, ch, sample_bytes);
        if chunk_bytes >= pcm.len() {
            println!(
                "[WS] Note: chunk_ms={}ms yields {} bytes/frame, >= total PCM {} bytes; sending as a single frame. Use smaller --chunk-ms (e.g., 20–40) for incremental streaming.",
                chunk_ms_val,
                chunk_bytes,
                pcm.len()
            );
        }
        // Pace at Nx realtime (--rtf controls factor, default 10x)
        let pace_factor = if rtf > 0 { 1000 / rtf } else { 100 };
        let frame_interval =
            tokio::time::Duration::from_micros((chunk_ms_val as u64) * pace_factor);
        let mut next_due = std::time::Instant::now();
        let mut sent = 0usize;
        while sent < pcm.len() {
            let proposed_end = sent.saturating_add(chunk_bytes);
            let end = even_chunk_end(sent, proposed_end, pcm.len(), sample_bytes);
            let slice = &pcm[sent..end];
            info!(
                "ws_send_chunk payload={} idx={} bytes={} start={} end={} total={}",
                payload.name,
                fmt_idx(clip_idx, real_total),
                slice.len(),
                sent,
                end,
                pcm.len()
            );
            if let Err(e) = ws_write.send(WsMessage::Binary(slice.to_vec())).await {
                eprintln!("WS send error: {}", e);
                let ms_since = Instant::now().duration_since(t0).as_millis() as u64;
                {
                    let mut v = io_issues.lock().await;
                    v.push(IoIssueEvent {
                        at_ms_since_start: ms_since,
                        utterances_completed_in_session: utts_in_session.load(Ordering::Relaxed),
                        message: e.to_string(),
                    });
                    if v.len() > 200 {
                        let drop = v.len() - 200;
                        v.drain(0..drop);
                    }
                }
                {
                    let mut map = error_counts.lock().await;
                    let key = format!("ws_send_error: {}", e);
                    *map.entry(key).or_insert(0) += 1;
                }
                {
                    let line = format!(
                        "WS send error payload={} after_utts={} at_ms={} msg={}",
                        payload.name,
                        utts_in_session.load(Ordering::Relaxed),
                        ms_since,
                        e
                    );
                    let mut log = failure_log.lock().await;
                    log.push(line);
                    if log.len() > 100 {
                        let drop = log.len() - 100;
                        log.drain(0..drop);
                    }
                }
                fail.fetch_add(1, Ordering::Relaxed);
                audio_ms_sum.fetch_add(payload.duration_ms, Ordering::Relaxed);
                let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
                abort = true;
                break;
            }
            sent = end;

            // Pace streaming
            next_due += frame_interval;
            let now = std::time::Instant::now();
            if next_due > now {
                tokio::time::sleep(next_due - now).await;
            }
        }
        if abort {
            break;
        }

        if is_silence {
            let _ = ws_write
                .send(WsMessage::Text("{\"type\":\"Finalize\"}".into()))
                .await;
            // do not enqueue silence; do not count toward target
            continue;
        }
        // Don't send Finalize per-clip - let server finalize based on silence/CloseStream
        local_started = local_started.saturating_add(1);
    }

    // Send CloseStream to trigger server-side finalization before closing
    let _ = ws_write
        .send(WsMessage::Text("{\"type\":\"CloseStream\"}".into()))
        .await;

    drop(inflight_tx);
    let _ = receiver.await;
    let _ = ws_write.close().await;
}

fn interleave_payloads(per_dir: &[Vec<AudioPayload>]) -> Vec<AudioPayload> {
    let total: usize = per_dir.iter().map(|d| d.len()).sum();
    let mut out = Vec::with_capacity(total);
    if total == 0 {
        return out;
    }
    let mut indices = vec![0usize; per_dir.len()];
    while out.len() < total {
        for (i, group) in per_dir.iter().enumerate() {
            let idx = indices[i];
            if idx < group.len() {
                out.push(group[idx].clone());
                indices[i] = idx + 1;
                if out.len() == total {
                    break;
                }
            }
        }
    }
    out
}

async fn load_payloads_from_dir(
    dir: &Path,
    s16le_dir: Option<PathBuf>,
    s16le_rate: u32,
    s16le_bps: u32,
    labels_json: Option<PathBuf>,
) -> Result<Vec<AudioPayload>> {
    // Recursively collect files under the provided directory
    let mut stack = vec![dir.to_path_buf()];
    let mut files = Vec::new();
    while let Some(cur) = stack.pop() {
        let mut entries = match fs::read_dir(&cur).await {
            Ok(it) => it,
            Err(err) => {
                eprintln!("Skipping {}: {}", cur.display(), err);
                continue;
            }
        };
        while let Some(ent) = entries.next_entry().await? {
            let p = ent.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            if !p.is_file() {
                continue;
            }
            files.push(p);
        }
    }
    files.sort();
    if files.is_empty() {
        return Err(anyhow!("No files found in {}.", dir.display()));
    }
    let use_dur_transcripts = files.iter().any(|p| is_testdata_dur(p.as_path()));
    let dur_expected_map = if use_dur_transcripts {
        let map = load_dur_expected_map(&files).await;
        if !map.is_empty() {
            println!(
                "[dur] Loaded {} transcript mapping(s) from {}",
                map.len(),
                dir.display()
            );
        }
        map
    } else {
        HashMap::new()
    };
    let transcription_map = load_transcriptions_csv(dir).await;
    // Optional labels from JSON; try explicit, defaults, then sibling of --dir
    let mut resolver = LabelResolver::default();
    let mut labels_path = labels_json.or_else(default_labels_json);
    if labels_path.is_none() {
        let cand1 = dir.parent().map(|p| p.join("harvard.json"));
        if let Some(c1) = cand1 {
            if c1.is_file() {
                labels_path = Some(c1);
            }
        }
        if labels_path.is_none() {
            let c2 = dir.join("harvard.json");
            if c2.is_file() {
                labels_path = Some(c2);
            }
        }
    }
    if let Some(lp) = labels_path {
        if let Ok(txt) = fs::read_to_string(&lp).await {
            let (res, _norm) = LabelResolver::from_harvard_json(&txt);
            resolver = res;
        }
    }
    // Preload into memory
    let mut out = Vec::new();
    for p in files {
        let name = p
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_string();
        if name.eq_ignore_ascii_case("transcript.txt") {
            continue;
        }
        if name.eq_ignore_ascii_case("transcriptions.csv") {
            continue;
        }
        let bytes_vec = fs::read(&p)
            .await
            .with_context(|| format!("reading {}", p.display()))?;
        let bytes = Bytes::from(bytes_vec);
        let (pcm_bits, pcm_rate) = derive_pcm_hints_for_path(&p, s16le_rate);
        let duration_rate = pcm_rate.unwrap_or(s16le_rate);
        let duration_bps = pcm_bits
            .map(|b| bytes_per_sample(b) as u32)
            .unwrap_or(s16le_bps);
        let duration_ms = compute_duration_ms(&p, s16le_dir.as_ref(), duration_rate, duration_bps)
            .await
            .unwrap_or(0);
        let expected = dur_expected_map
            .get(&name)
            .cloned()
            .or_else(|| transcription_map.get(&name).cloned())
            .and_then(|s| {
                let trimmed = s.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed.to_string())
                }
            })
            .or_else(|| resolver.resolve_for_path(&p));
        out.push(AudioPayload {
            name,
            bytes,
            duration_ms,
            expected,
            expected_parts: Vec::new(),
            expected_speaker_turns: Vec::new(),
            source_dir: Some(dir.to_path_buf()),
            fetch_path: None,
            pcm_bits_per_sample: pcm_bits,
            pcm_sample_rate: pcm_rate,
        });
    }
    Ok(out)
}

async fn load_payloads(
    dirs: Option<Vec<PathBuf>>,
    s16le_dir: Option<PathBuf>,
    s16le_rate: u32,
    s16le_bps: u32,
    labels_json: Option<PathBuf>,
) -> Result<PayloadSource> {
    let Some(dir_list) = dirs else {
        return Err(anyhow!(
            "No --dir provided and no default testdata directory found. Please specify --dir with audio files."
        ));
    };
    if dir_list.is_empty() {
        return Err(anyhow!(
            "No --dir provided and no default testdata directory found. Please specify --dir with audio files."
        ));
    }
    let mut per_dir: Vec<Vec<AudioPayload>> = Vec::with_capacity(dir_list.len());
    for d in dir_list {
        let payloads = load_payloads_from_dir(
            &d,
            s16le_dir.clone(),
            s16le_rate,
            s16le_bps,
            labels_json.clone(),
        )
        .await?;
        per_dir.push(payloads);
    }
    let source = PayloadSource::from_per_dir(per_dir);
    if source.len() == 0 {
        return Err(anyhow!(
            "No --dir provided and no default testdata directory found. Please specify --dir with audio files."
        ));
    }
    Ok(source)
}

async fn load_single_payload(
    file: PathBuf,
    s16le_dir: Option<PathBuf>,
    s16le_rate: u32,
    s16le_bps: u32,
    labels_json: Option<PathBuf>,
) -> Result<Vec<AudioPayload>> {
    // Optional labels from JSON
    let mut resolver = LabelResolver::default();
    let mut labels_path = labels_json.or_else(default_labels_json);
    if labels_path.is_none() {
        if let Some(parent) = file.parent().and_then(|p| p.parent()) {
            let c = parent.join("harvard.json");
            if c.is_file() {
                labels_path = Some(c);
            }
        }
    }
    if let Some(lp) = labels_path {
        if let Ok(txt) = fs::read_to_string(&lp).await {
            let (res, _norm) = LabelResolver::from_harvard_json(&txt);
            resolver = res;
        }
    }

    let transcription_map = if let Some(parent) = file.parent() {
        load_transcriptions_csv(parent).await
    } else {
        HashMap::new()
    };

    let bytes_vec = fs::read(&file)
        .await
        .with_context(|| format!("reading {}", file.display()))?;
    let bytes = Bytes::from(bytes_vec);
    let name = file
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();
    let (pcm_bits, pcm_rate) = derive_pcm_hints_for_path(&file, s16le_rate);
    let duration_rate = pcm_rate.unwrap_or(s16le_rate);
    let duration_bps = pcm_bits
        .map(|b| bytes_per_sample(b) as u32)
        .unwrap_or(s16le_bps);
    let duration_ms = compute_duration_ms(&file, s16le_dir.as_ref(), duration_rate, duration_bps)
        .await
        .unwrap_or(0);
    let expected = dur_expected_for_file(file.as_path())
        .await
        .or_else(|| transcription_map.get(&name).cloned())
        .and_then(|s| {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        })
        .or_else(|| resolver.resolve_for_path(&file));
    let source_dir = file.parent().map(|p| p.to_path_buf());

    Ok(vec![AudioPayload {
        name,
        bytes,
        duration_ms,
        expected,
        expected_parts: Vec::new(),
        expected_speaker_turns: Vec::new(),
        source_dir,
        fetch_path: None,
        pcm_bits_per_sample: pcm_bits,
        pcm_sample_rate: pcm_rate,
    }])
}

#[allow(dead_code)]
async fn create_duration_segment_from_file(
    file: PathBuf,
    target_ms: u64,
    _s_rate: u32,
    _bps: u32,
) -> Result<S16Segment> {
    let bytes_vec = fs::read(&file)
        .await
        .with_context(|| format!("reading {}", file.display()))?;
    let bytes = Bytes::from(bytes_vec);

    // Parse WAV header
    if bytes.len() < 44 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        return Err(anyhow!("Invalid WAV file"));
    }

    let mut offset = 12;
    let mut sample_rate = 0u32;
    let mut channels = 0u16;
    let mut bits_per_sample = 0u16;
    let mut data_start = 0;
    let mut data_size = 0;

    while offset + 8 < bytes.len() {
        let chunk_id = &bytes[offset..offset + 4];
        let chunk_size = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap());

        if chunk_id == b"fmt " && chunk_size >= 16 {
            channels = u16::from_le_bytes(bytes[offset + 10..offset + 12].try_into().unwrap());
            sample_rate = u32::from_le_bytes(bytes[offset + 12..offset + 16].try_into().unwrap());
            bits_per_sample =
                u16::from_le_bytes(bytes[offset + 22..offset + 24].try_into().unwrap());
        } else if chunk_id == b"data" {
            data_start = offset + 8;
            data_size = chunk_size;
            break;
        }
        offset += 8 + chunk_size as usize;
    }

    if data_start == 0 {
        return Err(anyhow!("No data chunk found"));
    }

    // If this is already 16kHz mono, send the whole file
    if sample_rate == 16000 && channels == 1 && bits_per_sample == 16 {
        let actual_samples = data_size / ((bits_per_sample / 8) as u32 * channels as u32);
        let actual_ms = (actual_samples as u64 * 1000) / sample_rate as u64;
        return Ok(S16Segment {
            name: format!(
                "{}_full.wav",
                file.file_name().and_then(|s| s.to_str()).unwrap_or("file")
            ),
            bytes: bytes,
            duration_ms: actual_ms,
            speaker: None,
        });
    }

    // Otherwise, create a truncated version
    // Calculate how many bytes we need for target_ms at the original sample rate
    let bytes_per_ms = (sample_rate as u64 * channels as u64 * (bits_per_sample / 8) as u64) / 1000;
    let needed_bytes = (target_ms * bytes_per_ms) as usize;
    let actual_bytes = needed_bytes.min(data_size as usize);

    // For simplicity, just take the first part of the WAV file
    // The API's torchaudio fallback should handle truncated WAV files
    let total_size = data_start + actual_bytes;
    let wav_bytes = bytes.slice(0..total_size);

    // Calculate actual duration
    let actual_samples = actual_bytes / ((bits_per_sample / 8) as usize * channels as usize);
    let actual_ms = (actual_samples as u64 * 1000) / sample_rate as u64;

    Ok(S16Segment {
        name: format!(
            "{}_first_{}ms.wav",
            file.file_name().and_then(|s| s.to_str()).unwrap_or("file"),
            actual_ms
        ),
        bytes: wav_bytes,
        duration_ms: actual_ms,
        speaker: None,
    })
}

fn create_wav_header(
    pcm_data: Bytes,
    sample_rate: u32,
    channels: u16,
    bits_per_sample: u16,
) -> Bytes {
    let data_size = pcm_data.len() as u32;
    let block_align = channels * (bits_per_sample / 8);
    let byte_rate = sample_rate * block_align as u32;
    let riff_size = 36 + data_size; // 44 - 8 + data_size

    let mut header = Vec::with_capacity(44);
    header.extend_from_slice(b"RIFF");
    header.extend_from_slice(&riff_size.to_le_bytes());
    header.extend_from_slice(b"WAVE");
    header.extend_from_slice(b"fmt ");
    header.extend_from_slice(&16u32.to_le_bytes()); // fmt chunk size
    header.extend_from_slice(&1u16.to_le_bytes()); // PCM format
    header.extend_from_slice(&channels.to_le_bytes());
    header.extend_from_slice(&sample_rate.to_le_bytes());
    header.extend_from_slice(&byte_rate.to_le_bytes());
    header.extend_from_slice(&block_align.to_le_bytes());
    header.extend_from_slice(&bits_per_sample.to_le_bytes());
    header.extend_from_slice(b"data");
    header.extend_from_slice(&data_size.to_le_bytes());

    let mut result = BytesMut::with_capacity(header.len() + pcm_data.len());
    result.extend_from_slice(&header);
    result.extend_from_slice(&pcm_data);
    result.freeze()
}

fn transcode_wav_to_mp3_ffmpeg(wav_bytes: &[u8], bitrate_kbps: u32) -> Result<Bytes> {
    use std::process::Command;

    let nonce = rand::random::<u64>();
    let pid = std::process::id();
    let in_path = std::env::temp_dir().join(format!("asr-load-transcode-{}-{}.wav", pid, nonce));
    let out_path = std::env::temp_dir().join(format!("asr-load-transcode-{}-{}.mp3", pid, nonce));

    stdfs::write(&in_path, wav_bytes)
        .with_context(|| format!("writing temp WAV {}", in_path.display()))?;

    let out = Command::new("ffmpeg")
        .arg("-hide_banner")
        .arg("-loglevel")
        .arg("error")
        .arg("-nostdin")
        .arg("-y")
        .arg("-i")
        .arg(&in_path)
        .arg("-b:a")
        .arg(format!("{}k", bitrate_kbps))
        .arg("-f")
        .arg("mp3")
        .arg(&out_path)
        .output()
        .with_context(|| "running ffmpeg for mp3 conversion")?;

    if !out.status.success() {
        let _ = stdfs::remove_file(&in_path);
        let _ = stdfs::remove_file(&out_path);
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(anyhow!(
            "ffmpeg mp3 conversion failed (status: {}): {}",
            out.status,
            err.trim()
        ));
    }

    let mp3 = stdfs::read(&out_path)
        .with_context(|| format!("reading temp MP3 {}", out_path.display()))?;
    let _ = stdfs::remove_file(&in_path);
    let _ = stdfs::remove_file(&out_path);

    if mp3.is_empty() {
        return Err(anyhow!("ffmpeg mp3 conversion produced empty output"));
    }
    Ok(Bytes::from(mp3))
}

#[allow(dead_code)]
async fn load_file_as_segments(
    file: PathBuf,
    _s16le_dir: Option<PathBuf>,
    chunk_ms: u64,
    s_rate: u32,
    bps: u32,
) -> Result<Vec<S16Segment>> {
    let bytes_vec = fs::read(&file)
        .await
        .with_context(|| format!("reading {}", file.display()))?;
    let bytes = Bytes::from(bytes_vec);

    // If it's a WAV file, extract the raw PCM data and parse format
    println!("DEBUG: File size: {} bytes", bytes.len());
    let (pcm_bytes, actual_rate, actual_channels) =
        if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WAVE" {
            // Parse WAV header to get format
            let mut offset = 12;
            let mut format_found = false;
            let mut data_found = None;
            let mut sample_rate = 0u32;
            let mut channels = 0u16;

            while offset + 8 < bytes.len() {
                let chunk_id = &bytes[offset..offset + 4];
                let chunk_size =
                    u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;

                if chunk_id == b"fmt " && chunk_size >= 16 {
                    // Parse format chunk
                    channels =
                        u16::from_le_bytes(bytes[offset + 10..offset + 12].try_into().unwrap());
                    sample_rate =
                        u32::from_le_bytes(bytes[offset + 12..offset + 16].try_into().unwrap());
                    format_found = true;
                } else if chunk_id == b"data" {
                    let data_start = offset + 8;
                    let data_end = data_start + chunk_size;
                    if data_end <= bytes.len() {
                        data_found = Some(bytes.slice(data_start..data_end));
                        break;
                    } else {
                        return Err(anyhow!("WAV data chunk extends beyond file"));
                    }
                }
                offset += 8 + chunk_size;
            }

            if !format_found {
                return Err(anyhow!("No format chunk found in WAV file"));
            }

            match data_found {
                Some(data) => (data, sample_rate, channels as u32),
                None => return Err(anyhow!("No data chunk found in WAV file")),
            }
        } else {
            // Assume it's already raw PCM at expected format
            (bytes, s_rate, 1)
        };

    // Convert chunk_ms to bytes using the actual WAV format
    let bytes_per_ms = (actual_rate as u64 * actual_channels as u64 * bps as u64) / 1000;
    let chunk_bytes = (chunk_ms * bytes_per_ms) as usize;
    println!("DEBUG: PCM data size: {} bytes", pcm_bytes.len());
    println!(
        "DEBUG: actual_rate: {}, actual_channels: {}",
        actual_rate, actual_channels
    );
    println!(
        "DEBUG: chunk_ms: {}, bytes_per_ms: {}, chunk_bytes: {}",
        chunk_ms, bytes_per_ms, chunk_bytes
    );

    if chunk_bytes == 0 || pcm_bytes.len() == 0 {
        return Ok(Vec::new());
    }

    let mut segments = Vec::new();
    let mut offset = 0;
    let mut segment_idx = 0;

    while offset < pcm_bytes.len() {
        let end = (offset + chunk_bytes).min(pcm_bytes.len());
        let chunk = pcm_bytes.slice(offset..end);
        let duration_ms = ((end - offset) as u64 * 1000)
            / (actual_rate as u64 * actual_channels as u64 * bps as u64);

        // Wrap the chunk in a WAV header with the actual format
        // bits_per_sample should be expressed in bits, not bytes (e.g., 16 for 2 bytes)
        let wav_bytes = create_wav_header(
            chunk.clone(),
            actual_rate,
            actual_channels as u16,
            (bps.saturating_mul(8)) as u16,
        );
        segments.push(S16Segment {
            name: format!(
                "{}_chunk_{}",
                file.file_name().and_then(|s| s.to_str()).unwrap_or("file"),
                segment_idx
            ),
            bytes: wav_bytes,
            duration_ms,
            speaker: None,
        });

        offset = end;
        segment_idx += 1;
    }

    Ok(segments)
}

async fn compute_duration_ms(
    path: &std::path::Path,
    s16le_dir: Option<&PathBuf>,
    s_rate: u32,
    bps: u32,
) -> Result<u64> {
    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();

    // Handle WAV files
    if ext == "wav" {
        let bytes_vec = fs::read(path).await?;
        let bytes = &bytes_vec;

        if bytes.len() >= 44 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WAVE" {
            // Parse WAV header
            let mut offset = 12;
            let mut sample_rate = 0u32;
            let mut channels = 0u16;
            let mut bits_per_sample = 0u16;
            let mut data_size = 0u32;

            while offset + 8 < bytes.len() {
                let chunk_id = &bytes[offset..offset + 4];
                let chunk_size =
                    u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap());

                if chunk_id == b"fmt " && chunk_size >= 16 {
                    channels =
                        u16::from_le_bytes(bytes[offset + 10..offset + 12].try_into().unwrap());
                    sample_rate =
                        u32::from_le_bytes(bytes[offset + 12..offset + 16].try_into().unwrap());
                    bits_per_sample =
                        u16::from_le_bytes(bytes[offset + 22..offset + 24].try_into().unwrap());
                } else if chunk_id == b"data" {
                    data_size = chunk_size;
                    break;
                }
                offset += 8 + chunk_size as usize;
            }

            if sample_rate > 0 && channels > 0 && bits_per_sample > 0 {
                let bytes_per_sample = (bits_per_sample / 8) as u32;
                if bytes_per_sample > 0 {
                    let samples = data_size / (channels as u32 * bytes_per_sample);
                    return Ok((samples as u64 * 1000) / sample_rate as u64);
                }
            }
        }
        return Ok(0);
    }

    // Handle raw linear PCM files
    if let Some(bits) = linear_pcm_bits_from_ext(&ext) {
        let meta = fs::metadata(path).await?;
        let pcm_bytes = meta.len();
        let sample_bytes = bytes_per_sample(bits) as u64;
        if s_rate == 0 || sample_bytes == 0 {
            return Ok(0);
        }
        let ms = (pcm_bytes.saturating_mul(1000)) / ((s_rate as u64) * sample_bytes);
        return Ok(ms);
    }

    // Handle matching raw files in the provided linear PCM directory
    let mut pcm_bytes_len: u64 = 0;
    let mut sample_bytes = bps as u64; // fallback to CLI-provided bytes/sample
    if let Some(dir) = s16le_dir {
        let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        for candidate_ext in ["s16le", "s32le", "linear16", "linear32"] {
            let candidate = dir.join(format!("{}.{}", stem, candidate_ext));
            if let Ok(meta) = fs::metadata(&candidate).await {
                pcm_bytes_len = meta.len();
                if let Some(bits) = linear_pcm_bits_from_ext(candidate_ext) {
                    sample_bytes = bytes_per_sample(bits) as u64;
                }
                break;
            }
        }
    }

    if pcm_bytes_len == 0 || s_rate == 0 || sample_bytes == 0 {
        return Ok(0);
    }
    let denom = (s_rate as u64) * sample_bytes;
    Ok((pcm_bytes_len.saturating_mul(1000)) / denom)
}

#[derive(Debug, Clone)]
struct S16Segment {
    name: String,
    bytes: Bytes,
    duration_ms: u64,
    speaker: Option<String>,
}

#[derive(Debug, Clone, Copy)]
struct TurnSynthesisConfig {
    turns: usize,
    min_turn_ms: u64,
    max_turn_ms: u64,
    seed: u64,
}

async fn speaker_label_for_linear16_dir(
    dir: &Path,
    include_linear16_baseline_label: bool,
) -> Option<String> {
    let base = dir
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .trim();
    if base.is_empty() {
        return None;
    }
    let has_meta = fs::metadata(dir.join("_speaker_meta.json")).await.is_ok();
    if has_meta {
        return Some(base.to_string());
    }
    if include_linear16_baseline_label && base.eq_ignore_ascii_case("linear16") {
        // Canonical baseline voice for testdata/linear16 (non-turns strategies).
        return Some("female_salford_uk".to_string());
    }
    None
}

async fn load_s16le_segments(
    dirs: Option<Vec<PathBuf>>,
    s16le_dir: Option<PathBuf>,
    s_rate: u32,
    bps: u32,
    include_linear16_baseline_label: bool,
) -> Result<Vec<S16Segment>> {
    let mut out: Vec<S16Segment> = Vec::new();
    if let Some(list) = dirs {
        for d in list {
            let speaker_label =
                speaker_label_for_linear16_dir(&d, include_linear16_baseline_label).await;
            let mut entries = fs::read_dir(&d)
                .await
                .with_context(|| format!("reading dir {}", d.display()))?;
            while let Some(ent) = entries.next_entry().await? {
                let p = ent.path();
                if !p.is_file() {
                    continue;
                }
                let ext = p
                    .extension()
                    .and_then(|s| s.to_str())
                    .unwrap_or("")
                    .to_ascii_lowercase();
                if let Some(bits) = linear_pcm_bits_from_ext(&ext) {
                    let bytes_vec = fs::read(&p)
                        .await
                        .with_context(|| format!("reading {}", p.display()))?;
                    let bytes = Bytes::from(bytes_vec);
                    let name = p
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("")
                        .to_string();
                    let sample_bytes = bytes_per_sample(bits) as u64;
                    let ms = if s_rate == 0 || sample_bytes == 0 {
                        0
                    } else {
                        ((bytes.len() as u64) * 1000) / ((s_rate as u64) * sample_bytes)
                    };
                    out.push(S16Segment {
                        name,
                        bytes,
                        duration_ms: ms,
                        speaker: speaker_label.clone(),
                    });
                } else if let Some(sd) = s16le_dir.as_ref() {
                    let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or("");
                    for candidate_ext in ["s16le", "s32le", "linear16", "linear32"] {
                        let candidate = sd.join(format!("{}.{}", stem, candidate_ext));
                        if let Ok(bytes_vec) = fs::read(&candidate).await {
                            let bytes = Bytes::from(bytes_vec);
                            let name = candidate
                                .file_name()
                                .and_then(|s| s.to_str())
                                .unwrap_or("")
                                .to_string();
                            let sample_bytes = linear_pcm_bits_from_ext(candidate_ext)
                                .map(|b| bytes_per_sample(b) as u64)
                                .unwrap_or(bps as u64);
                            let ms = if s_rate == 0 || sample_bytes == 0 {
                                0
                            } else {
                                ((bytes.len() as u64) * 1000) / ((s_rate as u64) * sample_bytes)
                            };
                            out.push(S16Segment {
                                name,
                                bytes,
                                duration_ms: ms,
                                speaker: speaker_label.clone(),
                            });
                            break;
                        }
                    }
                }
            }
        }
    }
    Ok(out)
}

fn build_silence_ms(s_rate: u32, bps: u32, duration_ms: u64) -> Bytes {
    if duration_ms == 0 {
        return Bytes::new();
    }
    let bytes_per_ms = (s_rate as u64).saturating_mul(bps as u64) / 1000;
    let len = bytes_per_ms.saturating_mul(duration_ms) as usize;
    let mut v = Vec::with_capacity(len);
    v.resize(len, 0u8);
    Bytes::from(v)
}

fn with_sentence_terminal_punct(s: &str) -> String {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let has_terminal = trimmed
        .chars()
        .rev()
        .find(|c| !c.is_whitespace())
        .map(|c| matches!(c, '.' | '!' | '?'))
        .unwrap_or(false);
    if has_terminal {
        trimmed.to_string()
    } else {
        format!("{}.", trimmed)
    }
}

fn seconds_to_ms_rounded(seconds: f64, flag_name: &str) -> Result<u64> {
    if !seconds.is_finite() || seconds <= 0.0 {
        return Err(anyhow!("{} must be a finite value > 0", flag_name));
    }
    let ms = (seconds * 1000.0).round();
    if !ms.is_finite() || ms <= 0.0 || ms > (u64::MAX as f64) {
        return Err(anyhow!("{} is out of range", flag_name));
    }
    Ok(ms as u64)
}

fn segment_pcm_data(seg: &S16Segment) -> Bytes {
    if seg.bytes.len() >= 12 && &seg.bytes[0..4] == b"RIFF" && &seg.bytes[8..12] == b"WAVE" {
        let mut offset = 12;
        let mut found_data = None;
        while offset + 8 < seg.bytes.len() {
            let chunk_id = &seg.bytes[offset..offset + 4];
            let chunk_size =
                u32::from_le_bytes(seg.bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
            if chunk_id == b"data" {
                let data_start = offset + 8;
                let data_end = data_start + chunk_size;
                if data_end <= seg.bytes.len() {
                    found_data = Some(seg.bytes.slice(data_start..data_end));
                }
                break;
            } else {
                offset += 8 + chunk_size;
            }
        }
        return found_data.unwrap_or_else(|| seg.bytes.clone());
    }
    seg.bytes.clone()
}

fn build_joined_payload(
    target_ms: u64,
    segments: &Vec<S16Segment>,
    s_rate: u32,
    bps: u32,
    join_silence_ms: u64,
    resolver: Option<&LabelResolver>,
    ordered: bool,
    turn_config: Option<TurnSynthesisConfig>,
    output_format: Option<UploadFormat>,
    mp3_bitrate_kbps: u32,
) -> Result<AudioPayload> {
    // Pre-calc approx capacity
    let bytes_per_ms = ((s_rate as usize) * (bps as usize)) / 1000usize;
    let mut buf = BytesMut::with_capacity(
        bytes_per_ms
            .saturating_mul(target_ms as usize)
            .saturating_add((bytes_per_ms as u64).saturating_mul(join_silence_ms) as usize),
    );

    let mut total_ms = 0u64;
    let mut expected_parts: Vec<String> = Vec::new();
    let mut expected_speaker_turns: Vec<ExpectedSpeakerTurn> = Vec::new();
    let inter_segment_silence = if join_silence_ms > 0 {
        Some(build_silence_ms(s_rate, bps, join_silence_ms))
    } else {
        None
    };
    let mut appended = 0usize;
    if segments.is_empty() {
        // Pure silence payload.
        let silence = build_silence_ms(s_rate, bps, target_ms);
        buf.extend_from_slice(&silence);
    } else if let Some(turn_cfg) = turn_config {
        // Deterministic multi-speaker turns with seeded variation.
        let mut by_speaker: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (idx, seg) in segments.iter().enumerate() {
            let speaker = seg
                .speaker
                .as_deref()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or("speaker_00")
                .to_string();
            by_speaker.entry(speaker).or_default().push(idx);
        }
        let speaker_keys: Vec<String> = by_speaker.keys().cloned().collect();
        let mut speaker_positions: HashMap<String, usize> =
            speaker_keys.iter().map(|s| (s.clone(), 0usize)).collect();

        let mut rng = StdRng::seed_from_u64(turn_cfg.seed);
        let mut turn_speakers: Vec<String> = Vec::with_capacity(turn_cfg.turns);
        while turn_speakers.len() < turn_cfg.turns {
            let mut cycle = speaker_keys.clone();
            cycle.shuffle(&mut rng);
            for speaker in cycle.into_iter() {
                if turn_speakers.len() >= turn_cfg.turns {
                    break;
                }
                turn_speakers.push(speaker);
            }
        }

        for speaker in turn_speakers.into_iter() {
            let Some(indices) = by_speaker.get(&speaker) else {
                continue;
            };
            if indices.is_empty() {
                continue;
            }
            let turn_target_ms = if turn_cfg.min_turn_ms == turn_cfg.max_turn_ms {
                turn_cfg.min_turn_ms
            } else {
                rng.gen_range(turn_cfg.min_turn_ms..=turn_cfg.max_turn_ms)
            };

            let mut turn_speech_ms = 0u64;
            let mut turn_start_ms: Option<u64> = None;
            let max_loop = indices.len().saturating_mul(8).max(1);
            for _ in 0..max_loop {
                if appended > 0 {
                    if let Some(gap) = inter_segment_silence.as_ref() {
                        let pad_ms = if target_ms == 0 {
                            join_silence_ms
                        } else {
                            let remaining = target_ms.saturating_sub(total_ms);
                            join_silence_ms.min(remaining)
                        };
                        if pad_ms > 0 {
                            let gap_bytes = if pad_ms == join_silence_ms {
                                gap.clone()
                            } else {
                                build_silence_ms(s_rate, bps, pad_ms)
                            };
                            if !gap_bytes.is_empty() {
                                buf.extend_from_slice(&gap_bytes);
                                total_ms = total_ms.saturating_add(pad_ms);
                            }
                        }
                    }
                }

                let pos = speaker_positions.entry(speaker.clone()).or_insert(0usize);
                let seg_idx = indices[*pos % indices.len()];
                *pos = (*pos + 1) % indices.len();
                let seg = &segments[seg_idx];

                if turn_start_ms.is_none() {
                    turn_start_ms = Some(total_ms);
                }
                let pcm_data = segment_pcm_data(seg);
                buf.extend_from_slice(&pcm_data);
                if let Some(r) = resolver {
                    let p = Path::new(&seg.name);
                    if let Some(e) = r.resolve_for_path(p) {
                        expected_parts.push(with_sentence_terminal_punct(&e));
                    }
                }
                total_ms = total_ms.saturating_add(seg.duration_ms);
                turn_speech_ms = turn_speech_ms.saturating_add(seg.duration_ms);
                appended += 1;

                if turn_speech_ms < turn_cfg.min_turn_ms {
                    continue;
                }
                if turn_speech_ms >= turn_cfg.max_turn_ms {
                    break;
                }

                let next_pos = *speaker_positions.get(&speaker).unwrap_or(&0usize);
                let next_seg_idx = indices[next_pos % indices.len()];
                let next_seg_ms = segments[next_seg_idx].duration_ms;
                let next_total = turn_speech_ms.saturating_add(next_seg_ms);
                if next_total > turn_cfg.max_turn_ms {
                    break;
                }

                let cur_dist = (turn_speech_ms as i128 - turn_target_ms as i128).unsigned_abs();
                let next_dist = (next_total as i128 - turn_target_ms as i128).unsigned_abs();
                let below_target = turn_speech_ms < turn_target_ms;
                if !(below_target || next_dist < cur_dist) {
                    break;
                }
            }

            if let Some(start_ms) = turn_start_ms {
                if total_ms > start_ms {
                    expected_speaker_turns.push(ExpectedSpeakerTurn {
                        speaker,
                        start_ms,
                        end_ms: total_ms,
                    });
                }
            }
        }
    } else {
        // Build order vector; either deterministic (current order) or randomized
        let order: Vec<usize> = if ordered {
            (0..segments.len()).collect()
        } else {
            let mut rng = thread_rng();
            let mut v: Vec<usize> = (0..segments.len()).collect();
            v.shuffle(&mut rng);
            v
        };

        // Concatenate segments until target duration is reached.
        for idx in order.into_iter() {
            let seg = &segments[idx];
            if total_ms >= target_ms {
                break;
            }

            if appended > 0 {
                if let Some(gap) = inter_segment_silence.as_ref() {
                    let remaining = target_ms.saturating_sub(total_ms);
                    if remaining > 0 {
                        let pad_ms = join_silence_ms.min(remaining);
                        if pad_ms > 0 {
                            let gap_bytes = if pad_ms == join_silence_ms {
                                gap.clone()
                            } else {
                                build_silence_ms(s_rate, bps, pad_ms)
                            };
                            if !gap_bytes.is_empty() {
                                buf.extend_from_slice(&gap_bytes);
                                total_ms = total_ms.saturating_add(pad_ms);
                            }
                            if total_ms >= target_ms {
                                break;
                            }
                        }
                    }
                }
            }

            let seg_start_ms = total_ms;
            let seg_speaker = seg
                .speaker
                .as_deref()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string());

            let pcm_data = segment_pcm_data(seg);
            buf.extend_from_slice(&pcm_data);
            // Track expected text when a resolver is provided
            if let Some(r) = resolver {
                let p = Path::new(&seg.name);
                if let Some(e) = r.resolve_for_path(p) {
                    expected_parts.push(with_sentence_terminal_punct(&e));
                }
            }
            total_ms = total_ms.saturating_add(seg.duration_ms);
            if let Some(speaker) = seg_speaker {
                if seg.duration_ms > 0 {
                    let seg_end_ms = seg_start_ms.saturating_add(seg.duration_ms);
                    if let Some(last) = expected_speaker_turns.last_mut() {
                        if last.speaker == speaker && last.end_ms == seg_start_ms {
                            last.end_ms = seg_end_ms;
                        } else {
                            expected_speaker_turns.push(ExpectedSpeakerTurn {
                                speaker,
                                start_ms: seg_start_ms,
                                end_ms: seg_end_ms,
                            });
                        }
                    } else {
                        expected_speaker_turns.push(ExpectedSpeakerTurn {
                            speaker,
                            start_ms: seg_start_ms,
                            end_ms: seg_end_ms,
                        });
                    }
                }
            }
            appended += 1;
        }
    }

    // If we still need more time, add silence at the end (exact remainder).
    if total_ms < target_ms {
        let remaining_ms = target_ms.saturating_sub(total_ms);
        let tail_silence = build_silence_ms(s_rate, bps, remaining_ms);
        if !tail_silence.is_empty() {
            buf.extend_from_slice(&tail_silence);
        }
    }

    let pcm_bytes = buf.freeze();
    // Wrap in WAV header with expected format (16kHz mono)
    // bits_per_sample should be in bits (e.g., 16 for 2 bytes per sample)
    let wav_bytes = create_wav_header(pcm_bytes.clone(), s_rate, 1, (bps.saturating_mul(8)) as u16);
    let base_name = if let Some(cfg) = turn_config {
        format!("turns_{}_seed_{}", cfg.turns, cfg.seed)
    } else {
        format!("joined_{}ms", target_ms)
    };
    let (name, upload_bytes) = match output_format {
        Some(UploadFormat::Mp3) => (
            format!("{}.mp3", base_name),
            transcode_wav_to_mp3_ffmpeg(&wav_bytes, mp3_bitrate_kbps)
                .with_context(|| format!("transcoding joined_{}ms.wav to mp3", target_ms))?,
        ),
        None => (format!("{}.wav", base_name), wav_bytes),
    };
    // Compute actual ms from PCM bytes length
    let denom = (s_rate as u64) * (bps as u64);
    let actual_ms = ((pcm_bytes.len() as u64) * 1000) / denom;
    let expected = if expected_parts.is_empty() {
        None
    } else {
        Some(expected_parts.join(" "))
    };
    Ok(AudioPayload {
        name,
        bytes: upload_bytes,
        duration_ms: actual_ms,
        expected,
        expected_parts,
        expected_speaker_turns,
        source_dir: None,
        fetch_path: None,
        pcm_bits_per_sample: None,
        pcm_sample_rate: None,
    })
}

struct DirSelector {
    dirs: Arc<Vec<Vec<AudioPayload>>>,
    dir_index: AtomicUsize,
    file_indices: Vec<AtomicUsize>,
}

impl DirSelector {
    fn new(dirs: Arc<Vec<Vec<AudioPayload>>>) -> Self {
        let file_indices = dirs.iter().map(|_| AtomicUsize::new(0)).collect();
        Self {
            dirs,
            dir_index: AtomicUsize::new(0),
            file_indices,
        }
    }

    fn next_payload(&self, ordered_within_dir: bool) -> Option<AudioPayload> {
        if self.dirs.is_empty() {
            return None;
        }
        let dir_idx = self.dir_index.fetch_add(1, Ordering::Relaxed);
        let pos = dir_idx % self.dirs.len();
        let dir_payloads = self.dirs.get(pos)?;
        if dir_payloads.is_empty() {
            return None;
        }
        if ordered_within_dir {
            let next = self.file_indices[pos].fetch_add(1, Ordering::Relaxed);
            Some(dir_payloads[next % dir_payloads.len()].clone())
        } else {
            let mut rng = thread_rng();
            dir_payloads.choose(&mut rng).cloned()
        }
    }
}

#[derive(Clone, Default)]
struct DirEditAccumulator {
    inner: Arc<Mutex<HashMap<String, (u128, u128)>>>,
}

impl DirEditAccumulator {
    fn record(&self, dir: &Path, dist: usize) {
        if let Ok(mut map) = self.inner.lock() {
            let key = dir.to_string_lossy().to_string();
            let entry = map.entry(key).or_insert((0, 0));
            entry.0 = entry.0.saturating_add(dist as u128);
            entry.1 = entry.1.saturating_add(1);
        }
    }

    fn snapshot(&self) -> HashMap<String, (u128, u128)> {
        self.inner.lock().map(|m| m.clone()).unwrap_or_default()
    }
}

#[derive(Debug, Clone, Default)]
struct DirLatencyStats {
    sum_ms: u128,
    count: u128,
    min_ms: u64,
    max_ms: u64,
}

#[derive(Clone, Default)]
struct DirLatencyAccumulator {
    inner: Arc<Mutex<HashMap<String, DirLatencyStats>>>,
}

impl DirLatencyAccumulator {
    fn record(&self, dir: &Path, latency_ms: u64) {
        if let Ok(mut map) = self.inner.lock() {
            let key = dir.to_string_lossy().to_string();
            let entry = map.entry(key).or_insert(DirLatencyStats {
                sum_ms: 0,
                count: 0,
                min_ms: u64::MAX,
                max_ms: 0,
            });
            entry.sum_ms = entry.sum_ms.saturating_add(latency_ms as u128);
            entry.count = entry.count.saturating_add(1);
            entry.min_ms = entry.min_ms.min(latency_ms);
            entry.max_ms = entry.max_ms.max(latency_ms);
        }
    }

    fn snapshot(&self) -> HashMap<String, DirLatencyStats> {
        self.inner.lock().map(|m| m.clone()).unwrap_or_default()
    }
}

#[derive(Debug, Clone)]
struct PayloadLatencyStats {
    label: String,
    in_dur_dir: bool,
    sum_ms: u128,
    count: u128,
    min_ms: u64,
    max_ms: u64,
}

#[derive(Clone, Default)]
struct PayloadLatencyAccumulator {
    inner: Arc<Mutex<HashMap<PayloadKey, PayloadLatencyStats>>>,
}

impl PayloadLatencyAccumulator {
    fn register_payloads(&self, payloads: &[AudioPayload]) {
        if let Ok(mut map) = self.inner.lock() {
            for payload in payloads {
                let key = payload_identity(payload);
                map.entry(key).or_insert_with(|| PayloadLatencyStats {
                    label: payload_label(payload),
                    in_dur_dir: payload_in_dur_dir(payload),
                    sum_ms: 0,
                    count: 0,
                    min_ms: u64::MAX,
                    max_ms: 0,
                });
            }
        }
    }

    fn record(&self, payload: &AudioPayload, latency_ms: u64) {
        if let Ok(mut map) = self.inner.lock() {
            let key = payload_identity(payload);
            let entry = map.entry(key).or_insert_with(|| PayloadLatencyStats {
                label: payload_label(payload),
                in_dur_dir: payload_in_dur_dir(payload),
                sum_ms: 0,
                count: 0,
                min_ms: u64::MAX,
                max_ms: 0,
            });
            entry.sum_ms = entry.sum_ms.saturating_add(latency_ms as u128);
            entry.count = entry.count.saturating_add(1);
            entry.min_ms = entry.min_ms.min(latency_ms);
            entry.max_ms = entry.max_ms.max(latency_ms);
        }
    }

    fn snapshot(&self) -> Vec<PayloadLatencyStats> {
        self.inner
            .lock()
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone, Default)]
struct FormatOutcome {
    attempts: usize,
    non_empty_results: usize,
    empty_results: usize,
    errors: usize,
}

#[derive(Clone, Default)]
struct FormatOutcomeTracker {
    inner: Arc<tokio::sync::Mutex<HashMap<String, FormatOutcome>>>,
}

impl FormatOutcomeTracker {
    async fn record_success(&self, format: &str, has_transcript: bool) {
        let mut map = self.inner.lock().await;
        let entry = map.entry(format.to_string()).or_default();
        entry.attempts = entry.attempts.saturating_add(1);
        if has_transcript {
            entry.non_empty_results = entry.non_empty_results.saturating_add(1);
        } else {
            entry.empty_results = entry.empty_results.saturating_add(1);
        }
    }

    async fn record_error(&self, format: &str) {
        let mut map = self.inner.lock().await;
        let entry = map.entry(format.to_string()).or_default();
        entry.attempts = entry.attempts.saturating_add(1);
        entry.errors = entry.errors.saturating_add(1);
    }

    async fn snapshot(&self) -> HashMap<String, FormatOutcome> {
        self.inner.lock().await.clone()
    }
}

fn parse_wav_data_props(bytes: &[u8]) -> Option<(u32, u16, u16, u32)> {
    if bytes.len() < 44 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        return None;
    }
    let mut offset = 12usize;
    let mut sample_rate = 0u32;
    let mut channels = 0u16;
    let mut bits_per_sample = 0u16;
    let mut data_size = 0u32;
    while offset + 8 <= bytes.len() {
        let chunk_id = &bytes[offset..offset + 4];
        let chunk_size = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().ok()?);
        if chunk_id == b"fmt " && chunk_size >= 16 && offset + 24 <= bytes.len() {
            channels = u16::from_le_bytes(bytes[offset + 10..offset + 12].try_into().ok()?);
            sample_rate = u32::from_le_bytes(bytes[offset + 12..offset + 16].try_into().ok()?);
            bits_per_sample = u16::from_le_bytes(bytes[offset + 22..offset + 24].try_into().ok()?);
        } else if chunk_id == b"data" {
            data_size = chunk_size;
            break;
        }
        let advance = 8usize.saturating_add(chunk_size as usize);
        offset = offset.saturating_add(advance);
        if offset > bytes.len() {
            break;
        }
    }
    if sample_rate > 0 && channels > 0 && bits_per_sample > 0 && data_size > 0 {
        Some((sample_rate, channels, bits_per_sample, data_size))
    } else {
        None
    }
}

fn linear_pcm_duration_from_payload(
    payload: &AudioPayload,
    rate_hint: u32,
    bps_hint: u32,
) -> Option<u64> {
    if let Some((sr, ch, bits, data_size)) = parse_wav_data_props(&payload.bytes) {
        let sample_bytes = bytes_per_sample(bits) as u64;
        if sample_bytes == 0 || sr == 0 || ch == 0 {
            return None;
        }
        let denom = (sr as u64)
            .saturating_mul(ch as u64)
            .saturating_mul(sample_bytes);
        if denom == 0 {
            return None;
        }
        return Some((data_size as u64).saturating_mul(1000) / denom);
    }

    let is_linear = is_linear_pcm_path(Path::new(&payload.name)).is_some();
    let bits = payload.pcm_bits_per_sample.or_else(|| {
        if is_linear {
            Some(bps_hint.saturating_mul(8) as u16)
        } else {
            None
        }
    })?;
    let rate = payload.pcm_sample_rate.unwrap_or(rate_hint);
    if rate == 0 {
        return None;
    }
    let sample_bytes = bytes_per_sample(bits) as u64;
    if sample_bytes == 0 {
        return None;
    }
    let denom = (rate as u64).saturating_mul(sample_bytes);
    if denom == 0 {
        return None;
    }
    Some((payload.bytes.len() as u64).saturating_mul(1000) / denom)
}

fn expected_duration_ms_for_payload(
    payload: &AudioPayload,
    rate_hint: u32,
    bps_hint: u32,
) -> Option<u64> {
    linear_pcm_duration_from_payload(payload, rate_hint, bps_hint)
        .or_else(|| (payload.duration_ms > 0).then_some(payload.duration_ms))
}

#[derive(Debug, Default)]
struct DurationDeltaStats {
    expected_count: u64,
    sum_expected_ms: u64,
    observed: u64,
    reported_count: u64,
    sum_reported_ms: u64,
    missing_expected: u64,
    sum_delta_ms: i128,
    min_delta_ms: i64,
    max_delta_ms: i64,
}

#[derive(Clone)]
struct DurationDeltaTracker {
    expected: Arc<tokio::sync::Mutex<HashMap<PayloadKey, u64>>>,
    stats: Arc<tokio::sync::Mutex<DurationDeltaStats>>,
    rate_hint: u32,
    bps_hint: u32,
}

impl DurationDeltaTracker {
    fn new(rate_hint: u32, bps_hint: u32) -> Self {
        Self {
            expected: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            stats: Arc::new(tokio::sync::Mutex::new(DurationDeltaStats {
                expected_count: 0,
                sum_expected_ms: 0,
                observed: 0,
                reported_count: 0,
                sum_reported_ms: 0,
                missing_expected: 0,
                sum_delta_ms: 0,
                min_delta_ms: i64::MAX,
                max_delta_ms: i64::MIN,
            })),
            rate_hint,
            bps_hint,
        }
    }

    async fn register_payload(&self, payload: &AudioPayload) {
        if let Some(ms) = expected_duration_ms_for_payload(payload, self.rate_hint, self.bps_hint) {
            let mut map = self.expected.lock().await;
            map.entry(payload_identity(payload)).or_insert(ms);
        }
    }

    async fn ingest_payloads(&self, payloads: &[AudioPayload]) {
        for p in payloads {
            self.register_payload(p).await;
        }
    }

    async fn record(&self, payload: &AudioPayload, reported_ms: Option<u64>) {
        let Some(reported) = reported_ms else {
            return;
        };
        {
            let mut stats = self.stats.lock().await;
            stats.reported_count = stats.reported_count.saturating_add(1);
            stats.sum_reported_ms = stats.sum_reported_ms.saturating_add(reported);
        }
        let key = payload_identity(payload);
        let expected_ms = {
            let mut map = self.expected.lock().await;
            if let Some(v) = map.get(&key) {
                Some(*v)
            } else if let Some(ms) =
                expected_duration_ms_for_payload(payload, self.rate_hint, self.bps_hint)
            {
                map.insert(key, ms);
                Some(ms)
            } else {
                None
            }
        };
        let mut stats = self.stats.lock().await;
        if let Some(expected) = expected_ms {
            stats.expected_count = stats.expected_count.saturating_add(1);
            stats.sum_expected_ms = stats.sum_expected_ms.saturating_add(expected);
            let delta = reported as i64 - expected as i64;
            stats.observed = stats.observed.saturating_add(1);
            stats.sum_delta_ms = stats.sum_delta_ms.saturating_add(delta as i128);
            stats.min_delta_ms = stats.min_delta_ms.min(delta);
            stats.max_delta_ms = stats.max_delta_ms.max(delta);
        } else {
            stats.missing_expected = stats.missing_expected.saturating_add(1);
        }
    }

    async fn payloads_tracked(&self) -> usize {
        self.expected.lock().await.len()
    }

    async fn total_expected_ms(&self) -> u64 {
        self.expected
            .lock()
            .await
            .values()
            .copied()
            .fold(0u64, |acc, v| acc.saturating_add(v))
    }

    async fn summary_lines(&self) -> Vec<String> {
        Vec::new()
    }
}

fn infer_format_from_payload(payload: &AudioPayload) -> Option<String> {
    Path::new(&payload.name)
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
}

fn format_label_from_meta(payload: &AudioPayload, meta: &ReqLogValidation) -> String {
    meta.input_format
        .as_deref()
        .map(|s| s.to_string())
        .or_else(|| infer_format_from_payload(payload))
        .unwrap_or_else(|| "unknown".to_string())
}

async fn run_stage(
    client: &Client,
    url: &str,
    bearer: Option<&str>,
    headers: Arc<HeadersSpec>,
    concurrency: usize,
    target: usize,
    payloads: &PayloadSource,
    avg_window_s: u64,
    window_s: u64,
    error_counts: Arc<tokio::sync::Mutex<HashMap<String, usize>>>,
    failure_log: Arc<tokio::sync::Mutex<Vec<String>>>,
    format_tracker: FormatOutcomeTracker,
    chunk_ms: Option<u64>,
    rtf: u64,
    fetch_config: Option<FetchConfig>,
    ordered: bool,
    benchmark: bool,
    dir_edit_accum: Option<Arc<DirEditAccumulator>>,
    dir_latency_accum: Option<Arc<DirLatencyAccumulator>>,
    payload_latency_accum: Option<Arc<PayloadLatencyAccumulator>>,
    warmup: bool,
    callback_enabled_http: bool,
    duration_tracker: Option<Arc<DurationDeltaTracker>>,
    diarize: bool,
    chart_recorder: Option<Arc<ChartRecorder>>,
    pcm_mode: bool,
    transcript_detail_collector: TranscriptDetailCollector,
    diarized_collector: Arc<tokio::sync::Mutex<Vec<DiarizedSegment>>>,
) -> Result<StageStats> {
    let completed = Arc::new(AtomicUsize::new(0));
    let ok = Arc::new(AtomicUsize::new(0));
    let fail = Arc::new(AtomicUsize::new(0));
    let unavailable = Arc::new(AtomicUsize::new(0));
    let audio_ms_sum = Arc::new(AtomicU64::new(0));
    let latency_sum_ms = Arc::new(AtomicU64::new(0));
    let latency_min_ms = Arc::new(AtomicU64::new(u64::MAX));
    let latency_max_ms = Arc::new(AtomicU64::new(0));
    let measurement_end_ms_since = Arc::new(AtomicU64::new(0));
    // Part timings across the stage (NDJSON chunks or WS Results)
    let parts_count = Arc::new(AtomicU64::new(0));
    let parts_sum_ms = Arc::new(AtomicU64::new(0));
    let parts_min_ms = Arc::new(AtomicU64::new(u64::MAX));
    let parts_max_ms = Arc::new(AtomicU64::new(0));
    let edit_sum = Arc::new(AtomicU64::new(0));
    let edit_count = Arc::new(AtomicU64::new(0));
    // Window aggregation across sessions (WS only)
    let window_edit_sum = Arc::new(AtomicU64::new(0));
    let window_edit_count = Arc::new(AtomicU64::new(0));
    let window_started = Arc::new(AtomicBool::new(false));
    let window_start_ms_since = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicBool::new(false));
    // IO issue tracker for WS send errors
    let io_issues: Arc<tokio::sync::Mutex<Vec<IoIssueEvent>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));

    let mut handles = Vec::with_capacity(concurrency);
    let url = url.to_string();
    let bearer = bearer.unwrap_or("").to_string();

    let t0 = chart_recorder
        .as_ref()
        .map(|c| c.start_instant())
        .unwrap_or_else(Instant::now);
    let use_ws = should_use_ws(&url);
    let fetch_config = fetch_config;

    let all_payloads = Arc::new(payloads.all.clone());
    let interleaved_payloads = Arc::new(payloads.interleaved.clone());
    let per_dir_payloads = if !use_ws && payloads.is_multi_dir() {
        Some(Arc::new(payloads.per_dir.clone()))
    } else {
        None
    };
    let dir_selector = if !use_ws && payloads.is_multi_dir() && !ordered {
        per_dir_payloads
            .as_ref()
            .map(|dirs| Arc::new(DirSelector::new(dirs.clone())))
    } else {
        None
    };
    let payloads_for_selection = if use_ws {
        all_payloads.clone()
    } else if ordered && payloads.is_multi_dir() {
        interleaved_payloads.clone()
    } else {
        all_payloads.clone()
    };

    // Rolling metrics reporter
    let rolling = Arc::new(RollingMetrics::new(Duration::from_secs(avg_window_s)));
    let reporter_done = done.clone();
    let rolling_for_reporter = rolling.clone();
    let rolling_window_s = avg_window_s;
    let reporter = tokio::spawn(async move {
        use tracing::info;
        let _ = rolling_for_reporter; // captured
        // tick every second
        loop {
            if reporter_done.load(Ordering::Relaxed) {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            let snap = rolling_for_reporter.snapshot_avgs().await;
            // Build a compact key=value line, omitting missing metrics entirely
            let mut parts: Vec<String> = vec![
                "event=rolling_avg".to_string(),
                format!("window_s={}", rolling_window_s),
                format!("throughput_audio_s={:.6}", snap.throughput_audio_s),
            ];
            if let Some(v) = snap.avg_client_complete_ms {
                parts.push(format!("avg_client_complete_ms={:.6}", v));
                parts.push(format!("avg_rtt_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_api_total_ms {
                parts.push(format!("avg_api_total_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_total_ms {
                parts.push(format!("avg_total_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_gpu_ms {
                parts.push(format!("avg_gpu_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_body_ms {
                parts.push(format!("avg_body_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_queue_ms {
                parts.push(format!("avg_queue_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_decode_ms {
                parts.push(format!("avg_decode_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_infer_ms {
                parts.push(format!("avg_infer_ms={:.6}", v));
            }
            // omit mel/asr GPU-related metrics
            info!("{}", parts.join(" "));
        }
    });

    // Shared round-robin index for ordered selection across all workers (HTTP and WS)
    let order_index = if ordered {
        Some(Arc::new(AtomicUsize::new(0)))
    } else {
        None
    };

    for worker_index in 0..concurrency {
        let client = client.clone();
        let url = url.clone();
        let bearer = bearer.clone();
        let completed = completed.clone();
        let ok = ok.clone();
        let fail = fail.clone();
        let unavailable = unavailable.clone();
        let audio_ms_sum = audio_ms_sum.clone();
        // Per-task clones for WS window aggregation
        let window_edit_sum = window_edit_sum.clone();
        let window_edit_count = window_edit_count.clone();
        let window_started = window_started.clone();
        let window_start_ms_since = window_start_ms_since.clone();
        let done = done.clone();
        let payloads = payloads_for_selection.clone();
        let rolling = rolling.clone();
        let headers = headers.clone();
        // Clone latency trackers for this task
        let latency_sum_ms = latency_sum_ms.clone();
        let latency_min_ms = latency_min_ms.clone();
        let latency_max_ms = latency_max_ms.clone();
        let measurement_end_ms_since = measurement_end_ms_since.clone();
        let parts_count = parts_count.clone();
        let parts_sum_ms = parts_sum_ms.clone();
        let parts_min_ms = parts_min_ms.clone();
        let parts_max_ms = parts_max_ms.clone();
        let edit_sum = edit_sum.clone();
        let edit_count = edit_count.clone();
        let error_counts = error_counts.clone();
        let failure_log = failure_log.clone();
        let failure_log = failure_log.clone();
        let warmup_enabled = warmup;
        let dir_edit_accum = dir_edit_accum.clone();
        let dir_latency_accum = dir_latency_accum.clone();
        let payload_latency_accum = payload_latency_accum.clone();
        let fetch_config_task = fetch_config.clone();
        let format_tracker = format_tracker.clone();
        let duration_tracker = duration_tracker.clone();
        let diarize = diarize;
        let chart_recorder = chart_recorder.clone();
        let pcm_mode = pcm_mode;
        let transcript_detail_collector = transcript_detail_collector.clone();
        let diarized_collector = diarized_collector.clone();
        // Always verbose + log failures

        let order_index_task = order_index.clone();
        let dir_selector_task = dir_selector.clone();
        let io_issues_task = io_issues.clone();
        let handle = tokio::spawn(async move {
            if warmup_enabled && !use_ws && WARMUP_REQUESTS_PER_THREAD > 0 {
                run_thread_warmup_http(
                    &client,
                    &url,
                    Some(&bearer),
                    headers.as_ref(),
                    payloads.as_slice(),
                    worker_index.saturating_mul(WARMUP_REQUESTS_PER_THREAD),
                    callback_enabled_http,
                    fetch_config_task.as_ref(),
                    diarize,
                    pcm_mode,
                )
                .await;
            }
            if use_ws {
                // Persistent WS session: stream clips indefinitely per connection
                ws_session_worker(
                    &url,
                    Some(&bearer),
                    headers.user_agent.as_deref(),
                    payloads.clone(),
                    true,
                    chunk_ms,
                    rtf,
                    rolling.clone(),
                    t0,
                    target,
                    benchmark,
                    done.clone(),
                    completed.clone(),
                    ok.clone(),
                    fail.clone(),
                    audio_ms_sum.clone(),
                    latency_sum_ms.clone(),
                    latency_min_ms.clone(),
                    latency_max_ms.clone(),
                    parts_count.clone(),
                    parts_sum_ms.clone(),
                    parts_min_ms.clone(),
                    parts_max_ms.clone(),
                    edit_sum.clone(),
                    edit_count.clone(),
                    error_counts.clone(),
                    failure_log.clone(),
                    window_started.clone(),
                    window_start_ms_since.clone(),
                    window_s * 1000,
                    window_edit_sum.clone(),
                    window_edit_count.clone(),
                    order_index_task.clone(),
                    io_issues_task.clone(),
                    duration_tracker.clone(),
                    format_tracker.clone(),
                    headers.verbose,
                    headers.pretty,
                    diarize,
                    chart_recorder.clone(),
                    diarized_collector.clone(),
                    transcript_detail_collector.clone(),
                )
                .await;
            } else {
                let metrics_limit = target;
                let send_limit = if callback_enabled_http {
                    // Callback mode should send exactly target requests; overshoot can outlive
                    // callback listener wait windows for long files and skew validation.
                    target
                } else {
                    ((target as f64) * (1.0 + LOAD_OVERSHOOT_RATIO)).ceil() as usize
                };
                let send_limit = send_limit.max(metrics_limit);
                let mut recorded_completed = 0usize;
                let mut total_completed = 0usize;
                while total_completed < send_limit && !done.load(Ordering::Relaxed) {
                    // Select payload: ordered round-robin if requested; otherwise alternate dirs (HTTP) or random
                    let payload = if let Some(idx) = order_index_task
                        .as_ref()
                        .map(|rr| rr.fetch_add(1, Ordering::Relaxed))
                    {
                        if payloads.is_empty() {
                            None
                        } else {
                            if benchmark && idx >= payloads.len() {
                                break;
                            }
                            Some(payloads[idx % payloads.len()].clone())
                        }
                    } else if let Some(sel) = dir_selector_task.as_ref() {
                        sel.next_payload(false)
                    } else {
                        let mut rng = thread_rng();
                        payloads.choose(&mut rng).cloned()
                    };
                    let Some(payload) = payload else { break };

                    let pname = payload.name.clone();
                    let req_t0 = Instant::now();
                    let res = send_once(
                        &client,
                        &url,
                        Some(&bearer),
                        &payload,
                        payload.expected.as_deref(),
                        Some(rolling.clone()),
                        &headers,
                        callback_enabled_http,
                        true,
                        fetch_config_task.as_ref(),
                        diarize,
                        pcm_mode,
                    )
                    .await;
                    let req_elapsed = req_t0.elapsed().as_millis() as u64;

                    match res {
                        Ok((
                            SendOutcome::Ok,
                            _,
                            dist_opt,
                            part_times,
                            transcript_opt,
                            req_log_meta,
                            ttfb_ms_opt,
                            backend_label,
                            diarized_segs,
                            _timed_words,
                        )) => {
                            // Store diarized segments if present (only first successful result)
                            if let Some(segs) = diarized_segs {
                                if !segs.is_empty() {
                                    let mut guard = diarized_collector.lock().await;
                                    if guard.is_empty() {
                                        *guard = segs;
                                    }
                                }
                            }
                            record_backend_metric(
                                backend_label.as_deref(),
                                &url,
                                true,
                                Some(payload.duration_ms as u128),
                                ttfb_ms_opt.map(|v| v as u128),
                                dist_opt,
                            );
                            let format_label = format_label_from_meta(&payload, &req_log_meta);
                            let has_text = transcript_opt
                                .as_deref()
                                .map(|t| !t.is_empty())
                                .unwrap_or(false);
                            format_tracker.record_success(&format_label, has_text).await;
                            let record_metrics = recorded_completed < metrics_limit;
                            if record_metrics && !window_started.swap(true, Ordering::Relaxed) {
                                let ms_since = Instant::now().duration_since(t0).as_millis() as u64;
                                window_start_ms_since.store(ms_since, Ordering::Relaxed);
                            }
                            if record_metrics {
                                if let Some(tracker) = duration_tracker.as_ref() {
                                    tracker
                                        .record(&payload, req_log_meta.file_duration_ms)
                                        .await;
                                }
                                // Update latency stats
                                let ttfb_ms = ttfb_ms_opt.unwrap_or(req_elapsed);
                                latency_sum_ms.fetch_add(ttfb_ms, Ordering::Relaxed);
                                if let Some(d) = dist_opt {
                                    let expected_text =
                                        payload.expected.as_deref().unwrap_or("<none>");
                                    let actual_text =
                                        transcript_opt.as_deref().unwrap_or("<empty>");
                                    println!("expected ({}): {}", payload.name, expected_text);
                                    println!("actual   ({}): {}", payload.name, actual_text);
                                    println!("edit distance ({}): {}", payload.name, d);
                                    edit_sum.fetch_add(d as u64, Ordering::Relaxed);
                                    edit_count.fetch_add(1, Ordering::Relaxed);
                                    // Record HTTP error details (only errors, de-duplicated)
                                    if let (Some(exp), Some(trans)) =
                                        (payload.expected.as_ref(), transcript_opt.as_ref())
                                    {
                                        let norm = Normalizer::default();
                                        transcript_detail_collector
                                            .record_http_error(
                                                payload.name.clone(),
                                                norm.normalize_all(exp),
                                                norm.normalize_all(trans),
                                            )
                                            .await;
                                    }
                                }
                                if let (Some(dir), Some(acc)) =
                                    (payload.source_dir.as_ref(), dir_latency_accum.as_ref())
                                {
                                    acc.record(dir, ttfb_ms);
                                }
                                if let Some(acc) = payload_latency_accum.as_ref() {
                                    acc.record(&payload, ttfb_ms);
                                }
                                if let (Some(dir), Some(dist), Some(acc)) = (
                                    payload.source_dir.as_ref(),
                                    dist_opt,
                                    dir_edit_accum.as_ref(),
                                ) {
                                    acc.record(dir, dist);
                                }
                                // min
                                loop {
                                    let cur_min = latency_min_ms.load(Ordering::Relaxed);
                                    if ttfb_ms >= cur_min {
                                        break;
                                    }
                                    if latency_min_ms
                                        .compare_exchange(
                                            cur_min,
                                            ttfb_ms,
                                            Ordering::Relaxed,
                                            Ordering::Relaxed,
                                        )
                                        .is_ok()
                                    {
                                        break;
                                    }
                                }
                                // max
                                loop {
                                    let cur_max = latency_max_ms.load(Ordering::Relaxed);
                                    if ttfb_ms <= cur_max {
                                        break;
                                    }
                                    if latency_max_ms
                                        .compare_exchange(
                                            cur_max,
                                            ttfb_ms,
                                            Ordering::Relaxed,
                                            Ordering::Relaxed,
                                        )
                                        .is_ok()
                                    {
                                        break;
                                    }
                                }
                                // Aggregate part timings for this request
                                if !part_times.is_empty() {
                                    for t in part_times {
                                        parts_count.fetch_add(1, Ordering::Relaxed);
                                        parts_sum_ms.fetch_add(t, Ordering::Relaxed);
                                        // min
                                        loop {
                                            let cur_min = parts_min_ms.load(Ordering::Relaxed);
                                            if t >= cur_min {
                                                break;
                                            }
                                            if parts_min_ms
                                                .compare_exchange(
                                                    cur_min,
                                                    t,
                                                    Ordering::Relaxed,
                                                    Ordering::Relaxed,
                                                )
                                                .is_ok()
                                            {
                                                break;
                                            }
                                        }
                                        // max
                                        loop {
                                            let cur_max = parts_max_ms.load(Ordering::Relaxed);
                                            if t <= cur_max {
                                                break;
                                            }
                                            if parts_max_ms
                                                .compare_exchange(
                                                    cur_max,
                                                    t,
                                                    Ordering::Relaxed,
                                                    Ordering::Relaxed,
                                                )
                                                .is_ok()
                                            {
                                                break;
                                            }
                                        }
                                    }
                                }
                                let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
                                ok.fetch_add(1, Ordering::Relaxed);
                                audio_ms_sum.fetch_add(payload.duration_ms, Ordering::Relaxed);
                                if let Some(rec) = chart_recorder.as_ref() {
                                    rec.record(
                                        ttfb_ms,
                                        payload.duration_ms,
                                        payload.bytes.len() as u64,
                                        true,
                                    );
                                }
                                recorded_completed = recorded_completed.saturating_add(1);
                                update_atomic_max_u64(
                                    &measurement_end_ms_since,
                                    Instant::now().duration_since(t0).as_millis() as u64,
                                );
                            }
                            total_completed = total_completed.saturating_add(1);
                            if total_completed >= send_limit {
                                break;
                            }
                        }
                        Ok((
                            SendOutcome::Unavailable503,
                            detail,
                            _,
                            _,
                            _,
                            req_log_meta,
                            _,
                            backend_label,
                            _,
                            _,
                        )) => {
                            record_backend_metric(
                                backend_label.as_deref(),
                                &url,
                                false,
                                Some(payload.duration_ms as u128),
                                None,
                                None,
                            );
                            // Do not count towards completion; try again
                            let format_label = format_label_from_meta(&payload, &req_log_meta);
                            format_tracker.record_error(&format_label).await;
                            unavailable.fetch_add(1, Ordering::Relaxed);
                            if let Some(d) = detail {
                                let msg = d
                                    .message
                                    .clone()
                                    .unwrap_or_else(|| "Service Unavailable".to_string());
                                let line = format!(
                                    "FAIL 503 payload={} detail={}",
                                    pname,
                                    summarize_fail_detail(Some(d.clone()))
                                );
                                ::std::eprintln!("{}", &line);
                                {
                                    let mut log = failure_log.lock().await;
                                    log.push(line);
                                    if log.len() > 100 {
                                        let drop = log.len() - 100;
                                        log.drain(0..drop);
                                    }
                                }
                                // record error
                                {
                                    let mut map = error_counts.lock().await;
                                    let key = format!("503: {}", msg);
                                    *map.entry(key).or_insert(0) += 1;
                                }
                            } else {
                                let line = format!("FAIL 503 payload={}", pname);
                                ::std::eprintln!("{}", &line);
                                {
                                    let mut log = failure_log.lock().await;
                                    log.push(line);
                                    if log.len() > 100 {
                                        let drop = log.len() - 100;
                                        log.drain(0..drop);
                                    }
                                }
                                let mut map = error_counts.lock().await;
                                *map.entry("503: Service Unavailable".to_string())
                                    .or_insert(0) += 1;
                            }
                            if let Some(rec) = chart_recorder.as_ref() {
                                rec.record(req_elapsed, 0, payload.bytes.len() as u64, false);
                            }
                            continue;
                        }
                        Ok((
                            SendOutcome::Fail,
                            detail,
                            _,
                            _,
                            _,
                            req_log_meta,
                            ttfb_ms_opt,
                            backend_label,
                            _,
                            _,
                        )) => {
                            record_backend_metric(
                                backend_label.as_deref(),
                                &url,
                                false,
                                Some(payload.duration_ms as u128),
                                ttfb_ms_opt.map(|v| v as u128),
                                None,
                            );
                            let format_label = format_label_from_meta(&payload, &req_log_meta);
                            format_tracker.record_error(&format_label).await;
                            let record_metrics = recorded_completed < metrics_limit;
                            if record_metrics && !window_started.swap(true, Ordering::Relaxed) {
                                let ms_since = Instant::now().duration_since(t0).as_millis() as u64;
                                window_start_ms_since.store(ms_since, Ordering::Relaxed);
                            }
                            let ttfb_ms = ttfb_ms_opt.unwrap_or(req_elapsed);
                            if let Some(d) = detail {
                                let status_s = d
                                    .status
                                    .map(|s| s.to_string())
                                    .unwrap_or_else(|| "?".to_string());
                                let msg = d.message.clone().unwrap_or_default();
                                let line = format!(
                                    "FAIL payload={} detail={}",
                                    pname,
                                    summarize_fail_detail(Some(d.clone())),
                                );
                                ::std::eprintln!("{}", &line);
                                {
                                    let mut log = failure_log.lock().await;
                                    log.push(line);
                                    if log.len() > 100 {
                                        let drop = log.len() - 100;
                                        log.drain(0..drop);
                                    }
                                }
                                // record error
                                let key = if !msg.is_empty() {
                                    format!("{}: {}", status_s, msg)
                                } else {
                                    format!("{}", status_s)
                                };
                                let mut map = error_counts.lock().await;
                                *map.entry(key).or_insert(0) += 1;
                            } else {
                                let line = format!("FAIL payload={} (no detail)", pname);
                                ::std::eprintln!("{}", &line);
                                let mut map = error_counts.lock().await;
                                *map.entry("fail: no detail".to_string()).or_insert(0) += 1;
                                {
                                    let mut log = failure_log.lock().await;
                                    log.push(line);
                                    if log.len() > 100 {
                                        let drop = log.len() - 100;
                                        log.drain(0..drop);
                                    }
                                }
                            }
                            if record_metrics {
                                if let Some(rec) = chart_recorder.as_ref() {
                                    rec.record(
                                        ttfb_ms,
                                        payload.duration_ms,
                                        payload.bytes.len() as u64,
                                        false,
                                    );
                                }
                                audio_ms_sum.fetch_add(payload.duration_ms, Ordering::Relaxed);
                                let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
                                fail.fetch_add(1, Ordering::Relaxed);
                                recorded_completed = recorded_completed.saturating_add(1);
                                update_atomic_max_u64(
                                    &measurement_end_ms_since,
                                    Instant::now().duration_since(t0).as_millis() as u64,
                                );
                            }
                            total_completed = total_completed.saturating_add(1);
                            if total_completed >= send_limit {
                                break;
                            }
                        }
                        Err(err) => {
                            let fallback_meta = ReqLogValidation {
                                input_format: infer_format_from_payload(&payload),
                                file_duration_ms: None,
                            };
                            let format_label = format_label_from_meta(&payload, &fallback_meta);
                            format_tracker.record_error(&format_label).await;
                            let record_metrics = recorded_completed < metrics_limit;
                            if record_metrics && !window_started.swap(true, Ordering::Relaxed) {
                                let ms_since = Instant::now().duration_since(t0).as_millis() as u64;
                                window_start_ms_since.store(ms_since, Ordering::Relaxed);
                            }
                            if record_metrics {
                                let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
                                fail.fetch_add(1, Ordering::Relaxed);
                            }
                            // If this is a reqwest error, provide a detailed breakdown; otherwise, print the error.
                            let detail = if let Some(req_err) = err.downcast_ref::<reqwest::Error>()
                            {
                                describe_reqwest_error(req_err)
                            } else {
                                format!("non-reqwest error: {}", err)
                            };
                            let line = format!(
                                "FAIL payload={} transport_error={} detail={}",
                                pname, err, detail
                            );
                            ::std::eprintln!("{}", &line);
                            {
                                let mut log = failure_log.lock().await;
                                log.push(line);
                                if log.len() > 100 {
                                    let drop = log.len() - 100;
                                    log.drain(0..drop);
                                }
                            }
                            // record error using detailed classification
                            {
                                let mut map = error_counts.lock().await;
                                let key = format!("transport: {}", detail);
                                *map.entry(key).or_insert(0) += 1;
                            }
                            if record_metrics {
                                if let Some(rec) = chart_recorder.as_ref() {
                                    rec.record(
                                        req_elapsed,
                                        payload.duration_ms,
                                        payload.bytes.len() as u64,
                                        false,
                                    );
                                }
                                audio_ms_sum.fetch_add(payload.duration_ms, Ordering::Relaxed);
                                recorded_completed = recorded_completed.saturating_add(1);
                                update_atomic_max_u64(
                                    &measurement_end_ms_since,
                                    Instant::now().duration_since(t0).as_millis() as u64,
                                );
                            }
                            total_completed = total_completed.saturating_add(1);
                            if total_completed >= send_limit {
                                break;
                            }
                        }
                    }
                }
            }
        });
        handles.push(handle);
    }

    for h in handles {
        let _ = h.await;
    }

    // stop reporter
    done.store(true, Ordering::Relaxed);
    let _ = reporter.await;

    // Stage elapsed from first completion to target-th completion
    let measured_end = measurement_end_ms_since.load(Ordering::Relaxed) as u128;
    let end_since = if measured_end > 0 {
        measured_end
    } else {
        t0.elapsed().as_millis() as u128
    };
    let start_since = window_start_ms_since.load(Ordering::Relaxed) as u128;
    let elapsed_ms = if end_since > start_since {
        end_since - start_since
    } else {
        0
    };
    let okc = ok.load(Ordering::Relaxed);
    let failc = fail.load(Ordering::Relaxed);
    let unavailc = unavailable.load(Ordering::Relaxed);
    let audio_ms = audio_ms_sum.load(Ordering::Relaxed) as u128;
    // Approximate audio throughput using wall-clock elapsed for the stage.
    let throughput = if elapsed_ms > 0 {
        (audio_ms as f64 / 1000.0) / (elapsed_ms as f64 / 1000.0)
    } else {
        0.0
    };

    // Print total processed audio time in seconds
    let secs = (audio_ms as f64) / 1000.0;
    println!("Total audio processed: {:.3} seconds", secs);

    let min_opt = {
        let v = latency_min_ms.load(Ordering::Relaxed);
        if v == u64::MAX { None } else { Some(v) }
    };
    let max_opt = {
        let v = latency_max_ms.load(Ordering::Relaxed);
        if v == 0 { None } else { Some(v) }
    };
    let parts_min_opt = {
        let v = parts_min_ms.load(Ordering::Relaxed);
        if v == u64::MAX { None } else { Some(v) }
    };
    let parts_max_opt = {
        let v = parts_max_ms.load(Ordering::Relaxed);
        if v == 0 { None } else { Some(v) }
    };
    // Compute IO issue summary
    let (io_issue_count, io_issue_earliest_ms, io_issue_earliest_utts) = {
        let issues = io_issues.lock().await;
        let count = issues.len() as u128;
        if issues.is_empty() {
            (0u128, None, None)
        } else {
            let mut earliest_ms = u64::MAX;
            let mut earliest_utts = 0u64;
            for ev in issues.iter() {
                if ev.at_ms_since_start < earliest_ms {
                    earliest_ms = ev.at_ms_since_start;
                    earliest_utts = ev.utterances_completed_in_session;
                }
            }
            // Print concise summary and first few events for visibility
            println!("IO issue summary: {} occurrence(s)", issues.len());
            let earliest_s = (earliest_ms as f64) / 1000.0;
            println!(
                "Earliest IO issue at {:.3} s after start, utterances completed={}",
                earliest_s, earliest_utts
            );
            let max_list = issues.len().min(5);
            for (i, ev) in issues.iter().take(max_list).enumerate() {
                println!(
                    "  #{} at {} ms, utterances={} msg={}",
                    i + 1,
                    ev.at_ms_since_start,
                    ev.utterances_completed_in_session,
                    ev.message
                );
            }
            (count, Some(earliest_ms), Some(earliest_utts))
        }
    };

    Ok(StageStats {
        ok: okc,
        fail: failc,
        unavailable: unavailc,
        elapsed_ms,
        throughput_audio_s: throughput,
        audio_ms,
        latency_sum_ms: latency_sum_ms.load(Ordering::Relaxed) as u128,
        latency_min_ms: min_opt,
        latency_max_ms: max_opt,
        parts_count: parts_count.load(Ordering::Relaxed) as u128,
        parts_sum_ms: parts_sum_ms.load(Ordering::Relaxed) as u128,
        parts_min_ms: parts_min_opt,
        parts_max_ms: parts_max_opt,
        edit_sum: edit_sum.load(Ordering::Relaxed) as u128,
        edit_count: edit_count.load(Ordering::Relaxed) as u128,
        window_edit_sum: window_edit_sum.load(Ordering::Relaxed) as u128,
        window_edit_count: window_edit_count.load(Ordering::Relaxed) as u128,
        io_issue_count,
        io_issue_earliest_ms,
        io_issue_earliest_utts,
    })
}

#[derive(Debug, Clone)]
struct DurationStageStats {
    base: StageStats,
    avg_latency_ms: f64,
    relative_time: f64, // avg_latency_ms / payload_ms
    diarized_speaker_count: usize,
    diarized_segment_count: u128,
    diarized_response_count: u128,
    midpoint_eval_enabled: bool,
    midpoint_expected_speaker_count: usize,
    midpoint_predicted_speaker_count_max: usize,
    midpoint_response_count: u128,
    midpoint_turn_total: u128,
    midpoint_turn_covered: u128,
    midpoint_turn_correct: u128,
    sample_timed_words: Vec<TimedWord>,
}

impl DurationStageStats {
    fn midpoint_accuracy_pct(&self) -> Option<f64> {
        if self.midpoint_turn_total == 0 {
            None
        } else {
            Some((self.midpoint_turn_correct as f64 * 100.0) / (self.midpoint_turn_total as f64))
        }
    }

    fn midpoint_coverage_pct(&self) -> Option<f64> {
        if self.midpoint_turn_total == 0 {
            None
        } else {
            Some((self.midpoint_turn_covered as f64 * 100.0) / (self.midpoint_turn_total as f64))
        }
    }
}

async fn run_stage_fixed_payload(
    client: &Client,
    url: &str,
    bearer: Option<&str>,
    headers: Arc<HeadersSpec>,
    concurrency: usize,
    target: usize,
    payload: &AudioPayload,
    avg_window_s: u64,
    warmup: bool,
    callback_enabled_http: bool,
    error_counts: Arc<tokio::sync::Mutex<HashMap<String, usize>>>,
    failure_log: Arc<tokio::sync::Mutex<Vec<String>>>,
    format_tracker: FormatOutcomeTracker,
    chunk_ms: Option<u64>,
    duration_tracker: Option<Arc<DurationDeltaTracker>>,
    diarize: bool,
    chart_recorder: Option<Arc<ChartRecorder>>,
    pcm_mode: bool,
    transcript_detail_collector: TranscriptDetailCollector,
    diarized_collector: Arc<tokio::sync::Mutex<Vec<DiarizedSegment>>>,
) -> Result<DurationStageStats> {
    let completed = Arc::new(AtomicUsize::new(0));
    let ok = Arc::new(AtomicUsize::new(0));
    let fail = Arc::new(AtomicUsize::new(0));
    let unavailable = Arc::new(AtomicUsize::new(0));
    let audio_ms_sum = Arc::new(AtomicU64::new(0));
    let latency_sum_ms = Arc::new(AtomicU64::new(0));
    let latency_min_ms = Arc::new(AtomicU64::new(u64::MAX));
    let latency_max_ms = Arc::new(AtomicU64::new(0));
    let measurement_end_ms_since = Arc::new(AtomicU64::new(0));
    let parts_count = Arc::new(AtomicU64::new(0));
    let parts_sum_ms = Arc::new(AtomicU64::new(0));
    let parts_min_ms = Arc::new(AtomicU64::new(u64::MAX));
    let parts_max_ms = Arc::new(AtomicU64::new(0));
    let window_started = Arc::new(AtomicBool::new(false));
    let window_start_ms_since = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let edit_sum = Arc::new(AtomicU64::new(0));
    let edit_count = Arc::new(AtomicU64::new(0));
    let diarized_response_count = Arc::new(AtomicU64::new(0));
    let diarized_segment_count = Arc::new(AtomicU64::new(0));
    let diarized_speakers: Arc<tokio::sync::Mutex<std::collections::HashSet<String>>> =
        Arc::new(tokio::sync::Mutex::new(std::collections::HashSet::new()));
    let midpoint_response_count = Arc::new(AtomicU64::new(0));
    let midpoint_turn_total = Arc::new(AtomicU64::new(0));
    let midpoint_turn_covered = Arc::new(AtomicU64::new(0));
    let midpoint_turn_correct = Arc::new(AtomicU64::new(0));
    let midpoint_predicted_speaker_count_max = Arc::new(AtomicU64::new(0));
    let sample_timed_words: Arc<tokio::sync::Mutex<Vec<TimedWord>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let midpoint_expected_speaker_count = payload
        .expected_speaker_turns
        .iter()
        .map(|t| canonical_speaker_label(&t.speaker))
        .collect::<std::collections::HashSet<_>>()
        .len();
    let midpoint_eval_enabled = diarize && midpoint_expected_speaker_count >= 2;

    let mut handles = Vec::with_capacity(concurrency);
    let url = url.to_string();
    let bearer = bearer.unwrap_or("").to_string();
    let payload = payload.clone();

    let t0 = chart_recorder
        .as_ref()
        .map(|c| c.start_instant())
        .unwrap_or_else(Instant::now);
    let use_ws = should_use_ws(&url);

    // Rolling metrics reporter
    let rolling = Arc::new(RollingMetrics::new(Duration::from_secs(avg_window_s)));
    let reporter_done = done.clone();
    let rolling_for_reporter = rolling.clone();
    let window_s = avg_window_s;
    let reporter = tokio::spawn(async move {
        use tracing::info;
        loop {
            if reporter_done.load(Ordering::Relaxed) {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            let snap = rolling_for_reporter.snapshot_avgs().await;
            let mut parts: Vec<String> = vec![
                "event=rolling_avg".to_string(),
                format!("window_s={}", window_s),
                format!("throughput_audio_s={:.6}", snap.throughput_audio_s),
            ];
            if let Some(v) = snap.avg_client_complete_ms {
                parts.push(format!("avg_client_complete_ms={:.6}", v));
                parts.push(format!("avg_rtt_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_api_total_ms {
                parts.push(format!("avg_api_total_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_total_ms {
                parts.push(format!("avg_total_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_gpu_ms {
                parts.push(format!("avg_gpu_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_body_ms {
                parts.push(format!("avg_body_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_queue_ms {
                parts.push(format!("avg_queue_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_decode_ms {
                parts.push(format!("avg_decode_ms={:.6}", v));
            }
            if let Some(v) = snap.avg_infer_ms {
                parts.push(format!("avg_infer_ms={:.6}", v));
            }
            // omit mel/asr GPU-related metrics
            info!("{}", parts.join(" "));
        }
    });

    for _ in 0..concurrency {
        let client = client.clone();
        let url = url.clone();
        let bearer = bearer.clone();
        let completed = completed.clone();
        let ok = ok.clone();
        let fail = fail.clone();
        let unavailable = unavailable.clone();
        let audio_ms_sum = audio_ms_sum.clone();
        let latency_sum_ms = latency_sum_ms.clone();
        let latency_min_ms = latency_min_ms.clone();
        let latency_max_ms = latency_max_ms.clone();
        let measurement_end_ms_since = measurement_end_ms_since.clone();
        let parts_count = parts_count.clone();
        let parts_sum_ms = parts_sum_ms.clone();
        let parts_min_ms = parts_min_ms.clone();
        let parts_max_ms = parts_max_ms.clone();
        let window_started = window_started.clone();
        let window_start_ms_since = window_start_ms_since.clone();
        let done = done.clone();
        let payload = payload.clone();
        let rolling = rolling.clone();
        let headers = headers.clone();
        let edit_sum = edit_sum.clone();
        let edit_count = edit_count.clone();
        let diarized_response_count = diarized_response_count.clone();
        let diarized_segment_count = diarized_segment_count.clone();
        let diarized_speakers = diarized_speakers.clone();
        let midpoint_response_count = midpoint_response_count.clone();
        let midpoint_turn_total = midpoint_turn_total.clone();
        let midpoint_turn_covered = midpoint_turn_covered.clone();
        let midpoint_turn_correct = midpoint_turn_correct.clone();
        let midpoint_predicted_speaker_count_max = midpoint_predicted_speaker_count_max.clone();
        let sample_timed_words = sample_timed_words.clone();
        let midpoint_eval_enabled = midpoint_eval_enabled;
        let error_counts = error_counts.clone();
        let failure_log = failure_log.clone();
        let warmup_enabled = warmup;
        let format_tracker = format_tracker.clone();
        let duration_tracker = duration_tracker.clone();
        let diarize = diarize;
        let chart_recorder = chart_recorder.clone();
        let pcm_mode = pcm_mode;
        let transcript_detail_collector = transcript_detail_collector.clone();
        let diarized_collector = diarized_collector.clone();

        let handle = tokio::spawn(async move {
            if warmup_enabled && !use_ws && WARMUP_REQUESTS_PER_THREAD > 0 {
                run_thread_warmup_http(
                    &client,
                    &url,
                    Some(&bearer),
                    headers.as_ref(),
                    std::slice::from_ref(&payload),
                    0,
                    callback_enabled_http,
                    None,
                    diarize,
                    pcm_mode,
                )
                .await;
            }
            let mut local_completed = 0usize;
            while local_completed < target && !done.load(Ordering::Relaxed) {
                let req_t0 = Instant::now();
                let pname = payload.name.clone();
                let res = if use_ws {
                    send_once_ws(
                        &url,
                        Some(&bearer),
                        headers.user_agent.as_deref(),
                        &payload,
                        payload.expected.as_deref(),
                        chunk_ms,
                        Some(rolling.clone()),
                        headers.verbose,
                        headers.pretty,
                        diarize,
                    )
                    .await
                } else {
                    send_once(
                        &client,
                        &url,
                        Some(&bearer),
                        &payload,
                        payload.expected.as_deref(),
                        Some(rolling.clone()),
                        &headers,
                        callback_enabled_http,
                        true,
                        None,
                        diarize,
                        pcm_mode,
                    )
                    .await
                };
                let req_elapsed = req_t0.elapsed().as_millis() as u64;

                match res {
                    Ok((
                        SendOutcome::Ok,
                        _,
                        dist_opt,
                        part_times,
                        transcript_opt,
                        req_log_meta,
                        ttfb_ms_opt,
                        backend_label,
                        diarized_segs,
                        timed_words,
                    )) => {
                        // Store diarized segments if present (only first successful result)
                        if let Some(segs) = diarized_segs {
                            if !segs.is_empty() {
                                diarized_response_count.fetch_add(1, Ordering::Relaxed);
                                diarized_segment_count
                                    .fetch_add(segs.len() as u64, Ordering::Relaxed);
                                {
                                    let mut speakers = diarized_speakers.lock().await;
                                    for seg in segs.iter() {
                                        if !seg.speaker.is_empty() {
                                            speakers.insert(seg.speaker.clone());
                                        }
                                    }
                                }
                                let mut guard = diarized_collector.lock().await;
                                if guard.is_empty() {
                                    *guard = segs;
                                }
                            }
                        }
                        record_backend_metric(
                            backend_label.as_deref(),
                            &url,
                            true,
                            Some(payload.duration_ms as u128),
                            ttfb_ms_opt.map(|v| v as u128),
                            dist_opt,
                        );
                        let format_label = format_label_from_meta(&payload, &req_log_meta);
                        let has_text = transcript_opt
                            .as_deref()
                            .map(|t| !t.is_empty())
                            .unwrap_or(false);
                        format_tracker.record_success(&format_label, has_text).await;
                        let ttfb_ms = ttfb_ms_opt.unwrap_or(req_elapsed);
                        let record_metrics = local_completed < target;
                        if record_metrics {
                            if let Some(words) = timed_words.as_ref() {
                                if !words.is_empty() {
                                    let mut guard = sample_timed_words.lock().await;
                                    if guard.is_empty() {
                                        *guard = words.clone();
                                    }
                                }
                            }
                        }
                        if midpoint_eval_enabled && record_metrics {
                            if let Some(midpoint_eval) = evaluate_midpoint_diarization(
                                &payload.expected_speaker_turns,
                                timed_words.as_deref().unwrap_or(&[]),
                            ) {
                                midpoint_response_count.fetch_add(1, Ordering::Relaxed);
                                midpoint_turn_total
                                    .fetch_add(midpoint_eval.turns_total, Ordering::Relaxed);
                                midpoint_turn_covered.fetch_add(
                                    midpoint_eval.turns_with_prediction,
                                    Ordering::Relaxed,
                                );
                                midpoint_turn_correct
                                    .fetch_add(midpoint_eval.turns_correct, Ordering::Relaxed);
                                update_atomic_max_u64(
                                    &midpoint_predicted_speaker_count_max,
                                    midpoint_eval.predicted_speaker_count as u64,
                                );
                            }
                        }
                        if record_metrics {
                            if let Some(tracker) = duration_tracker.as_ref() {
                                tracker
                                    .record(&payload, req_log_meta.file_duration_ms)
                                    .await;
                            }
                            if !window_started.swap(true, Ordering::Relaxed) {
                                let ms_since = Instant::now().duration_since(t0).as_millis() as u64;
                                window_start_ms_since.store(ms_since, Ordering::Relaxed);
                            }
                            latency_sum_ms.fetch_add(ttfb_ms, Ordering::Relaxed);
                            if let Some(d) = dist_opt {
                                let expected_text = payload.expected.as_deref().unwrap_or("<none>");
                                let actual_text = transcript_opt.as_deref().unwrap_or("<empty>");
                                println!("expected ({}): {}", payload.name, expected_text);
                                println!("actual   ({}): {}", payload.name, actual_text);
                                println!("edit distance ({}): {}", payload.name, d);
                                edit_sum.fetch_add(d as u64, Ordering::Relaxed);
                                edit_count.fetch_add(1, Ordering::Relaxed);
                                // Record HTTP error details (only errors, de-duplicated)
                                if let (Some(exp), Some(trans)) =
                                    (payload.expected.as_ref(), transcript_opt.as_ref())
                                {
                                    let norm = Normalizer::default();
                                    transcript_detail_collector
                                        .record_http_error(
                                            payload.name.clone(),
                                            norm.normalize_all(exp),
                                            norm.normalize_all(trans),
                                        )
                                        .await;
                                }
                            }
                            if let Some(rec) = chart_recorder.as_ref() {
                                rec.record(
                                    ttfb_ms,
                                    payload.duration_ms,
                                    payload.bytes.len() as u64,
                                    true,
                                );
                            }
                            // min
                            loop {
                                let cur_min = latency_min_ms.load(Ordering::Relaxed);
                                if ttfb_ms >= cur_min {
                                    break;
                                }
                                if latency_min_ms
                                    .compare_exchange(
                                        cur_min,
                                        ttfb_ms,
                                        Ordering::Relaxed,
                                        Ordering::Relaxed,
                                    )
                                    .is_ok()
                                {
                                    break;
                                }
                            }
                            // max
                            loop {
                                let cur_max = latency_max_ms.load(Ordering::Relaxed);
                                if ttfb_ms <= cur_max {
                                    break;
                                }
                                if latency_max_ms
                                    .compare_exchange(
                                        cur_max,
                                        ttfb_ms,
                                        Ordering::Relaxed,
                                        Ordering::Relaxed,
                                    )
                                    .is_ok()
                                {
                                    break;
                                }
                            }
                            // Aggregate part timings
                            if !part_times.is_empty() {
                                for t in part_times {
                                    parts_count.fetch_add(1, Ordering::Relaxed);
                                    parts_sum_ms.fetch_add(t, Ordering::Relaxed);
                                    // min
                                    loop {
                                        let cur_min = parts_min_ms.load(Ordering::Relaxed);
                                        if t >= cur_min {
                                            break;
                                        }
                                        if parts_min_ms
                                            .compare_exchange(
                                                cur_min,
                                                t,
                                                Ordering::Relaxed,
                                                Ordering::Relaxed,
                                            )
                                            .is_ok()
                                        {
                                            break;
                                        }
                                    }
                                    // max
                                    loop {
                                        let cur_max = parts_max_ms.load(Ordering::Relaxed);
                                        if t <= cur_max {
                                            break;
                                        }
                                        if parts_max_ms
                                            .compare_exchange(
                                                cur_max,
                                                t,
                                                Ordering::Relaxed,
                                                Ordering::Relaxed,
                                            )
                                            .is_ok()
                                        {
                                            break;
                                        }
                                    }
                                }
                            }
                            let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
                            ok.fetch_add(1, Ordering::Relaxed);
                            audio_ms_sum.fetch_add(payload.duration_ms, Ordering::Relaxed);
                            update_atomic_max_u64(
                                &measurement_end_ms_since,
                                Instant::now().duration_since(t0).as_millis() as u64,
                            );
                            local_completed = local_completed.saturating_add(1);
                        }
                        if local_completed >= target {
                            break;
                        }
                    }
                    Ok((
                        SendOutcome::Unavailable503,
                        detail,
                        _,
                        _,
                        _,
                        req_log_meta,
                        _,
                        backend_label,
                        _,
                        _,
                    )) => {
                        record_backend_metric(
                            backend_label.as_deref(),
                            &url,
                            false,
                            Some(payload.duration_ms as u128),
                            None,
                            None,
                        );
                        let format_label = format_label_from_meta(&payload, &req_log_meta);
                        format_tracker.record_error(&format_label).await;
                        unavailable.fetch_add(1, Ordering::Relaxed);
                        if let Some(d) = detail {
                            let msg = d
                                .message
                                .clone()
                                .unwrap_or_else(|| "Service Unavailable".to_string());
                            let line = format!(
                                "FAIL 503 payload={} detail={}",
                                pname,
                                summarize_fail_detail(Some(d.clone()))
                            );
                            ::std::eprintln!("{}", &line);
                            {
                                let mut log = failure_log.lock().await;
                                log.push(line);
                                if log.len() > 100 {
                                    let drop = log.len() - 100;
                                    log.drain(0..drop);
                                }
                            }
                            // record error
                            {
                                let mut map = error_counts.lock().await;
                                let key = format!("503: {}", msg);
                                *map.entry(key).or_insert(0) += 1;
                            }
                        } else {
                            let line = format!("FAIL 503 payload={}", pname);
                            ::std::eprintln!("{}", &line);
                            {
                                let mut log = failure_log.lock().await;
                                log.push(line);
                                if log.len() > 100 {
                                    let drop = log.len() - 100;
                                    log.drain(0..drop);
                                }
                            }
                            let mut map = error_counts.lock().await;
                            *map.entry("503: Service Unavailable".to_string())
                                .or_insert(0) += 1;
                        }
                        if let Some(rec) = chart_recorder.as_ref() {
                            rec.record(
                                req_elapsed,
                                payload.duration_ms,
                                payload.bytes.len() as u64,
                                false,
                            );
                        }
                        continue;
                    }
                    Ok((
                        SendOutcome::Fail,
                        detail,
                        _,
                        _,
                        _,
                        req_log_meta,
                        ttfb_ms_opt,
                        backend_label,
                        _,
                        _,
                    )) => {
                        record_backend_metric(
                            backend_label.as_deref(),
                            &url,
                            false,
                            Some(payload.duration_ms as u128),
                            ttfb_ms_opt.map(|v| v as u128),
                            None,
                        );
                        let format_label = format_label_from_meta(&payload, &req_log_meta);
                        format_tracker.record_error(&format_label).await;
                        let record_metrics = local_completed < target;
                        if record_metrics && !window_started.swap(true, Ordering::Relaxed) {
                            let ms_since = Instant::now().duration_since(t0).as_millis() as u64;
                            window_start_ms_since.store(ms_since, Ordering::Relaxed);
                        }
                        let ttfb_ms = ttfb_ms_opt.unwrap_or(req_elapsed);
                        if let Some(d) = detail {
                            let status_s = d
                                .status
                                .map(|s| s.to_string())
                                .unwrap_or_else(|| "?".to_string());
                            let msg = d.message.clone().unwrap_or_default();
                            let line = format!(
                                "FAIL payload={} detail={}",
                                pname,
                                summarize_fail_detail(Some(d.clone())),
                            );
                            ::std::eprintln!("{}", &line);
                            {
                                let mut log = failure_log.lock().await;
                                log.push(line);
                                if log.len() > 100 {
                                    let drop = log.len() - 100;
                                    log.drain(0..drop);
                                }
                            }
                            // record error
                            let key = if !msg.is_empty() {
                                format!("{}: {}", status_s, msg)
                            } else {
                                format!("{}", status_s)
                            };
                            let mut map = error_counts.lock().await;
                            *map.entry(key).or_insert(0) += 1;
                        } else {
                            let line = format!("FAIL payload={} (no detail)", pname);
                            eprintln!("{}", &line);
                            let mut map = error_counts.lock().await;
                            *map.entry("fail: no detail".to_string()).or_insert(0) += 1;
                            {
                                let mut log = failure_log.lock().await;
                                log.push(line);
                                if log.len() > 100 {
                                    let drop = log.len() - 100;
                                    log.drain(0..drop);
                                }
                            }
                        }
                        if record_metrics {
                            if let Some(rec) = chart_recorder.as_ref() {
                                rec.record(
                                    ttfb_ms,
                                    payload.duration_ms,
                                    payload.bytes.len() as u64,
                                    false,
                                );
                            }
                            audio_ms_sum.fetch_add(payload.duration_ms, Ordering::Relaxed);
                            let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
                            fail.fetch_add(1, Ordering::Relaxed);
                            update_atomic_max_u64(
                                &measurement_end_ms_since,
                                Instant::now().duration_since(t0).as_millis() as u64,
                            );
                            local_completed = local_completed.saturating_add(1);
                        }
                        if local_completed >= target {
                            break;
                        }
                    }
                    Err(err) => {
                        let fallback_meta = ReqLogValidation {
                            input_format: infer_format_from_payload(&payload),
                            file_duration_ms: None,
                        };
                        let format_label = format_label_from_meta(&payload, &fallback_meta);
                        format_tracker.record_error(&format_label).await;
                        if !window_started.swap(true, Ordering::Relaxed) {
                            let ms_since = Instant::now().duration_since(t0).as_millis() as u64;
                            window_start_ms_since.store(ms_since, Ordering::Relaxed);
                        }
                        let _ = completed.fetch_add(1, Ordering::Relaxed) + 1;
                        fail.fetch_add(1, Ordering::Relaxed);
                        // If this is a reqwest error, provide a detailed breakdown; otherwise, print the error.
                        let detail = if let Some(req_err) = err.downcast_ref::<reqwest::Error>() {
                            describe_reqwest_error(req_err)
                        } else {
                            format!("non-reqwest error: {}", err)
                        };
                        eprintln!(
                            "FAIL payload={} transport_error={} detail={}",
                            pname, err, detail
                        );
                        // record error using detailed classification
                        {
                            let mut map = error_counts.lock().await;
                            let key = format!("transport: {}", detail);
                            *map.entry(key).or_insert(0) += 1;
                        }
                        let record_metrics = local_completed < target;
                        if record_metrics {
                            if let Some(rec) = chart_recorder.as_ref() {
                                rec.record(
                                    req_elapsed,
                                    payload.duration_ms,
                                    payload.bytes.len() as u64,
                                    false,
                                );
                            }
                            audio_ms_sum.fetch_add(payload.duration_ms, Ordering::Relaxed);
                            update_atomic_max_u64(
                                &measurement_end_ms_since,
                                Instant::now().duration_since(t0).as_millis() as u64,
                            );
                            local_completed = local_completed.saturating_add(1);
                        }
                        if local_completed >= target {
                            break;
                        }
                    }
                }
            }
        });
        handles.push(handle);
    }

    for h in handles {
        let _ = h.await;
    }

    // stop reporter
    done.store(true, Ordering::Relaxed);
    let _ = reporter.await;

    let measured_end = measurement_end_ms_since.load(Ordering::Relaxed) as u128;
    let end_since = if measured_end > 0 {
        measured_end
    } else {
        t0.elapsed().as_millis() as u128
    };
    let start_since = window_start_ms_since.load(Ordering::Relaxed) as u128;
    let elapsed_ms = if end_since > start_since {
        end_since - start_since
    } else {
        0
    };
    let okc = ok.load(Ordering::Relaxed);
    let failc = fail.load(Ordering::Relaxed);
    let unavailc = unavailable.load(Ordering::Relaxed);
    let audio_ms = audio_ms_sum.load(Ordering::Relaxed) as u128;

    let avg_latency_ms = if okc > 0 {
        (latency_sum_ms.load(Ordering::Relaxed) as f64) / (okc as f64)
    } else {
        0.0
    };
    // Relative time vs. real-time (x): avg wall ms divided by payload ms
    let relative_time = if payload.duration_ms > 0 {
        avg_latency_ms / (payload.duration_ms as f64)
    } else {
        0.0
    };

    let base = StageStats {
        ok: okc,
        fail: failc,
        unavailable: unavailc,
        elapsed_ms,
        throughput_audio_s: if elapsed_ms > 0 {
            (audio_ms as f64 / 1000.0) / (elapsed_ms as f64 / 1000.0)
        } else {
            0.0
        },
        audio_ms,
        latency_sum_ms: latency_sum_ms.load(Ordering::Relaxed) as u128,
        latency_min_ms: {
            let v = latency_min_ms.load(Ordering::Relaxed);
            if v == u64::MAX { None } else { Some(v) }
        },
        latency_max_ms: {
            let v = latency_max_ms.load(Ordering::Relaxed);
            if v == 0 { None } else { Some(v) }
        },
        parts_count: parts_count.load(Ordering::Relaxed) as u128,
        parts_sum_ms: parts_sum_ms.load(Ordering::Relaxed) as u128,
        parts_min_ms: {
            let v = parts_min_ms.load(Ordering::Relaxed);
            if v == u64::MAX { None } else { Some(v) }
        },
        parts_max_ms: {
            let v = parts_max_ms.load(Ordering::Relaxed);
            if v == 0 { None } else { Some(v) }
        },
        edit_sum: edit_sum.load(Ordering::Relaxed) as u128,
        edit_count: edit_count.load(Ordering::Relaxed) as u128,
        window_edit_sum: 0,
        window_edit_count: 0,
        io_issue_count: 0,
        io_issue_earliest_ms: None,
        io_issue_earliest_utts: None,
    };

    // Print total processed audio time in seconds
    let secs = (audio_ms as f64) / 1000.0;
    println!("Total audio processed: {:.3} seconds", secs);

    let diarized_speaker_count = {
        let speakers = diarized_speakers.lock().await;
        speakers.len()
    };
    let sample_timed_words = {
        let guard = sample_timed_words.lock().await;
        guard.clone()
    };

    Ok(DurationStageStats {
        base,
        avg_latency_ms,
        relative_time,
        diarized_speaker_count,
        diarized_segment_count: diarized_segment_count.load(Ordering::Relaxed) as u128,
        diarized_response_count: diarized_response_count.load(Ordering::Relaxed) as u128,
        midpoint_eval_enabled,
        midpoint_expected_speaker_count,
        midpoint_predicted_speaker_count_max: midpoint_predicted_speaker_count_max
            .load(Ordering::Relaxed) as usize,
        midpoint_response_count: midpoint_response_count.load(Ordering::Relaxed) as u128,
        midpoint_turn_total: midpoint_turn_total.load(Ordering::Relaxed) as u128,
        midpoint_turn_covered: midpoint_turn_covered.load(Ordering::Relaxed) as u128,
        midpoint_turn_correct: midpoint_turn_correct.load(Ordering::Relaxed) as u128,
        sample_timed_words,
    })
}

enum SendOutcome {
    Ok,
    Unavailable503,
    Fail,
}

#[derive(Debug, Clone)]
struct FailDetail {
    status: Option<u16>,
    message: Option<String>,
    body_preview: Option<String>,
    response_headers: Vec<(String, String)>,
}

const RELEVANT_FAILURE_RESPONSE_HEADERS: &[&str] = &[
    "content-type",
    "server",
    "via",
    "x-cache",
    "x-amz-cf-id",
    "x-amz-cf-pop",
    "cf-ray",
    "retry-after",
    "x-error-type",
    "x-ratelimit-limit",
    "x-org-id",
    "x-haproxy-server",
    "x-backend-label",
];

fn truncate_preview_chars(input: &str, limit: usize) -> String {
    input.chars().take(limit).collect()
}

fn capture_relevant_response_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    let mut captured = Vec::new();
    for name in RELEVANT_FAILURE_RESPONSE_HEADERS {
        let values: Vec<String> = headers
            .get_all(*name)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(|value| truncate_preview_chars(value, 200))
            .collect();
        if !values.is_empty() {
            captured.push(((*name).to_string(), values.join(", ")));
        }
    }
    captured
}

fn summarize_fail_detail(detail: Option<FailDetail>) -> String {
    match detail {
        Some(FailDetail {
            status,
            message,
            body_preview,
            response_headers,
        }) => {
            let mut parts: Vec<String> = Vec::new();
            if let Some(s) = status {
                parts.push(format!("status {}", s));
            }
            if let Some(m) = message {
                parts.push(m);
            }
            if !response_headers.is_empty() {
                let headers = response_headers
                    .into_iter()
                    .map(|(name, value)| format!("{}={}", name, value))
                    .collect::<Vec<_>>()
                    .join("; ");
                parts.push(format!("headers: {}", headers));
            }
            if let Some(body) = body_preview {
                let preview = truncate_preview_chars(&body, 200);
                parts.push(format!("body: {}", preview));
            }
            if parts.is_empty() {
                "no detail".to_string()
            } else {
                parts.join(" | ")
            }
        }
        None => "no detail".to_string(),
    }
}

fn announce_warmup(warmup: bool, use_ws: bool) {
    if warmup {
        if !use_ws && WARMUP_REQUESTS_PER_THREAD > 0 {
            println!(
                "[warmup] Each worker will run {} consecutive payload request(s) before measurement (silent unless errors)",
                WARMUP_REQUESTS_PER_THREAD
            );
        } else if use_ws {
            println!("[warmup] Skipping per-worker warmup for WebSocket targets");
        }
    } else {
        println!("[warmup] Disabled (enable --warmup to send pre-test warmup requests)");
    }
}

async fn run_thread_warmup_http(
    client: &Client,
    url: &str,
    bearer: Option<&str>,
    headers: &HeadersSpec,
    payloads: &[AudioPayload],
    start_index: usize,
    callback_active: bool,
    fetch_config: Option<&FetchConfig>,
    diarize: bool,
    pcm_mode: bool,
) {
    if payloads.is_empty() {
        return;
    }

    for i in 0..WARMUP_REQUESTS_PER_THREAD {
        let payload = &payloads[(start_index + i) % payloads.len()];
        match send_once(
            client,
            url,
            bearer,
            payload,
            payload.expected.as_deref(),
            None,
            headers,
            callback_active,
            false,
            fetch_config,
            diarize,
            pcm_mode,
        )
        .await
        {
            Ok((SendOutcome::Ok, ..)) => {}
            Ok((SendOutcome::Unavailable503, detail, ..)) => {
                println!(
                    "[warmup {}/{}] 503: {}",
                    i + 1,
                    WARMUP_REQUESTS_PER_THREAD,
                    summarize_fail_detail(detail)
                );
            }
            Ok((SendOutcome::Fail, detail, ..)) => {
                println!(
                    "[warmup {}/{}] fail: {}",
                    i + 1,
                    WARMUP_REQUESTS_PER_THREAD,
                    summarize_fail_detail(detail)
                );
            }
            Err(e) => {
                println!(
                    "[warmup {}/{}] request error: {}",
                    i + 1,
                    WARMUP_REQUESTS_PER_THREAD,
                    e
                );
            }
        }
    }
}

#[allow(dead_code)]
async fn run_thread_warmup_ws(
    url: &str,
    bearer: Option<&str>,
    user_agent: Option<&str>,
    payload: &AudioPayload,
    chunk_ms: Option<u64>,
    verbose: bool,
    pretty: bool,
    diarize: bool,
) {
    for i in 0..WARMUP_REQUESTS_PER_THREAD {
        match send_once_ws(
            url,
            bearer,
            user_agent,
            payload,
            payload.expected.as_deref(),
            chunk_ms,
            None,
            verbose,
            pretty,
            diarize,
        )
        .await
        {
            Ok((SendOutcome::Ok, ..)) => {}
            Ok((SendOutcome::Unavailable503, detail, ..)) => {
                println!(
                    "[warmup {}/{}] 503: {}",
                    i + 1,
                    WARMUP_REQUESTS_PER_THREAD,
                    summarize_fail_detail(detail)
                );
            }
            Ok((SendOutcome::Fail, detail, ..)) => {
                println!(
                    "[warmup {}/{}] fail: {}",
                    i + 1,
                    WARMUP_REQUESTS_PER_THREAD,
                    summarize_fail_detail(detail)
                );
            }
            Err(e) => {
                println!(
                    "[warmup {}/{}] request error: {}",
                    i + 1,
                    WARMUP_REQUESTS_PER_THREAD,
                    e
                );
            }
        }
    }
}

async fn run_basic_prewarm(
    client: &Client,
    url: &str,
    bearer: Option<&str>,
    headers: &HeadersSpec,
    payload: &AudioPayload,
    chunk_ms: Option<u64>,
    verbose: bool,
    pretty: bool,
    diarize: bool,
    callback_active: bool,
    fetch_config: Option<&FetchConfig>,
    pcm_mode: bool,
) {
    println!("[prewarm] Sending first payload with standard client...");
    let bearer = bearer.filter(|b| !b.is_empty());
    let res = if should_use_ws(url) {
        send_once_ws(
            url,
            bearer,
            headers.user_agent.as_deref(),
            payload,
            payload.expected.as_deref(),
            chunk_ms,
            None,
            verbose,
            pretty,
            diarize,
        )
        .await
    } else {
        send_once(
            client,
            url,
            bearer,
            payload,
            payload.expected.as_deref(),
            None,
            headers,
            callback_active,
            true,
            fetch_config,
            diarize,
            pcm_mode,
        )
        .await
    };
    match res {
        Ok((SendOutcome::Ok, ..)) => {
            println!("[prewarm] Completed successfully");
        }
        Ok((SendOutcome::Unavailable503, detail, ..)) => {
            println!(
                "[prewarm] Received 503 (continuing): {}",
                summarize_fail_detail(detail)
            );
        }
        Ok((SendOutcome::Fail, detail, ..)) => {
            println!("[prewarm] Failed: {}", summarize_fail_detail(detail));
        }
        Err(e) => {
            println!("[prewarm] Request error: {}", e);
        }
    }
}

async fn deepgram_http_prewarm(
    client: &Client,
    url: &str,
    bearer_header: &str,
    headers: &HeadersSpec,
    payload: &AudioPayload,
    verbose: bool,
    fetch_config: Option<&FetchConfig>,
) -> Result<(bool, String)> {
    if verbose {
        println!("[deepgram prewarm] Validating HTTP response shape with Deepgram SDK...");
    }
    let final_url = url_with_payload_hints(url, payload).unwrap_or_else(|_| url.to_string());
    let mut req = client.post(&final_url);
    if !bearer_header.is_empty() {
        req = req.header("Authorization", bearer_header);
    }
    req = req.header("API_METRICS_LOG_LEVEL", "trace");
    if let Some(ua) = headers.user_agent.as_deref() {
        req = req.header("User-Agent", ua);
    }
    if let Some(acc) = headers.accept.as_deref() {
        req = req.header("Accept", acc);
    }
    if let Some(ct) = headers.content_type.as_deref() {
        let mut final_ct = ct;
        if ct.eq_ignore_ascii_case("application/octet-stream")
            && payload.name.to_ascii_lowercase().ends_with(".wav")
        {
            final_ct = "audio/wav";
        }
        req = req.header("Content-Type", final_ct);
    }

    if let Some(cfg) = fetch_config {
        let fetch_target = cfg
            .url_for(payload)
            .ok_or_else(|| anyhow!("missing fetch URL for {}", payload.name))?;
        req = req.query(&[("url", fetch_target)]);
        req = req.body(Bytes::new());
    } else {
        req = req.body(payload.bytes.clone());
    }
    let resp = req.send().await?;
    let status = resp.status();
    let ctype = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let body_txt = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let note = format!(
            "status {} (preview {})",
            status,
            body_txt.chars().take(64).collect::<String>()
        );
        if verbose {
            println!("[deepgram prewarm] Skipping SDK validation: {}", note);
        }
        return Ok((false, note));
    }
    if ctype.contains("ndjson") {
        if verbose {
            println!(
                "[deepgram prewarm] Skipping SDK validation: NDJSON streaming response detected"
            );
        }
        return Ok((false, "ndjson stream".to_string()));
    }

    match serde_json::from_str::<DeepgramBatchResponse>(&body_txt) {
        Ok(parsed) => {
            let transcript = parsed
                .results
                .channels
                .get(0)
                .and_then(|c| c.alternatives.get(0))
                .map(|a| a.transcript.trim().to_string())
                .unwrap_or_default();
            if verbose {
                if transcript.is_empty() {
                    println!("[deepgram prewarm] Deepgram SDK parsed response (transcript empty)");
                } else {
                    println!(
                        "[deepgram prewarm] Deepgram SDK parsed response transcript: {}",
                        transcript
                    );
                }
            }
            Ok((true, "HTTP parsed".to_string()))
        }
        Err(e) => {
            let err_msg = e.to_string();
            // Deepgram deprecated `transaction_key`; tolerate responses that omit it.
            if err_msg.contains("transaction_key") {
                if let Ok(mut val) = serde_json::from_str::<serde_json::Value>(&body_txt) {
                    let inserted = val
                        .get_mut("metadata")
                        .and_then(|m| m.as_object_mut())
                        .map(|m| {
                            m.entry("transaction_key".to_string())
                                .or_insert_with(|| serde_json::Value::String(String::new()));
                        })
                        .is_some();
                    if inserted {
                        if let Ok(parsed) = serde_json::from_value::<DeepgramBatchResponse>(val) {
                            let transcript = parsed
                                .results
                                .channels
                                .get(0)
                                .and_then(|c| c.alternatives.get(0))
                                .map(|a| a.transcript.trim().to_string())
                                .unwrap_or_default();
                            if verbose {
                                if transcript.is_empty() {
                                    println!(
                                        "[deepgram prewarm] Deepgram SDK parsed response without transaction_key (transcript empty)"
                                    );
                                } else {
                                    println!(
                                        "[deepgram prewarm] Deepgram SDK parsed response without transaction_key: {}",
                                        transcript
                                    );
                                }
                            }
                            return Ok((true, "HTTP parsed (no transaction_key)".to_string()));
                        }
                    }
                }
            }
            if verbose {
                println!(
                    "[deepgram prewarm] Deepgram SDK deserialization failed: {}",
                    err_msg
                );
            }
            Ok((false, format!("SDK parse error: {}", err_msg)))
        }
    }
}

async fn deepgram_ws_prewarm(
    url: &str,
    bearer_header: &str,
    user_agent: Option<&str>,
    payload: &AudioPayload,
    chunk_ms: Option<u64>,
    verbose: bool,
) -> Result<(bool, String)> {
    if verbose {
        println!("[deepgram prewarm] Validating WS response shape with Deepgram SDK...");
    }
    let final_url = url_with_payload_hints(url, payload).unwrap_or_else(|_| url.to_string());
    let ws_url = to_ws_url(&final_url)?;

    // Build connector for WSS with insecure TLS (None for ws://)
    let connector = build_ws_connector(&ws_url);
    let use_insecure_wss = ws_url.starts_with("wss://") && connector.is_some();

    let mut request = ws_url
        .into_client_request()
        .with_context(|| "building WS request for Deepgram prewarm")?;
    {
        let headers = request.headers_mut();
        if !bearer_header.is_empty() {
            headers.insert("Authorization", bearer_header.parse().unwrap());
        }
        if let Some(ua) = user_agent {
            if let Ok(val) = ua.parse() {
                headers.insert("User-Agent", val);
            }
        }
    }
    let (mut ws_stream, _resp) = if use_insecure_wss {
        connect_async_tls_with_config(request, None, false, connector)
            .await
            .with_context(|| "connecting WS for Deepgram prewarm")?
    } else {
        connect_async(request)
            .await
            .with_context(|| "connecting WS for Deepgram prewarm")?
    };

    let (pcm, rate, ch, bps) = extract_linear_pcm_from_payload(payload)?;
    if !(rate == LINEAR_PCM_RATE && ch == 1 && bps == 16) && verbose {
        println!(
            "[deepgram prewarm] Non-16k/mono/16b payload ({} Hz, {} ch, {} bps); streaming with 16k/mono/16b pacing and even byte chunks.",
            rate, ch, bps
        );
    }
    let sample_bytes = bytes_per_sample(bps);
    let (_chunk_ms_val, chunk_bytes) = ws_chunk_bytes(chunk_ms, rate, ch, sample_bytes);
    let mut sent = 0usize;
    while sent < pcm.len() {
        let proposed_end = sent.saturating_add(chunk_bytes);
        let end = even_chunk_end(sent, proposed_end, pcm.len(), sample_bytes);
        let slice = &pcm[sent..end];
        ws_stream
            .send(WsMessage::Binary(slice.to_vec()))
            .await
            .with_context(|| "sending WS binary frame for Deepgram prewarm")?;
        sent = end;
    }
    let tail_ms: u64 = 600;
    let tail_bytes = (tail_ms * bytes_per_ms(rate, ch, bps)) as usize;
    if tail_bytes > 0 {
        let zeros = vec![0u8; tail_bytes];
        let _ = ws_stream.send(WsMessage::Binary(zeros)).await;
    }
    let _ = ws_stream
        .send(WsMessage::Text("{\"type\":\"CloseStream\"}".into()))
        .await;

    let mut parsed_any = false;
    let mut parse_error: Option<String> = None;
    let receive_deadline_ms: u64 = 4000;
    let req_start = Instant::now();
    let mut last_msg_ms = 0u64;

    loop {
        let now_ms = req_start.elapsed().as_millis() as u64;
        if now_ms.saturating_sub(last_msg_ms) >= receive_deadline_ms {
            break;
        }
        let maybe_msg = tokio::time::timeout(Duration::from_millis(500), ws_stream.next()).await;
        let opt = match maybe_msg {
            Ok(x) => x,
            Err(_) => None,
        };
        let Some(msg) = opt else { continue };
        match msg {
            Ok(WsMessage::Text(txt)) => {
                match serde_json::from_str::<DeepgramStreamResponse>(&txt) {
                    Ok(_) => {
                        parsed_any = true;
                    }
                    Err(e) => {
                        parse_error.get_or_insert(e.to_string());
                    }
                }
                last_msg_ms = req_start.elapsed().as_millis() as u64;
            }
            Ok(WsMessage::Close(_)) => {
                break;
            }
            Ok(_) => {}
            Err(e) => {
                parse_error = Some(e.to_string());
                break;
            }
        }
    }
    let _ = ws_stream.close(None).await;

    if parsed_any {
        if verbose {
            println!("[deepgram prewarm] WS response parsed by Deepgram SDK");
        }
        Ok((true, "WS parsed".to_string()))
    } else if let Some(err) = parse_error {
        if verbose {
            println!("[deepgram prewarm] WS validation failed: {}", err);
        }
        Ok((false, format!("WS parse error: {}", err)))
    } else {
        if verbose {
            println!("[deepgram prewarm] WS validation skipped: no text messages parsed");
        }
        Ok((false, "WS no text parsed".to_string()))
    }
}

async fn run_deepgram_prewarm(
    client: &Client,
    url: &str,
    bearer: Option<&str>,
    headers: &HeadersSpec,
    payload: &AudioPayload,
    chunk_ms: Option<u64>,
    verbose: bool,
    fetch_config: Option<&FetchConfig>,
    status: Option<Arc<PrewarmStatus>>,
) {
    let bearer_header = format_authorization_header(bearer).unwrap_or_default();
    let (ok, note) = if should_use_ws(url) {
        match deepgram_ws_prewarm(
            url,
            &bearer_header,
            headers.user_agent.as_deref(),
            payload,
            chunk_ms,
            verbose,
        )
        .await
        {
            Ok((v, n)) => (v, n),
            Err(e) => {
                if verbose {
                    println!(
                        "[deepgram prewarm] WS validation skipped due to error: {}",
                        e
                    );
                }
                (false, format!("WS error: {}", e))
            }
        }
    } else {
        match deepgram_http_prewarm(
            client,
            url,
            &bearer_header,
            headers,
            payload,
            verbose,
            fetch_config,
        )
        .await
        {
            Ok((v, n)) => (v, n),
            Err(e) => {
                if verbose {
                    println!(
                        "[deepgram prewarm] HTTP validation skipped due to error: {}",
                        e
                    );
                }
                (false, format!("HTTP error: {}", e))
            }
        }
    };
    if let Some(st) = status {
        st.record(ok, note);
    }
}

// ============================================================================
// Deepgram SDK API Compatibility Tests - Helper Functions
// ============================================================================

/// Load a single audio file as a payload
async fn load_payload(path: &Path) -> Result<AudioPayload> {
    let bytes = fs::read(path)
        .await
        .with_context(|| format!("Failed to read {}", path.display()))?;

    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("audio")
        .to_string();

    Ok(AudioPayload {
        name,
        bytes: Bytes::from(bytes),
        duration_ms: 0, // Will be calculated if needed
        expected: None,
        expected_parts: Vec::new(),
        expected_speaker_turns: Vec::new(),
        source_dir: None,
        fetch_path: None,
        pcm_bits_per_sample: None,
        pcm_sample_rate: None,
    })
}

/// Find audio files in a directory
async fn find_audio_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    let mut entries = fs::read_dir(dir)
        .await
        .with_context(|| format!("Failed to read directory {}", dir.display()))?;

    while let Some(ent) = entries.next_entry().await? {
        let p = ent.path();
        if !p.is_file() {
            continue;
        }

        // Check for audio file extensions
        if let Some(ext) = p.extension().and_then(|s| s.to_str()) {
            let ext_lower = ext.to_lowercase();
            if matches!(
                ext_lower.as_str(),
                "wav" | "mp3" | "m4a" | "flac" | "opus" | "ogg" | "webm"
            ) {
                files.push(p);
            }
        }
    }

    files.sort();

    if files.is_empty() {
        return Err(anyhow!("No audio files found in {}", dir.display()));
    }

    Ok(files)
}

// ============================================================================
// Deepgram SDK API Compatibility Tests
// ============================================================================

/// SDK test options - all available Options::builder() settings
#[derive(Debug, Clone, Default)]
struct SdkTestOptions {
    /// Enable punctuation
    punctuate: bool,
    /// Enable speaker diarization
    diarize: bool,
    /// Enable smart formatting
    smart_format: bool,
    /// Set language (e.g., "en", "es")
    language: Option<String>,
    /// Keywords for boosting
    keywords: Option<Vec<String>>,
    /// Enable profanity filter
    profanity_filter: bool,
    /// Enable numerals (convert numbers to digits)
    numerals: bool,
    /// Enable paragraphs
    paragraphs: bool,
    /// Enable utterances segmentation
    utterances: bool,
    /// PII redaction types
    redact: Option<Vec<String>>,
    /// Enable interim results (WebSocket only)
    interim_results: bool,
}

impl SdkTestOptions {
    fn new() -> Self {
        Self::default()
    }

    fn punctuate(mut self) -> Self {
        self.punctuate = true;
        self
    }

    fn diarize(mut self) -> Self {
        self.diarize = true;
        self
    }

    fn smart_format(mut self) -> Self {
        self.smart_format = true;
        self
    }

    fn language(mut self, lang: &str) -> Self {
        self.language = Some(lang.to_string());
        self
    }

    fn keywords(mut self, kw: Vec<&str>) -> Self {
        self.keywords = Some(kw.into_iter().map(|s| s.to_string()).collect());
        self
    }

    fn profanity_filter(mut self) -> Self {
        self.profanity_filter = true;
        self
    }

    fn numerals(mut self) -> Self {
        self.numerals = true;
        self
    }

    fn paragraphs(mut self) -> Self {
        self.paragraphs = true;
        self
    }

    fn utterances(mut self) -> Self {
        self.utterances = true;
        self
    }

    fn redact(mut self, types: Vec<&str>) -> Self {
        self.redact = Some(types.into_iter().map(|s| s.to_string()).collect());
        self
    }

    fn interim(mut self) -> Self {
        self.interim_results = true;
        self
    }

    /// Generate a descriptive name for this options combination
    fn describe(&self) -> String {
        let mut parts = Vec::new();
        if self.punctuate {
            parts.push("punctuate");
        }
        if self.diarize {
            parts.push("diarize");
        }
        if self.smart_format {
            parts.push("smart_format");
        }
        if self.language.is_some() {
            parts.push("language");
        }
        if self.keywords.is_some() {
            parts.push("keywords");
        }
        if self.profanity_filter {
            parts.push("profanity_filter");
        }
        if self.numerals {
            parts.push("numerals");
        }
        if self.paragraphs {
            parts.push("paragraphs");
        }
        if self.utterances {
            parts.push("utterances");
        }
        if self.redact.is_some() {
            parts.push("redact");
        }
        if self.interim_results {
            parts.push("interim");
        }

        if parts.is_empty() {
            "basic".to_string()
        } else {
            parts.join("+")
        }
    }
}

/// Result of a Deepgram SDK test
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DeepgramSdkTestResult {
    /// Test name
    name: String,
    /// Whether the test passed
    passed: bool,
    /// Transcript received (if any)
    #[serde(skip_serializing_if = "Option::is_none")]
    transcript: Option<String>,
    /// Number of words received (for timestamps validation)
    #[serde(skip_serializing_if = "Option::is_none")]
    word_count: Option<usize>,
    /// Number of speaker segments (for diarization validation)
    #[serde(skip_serializing_if = "Option::is_none")]
    speaker_count: Option<usize>,
    /// Error message (if failed)
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    /// Duration in milliseconds
    duration_ms: u64,
}

/// Test Deepgram SDK HTTP prerecorded API compatibility
async fn test_deepgram_sdk_http(
    host: &str,
    token: &str,
    payload: &AudioPayload,
    enable_timestamps: bool,
    enable_diarization: bool,
    verbose: bool,
) -> Result<DeepgramSdkTestResult> {
    use deepgram::Deepgram;
    use deepgram::common::{audio_source::AudioSource, options::Options};

    let start = Instant::now();
    let test_name = format!(
        "HTTP SDK{}{}",
        if enable_timestamps {
            " +timestamps"
        } else {
            ""
        },
        if enable_diarization {
            " +diarization"
        } else {
            ""
        }
    );

    if verbose {
        println!("[deepgram-sdk] Testing HTTP prerecorded API: {}", test_name);
    }

    // Create Deepgram client with custom host
    let dg = Deepgram::with_base_url_and_api_key(host, token)
        .map_err(|e| anyhow!("Failed to create Deepgram client: {}", e))?;

    // Determine MIME type from filename
    let mime_type = if payload.name.ends_with(".wav") {
        "audio/wav"
    } else if payload.name.ends_with(".mp3") {
        "audio/mp3"
    } else if payload.name.ends_with(".m4a") {
        "audio/m4a"
    } else if payload.name.ends_with(".flac") {
        "audio/flac"
    } else {
        "audio/wav" // default
    };

    // Create audio source from buffer
    // Clone the bytes to satisfy ownership requirements
    let audio_data = payload.bytes.to_vec();
    let source = AudioSource::from_buffer_with_mime_type(audio_data, mime_type);

    // Build options using Options::builder()
    // Available options: punctuate, diarize, smart_format, language, keywords, redact, etc.
    let mut options_builder = Options::builder();

    // Punctuate adds punctuation to transcript
    if enable_timestamps {
        options_builder = options_builder.punctuate(true);
    }

    // Diarize enables speaker identification
    if enable_diarization {
        options_builder = options_builder.diarize(true);
    }

    let options = options_builder.build();

    // Make request
    match dg.transcription().prerecorded(source, &options).await {
        Ok(response) => {
            let duration_ms = start.elapsed().as_millis() as u64;

            // Extract transcript
            let transcript = response
                .results
                .channels
                .get(0)
                .and_then(|c| c.alternatives.get(0))
                .map(|a| a.transcript.trim().to_string());

            // Extract word count (for timestamps validation)
            let word_count = if enable_timestamps {
                response
                    .results
                    .channels
                    .get(0)
                    .and_then(|c| c.alternatives.get(0))
                    .map(|a| a.words.len())
            } else {
                None
            };

            // Extract speaker count (for diarization validation)
            let speaker_count = if enable_diarization {
                // Count unique speakers from words
                response
                    .results
                    .channels
                    .get(0)
                    .and_then(|c| c.alternatives.get(0))
                    .map(|a| {
                        let mut speakers = std::collections::HashSet::new();
                        for word in &a.words {
                            if let Some(speaker) = word.speaker {
                                speakers.insert(speaker);
                            }
                        }
                        speakers.len()
                    })
            } else {
                None
            };

            let passed = if let Some(ref t) = transcript {
                !t.is_empty()
            } else {
                false
            };

            if verbose {
                println!(
                    "[deepgram-sdk] HTTP test passed: transcript_len={}, word_count={:?}, speaker_count={:?}, duration={}ms",
                    transcript.as_ref().map(|s| s.len()).unwrap_or(0),
                    word_count,
                    speaker_count,
                    duration_ms
                );
            }

            Ok(DeepgramSdkTestResult {
                name: test_name,
                passed,
                transcript,
                word_count,
                speaker_count,
                error: None,
                duration_ms,
            })
        }
        Err(e) => {
            let duration_ms = start.elapsed().as_millis() as u64;
            if verbose {
                println!("[deepgram-sdk] HTTP test failed: {}", e);
            }
            Ok(DeepgramSdkTestResult {
                name: test_name,
                passed: false,
                transcript: None,
                word_count: None,
                speaker_count: None,
                error: Some(e.to_string()),
                duration_ms,
            })
        }
    }
}

/// Test Deepgram SDK WebSocket streaming API compatibility
/// Uses stream_request_with_options() to pass Options with diarize=true for speaker diarization.
async fn test_deepgram_sdk_websocket(
    host: &str,
    token: &str,
    payload: &AudioPayload,
    enable_timestamps: bool,
    enable_diarization: bool,
    enable_interim: bool,
    verbose: bool,
) -> Result<DeepgramSdkTestResult> {
    use deepgram::Deepgram;
    use deepgram::common::options::Options;
    use deepgram::common::stream_response::StreamResponse;
    use futures_util::stream::StreamExt;

    let start = Instant::now();
    let test_name = format!(
        "WS SDK{}{}{}",
        if enable_timestamps {
            " +timestamps"
        } else {
            ""
        },
        if enable_diarization {
            " +diarization"
        } else {
            ""
        },
        if enable_interim { " +interim" } else { "" }
    );

    if verbose {
        println!(
            "[deepgram-sdk] Testing WebSocket streaming API: {}",
            test_name
        );
    }

    // Create Deepgram client with custom host
    let dg = Deepgram::with_base_url_and_api_key(host, token)
        .map_err(|e| anyhow!("Failed to create Deepgram client: {}", e))?;

    // Extract PCM data from payload
    let (pcm, rate, ch, _bps) = extract_linear_pcm_from_payload(payload)?;

    // Create audio stream
    let audio_bytes = pcm.clone();
    let chunk_size = 4000; // ~250ms at 16kHz mono 16-bit
    let audio_stream = futures_util::stream::iter(
        audio_bytes
            .chunks(chunk_size)
            .map(|chunk| Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(chunk)))
            .collect::<Vec<_>>(),
    );

    // Build options using Options::builder()
    // Available options for streaming: diarize, punctuate, smart_format, language, keywords, etc.
    let mut options_builder = Options::builder();

    // Diarize enables speaker identification in streaming responses
    if enable_diarization {
        options_builder = options_builder.diarize(true);
    }

    // Punctuate can also be enabled for streaming
    if enable_timestamps {
        options_builder = options_builder.punctuate(true);
    }

    let options = options_builder.build();

    // Build streaming request with options using stream_request_with_options()
    // This allows passing Options (diarize, punctuate, etc.) to WebSocket
    let transcription = dg.transcription();
    let mut stream_req = transcription.stream_request_with_options(options);

    // WebSocket-specific options are set on the stream request builder
    // interim_results: Get partial results before final
    if enable_interim {
        stream_req = stream_req.interim_results(true);
    }

    // Audio format options
    stream_req = stream_req.encoding(deepgram::common::options::Encoding::Linear16);
    stream_req = stream_req.sample_rate(rate);
    stream_req = stream_req.channels(ch as u16);

    // Start streaming
    match stream_req.stream(audio_stream).await {
        Ok(mut results) => {
            let mut response_count = 0;
            let mut has_content = false;
            let mut final_transcript = String::new();
            let mut total_words = 0usize;
            let mut unique_speakers: std::collections::HashSet<i32> =
                std::collections::HashSet::new();

            // Collect results from finalized responses
            while let Some(result) = results.next().await {
                if verbose {
                    println!("[deepgram-sdk] WS response received");
                }

                if let Ok(response) = result {
                    response_count += 1;

                    // Match on the StreamResponse enum variant
                    if let StreamResponse::TranscriptResponse {
                        is_final, channel, ..
                    } = response
                    {
                        if is_final {
                            // Extract transcript from finalized response
                            if let Some(alt) = channel.alternatives.get(0) {
                                let transcript = alt.transcript.trim();
                                if !transcript.is_empty() {
                                    has_content = true;
                                    if !final_transcript.is_empty() {
                                        final_transcript.push(' ');
                                    }
                                    final_transcript.push_str(transcript);
                                }

                                // Count words and extract speaker info from finalized transcripts
                                for word in &alt.words {
                                    total_words += 1;
                                    if let Some(speaker) = word.speaker {
                                        unique_speakers.insert(speaker);
                                    }
                                }
                            }
                        }
                    }
                }
            }

            let duration_ms = start.elapsed().as_millis() as u64;
            let passed = has_content;

            // Only report word count if timestamps/diarization requested
            let word_count = if (enable_timestamps || enable_diarization) && total_words > 0 {
                Some(total_words)
            } else {
                None
            };

            // Only report speaker count if diarization was enabled
            let speaker_count = if enable_diarization && !unique_speakers.is_empty() {
                Some(unique_speakers.len())
            } else {
                None
            };

            if verbose {
                println!(
                    "[deepgram-sdk] WS test completed: responses={}, transcript_len={}, words={}, speakers={:?}, duration={}ms",
                    response_count,
                    final_transcript.len(),
                    total_words,
                    speaker_count,
                    duration_ms
                );
            }

            Ok(DeepgramSdkTestResult {
                name: test_name,
                passed,
                transcript: if passed { Some(final_transcript) } else { None },
                word_count,
                speaker_count,
                error: None,
                duration_ms,
            })
        }
        Err(e) => {
            let duration_ms = start.elapsed().as_millis() as u64;
            if verbose {
                println!("[deepgram-sdk] WS test failed: {}", e);
            }
            Ok(DeepgramSdkTestResult {
                name: test_name,
                passed: false,
                transcript: None,
                word_count: None,
                speaker_count: None,
                error: Some(e.to_string()),
                duration_ms,
            })
        }
    }
}

/// Test Deepgram SDK HTTP with flexible options
async fn test_sdk_http_with_options(
    host: &str,
    token: &str,
    payload: &AudioPayload,
    opts: &SdkTestOptions,
    verbose: bool,
) -> Result<DeepgramSdkTestResult> {
    use deepgram::Deepgram;
    use deepgram::common::{audio_source::AudioSource, options::Options};

    let start = Instant::now();
    let test_name = format!("HTTP SDK {}", opts.describe());

    if verbose {
        println!(
            "[deepgram-sdk] Testing HTTP with options: {}",
            opts.describe()
        );
    }

    let dg = Deepgram::with_base_url_and_api_key(host, token)
        .map_err(|e| anyhow!("Failed to create Deepgram client: {}", e))?;

    let mime_type = if payload.name.ends_with(".wav") {
        "audio/wav"
    } else if payload.name.ends_with(".mp3") {
        "audio/mp3"
    } else if payload.name.ends_with(".m4a") {
        "audio/m4a"
    } else if payload.name.ends_with(".flac") {
        "audio/flac"
    } else {
        "audio/wav"
    };

    let audio_data = payload.bytes.to_vec();
    let source = AudioSource::from_buffer_with_mime_type(audio_data, mime_type);

    // Build options using Options::builder()
    let mut builder = Options::builder();

    if opts.punctuate {
        builder = builder.punctuate(true);
    }
    if opts.diarize {
        builder = builder.diarize(true);
    }
    if opts.smart_format {
        builder = builder.smart_format(true);
    }
    if let Some(ref lang) = opts.language {
        // Convert string to Language enum using From<String>
        use deepgram::common::options::Language;
        let lang_enum: Language = lang.clone().into();
        builder = builder.language(lang_enum);
    }
    if let Some(ref kw) = opts.keywords {
        let kw_refs: Vec<&str> = kw.iter().map(|s| s.as_str()).collect();
        builder = builder.keywords(kw_refs);
    }
    if opts.profanity_filter {
        builder = builder.profanity_filter(true);
    }
    if opts.numerals {
        builder = builder.numerals(true);
    }
    if opts.paragraphs {
        builder = builder.paragraphs(true);
    }
    if opts.utterances {
        builder = builder.utterances(true);
    }
    if let Some(ref redact_types) = opts.redact {
        use deepgram::common::options::Redact;
        for r in redact_types {
            // Convert string to Redact enum
            let redact_enum: Redact = r.clone().into();
            builder = builder.redact([redact_enum]);
        }
    }

    let options = builder.build();

    match dg.transcription().prerecorded(source, &options).await {
        Ok(response) => {
            let duration_ms = start.elapsed().as_millis() as u64;

            let transcript = response
                .results
                .channels
                .get(0)
                .and_then(|c| c.alternatives.get(0))
                .map(|a| a.transcript.trim().to_string());

            let word_count = response
                .results
                .channels
                .get(0)
                .and_then(|c| c.alternatives.get(0))
                .map(|a| a.words.len());

            let speaker_count = if opts.diarize {
                response
                    .results
                    .channels
                    .get(0)
                    .and_then(|c| c.alternatives.get(0))
                    .map(|a| {
                        let mut speakers = std::collections::HashSet::new();
                        for word in &a.words {
                            if let Some(speaker) = word.speaker {
                                speakers.insert(speaker);
                            }
                        }
                        speakers.len()
                    })
            } else {
                None
            };

            let passed = transcript.as_ref().map(|t| !t.is_empty()).unwrap_or(false);

            Ok(DeepgramSdkTestResult {
                name: test_name,
                passed,
                transcript,
                word_count,
                speaker_count,
                error: None,
                duration_ms,
            })
        }
        Err(e) => {
            let duration_ms = start.elapsed().as_millis() as u64;
            Ok(DeepgramSdkTestResult {
                name: test_name,
                passed: false,
                transcript: None,
                word_count: None,
                speaker_count: None,
                error: Some(e.to_string()),
                duration_ms,
            })
        }
    }
}

/// Test Deepgram SDK WebSocket with flexible options
async fn test_sdk_ws_with_options(
    host: &str,
    token: &str,
    payload: &AudioPayload,
    opts: &SdkTestOptions,
    verbose: bool,
) -> Result<DeepgramSdkTestResult> {
    use deepgram::Deepgram;
    use deepgram::common::options::Options;
    use deepgram::common::stream_response::StreamResponse;
    use futures_util::stream::StreamExt;

    let start = Instant::now();
    let test_name = format!("WS SDK {}", opts.describe());

    if verbose {
        println!(
            "[deepgram-sdk] Testing WebSocket with options: {}",
            opts.describe()
        );
    }

    let dg = Deepgram::with_base_url_and_api_key(host, token)
        .map_err(|e| anyhow!("Failed to create Deepgram client: {}", e))?;

    let (pcm, rate, ch, _bps) = extract_linear_pcm_from_payload(payload)?;
    let audio_bytes = pcm.clone();
    let chunk_size = 4000;
    let audio_stream = futures_util::stream::iter(
        audio_bytes
            .chunks(chunk_size)
            .map(|chunk| Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(chunk)))
            .collect::<Vec<_>>(),
    );

    // Build options using Options::builder()
    let mut builder = Options::builder();

    if opts.punctuate {
        builder = builder.punctuate(true);
    }
    if opts.diarize {
        builder = builder.diarize(true);
    }
    if opts.smart_format {
        builder = builder.smart_format(true);
    }
    if let Some(ref lang) = opts.language {
        use deepgram::common::options::Language;
        let lang_enum: Language = lang.clone().into();
        builder = builder.language(lang_enum);
    }
    if let Some(ref kw) = opts.keywords {
        let kw_refs: Vec<&str> = kw.iter().map(|s| s.as_str()).collect();
        builder = builder.keywords(kw_refs);
    }
    if opts.profanity_filter {
        builder = builder.profanity_filter(true);
    }
    if opts.numerals {
        builder = builder.numerals(true);
    }

    let options = builder.build();

    let transcription = dg.transcription();
    let mut stream_req = transcription.stream_request_with_options(options);

    if opts.interim_results {
        stream_req = stream_req.interim_results(true);
    }

    stream_req = stream_req.encoding(deepgram::common::options::Encoding::Linear16);
    stream_req = stream_req.sample_rate(rate);
    stream_req = stream_req.channels(ch as u16);

    match stream_req.stream(audio_stream).await {
        Ok(mut results) => {
            let mut response_count = 0;
            let mut has_content = false;
            let mut final_transcript = String::new();
            let mut total_words = 0usize;
            let mut unique_speakers: std::collections::HashSet<i32> =
                std::collections::HashSet::new();

            while let Some(result) = results.next().await {
                if let Ok(response) = result {
                    response_count += 1;

                    if let StreamResponse::TranscriptResponse {
                        is_final, channel, ..
                    } = response
                    {
                        if is_final {
                            if let Some(alt) = channel.alternatives.get(0) {
                                let transcript = alt.transcript.trim();
                                if !transcript.is_empty() {
                                    has_content = true;
                                    if !final_transcript.is_empty() {
                                        final_transcript.push(' ');
                                    }
                                    final_transcript.push_str(transcript);
                                }

                                for word in &alt.words {
                                    total_words += 1;
                                    if let Some(speaker) = word.speaker {
                                        unique_speakers.insert(speaker);
                                    }
                                }
                            }
                        }
                    }
                }
            }

            let duration_ms = start.elapsed().as_millis() as u64;
            let passed = has_content;

            let word_count = if total_words > 0 {
                Some(total_words)
            } else {
                None
            };
            let speaker_count = if opts.diarize && !unique_speakers.is_empty() {
                Some(unique_speakers.len())
            } else {
                None
            };

            if verbose {
                println!(
                    "[deepgram-sdk] WS completed: responses={}, words={}, speakers={:?}",
                    response_count, total_words, speaker_count
                );
            }

            Ok(DeepgramSdkTestResult {
                name: test_name,
                passed,
                transcript: if passed { Some(final_transcript) } else { None },
                word_count,
                speaker_count,
                error: None,
                duration_ms,
            })
        }
        Err(e) => {
            let duration_ms = start.elapsed().as_millis() as u64;
            Ok(DeepgramSdkTestResult {
                name: test_name,
                passed: false,
                transcript: None,
                word_count: None,
                speaker_count: None,
                error: Some(e.to_string()),
                duration_ms,
            })
        }
    }
}

/// Run comprehensive Deepgram SDK API compatibility tests
async fn run_deepgram_sdk_tests(
    host: &str,
    token: &str,
    payload: &AudioPayload,
    verbose: bool,
) -> Result<Vec<DeepgramSdkTestResult>> {
    let mut results = Vec::new();

    println!("\n================================================================================");
    println!("             SDK API COMPATIBILITY TESTS");
    println!("================================================================================\n");
    println!("Host: {}", host);
    println!(
        "Payload: {} ({} bytes)\n",
        payload.name,
        payload.bytes.len()
    );

    // Ensure rustls has a process-wide crypto provider selected.
    // Some dependency combinations can otherwise panic at runtime when TLS is used.
    let _ =
        rustls::crypto::CryptoProvider::install_default(rustls::crypto::ring::default_provider());

    // HTTP Tests
    println!("HTTP Prerecorded API Tests:");
    println!("--------------------------------------------------------------------------------");

    // Test 1: Basic HTTP
    let result = test_deepgram_sdk_http(host, token, payload, false, false, verbose).await?;
    if !result.passed {
        if let Some(err) = &result.error {
            println!(
                "  [{}] {} - {}ms ({})",
                if result.passed { "PASS" } else { "FAIL" },
                result.name,
                result.duration_ms,
                err
            );
        } else {
            println!(
                "  [{}] {} - {}ms",
                if result.passed { "PASS" } else { "FAIL" },
                result.name,
                result.duration_ms
            );
        }
    } else {
        println!(
            "  [{}] {} - {}ms",
            if result.passed { "PASS" } else { "FAIL" },
            result.name,
            result.duration_ms
        );
    }
    results.push(result);

    // Test 2: HTTP with timestamps
    let result = test_deepgram_sdk_http(host, token, payload, true, false, verbose).await?;
    println!(
        "  [{}] {} - {}ms (words: {:?})",
        if result.passed { "PASS" } else { "FAIL" },
        result.name,
        result.duration_ms,
        result.word_count
    );
    results.push(result);

    // Test 3: HTTP with diarization
    let result = test_deepgram_sdk_http(host, token, payload, false, true, verbose).await?;
    println!(
        "  [{}] {} - {}ms (speakers: {:?})",
        if result.passed { "PASS" } else { "FAIL" },
        result.name,
        result.duration_ms,
        result.speaker_count
    );
    results.push(result);

    // Test 4: HTTP with timestamps + diarization
    let result = test_deepgram_sdk_http(host, token, payload, true, true, verbose).await?;
    println!(
        "  [{}] {} - {}ms (words: {:?}, speakers: {:?})",
        if result.passed { "PASS" } else { "FAIL" },
        result.name,
        result.duration_ms,
        result.word_count,
        result.speaker_count
    );
    results.push(result);

    println!();

    // WebSocket Tests
    // Uses stream_request_with_options() for diarization support
    println!("WebSocket Streaming API Tests:");
    println!("--------------------------------------------------------------------------------");

    // Test 5: Basic WebSocket
    let result =
        test_deepgram_sdk_websocket(host, token, payload, false, false, false, verbose).await?;
    println!(
        "  [{}] {} - {}ms",
        if result.passed { "PASS" } else { "FAIL" },
        result.name,
        result.duration_ms
    );
    results.push(result);

    // Test 6: WebSocket with timestamps
    let result =
        test_deepgram_sdk_websocket(host, token, payload, true, false, false, verbose).await?;
    println!(
        "  [{}] {} - {}ms (words: {:?})",
        if result.passed { "PASS" } else { "FAIL" },
        result.name,
        result.duration_ms,
        result.word_count
    );
    results.push(result);

    // Test 7: WebSocket with diarization (uses finalized transcripts with speaker info)
    let result =
        test_deepgram_sdk_websocket(host, token, payload, false, true, false, verbose).await?;
    println!(
        "  [{}] {} - {}ms (speakers: {:?})",
        if result.passed { "PASS" } else { "FAIL" },
        result.name,
        result.duration_ms,
        result.speaker_count
    );
    results.push(result);

    // Test 8: WebSocket with interim results
    let result =
        test_deepgram_sdk_websocket(host, token, payload, false, false, true, verbose).await?;
    println!(
        "  [{}] {} - {}ms",
        if result.passed { "PASS" } else { "FAIL" },
        result.name,
        result.duration_ms
    );
    results.push(result);

    // Test 9: WebSocket with timestamps + diarization + interim (full features)
    let result =
        test_deepgram_sdk_websocket(host, token, payload, true, true, true, verbose).await?;
    println!(
        "  [{}] {} - {}ms (words: {:?}, speakers: {:?})",
        if result.passed { "PASS" } else { "FAIL" },
        result.name,
        result.duration_ms,
        result.word_count,
        result.speaker_count
    );
    results.push(result);

    // ============================================================================
    // Additional Options Tests (using flexible SdkTestOptions)
    // ============================================================================
    println!();
    println!("Additional Options Tests:");
    println!("--------------------------------------------------------------------------------");

    // Helper macro to run and print test result
    macro_rules! run_http_test {
        ($opts:expr) => {{
            let result = test_sdk_http_with_options(host, token, payload, &$opts, verbose).await?;
            println!(
                "  [{}] {} - {}ms",
                if result.passed { "PASS" } else { "FAIL" },
                result.name,
                result.duration_ms
            );
            results.push(result);
        }};
    }

    macro_rules! run_ws_test {
        ($opts:expr) => {{
            let result = test_sdk_ws_with_options(host, token, payload, &$opts, verbose).await?;
            println!(
                "  [{}] {} - {}ms",
                if result.passed { "PASS" } else { "FAIL" },
                result.name,
                result.duration_ms
            );
            results.push(result);
        }};
    }

    // Test: Smart Format (HTTP)
    run_http_test!(SdkTestOptions::new().smart_format());

    // Test: Smart Format (WS)
    run_ws_test!(SdkTestOptions::new().smart_format());

    // Test: Punctuate (HTTP)
    run_http_test!(SdkTestOptions::new().punctuate());

    // Test: Punctuate (WS)
    run_ws_test!(SdkTestOptions::new().punctuate());

    // Test: Language EN (HTTP)
    run_http_test!(SdkTestOptions::new().language("en"));

    // Test: Language EN (WS)
    run_ws_test!(SdkTestOptions::new().language("en"));

    // Test: Numerals (HTTP) - converts numbers to digits
    run_http_test!(SdkTestOptions::new().numerals());

    // Test: Numerals (WS)
    run_ws_test!(SdkTestOptions::new().numerals());

    // Test: Profanity Filter (HTTP)
    run_http_test!(SdkTestOptions::new().profanity_filter());

    // Test: Profanity Filter (WS)
    run_ws_test!(SdkTestOptions::new().profanity_filter());

    // Test: Paragraphs (HTTP only - not available on WS)
    run_http_test!(SdkTestOptions::new().paragraphs());

    // Test: Utterances (HTTP only - segments by speaker turns)
    run_http_test!(SdkTestOptions::new().utterances());

    // Test: Keywords (HTTP)
    run_http_test!(SdkTestOptions::new().keywords(vec!["hello", "world"]));

    // Test: Keywords (WS)
    run_ws_test!(SdkTestOptions::new().keywords(vec!["hello", "world"]));

    // Test: Combined options (HTTP) - smart_format + punctuate + numerals
    run_http_test!(SdkTestOptions::new().smart_format().punctuate().numerals());

    // Test: Combined options (WS) - smart_format + punctuate + interim
    run_ws_test!(SdkTestOptions::new().smart_format().punctuate().interim());

    // Test: Full HTTP options - all compatible options
    run_http_test!(
        SdkTestOptions::new()
            .punctuate()
            .diarize()
            .smart_format()
            .numerals()
            .language("en")
    );

    // Test: Full WS options - all compatible options
    run_ws_test!(
        SdkTestOptions::new()
            .punctuate()
            .diarize()
            .smart_format()
            .numerals()
            .interim()
            .language("en")
    );

    println!();
    println!("================================================================================");

    let passed = results.iter().filter(|r| r.passed).count();
    let total = results.len();

    println!("Summary: {}/{} tests passed", passed, total);
    println!("================================================================================\n");

    Ok(results)
}

static AWS_TRANSCRIBE_CLIENTS: OnceLock<
    tokio::sync::Mutex<HashMap<String, aws_sdk_transcribestreaming::Client>>,
> = OnceLock::new();

async fn get_aws_transcribe_client(
    region: &str,
    profile: Option<&str>,
) -> aws_sdk_transcribestreaming::Client {
    let cache_key = format!("{}|{}", region, profile.unwrap_or(""));
    let lock = AWS_TRANSCRIBE_CLIENTS.get_or_init(|| tokio::sync::Mutex::new(HashMap::new()));
    let mut map = lock.lock().await;
    if let Some(client) = map.get(&cache_key) {
        return client.clone();
    }
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(region.to_string()));
    if let Some(prof) = profile.filter(|p| !p.trim().is_empty()) {
        loader = loader.profile_name(prof.trim());
    }
    let cfg = loader.load().await;
    let client = aws_sdk_transcribestreaming::Client::new(&cfg);
    map.insert(cache_key, client.clone());
    client
}

fn normalize_aws_language_code(raw: &str) -> String {
    let trimmed = raw.trim().replace('_', "-");
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("en") {
        "en-US".to_string()
    } else {
        trimmed
    }
}

fn extract_pcm_bytes_for_aws(payload: &AudioPayload) -> Result<(Vec<u8>, u32)> {
    let data = payload.bytes.as_ref();
    if data.len() >= 44 && &data[0..4] == b"RIFF" && &data[8..12] == b"WAVE" {
        let mut offset = 12usize;
        let mut sample_rate = 16_000u32;
        while offset + 8 <= data.len() {
            let chunk_id = &data[offset..offset + 4];
            let chunk_size = u32::from_le_bytes(
                data[offset + 4..offset + 8]
                    .try_into()
                    .map_err(|_| anyhow!("invalid wav chunk size"))?,
            ) as usize;
            offset += 8;
            let end = (offset + chunk_size).min(data.len());
            if chunk_id == b"fmt " && end >= offset + 16 {
                sample_rate = u32::from_le_bytes(
                    data[offset + 4..offset + 8]
                        .try_into()
                        .map_err(|_| anyhow!("invalid wav sample rate"))?,
                );
            } else if chunk_id == b"data" {
                return Ok((data[offset..end].to_vec(), sample_rate));
            }
            offset = end + (chunk_size % 2);
        }
        return Err(anyhow!("WAV payload {} missing data chunk", payload.name));
    }
    let sr = payload.pcm_sample_rate.unwrap_or(16_000);
    Ok((data.to_vec(), sr))
}

async fn send_once_aws_transcribe(
    url: &str,
    payload: &AudioPayload,
    expected_label: Option<&str>,
    rolling: Option<Arc<RollingMetrics>>,
    headers: &HeadersSpec,
    log_send: bool,
) -> Result<(
    SendOutcome,
    Option<FailDetail>,
    Option<usize>,
    Vec<u64>,
    Option<String>,
    ReqLogValidation,
    Option<u64>,
    Option<String>,
    Option<Vec<DiarizedSegment>>,
    Option<Vec<TimedWord>>,
)> {
    use aws_sdk_transcribestreaming::{
        primitives::Blob,
        types::{AudioEvent, AudioStream, LanguageCode, MediaEncoding, TranscriptResultStream},
    };

    let parsed = url_crate::Url::parse(url)
        .with_context(|| format!("invalid aws-transcribe:// URL: {}", url))?;
    let mut region = parsed
        .host_str()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| std::env::var("AWS_REGION").ok())
        .unwrap_or_else(|| "us-west-2".to_string());
    let mut language = "en-US".to_string();
    let mut vocabulary: Option<String> = None;
    let mut profile: Option<String> = std::env::var("AWS_PROFILE").ok();
    let mut pace: f64 = 0.0;
    let mut chunk_ms: u64 = 100;
    let mut rate_override: Option<u32> = None;

    for (k, v) in parsed.query_pairs() {
        match k.as_ref() {
            "region" if !v.trim().is_empty() => region = v.trim().to_string(),
            "language" | "language_code" if !v.trim().is_empty() => {
                language = normalize_aws_language_code(&v);
            }
            "vocabulary" | "vocabulary_name" if !v.trim().is_empty() => {
                vocabulary = Some(v.trim().to_string());
            }
            "profile" if !v.trim().is_empty() => profile = Some(v.trim().to_string()),
            "pace" | "rtf" => {
                if let Ok(p) = v.trim().parse::<f64>() {
                    pace = p.max(0.0);
                }
            }
            "chunk_ms" => {
                if let Ok(c) = v.trim().parse::<u64>() {
                    chunk_ms = c.clamp(20, 1000);
                }
            }
            "sample_rate" | "sample_rate_hertz" => {
                if let Ok(sr) = v.trim().parse::<u32>() {
                    rate_override = Some(sr);
                }
            }
            _ => {}
        }
    }

    let req_log_meta = ReqLogValidation {
        input_format: infer_format_from_payload(payload),
        file_duration_ms: None,
    };
    let backend_label = Some(match vocabulary.as_deref() {
        Some(v) => format!("aws-transcribe({v})"),
        None => "aws-transcribe".to_string(),
    });

    if log_send {
        println!(
            "Sending {} ({} bytes) to AWS Transcribe (region={}, lang={}, vocab={}, pace={:.1}x)",
            payload.name,
            payload.bytes.len(),
            region,
            language,
            vocabulary.as_deref().unwrap_or("-"),
            pace
        );
    }

    let (pcm_bytes, detected_sr) = extract_pcm_bytes_for_aws(payload)?;
    let sample_rate = rate_override.unwrap_or(detected_sr);
    let chunk_bytes = (((sample_rate as u64) * 2 * chunk_ms) / 1000).max(320) as usize;
    let client = get_aws_transcribe_client(&region, profile.as_deref()).await;

    let req_start = Instant::now();
    let input = async_stream::stream! {
        let stream_start = Instant::now();
        let mut bytes_sent = 0usize;
        let mut first = true;
        for frame in pcm_bytes.chunks(chunk_bytes) {
            if pace > 0.0 && !first {
                let expected_s = (bytes_sent as f64 / ((sample_rate as usize) * 2) as f64) / pace;
                let elapsed_s = stream_start.elapsed().as_secs_f64();
                if expected_s > elapsed_s {
                    tokio::time::sleep(Duration::from_secs_f64(expected_s - elapsed_s)).await;
                }
            }
            first = false;
            for piece in frame.chunks(8 * 1024) {
                yield Ok(AudioStream::AudioEvent(
                    AudioEvent::builder().audio_chunk(Blob::new(piece.to_vec())).build(),
                ));
            }
            bytes_sent += frame.len();
        }
    };

    let mut builder = client
        .start_stream_transcription()
        .language_code(LanguageCode::from(language.as_str()))
        .media_sample_rate_hertz(sample_rate as i32)
        .media_encoding(MediaEncoding::Pcm)
        .audio_stream(input.into());
    if let Some(ref vocab) = vocabulary {
        builder = builder.vocabulary_name(vocab);
    }

    let resp = match builder.send().await {
        Ok(r) => r,
        Err(e) => {
            let msg = format!("AWS Transcribe start error: {e}");
            if headers.verbose {
                println!("aws-transcribe error ({}): {}", payload.name, msg);
            }
            return Ok((
                SendOutcome::Fail,
                Some(FailDetail {
                    status: None,
                    message: Some(msg),
                    body_preview: None,
                    response_headers: Vec::new(),
                }),
                None,
                Vec::new(),
                None,
                req_log_meta,
                None,
                backend_label,
                None,
                None,
            ));
        }
    };

    let mut stream = resp.transcript_result_stream;
    let mut first_byte_ms: Option<u64> = None;
    let mut part_ms: Vec<u64> = Vec::new();
    let mut settled_parts: Vec<String> = Vec::new();

    loop {
        match stream.recv().await {
            Ok(Some(TranscriptResultStream::TranscriptEvent(ev))) => {
                if let Some(t) = ev.transcript() {
                    for res in t.results() {
                        let text = res
                            .alternatives()
                            .first()
                            .and_then(|a| a.transcript())
                            .unwrap_or("")
                            .trim();
                        if text.is_empty() {
                            continue;
                        }
                        let elapsed = req_start.elapsed().as_millis() as u64;
                        if first_byte_ms.is_none() {
                            first_byte_ms = Some(elapsed);
                        }
                        part_ms.push(elapsed);
                        if !res.is_partial() {
                            settled_parts.push(text.to_string());
                        }
                    }
                }
            }
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(e) => {
                let msg = format!("AWS Transcribe stream error: {e}");
                return Ok((
                    SendOutcome::Fail,
                    Some(FailDetail {
                        status: None,
                        message: Some(msg),
                        body_preview: None,
                        response_headers: Vec::new(),
                    }),
                    None,
                    part_ms,
                    None,
                    req_log_meta,
                    first_byte_ms,
                    backend_label,
                    None,
                    None,
                ));
            }
        }
    }

    let assembled = settled_parts.join(" ");
    if !assembled.is_empty() {
        println!("final transcript ({}): {}", payload.name, assembled);
    } else {
        println!("final transcript ({}): <empty>", payload.name);
    }

    let mut dist_opt: Option<usize> = None;
    if let Some(expected) = expected_label {
        let norm = Normalizer::default();
        let ne = norm.normalize_all(expected);
        let na = norm.normalize_all(&assembled);
        if !ne.is_empty() || !na.is_empty() {
            dist_opt = Some(strsim::levenshtein(&ne, &na));
        }
    }

    let client_complete_ms = req_start.elapsed().as_millis() as f64;
    {
        use tracing::info;
        info!(
            "event=instant outcome=ok status=200 client_complete_ms={:.6} rtt_ms={:.6}",
            client_complete_ms, client_complete_ms
        );
    }
    if let Some(roll) = rolling {
        roll.record(Sample {
            at: Instant::now(),
            client_complete_ms: Some(client_complete_ms),
            audio_ms: Some(payload.duration_ms as f64),
            api_total_ms: None,
            gpu_ms: None,
            total_ms: None,
            stage_body_ms: None,
            stage_queue_ms: None,
            stage_decode_ms: None,
            stage_infer_ms: None,
        })
        .await;
    }

    let ttfb_ms = first_byte_ms.or(Some(client_complete_ms as u64));
    Ok((
        SendOutcome::Ok,
        None,
        dist_opt,
        part_ms,
        Some(assembled),
        req_log_meta,
        ttfb_ms,
        backend_label,
        None,
        None,
    ))
}

async fn send_once(
    client: &Client,
    url: &str,
    bearer: Option<&str>,
    payload: &AudioPayload,
    expected_label: Option<&str>,
    rolling: Option<Arc<RollingMetrics>>,
    headers: &HeadersSpec,
    callback_active: bool,
    log_send: bool,
    fetch_config: Option<&FetchConfig>,
    diarize: bool,
    pcm_mode: bool,
) -> Result<(
    SendOutcome,
    Option<FailDetail>,
    Option<usize>,
    Vec<u64>,
    Option<String>,
    ReqLogValidation,
    Option<u64>,
    Option<String>,               // backend_label from X-Backend-Label header
    Option<Vec<DiarizedSegment>>, // diarized segments if diarization was enabled
    Option<Vec<TimedWord>>,       // timed words if available
)> {
    if is_aws_transcribe_url(url) {
        return send_once_aws_transcribe(
            url,
            payload,
            expected_label,
            rolling,
            headers,
            log_send,
        )
        .await;
    }
    // Use PCM decode hints for media-api, or STT payload hints for ASR APIs
    let final_url = if pcm_mode {
        url_with_pcm_decode_hints(url, payload).unwrap_or_else(|_| url.to_string())
    } else {
        url_with_payload_hints(url, payload).unwrap_or_else(|_| url.to_string())
    };
    let fetch_target = if let Some(cfg) = fetch_config {
        Some(
            cfg.url_for(payload)
                .ok_or_else(|| anyhow!("missing fetch URL for {}", payload.name))?,
        )
    } else {
        None
    };
    let req_log_meta = ReqLogValidation {
        input_format: infer_format_from_payload(payload),
        file_duration_ms: None,
    };
    if log_send {
        if let Some(ref target) = fetch_target {
            println!("Sending {} via fetch-url {}", payload.name, target);
        } else {
            println!("Sending {} ({} bytes)", payload.name, payload.bytes.len());
        }
    }
    let req_start = Instant::now();
    let format_body = |body: &str| -> String {
        if headers.pretty {
            maybe_pretty_json(body).unwrap_or_else(|| body.to_string())
        } else {
            body.to_string()
        }
    };
    let mut req = client.post(&final_url);
    if let Some(auth) = format_authorization_header(bearer) {
        req = req.header("Authorization", auth);
    }
    // Always request detailed API metrics and error context in responses
    req = req.header("API_METRICS_LOG_LEVEL", "trace");
    if let Some(ua) = headers.user_agent.as_deref() {
        req = req.header("User-Agent", ua);
    }
    if let Some(acc) = headers.accept.as_deref() {
        req = req.header("Accept", acc);
    }
    if let Some(ct) = headers.content_type.as_deref() {
        // Prefer a specific content type for WAV payloads unless the user overrides it
        let mut final_ct = ct;
        if ct.eq_ignore_ascii_case("application/octet-stream") {
            let name_lower = payload.name.to_ascii_lowercase();
            let is_wav = name_lower.ends_with(".wav");
            let is_mp3 = name_lower.ends_with(".mp3");
            if is_wav {
                final_ct = "audio/wav";
            } else if is_mp3 {
                final_ct = "audio/mpeg";
            }
        }
        req = req.header("Content-Type", final_ct);
    }
    if let Some(target) = fetch_target {
        req = req.query(&[("url", target)]);
        req = req.body(Bytes::new());
    } else {
        req = req.body(payload.bytes.clone());
    }
    let resp = req.send().await?;

    let status = resp.status();
    let mut first_byte_ms: Option<u64> = None;
    let relevant_response_headers = capture_relevant_response_headers(resp.headers());
    // Capture backend label from response headers before consuming body
    let backend_label: Option<String> = resp
        .headers()
        .get("X-Backend-Label")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    // Detect response content type before consuming the body
    let ctype = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let is_ndjson = ctype.contains("ndjson");
    if status.as_u16() == 503 {
        // Attempt to capture body/preview for 503 to provide more context
        let body = resp.text().await.unwrap_or_default();
        if headers.verbose {
            if body.is_empty() {
                println!("full response ({}): <empty>", payload.name);
            } else {
                let body_fmt = format_body(&body);
                println!("full response ({}):\n{}", payload.name, body_fmt);
            }
        }
        let preview = if body.is_empty() {
            None
        } else {
            let s = body.chars().take(1024).collect::<String>();
            Some(s)
        };
        // Emit an instantaneous event for this request (unavailable)
        {
            use tracing::info;
            let client_complete_ms = req_start.elapsed().as_millis() as f64;
            info!(
                "event=instant outcome=unavailable_503 status=503 client_complete_ms={:.6} rtt_ms={:.6}",
                client_complete_ms, client_complete_ms
            );
        }
        first_byte_ms.get_or_insert(req_start.elapsed().as_millis() as u64);
        return Ok((
            SendOutcome::Unavailable503,
            Some(FailDetail {
                status: Some(503),
                message: Some("Service Unavailable".to_string()),
                body_preview: preview,
                response_headers: relevant_response_headers.clone(),
            }),
            None,
            Vec::new(),
            None,
            req_log_meta.clone(),
            first_byte_ms,
            backend_label.clone(),
            None, // no diarized segments on error
            None, // no timed words on error
        ));
    }
    if status.as_u16() == 403 {
        // CloudFront may block certain paths; surface a clearer hint
        let body = resp.text().await.unwrap_or_default();
        if headers.verbose {
            if body.is_empty() {
                println!("full response ({}): <empty>", payload.name);
            } else {
                let body_fmt = format_body(&body);
                println!("full response ({}):\n{}", payload.name, body_fmt);
            }
        }
        let mut msg = String::from("Forbidden (403)");
        let lower = body.to_ascii_lowercase();
        if lower.contains("cloudfront") || lower.contains("the request could not be satisfied") {
            msg.push_str(" - Request blocked by CloudFront. Try --path /v1/listen or set --url explicitly (e.g. https://api.example.com/v1/listen).");
        }
        let preview = if body.is_empty() {
            None
        } else {
            Some(body.chars().take(1024).collect::<String>())
        };
        // Emit an instantaneous event for this request (403 fail)
        {
            use tracing::info;
            let client_complete_ms = req_start.elapsed().as_millis() as f64;
            info!(
                "event=instant outcome=fail status=403 client_complete_ms={:.6} rtt_ms={:.6}",
                client_complete_ms, client_complete_ms
            );
        }
        first_byte_ms.get_or_insert(req_start.elapsed().as_millis() as u64);
        return Ok((
            SendOutcome::Fail,
            Some(FailDetail {
                status: Some(403),
                message: Some(msg),
                body_preview: preview,
                response_headers: relevant_response_headers.clone(),
            }),
            None,
            Vec::new(),
            None,
            req_log_meta.clone(),
            first_byte_ms,
            backend_label.clone(),
            None, // no diarized segments on error
            None, // no timed words on error
        ));
    }

    // PCM mode: TTFB-only measurement - status 200 + first byte = success
    if pcm_mode && !is_ndjson {
        use futures_util::StreamExt;
        if !status.is_success() {
            let ttfb_ms = first_byte_ms.unwrap_or_else(|| req_start.elapsed().as_millis() as u64);
            {
                use tracing::info;
                info!(
                    "event=instant outcome=fail status={} ttfb_ms={}",
                    status.as_u16(),
                    ttfb_ms
                );
            }
            return Ok((
                SendOutcome::Fail,
                Some(FailDetail {
                    status: Some(status.as_u16()),
                    message: None,
                    body_preview: None,
                    response_headers: relevant_response_headers.clone(),
                }),
                None,
                Vec::new(),
                None,
                req_log_meta.clone(),
                Some(ttfb_ms),
                backend_label.clone(),
                None, // no diarized segments on error
                None, // no timed words on error
            ));
        }

        // Status 200 - wait for first byte then return success
        let mut stream = resp.bytes_stream();
        if let Some(chunk_result) = stream.next().await {
            match chunk_result {
                Ok(_) => {
                    first_byte_ms = Some(req_start.elapsed().as_millis() as u64);
                }
                Err(e) => return Err(e.into()),
            }
        }

        let ttfb_ms = first_byte_ms.unwrap_or_else(|| req_start.elapsed().as_millis() as u64);
        println!("PCM ok ({}): ttfb={}ms", payload.name, ttfb_ms);
        {
            use tracing::info;
            info!(
                "event=instant outcome=ok status={} ttfb_ms={}",
                status.as_u16(),
                ttfb_ms
            );
        }
        if let Some(roll) = rolling {
            roll.record(Sample {
                at: Instant::now(),
                client_complete_ms: Some(ttfb_ms as f64),
                audio_ms: Some(payload.duration_ms as f64),
                api_total_ms: None,
                gpu_ms: None,
                total_ms: None,
                stage_body_ms: None,
                stage_queue_ms: None,
                stage_decode_ms: None,
                stage_infer_ms: None,
            })
            .await;
        }
        return Ok((
            SendOutcome::Ok,
            None,
            None,
            Vec::new(),
            None,
            req_log_meta.clone(),
            Some(ttfb_ms),
            backend_label.clone(),
            None, // PCM mode doesn't have diarization
            None, // PCM mode doesn't have timed words
        ));
    }

    // If not NDJSON, treat as a simple JSON response and parse accordingly.
    if !is_ndjson {
        use futures_util::StreamExt;
        let mut body_bytes: Vec<u8> = Vec::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(c) => {
                    if first_byte_ms.is_none() {
                        first_byte_ms = Some(req_start.elapsed().as_millis() as u64);
                    }
                    body_bytes.extend_from_slice(&c);
                }
                Err(e) => return Err(e.into()),
            }
        }

        let body_txt = String::from_utf8_lossy(&body_bytes).into_owned();
        if headers.verbose {
            if body_txt.is_empty() {
                println!("full response ({}): <empty>", payload.name);
            } else {
                let body_fmt = format_body(&body_txt);
                println!("full response ({}):\n{}", payload.name, body_fmt);
            }
        }
        if status.is_success() {
            // Parse transcript from Deepgram-style payloads
            let mut assembled = String::new();
            let parsed_json: Option<serde_json::Value> = if !body_txt.is_empty() {
                serde_json::from_str::<serde_json::Value>(&body_txt).ok()
            } else {
                None
            };
            let mut diarized_segments: Option<Vec<DiarizedSegment>> = None;
            let mut timed_words: Option<Vec<TimedWord>> = None;
            let request_id = parsed_json
                .as_ref()
                .and_then(|v| extract_request_id_from_value(v));
            let has_results = parsed_json
                .as_ref()
                .and_then(|v| v.get("results"))
                .is_some();
            if let Some(ref v) = parsed_json {
                if let Some(t) = extract_transcript_from_value(v) {
                    assembled = t;
                }
                if diarize {
                    let segs = extract_diarized_segments(v);
                    if !segs.is_empty() {
                        diarized_segments = Some(segs);
                    }
                    timed_words = Some(timed_words_from_value(v));
                }
            }
            let is_callback_ack = callback_active && request_id.is_some() && !has_results;
            if is_callback_ack {
                let rid = request_id.as_deref().unwrap_or("<none>");
                println!(
                    "callback ack ({}): request_id={} (awaiting callback)",
                    payload.name, rid
                );
                {
                    use tracing::info;
                    let client_complete_ms = req_start.elapsed().as_millis() as f64;
                    info!(
                        "event=instant outcome=callback_ack status={} client_complete_ms={:.6} rtt_ms={:.6}",
                        status.as_u16(),
                        client_complete_ms,
                        client_complete_ms
                    );
                }
                if let Some(roll) = rolling {
                    roll.record(Sample {
                        at: Instant::now(),
                        client_complete_ms: Some(req_start.elapsed().as_millis() as f64),
                        audio_ms: Some(payload.duration_ms as f64),
                        api_total_ms: None,
                        gpu_ms: None,
                        total_ms: None,
                        stage_body_ms: None,
                        stage_queue_ms: None,
                        stage_decode_ms: None,
                        stage_infer_ms: None,
                    })
                    .await;
                }
                let ttfb_ms =
                    first_byte_ms.unwrap_or_else(|| req_start.elapsed().as_millis() as u64);
                return Ok((
                    SendOutcome::Ok,
                    None,
                    None,
                    Vec::new(),
                    None,
                    req_log_meta.clone(),
                    Some(ttfb_ms),
                    backend_label.clone(),
                    None, // callback ack - no diarization
                    None, // callback ack - no timed words
                ));
            }
            if diarize {
                if let Some(segs) = diarized_segments.as_ref() {
                    if assembled.is_empty() {
                        if let Some(flat) = diarized_plain_text(segs) {
                            assembled = flat;
                        }
                    }
                }
            }
            // Log the final transcript assembled from the text field
            if !assembled.is_empty() {
                println!("final transcript ({}): {}", payload.name, assembled);
            } else {
                println!("final transcript ({}): <empty>", payload.name);
            }
            // Compute normalized edit distance when expected is present
            let mut dist_opt: Option<usize> = None;
            if let Some(expected) = expected_label {
                let norm = Normalizer::default();
                let ne = norm.normalize_all(expected);
                let na = norm.normalize_all(&assembled);
                if !ne.is_empty() || !na.is_empty() {
                    dist_opt = Some(strsim::levenshtein(&ne, &na));
                }
            }
            if diarize {
                if let Some(segs) = diarized_segments.as_ref() {
                    if let Some(block) = format_diarized_segments(segs) {
                        println!("diarized transcript ({}):\n{}", payload.name, block);
                    }
                }
            }
            // Emit instantaneous success without server-side metrics
            {
                use tracing::info;
                let client_complete_ms = req_start.elapsed().as_millis() as f64;
                info!(
                    "event=instant outcome=ok status={} client_complete_ms={:.6} rtt_ms={:.6}",
                    status.as_u16(),
                    client_complete_ms,
                    client_complete_ms
                );
            }
            // Record rolling client latency only
            if let Some(roll) = rolling {
                roll.record(Sample {
                    at: Instant::now(),
                    client_complete_ms: Some(req_start.elapsed().as_millis() as f64),
                    audio_ms: Some(payload.duration_ms as f64),
                    api_total_ms: None,
                    gpu_ms: None,
                    total_ms: None,
                    stage_body_ms: None,
                    stage_queue_ms: None,
                    stage_decode_ms: None,
                    stage_infer_ms: None,
                })
                .await;
            }
            let ttfb_ms = first_byte_ms.unwrap_or_else(|| req_start.elapsed().as_millis() as u64);
            return Ok((
                SendOutcome::Ok,
                None,
                dist_opt,
                Vec::new(),
                Some(assembled),
                req_log_meta.clone(),
                Some(ttfb_ms),
                backend_label.clone(),
                diarized_segments, // include diarization if available
                timed_words,       // include timed words when available
            ));
        } else {
            let preview = if body_txt.is_empty() {
                None
            } else {
                Some(body_txt.chars().take(1024).collect())
            };
            {
                use tracing::info;
                let client_complete_ms = req_start.elapsed().as_millis() as f64;
                info!(
                    "event=instant outcome=fail status={} client_complete_ms={:.6} rtt_ms={:.6}",
                    status.as_u16(),
                    client_complete_ms,
                    client_complete_ms
                );
            }
            let ttfb_ms = first_byte_ms.unwrap_or_else(|| req_start.elapsed().as_millis() as u64);
            return Ok((
                SendOutcome::Fail,
                Some(FailDetail {
                    status: Some(status.as_u16()),
                    message: None,
                    body_preview: preview,
                    response_headers: relevant_response_headers.clone(),
                }),
                None,
                Vec::new(),
                None,
                req_log_meta.clone(),
                Some(ttfb_ms),
                backend_label.clone(),
                None, // no diarization on error
                None, // no timed words on error
            ));
        }
    }

    // Stream NDJSON
    let mut stream = resp.bytes_stream();
    let mut buf = BytesMut::with_capacity(4096);
    let mut full_resp = String::new();
    let mut saw_done = false;
    let mut last_error: Option<String> = None;
    let mut api_metrics: Option<ApiMetrics> = None;
    let mut chunk_texts: HashMap<u32, String> = HashMap::new();
    let mut finalized_texts_ordered: Vec<String> = Vec::new();
    let mut latest_interim_text: Option<String> = None;
    let mut part_times_ms: Vec<u64> = Vec::new();
    let mut saw_transcript = false;
    let mut diarized_segments: Option<Vec<DiarizedSegment>> = None;
    let mut timed_words: Vec<TimedWord> = Vec::new();
    use futures_util::StreamExt;
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(c) => {
                if first_byte_ms.is_none() {
                    first_byte_ms = Some(req_start.elapsed().as_millis() as u64);
                }
                buf.extend_from_slice(&c);
                // drain lines
                while let Some(pos) = buf.iter().position(|b| *b == b'\n') {
                    let line = buf.split_to(pos + 1);
                    let line = &line[..line.len().saturating_sub(1)]; // strip \n
                    if line.is_empty() {
                        continue;
                    }
                    if let Ok(s) = std::str::from_utf8(line) {
                        if headers.verbose {
                            if headers.pretty {
                                if let Some(pretty_line) = maybe_pretty_json(s) {
                                    println!("resp (pretty):\n{}", pretty_line);
                                } else {
                                    println!("resp: {}", s);
                                }
                            } else {
                                println!("resp: {}", s);
                            }
                        }
                        // Accumulate full response for end-of-request logging
                        full_resp.push_str(s);
                        full_resp.push('\n');
                        if let Ok(raw_val) = serde_json::from_str::<serde_json::Value>(s) {
                            let piece: NdjsonPiece =
                                serde_json::from_value(raw_val.clone()).unwrap_or_default();
                            if let Some(ev) = piece.event.as_deref() {
                                if ev == "done" {
                                    saw_done = true;
                                    let ms_since = req_start.elapsed().as_millis() as u64;
                                    println!("done (+{} ms)", ms_since);
                                }
                            }
                            if let Some(err) = piece.error.as_deref() {
                                last_error = Some(err.to_string());
                            }
                            if let Some(m) = piece.metrics.clone() {
                                api_metrics = Some(m);
                            }
                            if diarize {
                                let is_final = piece
                                    .event
                                    .as_deref()
                                    .map(|ev| ev == "done")
                                    .unwrap_or(false)
                                    || raw_val
                                        .get("is_final")
                                        .and_then(|x| x.as_bool())
                                        .unwrap_or(false)
                                    || raw_val
                                        .get("from_finalize")
                                        .and_then(|x| x.as_bool())
                                        .unwrap_or(false);
                                let segs = extract_diarized_segments(&raw_val);
                                if !segs.is_empty() {
                                    if is_final || diarized_segments.is_none() {
                                        diarized_segments = Some(segs);
                                    }
                                }
                                let words = timed_words_from_value(&raw_val);
                                if !words.is_empty() {
                                    if is_final || timed_words.is_empty() {
                                        timed_words = words;
                                    } else {
                                        timed_words.extend(words);
                                    }
                                }
                            }
                            let is_final = raw_val
                                .get("is_final")
                                .and_then(|x| x.as_bool())
                                .unwrap_or(false);
                            let from_finalize = raw_val
                                .get("from_finalize")
                                .and_then(|x| x.as_bool())
                                .unwrap_or(false);
                            if !saw_done {
                                if is_final && from_finalize {
                                    saw_done = true;
                                }
                            }
                            let transcript_opt = piece
                                .text
                                .as_ref()
                                .map(|t| t.trim().to_string())
                                .filter(|t| !t.is_empty())
                                .or_else(|| extract_transcript_from_value(&raw_val));
                            if let Some(seq) = piece.seq {
                                if let Some(text) = transcript_opt.clone() {
                                    let ms_since = req_start.elapsed().as_millis() as u64;
                                    println!("chunk seq={} (+{} ms): {}", seq, ms_since, text);
                                    part_times_ms.push(ms_since);
                                    chunk_texts.insert(seq, text);
                                    saw_transcript = true;
                                }
                            } else if let Some(text) = transcript_opt {
                                let ms_since = req_start.elapsed().as_millis() as u64;
                                println!("chunk (+{} ms): {}", ms_since, text);
                                part_times_ms.push(ms_since);
                                if is_final || from_finalize {
                                    finalized_texts_ordered.push(text);
                                } else {
                                    latest_interim_text = Some(text);
                                }
                                saw_transcript = true;
                            }
                        }
                    }
                }
            }
            Err(_) => break,
        }
    }

    // Append any trailing content without newline to the full response
    if !buf.is_empty() {
        if let Ok(rem) = std::str::from_utf8(&buf) {
            full_resp.push_str(rem);
        }
    }

    if status.is_success() && (saw_done || saw_transcript) {
        // Prepare instantaneous metrics
        let client_complete_ms = req_start.elapsed().as_millis() as f64;
        let rtt_ms = client_complete_ms;
        // Assemble text in seq order
        let mut assembled = String::new();
        if !chunk_texts.is_empty() {
            let mut keys: Vec<u32> = chunk_texts.keys().copied().collect();
            keys.sort_unstable();
            let mut parts: Vec<String> = Vec::new();
            for k in keys {
                if let Some(t) = chunk_texts.get(&k) {
                    parts.push(t.clone());
                }
            }
            assembled = parts.join(" ").trim().to_string();
        } else if !finalized_texts_ordered.is_empty() {
            assembled = finalized_texts_ordered.join(" ").trim().to_string();
        } else if let Some(text) = latest_interim_text {
            assembled = text.trim().to_string();
        }
        if diarize {
            if let Some(segs) = diarized_segments.as_ref() {
                if assembled.is_empty() {
                    if let Some(flat) = diarized_plain_text(segs) {
                        assembled = flat;
                    }
                }
            }
        }
        // Log the final transcript assembled from the text fields (always show the complete text)
        if assembled.is_empty() {
            println!("final transcript ({}): <empty>", payload.name);
        } else {
            println!("final transcript ({}): {}", payload.name, assembled);
        }
        if headers.verbose {
            // Log the full NDJSON response
            if full_resp.is_empty() {
                println!("full response ({}): <empty>", payload.name);
            } else {
                println!("full response ({}):\n{}", payload.name, full_resp);
            }
        }

        let api_total_ms = api_metrics.as_ref().and_then(|m| m.api_total_ms);
        let gpu_ms = api_metrics.as_ref().and_then(|m| m.gpu_ms);
        let total_ms = api_metrics.as_ref().and_then(|m| m.total_ms);
        let (stage_body_ms, stage_queue_ms, stage_decode_ms, stage_infer_ms) =
            if let Some(st) = api_metrics.as_ref().and_then(|m| m.stages.as_ref()) {
                (st.body_ms, st.queue_ms, st.decode_ms, st.infer_ms)
            } else {
                (None, None, None, None)
            };
        // Ignore mel/asr GPU-related metrics entirely

        // Compute normalized edit distance when expected is present
        let mut dist_opt: Option<usize> = None;
        if let Some(expected) = expected_label {
            let norm = Normalizer::default();
            let ne = norm.normalize_all(expected);
            let na = norm.normalize_all(&assembled);
            if !ne.is_empty() || !na.is_empty() {
                dist_opt = Some(strsim::levenshtein(&ne, &na));
            }
        }

        // Emit sample to rolling metrics if provided
        if let Some(roll) = rolling {
            let s = Sample {
                at: Instant::now(),
                client_complete_ms: Some(client_complete_ms),
                audio_ms: Some(payload.duration_ms as f64),
                api_total_ms,
                gpu_ms,
                total_ms,
                stage_body_ms,
                stage_queue_ms,
                stage_decode_ms,
                stage_infer_ms,
                // no mel/asr GPU metrics
            };
            roll.record(s).await;
        }

        // Emit instantaneous event with the same fields (end-to-end + nemo)
        {
            use tracing::info;
            let mut parts: Vec<String> = vec![
                "event=instant".to_string(),
                format!("client_complete_ms={:.6}", client_complete_ms),
                format!("rtt_ms={:.6}", rtt_ms),
            ];
            if let Some(v) = api_total_ms {
                parts.push(format!("api_total_ms={:.6}", v));
            }
            if let Some(v) = gpu_ms {
                parts.push(format!("gpu_ms={:.6}", v));
            }
            if let Some(v) = total_ms {
                parts.push(format!("total_ms={:.6}", v));
            }
            if let Some(v) = stage_body_ms {
                parts.push(format!("stage_body_ms={:.6}", v));
            }
            if let Some(v) = stage_queue_ms {
                parts.push(format!("stage_queue_ms={:.6}", v));
            }
            if let Some(v) = stage_decode_ms {
                parts.push(format!("stage_decode_ms={:.6}", v));
            }
            if let Some(v) = stage_infer_ms {
                parts.push(format!("stage_infer_ms={:.6}", v));
            }
            if let Some(d) = dist_opt {
                parts.push(format!("edit_distance={}", d));
            }
            // omit mel/asr GPU-related metrics
            info!("{}", parts.join(" "));
        }

        if diarize {
            if let Some(segs) = diarized_segments.as_ref() {
                if let Some(block) = format_diarized_segments(segs) {
                    println!("diarized transcript ({}):\n{}", payload.name, block);
                }
            }
        }

        let ttfb_ms = first_byte_ms.unwrap_or_else(|| req_start.elapsed().as_millis() as u64);
        Ok((
            SendOutcome::Ok,
            None,
            dist_opt,
            part_times_ms,
            Some(assembled),
            req_log_meta.clone(),
            Some(ttfb_ms),
            backend_label.clone(),
            diarized_segments, // include diarization if available
            if diarize { Some(timed_words) } else { None },
        ))
    } else {
        // Log the full NDJSON response on failure
        if full_resp.is_empty() {
            println!("full response ({}): <empty>", payload.name);
        } else {
            println!("full response ({}):\n{}", payload.name, full_resp);
        }
        // Build failure detail with status, last ndjson error, and a small body preview
        let preview = if !buf.is_empty() {
            let take = buf.len().min(1024);
            Some(String::from_utf8_lossy(&buf[..take]).to_string())
        } else {
            None
        };
        // Emit an instantaneous event for this request (generic non-success)
        {
            use tracing::info;
            let client_complete_ms = req_start.elapsed().as_millis() as f64;
            info!(
                "event=instant outcome=fail status={} client_complete_ms={:.6} rtt_ms={:.6}",
                status.as_u16(),
                client_complete_ms,
                client_complete_ms
            );
        }
        let detail = FailDetail {
            status: Some(status.as_u16()),
            message: last_error,
            body_preview: preview,
            response_headers: relevant_response_headers.clone(),
        };
        let ttfb_ms = first_byte_ms.unwrap_or_else(|| req_start.elapsed().as_millis() as u64);
        Ok((
            SendOutcome::Fail,
            Some(detail),
            None,
            Vec::new(),
            None,
            req_log_meta.clone(),
            Some(ttfb_ms),
            backend_label.clone(),
            None, // no diarization on error
            None, // no timed words on error
        ))
    }
}

fn describe_reqwest_error(err: &reqwest::Error) -> String {
    // Classify the error and include cause chain for hyper/h2 details
    let mut kinds: Vec<&str> = Vec::new();
    if err.is_timeout() {
        kinds.push("timeout");
    }
    if err.is_connect() {
        kinds.push("connect");
    }
    if err.is_request() {
        kinds.push("request");
    }
    if err.is_body() {
        kinds.push("body");
    }
    if err.is_decode() {
        kinds.push("decode");
    }
    // Note: status errors are only set if using error_for_status(), which we are not.

    let kind_s = if kinds.is_empty() {
        "unknown".to_string()
    } else {
        kinds.join("|")
    };
    let url_s = err
        .url()
        .map(|u| u.as_str().to_string())
        .unwrap_or_else(|| "<none>".to_string());

    // Walk source chain for hyper/h2 messages
    let mut causes: Vec<String> = Vec::new();
    let mut cur: Option<&dyn StdError> = err.source();
    while let Some(e) = cur {
        let msg = e.to_string();
        if msg.is_empty() {
            break;
        }
        causes.push(msg);
        cur = e.source();
        if causes.len() >= 5 {
            break;
        }
    }
    let cause_s = if causes.is_empty() {
        "<none>".to_string()
    } else {
        causes.join(" <- ")
    };

    format!("kind={} url={} causes={}", kind_s, url_s, cause_s)
}

async fn write_csv(path: &PathBuf, recs: &Vec<(usize, StageStats)>) -> Result<()> {
    let mut s = String::from(
        "stage,concurrency,elapsed_ms,throughput_audio_s,ok,fail,unavailable,audio_ms,timestamp\n",
    );
    for (i, (conc, st)) in recs.iter().enumerate() {
        let ts = chrono::Utc::now().to_rfc3339();
        s.push_str(&format!(
            "{},{},{},{:.6},{},{},{},{},{}\n",
            i + 1,
            conc,
            st.elapsed_ms,
            st.throughput_audio_s,
            st.ok,
            st.fail,
            st.unavailable,
            st.audio_ms,
            ts
        ));
    }
    fs::write(path, s).await?;
    Ok(())
}

async fn write_csv_duration(path: &PathBuf, recs: &Vec<(u64, DurationStageStats)>) -> Result<()> {
    let mut s = String::from(
        "stage,duration_ms,avg_latency_ms,rtf_x,ok,fail,unavailable,elapsed_ms,audio_ms,timestamp\n",
    );
    for (i, (dur_ms, st)) in recs.iter().enumerate() {
        let ts = chrono::Utc::now().to_rfc3339();
        s.push_str(&format!(
            "{},{},{:.6},{:.6},{},{},{},{},{},{}\n",
            i + 1,
            dur_ms,
            st.avg_latency_ms,
            st.relative_time,
            st.base.ok,
            st.base.fail,
            st.base.unavailable,
            st.base.elapsed_ms,
            st.base.audio_ms,
            ts
        ));
    }
    fs::write(path, s).await?;
    Ok(())
}

fn percentile_means(values: &[f64], high_is_best: bool) -> (Option<f64>, Option<f64>) {
    if values.is_empty() {
        return (None, None);
    }
    let mut vals = values.to_vec();
    vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let count = (vals.len() as f64 * 0.10).ceil() as usize;
    let take = count.max(1).min(vals.len());
    if high_is_best {
        let worst_slice = &vals[..take];
        let best_slice = &vals[vals.len() - take..];
        let worst = worst_slice.iter().copied().sum::<f64>() / worst_slice.len() as f64;
        let best = best_slice.iter().copied().sum::<f64>() / best_slice.len() as f64;
        (Some(best), Some(worst))
    } else {
        let best_slice = &vals[..take];
        let worst_slice = &vals[vals.len() - take..];
        let best = best_slice.iter().copied().sum::<f64>() / best_slice.len() as f64;
        let worst = worst_slice.iter().copied().sum::<f64>() / worst_slice.len() as f64;
        (Some(best), Some(worst))
    }
}

fn summarize_metric(values: &[f64], high_is_best: bool) -> (f64, Option<f64>, Option<f64>) {
    if values.is_empty() {
        return (0.0, None, None);
    }
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let (best, worst) = percentile_means(values, high_is_best);
    (mean, best, worst)
}

fn throughput_buckets_mb(series: &ChartSeries) -> Vec<f64> {
    use std::collections::BTreeMap;
    let mut buckets: BTreeMap<u64, f64> = BTreeMap::new();
    for sample in series.samples.iter() {
        let sec = sample.elapsed_ms / 1000;
        *buckets.entry(sec).or_insert(0.0) += sample.bytes as f64 / (1024.0 * 1024.0);
    }
    buckets.values().copied().collect()
}

fn host_summary_from_series(series: &ChartSeries) -> HostSummary {
    let latencies: Vec<f64> = series
        .samples
        .iter()
        .filter(|s| s.ok)
        .map(|s| s.latency_ms as f64)
        .collect();
    let (mean_latency_ms, best_latency_ms, worst_latency_ms) = summarize_metric(&latencies, false);

    let throughput_buckets = throughput_buckets_mb(series);
    let (throughput_mb_s, best_throughput_mb_s, worst_throughput_mb_s) =
        summarize_metric(&throughput_buckets, true);

    let audio_points = per_second_audio_throughput(series).0;
    let audio_buckets: Vec<f64> = audio_points.into_iter().map(|(_, v)| v).collect();
    let (throughput_audio_s, best_throughput_audio_s, worst_throughput_audio_s) =
        summarize_metric(&audio_buckets, true);

    HostSummary {
        label: series.label.clone(),
        mean_latency_ms,
        best_latency_ms,
        worst_latency_ms,
        throughput_mb_s,
        best_throughput_mb_s,
        worst_throughput_mb_s,
        throughput_audio_s,
        best_throughput_audio_s,
        worst_throughput_audio_s,
        ping_mean_ms: None,
        ping_best_ms: None,
        ping_worst_ms: None,
    }
}

fn summarize_ping_samples(samples_ms: &[f64]) -> Option<PingSummary> {
    if samples_ms.is_empty() {
        return None;
    }
    let (mean_ms, best_ms, worst_ms) = summarize_metric(samples_ms, false);
    Some(PingSummary {
        mean_ms,
        best_ms,
        worst_ms,
    })
}

fn build_ping_url(target: &str) -> Option<String> {
    let mut parsed = url_crate::Url::parse(target).ok()?;
    match parsed.scheme() {
        "ws" => parsed.set_scheme("http").ok()?,
        "wss" => parsed.set_scheme("https").ok()?,
        _ => {}
    };
    parsed.set_path("/ha/available");
    parsed.set_query(None);
    Some(parsed.to_string())
}

fn start_ping_probe(
    client: Client,
    target_url: &str,
    headers: Arc<HeadersSpec>,
    bearer: Option<String>,
    samples: Arc<Mutex<Vec<f64>>>,
    stop_flag: Arc<AtomicBool>,
) -> Option<tokio::task::JoinHandle<()>> {
    let ping_url = build_ping_url(target_url)?;
    Some(tokio::spawn(async move {
        use tokio::time::{MissedTickBehavior, interval};
        let mut ticker = interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            if stop_flag.load(Ordering::Relaxed) {
                break;
            }
            ticker.tick().await;
            if stop_flag.load(Ordering::Relaxed) {
                break;
            }
            let mut req = client.get(&ping_url);
            if let Some(auth) = format_authorization_header(bearer.as_deref()) {
                req = req.header("Authorization", auth);
            }
            if let Some(ua) = headers.user_agent.as_deref() {
                req = req.header("User-Agent", ua);
            }
            let started = Instant::now();
            if let Ok(resp) = req.send().await {
                if resp.error_for_status().is_ok() {
                    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
                    if let Ok(mut buf) = samples.lock() {
                        buf.push(elapsed_ms);
                    }
                }
            }
        }
    }))
}

async fn finish_ping_probe(
    stop_flag: &Arc<AtomicBool>,
    handle: Option<tokio::task::JoinHandle<()>>,
    samples: &Arc<Mutex<Vec<f64>>>,
) -> Option<PingSummary> {
    stop_flag.store(true, Ordering::Relaxed);
    if let Some(h) = handle {
        let _ = h.await;
    }
    let collected = samples.lock().map(|v| v.clone()).unwrap_or_default();
    summarize_ping_samples(&collected)
}

struct PingStopper(Arc<AtomicBool>);

impl Drop for PingStopper {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

fn per_second_audio_points(series: &ChartSeries) -> Vec<(u64, f64)> {
    use std::collections::BTreeMap;
    let mut buckets: BTreeMap<u64, f64> = BTreeMap::new();
    let mut max_sec = 0u64;
    for sample in series.samples.iter() {
        let sec = sample.elapsed_ms / 1000;
        max_sec = max_sec.max(sec);
        *buckets.entry(sec).or_insert(0.0) += sample.audio_ms as f64 / 1000.0;
    }
    if buckets.is_empty() {
        return Vec::new();
    }
    let mut points: Vec<(u64, f64)> = Vec::with_capacity((max_sec + 1) as usize);
    for sec in 0..=max_sec {
        let audio_s = buckets.get(&sec).copied().unwrap_or(0.0);
        points.push((sec, audio_s));
    }
    points
}

fn rolling_audio_throughput(points: &[(u64, f64)], window_s: u64) -> Vec<(u64, f64)> {
    if window_s == 0 || points.is_empty() {
        return Vec::new();
    }
    let mut out: Vec<(u64, f64)> = Vec::with_capacity(points.len());
    let mut acc = 0.0;
    let mut window: VecDeque<(u64, f64)> = VecDeque::new();
    for (sec, val) in points.iter() {
        window.push_back((*sec, *val));
        acc += *val;
        let cutoff = sec.saturating_sub(window_s.saturating_sub(1));
        while let Some((front_sec, front_val)) = window.front().copied() {
            if front_sec < cutoff {
                acc -= front_val;
                window.pop_front();
            } else {
                break;
            }
        }
        let denom = window.len().max(1) as f64;
        out.push((*sec, acc / denom));
    }
    out
}

fn build_throughput_timeline(series: &ChartSeries, window_s: u64) -> Option<ThroughputTimeline> {
    let raw_points = per_second_audio_points(series);
    if raw_points.is_empty() || window_s == 0 {
        return None;
    }
    let smoothed = rolling_audio_throughput(&raw_points, window_s);
    let points: Vec<ThroughputPoint> = raw_points
        .into_iter()
        .zip(smoothed.into_iter())
        .map(|((sec, audio_s), (_, rolling_audio_s))| ThroughputPoint {
            second: sec,
            audio_s,
            rolling_audio_s,
        })
        .collect();
    Some(ThroughputTimeline {
        label: series.label.clone(),
        window_s,
        points,
    })
}

fn per_second_audio_throughput(series: &ChartSeries) -> (Vec<(u64, f64)>, f64, f64) {
    let mut points = per_second_audio_points(series);
    if points.is_empty() {
        return (Vec::new(), 0.0, 0.0);
    }
    let len = points.len();
    let trim_each = ((len as f64) * 0.10).floor() as usize;
    if trim_each > 0 && trim_each.saturating_mul(2) < len {
        points = points
            .into_iter()
            .skip(trim_each)
            .take(len.saturating_sub(trim_each.saturating_mul(2)))
            .collect();
        if let Some(offset) = points.first().map(|p| p.0) {
            for p in points.iter_mut() {
                p.0 -= offset;
            }
        }
    }
    let total_audio_s: f64 = points.iter().map(|(_, v)| *v).sum();
    let mean = if !points.is_empty() {
        total_audio_s / (points.len() as f64)
    } else {
        0.0
    };
    (points, mean, total_audio_s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn dir_accepts_space_delimited_entries() {
        let args = [
            "asr-load", "--dir", "/tmp/one", "/tmp/two", "--start", "1", "--end", "1", "--target",
            "1",
        ];
        let opts = Opts::try_parse_from(args).expect("parse space-delimited dirs");
        let dirs = opts.dir.expect("dirs parsed");
        assert_eq!(
            dirs,
            vec![PathBuf::from("/tmp/one"), PathBuf::from("/tmp/two")]
        );
    }

    #[test]
    fn dir_accepts_comma_delimited_entries() {
        let args = [
            "asr-load",
            "--dir",
            "/tmp/one,/tmp/two",
            "--start",
            "1",
            "--end",
            "1",
            "--target",
            "1",
        ];
        let opts = Opts::try_parse_from(args).expect("parse comma-delimited dirs");
        let dirs = opts.dir.expect("dirs parsed");
        assert_eq!(
            dirs,
            vec![PathBuf::from("/tmp/one"), PathBuf::from("/tmp/two")]
        );
    }

    #[test]
    fn model_flag_parses_and_appends_query_param() {
        let opts = Opts::try_parse_from([
            "asr-load", "--model", "nova-3", "--start", "1", "--end", "1", "--target", "1",
        ])
        .expect("parse --model");
        assert_eq!(opts.model.as_deref(), Some("nova-3"));

        let url = apply_model_override("https://api.deepgram.com/v1/listen", opts.model.as_deref())
            .expect("append model");
        assert_eq!(url, "https://api.deepgram.com/v1/listen?model=nova-3");

        let preserved = apply_model_override(
            "https://api.deepgram.com/v1/listen?model=nova-2",
            Some("nova-3"),
        )
        .expect("preserve existing model");
        assert_eq!(preserved, "https://api.deepgram.com/v1/listen?model=nova-2");
    }

    #[test]
    fn pcm_extension_defaults_to_linear16_hints() {
        let path = PathBuf::from("/tmp/001_the_birch_canoe_slid_on_the_smooth_planks.pcm");
        let (bits, rate) = derive_pcm_hints_for_path(&path, 16_000);

        assert_eq!(bits, Some(16));
        assert_eq!(rate, Some(16_000));
    }

    #[test]
    fn payload_hints_append_raw_pcm_listen_params() {
        let payload = AudioPayload {
            name: "001_the_birch_canoe_slid_on_the_smooth_planks.pcm".to_string(),
            bytes: Bytes::new(),
            duration_ms: 0,
            expected: None,
            expected_parts: Vec::new(),
            expected_speaker_turns: Vec::new(),
            source_dir: None,
            fetch_path: None,
            pcm_bits_per_sample: Some(16),
            pcm_sample_rate: Some(16_000),
        };

        let url = url_with_payload_hints("https://127.0.0.1:18443/v1/listen", &payload)
            .expect("append raw PCM hints");

        assert_eq!(
            url,
            "https://127.0.0.1:18443/v1/listen?encoding=linear16&sample_rate=16000&channels=1"
        );
    }

    #[test]
    fn payload_hints_preserve_explicit_raw_pcm_params() {
        let payload = AudioPayload {
            name: "sample.s16le".to_string(),
            bytes: Bytes::new(),
            duration_ms: 0,
            expected: None,
            expected_parts: Vec::new(),
            expected_speaker_turns: Vec::new(),
            source_dir: None,
            fetch_path: None,
            pcm_bits_per_sample: Some(16),
            pcm_sample_rate: Some(16_000),
        };

        let url = url_with_payload_hints(
            "https://127.0.0.1:18443/v1/listen?encoding=mulaw&sample_rate=8000&channels=2",
            &payload,
        )
        .expect("preserve explicit raw PCM hints");

        assert_eq!(
            url,
            "https://127.0.0.1:18443/v1/listen?encoding=mulaw&sample_rate=8000&channels=2"
        );
    }

    #[test]
    fn response_code_summary_lists_all_failed_codes() {
        let error_counts = vec![
            ("503: Service Unavailable".to_string(), 3),
            ("403: Forbidden".to_string(), 2),
            ("403: Signature invalid".to_string(), 1),
            ("429: Too Many Requests".to_string(), 4),
            ("fail: no detail".to_string(), 7),
        ];

        let lines = summarize_http_response_code_lines(&error_counts, 3);

        assert_eq!(
            lines,
            vec![
                "503 Service Unavailable (retried): 3".to_string(),
                "403 Forbidden: 3".to_string(),
                "429 Too Many Requests: 4".to_string(),
            ]
        );
    }

    #[test]
    fn fail_detail_summary_includes_selected_headers() {
        let summary = summarize_fail_detail(Some(FailDetail {
            status: Some(403),
            message: Some("Forbidden (403)".to_string()),
            body_preview: Some("<html>blocked</html>".to_string()),
            response_headers: vec![
                ("x-cache".to_string(), "Error from cloudfront".to_string()),
                ("x-amz-cf-id".to_string(), "abc123".to_string()),
                ("content-type".to_string(), "text/html".to_string()),
            ],
        }));

        assert!(summary.contains("status 403"));
        assert!(summary.contains("Forbidden (403)"));
        assert!(summary.contains("x-cache=Error from cloudfront"));
        assert!(summary.contains("x-amz-cf-id=abc123"));
        assert!(summary.contains("content-type=text/html"));
        assert!(summary.contains("body: <html>blocked</html>"));
    }

    #[test]
    fn ndjson_piece_does_not_retain_req_log_field() {
        let raw = serde_json::json!({
            "event": "done",
            "text": "ok",
            "req_log": { "input_format": "wav", "file_duration_ms": 1234 }
        });

        let piece: NdjsonPiece = serde_json::from_value(raw).expect("deserialize ndjson piece");
        let NdjsonPiece {
            event,
            error,
            seq,
            text,
            metrics,
        } = piece;

        assert_eq!(event.as_deref(), Some("done"));
        assert_eq!(text.as_deref(), Some("ok"));
        assert!(error.is_none());
        assert!(seq.is_none());
        assert!(metrics.is_none());
    }
}
