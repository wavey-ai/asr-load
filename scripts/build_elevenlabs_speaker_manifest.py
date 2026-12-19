#!/usr/bin/env python3
"""
Build a consolidated speaker manifest with accent/nationality and generation status.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import urllib.error
import urllib.request
from pathlib import Path


DEFAULT_SELECTION_CSV = Path("testdata/linear16/speakers/speaker_selection.csv")
DEFAULT_SOURCE_DIR = Path("testdata/linear16")
DEFAULT_SPEAKERS_ROOT = Path("testdata/linear16/speakers")
DEFAULT_OUTPUT_CSV = Path("testdata/linear16/speakers/speaker_manifest.csv")
DEFAULT_OUTPUT_JSON = Path("testdata/linear16/speakers/speaker_manifest.json")
ELEVENLABS_VOICES_URL = "https://api.elevenlabs.io/v1/voices"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build speaker manifest for generated linear16 speaker datasets."
    )
    parser.add_argument(
        "--selection-csv",
        type=Path,
        default=DEFAULT_SELECTION_CSV,
        help=f"Speaker selection CSV (default: {DEFAULT_SELECTION_CSV})",
    )
    parser.add_argument(
        "--source-dir",
        type=Path,
        default=DEFAULT_SOURCE_DIR,
        help=f"Canonical source linear16 directory (default: {DEFAULT_SOURCE_DIR})",
    )
    parser.add_argument(
        "--speakers-root",
        type=Path,
        default=DEFAULT_SPEAKERS_ROOT,
        help=f"Speakers root directory (default: {DEFAULT_SPEAKERS_ROOT})",
    )
    parser.add_argument(
        "--output-csv",
        type=Path,
        default=DEFAULT_OUTPUT_CSV,
        help=f"Output manifest CSV (default: {DEFAULT_OUTPUT_CSV})",
    )
    parser.add_argument(
        "--output-json",
        type=Path,
        default=DEFAULT_OUTPUT_JSON,
        help=f"Output manifest JSON (default: {DEFAULT_OUTPUT_JSON})",
    )
    parser.add_argument(
        "--api-key",
        default=None,
        help="ElevenLabs API key; defaults to ELEVENLABS_API_KEY env var.",
    )
    return parser.parse_args()


def is_enabled(value: str) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes", "y", "on"}


def map_nationality_from_accent(accent: str, fallback: str) -> str:
    normalized = (accent or "").strip().lower()
    if normalized == "american":
        return "US"
    if normalized == "british":
        return "UK"
    if normalized == "australian":
        return "AU"
    if normalized:
        return normalized.upper()
    return fallback or "UNKNOWN"


def fetch_voices(api_key: str) -> dict[str, dict]:
    if not api_key:
        return {}

    req = urllib.request.Request(
        ELEVENLABS_VOICES_URL,
        method="GET",
        headers={"xi-api-key": api_key, "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (urllib.error.URLError, urllib.error.HTTPError, json.JSONDecodeError):
        return {}

    voices = payload.get("voices")
    if not isinstance(voices, list):
        return {}
    return {str(v.get("voice_id", "")): v for v in voices if v.get("voice_id")}


def read_selection(path: Path) -> list[dict[str, str]]:
    if not path.is_file():
        raise FileNotFoundError(f"Selection CSV not found: {path}")
    with path.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    if not rows:
        raise RuntimeError(f"Selection CSV is empty: {path}")
    return rows


def count_s16le(directory: Path) -> int:
    if not directory.is_dir():
        return 0
    return len(list(directory.glob("*.s16le")))


def read_speaker_meta(path: Path) -> dict:
    meta_path = path / "_speaker_meta.json"
    if not meta_path.is_file():
        return {}
    try:
        return json.loads(meta_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}


def main() -> int:
    args = parse_args()
    api_key = (args.api_key or os.environ.get("ELEVENLABS_API_KEY", "")).strip()
    voices_by_id = fetch_voices(api_key)

    expected_count = count_s16le(args.source_dir)
    selection = read_selection(args.selection_csv)

    rows: list[dict[str, str | int]] = []
    enabled_count = 0
    complete_count = 0

    for item in selection:
        enabled = is_enabled(item.get("enabled", ""))
        if enabled:
            enabled_count += 1

        slug = item.get("speaker_slug", "").strip()
        voice_id = item.get("voice_id", "").strip()
        source_mode = item.get("source_mode", "elevenlabs").strip().lower() or "elevenlabs"
        voice_info = voices_by_id.get(voice_id, {})
        labels = voice_info.get("labels") or {}
        if not isinstance(labels, dict):
            labels = {}

        if source_mode == "canonical_linear16":
            speaker_dir = args.source_dir
        else:
            speaker_dir = args.speakers_root / slug

        file_count = count_s16le(speaker_dir)
        status = "missing"
        if file_count >= expected_count and expected_count > 0:
            status = "complete"
            if enabled:
                complete_count += 1
        elif file_count > 0:
            status = "partial"

        meta = read_speaker_meta(speaker_dir)

        voice_name = (
            str(voice_info.get("name") or "").strip()
            or item.get("voice_name", "").strip()
            or voice_id
        )
        gender = str(labels.get("gender") or "").strip() or item.get("target_gender", "").strip()
        accent = str(labels.get("accent") or "").strip() or item.get("target_accent", "").strip()
        age = str(labels.get("age") or "").strip()
        category = str(voice_info.get("category") or "").strip()
        description = str(labels.get("description") or "").strip()
        nationality_bucket = map_nationality_from_accent(
            accent, item.get("nationality_bucket", "").strip()
        )
        if source_mode == "canonical_linear16" and not category:
            category = "canonical_linear16"

        rows.append(
            {
                "speaker_slug": slug,
                "source_mode": source_mode,
                "source_path": str(speaker_dir),
                "enabled": str(enabled).lower(),
                "status": status,
                "file_count": file_count,
                "expected_file_count": expected_count,
                "voice_id": voice_id,
                "voice_name": voice_name,
                "gender": gender,
                "accent": accent,
                "nationality_bucket": nationality_bucket,
                "age": age,
                "category": category,
                "description": description,
                "similarity_cluster": item.get("similarity_cluster", "").strip(),
                "distance_role": item.get("distance_role", "").strip(),
                "notes": item.get("notes", "").strip(),
                "generated_at_utc": str(meta.get("generated_at_utc", "")),
                "model_id": str(meta.get("model_id", "")),
            }
        )

    args.output_csv.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "speaker_slug",
        "source_mode",
        "source_path",
        "enabled",
        "status",
        "file_count",
        "expected_file_count",
        "voice_id",
        "voice_name",
        "gender",
        "accent",
        "nationality_bucket",
        "age",
        "category",
        "description",
        "similarity_cluster",
        "distance_role",
        "notes",
        "generated_at_utc",
        "model_id",
    ]
    with args.output_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    args.output_json.write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")

    print(
        f"Manifest written: {args.output_csv} and {args.output_json} | "
        f"enabled_complete={complete_count}/{enabled_count} expected_per_speaker={expected_count}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
