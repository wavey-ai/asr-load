#!/usr/bin/env python3
"""
Generate multiple speaker variants from a selection CSV.
"""

from __future__ import annotations

import argparse
import csv
import os
import subprocess
import sys
from pathlib import Path


DEFAULT_SELECTION_CSV = Path("testdata/linear16/speakers/speaker_selection.csv")
DEFAULT_SOURCE_DIR = Path("testdata/linear16")
DEFAULT_SPEAKERS_ROOT = Path("testdata/linear16/speakers")
DEFAULT_GENERATOR = Path("scripts/generate_elevenlabs_linear16_speakers.py")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Batch-generate speaker datasets using ElevenLabs selection CSV."
    )
    parser.add_argument(
        "--selection-csv",
        type=Path,
        default=DEFAULT_SELECTION_CSV,
        help=f"Path to speaker selection CSV (default: {DEFAULT_SELECTION_CSV})",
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
        "--generator-script",
        type=Path,
        default=DEFAULT_GENERATOR,
        help=f"Single-speaker generator script path (default: {DEFAULT_GENERATOR})",
    )
    parser.add_argument(
        "--api-key",
        default=None,
        help="ElevenLabs API key; defaults to ELEVENLABS_API_KEY env var.",
    )
    parser.add_argument(
        "--pause-ms",
        type=int,
        default=0,
        help="Pause between successful TTS requests in each speaker run.",
    )
    parser.add_argument(
        "--model-id",
        default="eleven_multilingual_v2",
        help="ElevenLabs model ID passed to single-speaker generator.",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=4,
        help="Retries per sentence for transient API failures.",
    )
    parser.add_argument(
        "--timeout-sec",
        type=int,
        default=60,
        help="HTTP timeout passed to the generator.",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite existing output files for selected speakers.",
    )
    parser.add_argument(
        "--skip-complete",
        action="store_true",
        help="Skip speakers whose folder already has the expected sentence count.",
    )
    parser.add_argument(
        "--stop-on-error",
        action="store_true",
        help="Stop batch run on first speaker failure.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print planned commands without running generation.",
    )
    return parser.parse_args()


def is_enabled(value: str) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes", "y", "on"}


def count_sentences(directory: Path) -> int:
    return len(list(directory.glob("*.s16le")))


def read_selection(path: Path) -> list[dict[str, str]]:
    if not path.is_file():
        raise FileNotFoundError(f"Selection CSV not found: {path}")
    with path.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    if not rows:
        raise RuntimeError(f"Selection CSV is empty: {path}")
    required = {"speaker_slug", "voice_id", "voice_name", "enabled"}
    missing = required - set(rows[0].keys())
    if missing:
        raise RuntimeError(f"Selection CSV missing columns: {sorted(missing)}")
    return rows


def main() -> int:
    args = parse_args()
    api_key = (args.api_key or os.environ.get("ELEVENLABS_API_KEY", "")).strip()
    if not api_key:
        raise RuntimeError("Missing ElevenLabs key. Set ELEVENLABS_API_KEY or pass --api-key.")

    if not args.generator_script.is_file():
        raise FileNotFoundError(f"Generator script not found: {args.generator_script}")
    if not args.source_dir.is_dir():
        raise FileNotFoundError(f"Source directory not found: {args.source_dir}")
    args.speakers_root.mkdir(parents=True, exist_ok=True)

    expected_count = count_sentences(args.source_dir)
    rows = read_selection(args.selection_csv)
    enabled_rows = [r for r in rows if is_enabled(r.get("enabled", ""))]

    print(f"Expected files per speaker: {expected_count}")
    print(f"Enabled speakers in selection: {len(enabled_rows)}")

    successes = 0
    failures = 0
    skipped = 0

    for index, row in enumerate(enabled_rows, start=1):
        slug = row["speaker_slug"].strip()
        voice_id = row["voice_id"].strip()
        voice_name = row["voice_name"].strip()
        source_mode = row.get("source_mode", "elevenlabs").strip().lower() or "elevenlabs"
        speaker_dir = args.speakers_root / slug
        existing_count = count_sentences(speaker_dir) if speaker_dir.exists() else 0

        if source_mode == "canonical_linear16":
            skipped += 1
            print(
                f"[{index}/{len(enabled_rows)}] skip {slug} "
                "(canonical source from testdata/linear16)"
            )
            continue

        if not voice_id:
            failures += 1
            print(f"Missing voice_id for speaker {slug}", file=sys.stderr)
            if args.stop_on_error:
                break
            continue

        if args.skip_complete and existing_count >= expected_count and not args.overwrite:
            skipped += 1
            print(
                f"[{index}/{len(enabled_rows)}] skip {slug} "
                f"(already complete: {existing_count}/{expected_count})"
            )
            continue

        cmd = [
            sys.executable,
            str(args.generator_script),
            "--voice-id",
            voice_id,
            "--voice-name",
            voice_name,
            "--speaker-slug",
            slug,
            "--model-id",
            args.model_id,
            "--source-csv",
            str(Path("testdata/es/transcriptions.csv")),
            "--input-dir",
            str(args.source_dir),
            "--output-root",
            str(args.speakers_root),
            "--retries",
            str(args.retries),
            "--timeout-sec",
            str(args.timeout_sec),
            "--pause-ms",
            str(args.pause_ms),
        ]
        if args.overwrite:
            cmd.append("--overwrite")

        print(f"[{index}/{len(enabled_rows)}] run {slug} ({voice_id})")
        if args.dry_run:
            print("  " + " ".join(cmd))
            continue

        env = os.environ.copy()
        env["ELEVENLABS_API_KEY"] = api_key
        proc = subprocess.run(cmd, env=env, check=False)
        if proc.returncode == 0:
            successes += 1
        else:
            failures += 1
            print(f"Speaker generation failed for {slug} (exit={proc.returncode})", file=sys.stderr)
            if args.stop_on_error:
                break

    print(
        f"Batch complete: success={successes} skipped={skipped} failed={failures} "
        f"enabled={len(enabled_rows)}"
    )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
