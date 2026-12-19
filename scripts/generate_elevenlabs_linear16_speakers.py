#!/usr/bin/env python3
"""
Generate Harvard `linear16` sentence variants for different speakers via ElevenLabs.

Output is raw signed 16-bit little-endian PCM (`.s16le`) at 16 kHz mono.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


ELEVENLABS_API_BASE = "https://api.elevenlabs.io/v1"
DEFAULT_SOURCE_CSV = Path("testdata/es/transcriptions.csv")
DEFAULT_INPUT_DIR = Path("testdata/linear16")
DEFAULT_OUTPUT_ROOT = Path("testdata/linear16/speakers")
DEFAULT_MODEL_ID = "eleven_multilingual_v2"


class GenerationError(RuntimeError):
    pass


def eprint(message: str) -> None:
    print(message, file=sys.stderr)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate ElevenLabs speaker variants for Harvard linear16 data."
    )
    parser.add_argument(
        "--source-csv",
        type=Path,
        default=DEFAULT_SOURCE_CSV,
        help=f"CSV containing file/text rows (default: {DEFAULT_SOURCE_CSV})",
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=DEFAULT_INPUT_DIR,
        help=f"Directory containing canonical .s16le filenames (default: {DEFAULT_INPUT_DIR})",
    )
    parser.add_argument(
        "--output-root",
        type=Path,
        default=DEFAULT_OUTPUT_ROOT,
        help=f"Root output directory for speakers (default: {DEFAULT_OUTPUT_ROOT})",
    )
    parser.add_argument(
        "--voice-id",
        default=None,
        help="ElevenLabs voice ID. If omitted, script auto-selects a male voice.",
    )
    parser.add_argument(
        "--voice-name",
        default=None,
        help="Optional exact voice name to select (case-insensitive) when --voice-id is not set.",
    )
    parser.add_argument(
        "--speaker-slug",
        default=None,
        help="Output folder name under output-root. Defaults to voice_name_voice_id.",
    )
    parser.add_argument(
        "--model-id",
        default=DEFAULT_MODEL_ID,
        help=f"ElevenLabs model ID (default: {DEFAULT_MODEL_ID})",
    )
    parser.add_argument(
        "--stability",
        type=float,
        default=0.5,
        help="Voice stability setting (default: 0.5)",
    )
    parser.add_argument(
        "--similarity-boost",
        type=float,
        default=0.8,
        help="Voice similarity boost setting (default: 0.8)",
    )
    parser.add_argument(
        "--style",
        type=float,
        default=0.0,
        help="Voice style exaggeration setting (default: 0.0)",
    )
    parser.add_argument(
        "--use-speaker-boost",
        action="store_true",
        help="Enable ElevenLabs speaker boost in voice settings.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Optional max number of files to generate (0 = all).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite existing output files.",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=4,
        help="Retries per sentence for transient API failures (default: 4).",
    )
    parser.add_argument(
        "--timeout-sec",
        type=int,
        default=60,
        help="HTTP timeout seconds (default: 60).",
    )
    parser.add_argument(
        "--pause-ms",
        type=int,
        default=0,
        help="Pause between successful requests in milliseconds (default: 0).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print planned actions without calling ElevenLabs.",
    )
    parser.add_argument(
        "--api-key",
        default=None,
        help="ElevenLabs API key; if omitted, uses ELEVENLABS_API_KEY env var.",
    )
    return parser.parse_args()


def get_api_key(args: argparse.Namespace) -> str:
    key = args.api_key or os.environ.get("ELEVENLABS_API_KEY")
    if not key:
        raise GenerationError(
            "Missing ElevenLabs API key. Set ELEVENLABS_API_KEY or pass --api-key."
        )
    return key.strip()


def request_json(url: str, api_key: str, timeout_sec: int) -> dict:
    req = urllib.request.Request(
        url=url,
        method="GET",
        headers={
            "xi-api-key": api_key,
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            payload = resp.read()
    except urllib.error.HTTPError as err:
        body = err.read().decode("utf-8", errors="replace")
        raise GenerationError(f"HTTP {err.code} from {url}: {body}") from err
    except urllib.error.URLError as err:
        raise GenerationError(f"Network error to {url}: {err}") from err

    try:
        return json.loads(payload.decode("utf-8"))
    except json.JSONDecodeError as err:
        raise GenerationError(f"Invalid JSON response from {url}") from err


def list_voices(api_key: str, timeout_sec: int) -> list[dict]:
    data = request_json(f"{ELEVENLABS_API_BASE}/voices", api_key, timeout_sec)
    voices = data.get("voices")
    if not isinstance(voices, list):
        raise GenerationError("Unexpected response from /voices: missing voices[]")
    return voices


def normalize_space(text: str) -> str:
    return " ".join(text.split())


def select_voice(
    voices: list[dict], voice_id: str | None, voice_name: str | None
) -> tuple[str, str]:
    if voice_id:
        for voice in voices:
            if voice.get("voice_id") == voice_id:
                name = str(voice.get("name") or voice_id)
                return voice_id, name
        raise GenerationError(f"Voice ID not found in account: {voice_id}")

    if voice_name:
        target = voice_name.strip().lower()
        for voice in voices:
            name = str(voice.get("name") or "")
            if name.lower() == target:
                voice_id_value = str(voice.get("voice_id") or "").strip()
                if not voice_id_value:
                    continue
                return voice_id_value, name
        raise GenerationError(f"Voice name not found in account: {voice_name}")

    male_voices: list[tuple[str, str]] = []
    for voice in voices:
        labels = voice.get("labels")
        gender = ""
        if isinstance(labels, dict):
            gender = str(labels.get("gender") or "").strip().lower()
        if gender == "male":
            voice_id_value = str(voice.get("voice_id") or "").strip()
            name = str(voice.get("name") or voice_id_value).strip()
            if voice_id_value:
                male_voices.append((voice_id_value, name))

    if not male_voices:
        raise GenerationError(
            "No male voices found in ElevenLabs account. Pass --voice-id or --voice-name."
        )

    preferred = {"adam", "antoni", "josh", "arnold", "sam"}
    male_voices.sort(key=lambda item: (item[1].lower() not in preferred, item[1].lower()))
    return male_voices[0]


def slugify(value: str) -> str:
    cleaned = []
    last_dash = False
    for ch in value.lower():
        if ch.isalnum():
            cleaned.append(ch)
            last_dash = False
        else:
            if not last_dash:
                cleaned.append("-")
            last_dash = True
    slug = "".join(cleaned).strip("-")
    return slug or "speaker"


def load_sentence_rows(source_csv: Path, input_dir: Path) -> list[tuple[str, str]]:
    if not source_csv.is_file():
        raise GenerationError(f"Missing source CSV: {source_csv}")
    if not input_dir.is_dir():
        raise GenerationError(f"Missing input directory: {input_dir}")

    rows: list[tuple[str, str]] = []
    with source_csv.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        if "file" not in (reader.fieldnames or []) or "english" not in (reader.fieldnames or []):
            raise GenerationError(
                f"CSV {source_csv} must include 'file' and 'english' columns"
            )

        for row in reader:
            file_name = normalize_space(str(row.get("file") or ""))
            text = normalize_space(str(row.get("english") or ""))
            if not file_name or not text:
                continue
            src_path = input_dir / file_name
            if not src_path.is_file():
                continue
            rows.append((file_name, text))

    if not rows:
        raise GenerationError(f"No valid sentence rows found in {source_csv}")
    return rows


def elevenlabs_tts_mp3(
    api_key: str,
    voice_id: str,
    model_id: str,
    text: str,
    stability: float,
    similarity_boost: float,
    style: float,
    use_speaker_boost: bool,
    retries: int,
    timeout_sec: int,
) -> bytes:
    query = urllib.parse.urlencode({"output_format": "mp3_44100_128"})
    url = f"{ELEVENLABS_API_BASE}/text-to-speech/{voice_id}?{query}"
    payload = {
        "text": text,
        "model_id": model_id,
        "voice_settings": {
            "stability": stability,
            "similarity_boost": similarity_boost,
            "style": style,
            "use_speaker_boost": use_speaker_boost,
        },
    }
    body = json.dumps(payload).encode("utf-8")

    for attempt in range(retries + 1):
        req = urllib.request.Request(
            url=url,
            method="POST",
            data=body,
            headers={
                "xi-api-key": api_key,
                "Content-Type": "application/json",
                "Accept": "audio/mpeg",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
                return resp.read()
        except urllib.error.HTTPError as err:
            status = err.code
            msg = err.read().decode("utf-8", errors="replace")
            retryable = status in (408, 409, 425, 429, 500, 502, 503, 504)
            if retryable and attempt < retries:
                wait_sec = min(2 ** attempt, 12)
                eprint(
                    f"Retryable ElevenLabs error ({status}) on attempt {attempt + 1}/{retries + 1}; "
                    f"waiting {wait_sec}s"
                )
                time.sleep(wait_sec)
                continue
            raise GenerationError(f"ElevenLabs HTTP {status}: {msg}") from err
        except urllib.error.URLError as err:
            if attempt < retries:
                wait_sec = min(2 ** attempt, 12)
                eprint(
                    f"Network error on attempt {attempt + 1}/{retries + 1}: {err}; waiting {wait_sec}s"
                )
                time.sleep(wait_sec)
                continue
            raise GenerationError(f"Network error from ElevenLabs: {err}") from err

    raise GenerationError("Exceeded retries for ElevenLabs request")


def mp3_to_s16le_16k_mono(mp3_data: bytes, output_path: Path) -> None:
    cmd = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "error",
        "-y",
        "-i",
        "pipe:0",
        "-ac",
        "1",
        "-ar",
        "16000",
        "-f",
        "s16le",
        str(output_path),
    ]
    proc = subprocess.run(
        cmd,
        input=mp3_data,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        stderr = proc.stderr.decode("utf-8", errors="replace")
        raise GenerationError(f"ffmpeg conversion failed: {stderr.strip()}")
    if not output_path.is_file() or output_path.stat().st_size == 0:
        raise GenerationError("ffmpeg conversion produced empty output")


def write_metadata(
    out_dir: Path,
    source_csv: Path,
    input_dir: Path,
    voice_id: str,
    voice_name: str,
    model_id: str,
    total_rows: int,
    generated_count: int,
    skipped_count: int,
    failed_count: int,
) -> None:
    meta = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "source_csv": str(source_csv),
        "input_dir": str(input_dir),
        "voice_id": voice_id,
        "voice_name": voice_name,
        "model_id": model_id,
        "total_rows": total_rows,
        "generated_count": generated_count,
        "skipped_count": skipped_count,
        "failed_count": failed_count,
        "format": {
            "sample_rate_hz": 16000,
            "channels": 1,
            "encoding": "s16le",
        },
    }
    (out_dir / "_speaker_meta.json").write_text(
        json.dumps(meta, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def write_manifest(out_dir: Path, rows: list[tuple[str, str]]) -> None:
    manifest = out_dir / "_manifest.csv"
    with manifest.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["file", "english"])
        writer.writerows(rows)


def main() -> int:
    args = parse_args()
    api_key = get_api_key(args)

    if args.voice_id:
        voice_id = args.voice_id.strip()
        if not voice_id:
            raise GenerationError("--voice-id cannot be empty")
        voice_name = (args.voice_name or voice_id).strip()
    else:
        voices = list_voices(api_key, args.timeout_sec)
        voice_id, voice_name = select_voice(voices, args.voice_id, args.voice_name)

    rows = load_sentence_rows(args.source_csv, args.input_dir)
    if args.limit and args.limit > 0:
        rows = rows[: args.limit]

    speaker_slug = args.speaker_slug
    if not speaker_slug:
        speaker_slug = slugify(f"{voice_name}_{voice_id}")
    out_dir = args.output_root / speaker_slug
    out_dir.mkdir(parents=True, exist_ok=True)

    write_manifest(out_dir, rows)

    print(f"Selected voice: {voice_name} ({voice_id})")
    print(f"Output directory: {out_dir}")
    print(f"Rows to process: {len(rows)}")
    if args.dry_run:
        print("Dry run complete. No files generated.")
        return 0

    generated = 0
    skipped = 0
    failures: list[tuple[str, str]] = []

    for index, (file_name, english_text) in enumerate(rows, start=1):
        out_path = out_dir / file_name

        if out_path.is_file() and out_path.stat().st_size > 0 and not args.overwrite:
            skipped += 1
            print(f"[{index}/{len(rows)}] skip {file_name}")
            continue

        try:
            mp3_data = elevenlabs_tts_mp3(
                api_key=api_key,
                voice_id=voice_id,
                model_id=args.model_id,
                text=english_text,
                stability=args.stability,
                similarity_boost=args.similarity_boost,
                style=args.style,
                use_speaker_boost=args.use_speaker_boost,
                retries=args.retries,
                timeout_sec=args.timeout_sec,
            )
            mp3_to_s16le_16k_mono(mp3_data, out_path)
            generated += 1
            print(f"[{index}/{len(rows)}] ok   {file_name}")
            if args.pause_ms > 0:
                time.sleep(args.pause_ms / 1000.0)
        except Exception as err:  # noqa: BLE001
            failures.append((file_name, str(err)))
            eprint(f"[{index}/{len(rows)}] fail {file_name}: {err}")

    fail_path = out_dir / "_failures.txt"
    if failures:
        fail_lines = [f"{name}\t{reason}" for name, reason in failures]
        fail_path.write_text("\n".join(fail_lines) + "\n", encoding="utf-8")
        eprint(f"Failures written to: {fail_path}")
    elif fail_path.exists():
        fail_path.unlink()

    write_metadata(
        out_dir=out_dir,
        source_csv=args.source_csv,
        input_dir=args.input_dir,
        voice_id=voice_id,
        voice_name=voice_name,
        model_id=args.model_id,
        total_rows=len(rows),
        generated_count=generated,
        skipped_count=skipped,
        failed_count=len(failures),
    )

    print(
        f"Done. generated={generated} skipped={skipped} failed={len(failures)} "
        f"out_dir={out_dir}"
    )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
