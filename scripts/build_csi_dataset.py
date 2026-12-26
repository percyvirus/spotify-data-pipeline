#!/usr/bin/env python3
"""
Modular CLI orchestrator for building balanced, reproducible CSI audio datasets
backed by a shared local audio pool and PostgreSQL (spotify_db).

Features:
- Shared audio pool (`csi.audio_pool`): downloads each recording_mbid only once.
- Automatic reuse: larger datasets reuse already downloaded pool tracks and only
  resolve/download missing recordings.
- Two-pass yt-dlp downloader: defers HTTP 403 errors to a cooldown pass using an
  alternative player client to distinguish rate limits from DRM-protected videos.
- Automatic work replacement: if a work exhausts candidates without reaching
  `--recs-per-work`, another candidate work is pulled until `--num-works` is met.
- Real audio metadata inspection via ffprobe (codec, sample rate, bitrate, duration).
- Real-time progress bars via tqdm across probing, resolving, and downloading.
- Per-dataset reports: manifest.csv, failed_manual.csv, and report.md.

Usage:
  uv run --with psycopg2-binary --with ytmusicapi --with yt-dlp --with tqdm \
    scripts/build_csi_dataset.py \
    --dataset-name csi_bench_200x10 \
    --num-works 200 \
    --recs-per-work 10
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
import re
import subprocess
import time
import unicodedata
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Optional

import psycopg2
from psycopg2.extras import RealDictCursor
from tqdm import tqdm
from ytmusicapi import YTMusic

DEFAULT_POOL_DIR = "/mnt/hdd_jetson/csi_audio_pool"
DEFAULT_DATASETS_DIR = "/mnt/hdd_jetson/csi_datasets"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def slugify_work(title: Optional[str], max_len: int = 60) -> str:
    """Create a filesystem-safe slug for a MusicBrainz work title."""
    if not title:
        return "unknown_work"
    text = unicodedata.normalize("NFKD", title).encode("ascii", "ignore").decode("ascii")
    text = re.sub(r"[^a-zA-Z0-9]+", "_", text).strip("_").lower()
    return (text[:max_len].rstrip("_")) or "unknown_work"


def classify_error(stderr: str) -> str:
    """Normalize yt-dlp error messages into structured failure categories."""
    s = stderr.lower()
    if "drm protected" in s:
        return "drm_protected"
    if "403" in s or "forbidden" in s:
        return "http_403"
    if "private video" in s:
        return "private_video"
    if "video unavailable" in s or "not available" in s:
        return "unavailable"
    if "sign in to confirm your age" in s or "age-restricted" in s:
        return "age_restricted"
    return "other_error"


def probe_audio(filepath: str) -> dict:
    """Extract actual stream metadata from a downloaded audio file using ffprobe."""
    cmd = [
        "ffprobe",
        "-v", "error",
        "-select_streams", "a:0",
        "-show_entries", "stream=codec_name,sample_rate,channels,bit_rate",
        "-show_entries", "format=duration",
        "-of", "json",
        filepath,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    meta = {
        "codec": None,
        "sample_rate": None,
        "channels": None,
        "bit_rate": None,
        "duration_sec": None,
    }
    if res.returncode != 0 or not res.stdout.strip():
        return meta
    try:
        data = json.loads(res.stdout)
        streams = data.get("streams", [])
        if streams:
            s = streams[0]
            meta["codec"] = s.get("codec_name")
            meta["sample_rate"] = int(s["sample_rate"]) if s.get("sample_rate") else None
            meta["channels"] = int(s["channels"]) if s.get("channels") else None
            meta["bit_rate"] = int(s["bit_rate"]) if s.get("bit_rate") else None
        fmt = data.get("format", {})
        if fmt.get("duration"):
            meta["duration_sec"] = round(float(fmt["duration"]), 2)
    except (json.JSONDecodeError, ValueError, TypeError):
        pass
    return meta


# ---------------------------------------------------------------------------
# Database Layer
# ---------------------------------------------------------------------------
def get_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "spotify_db"),
        user=os.getenv("POSTGRES_USER", "root"),
        password=os.getenv("POSTGRES_PASSWORD", "root"),
    )


def ensure_schema(conn) -> None:
    """Create the global audio pool and per-dataset tracking tables."""
    with conn, conn.cursor() as cur:
        cur.execute("""
            CREATE SCHEMA IF NOT EXISTS csi;

            CREATE TABLE IF NOT EXISTS csi.audio_pool (
                recording_mbid UUID PRIMARY KEY,
                work_mbid UUID NOT NULL,
                best_spotify_id TEXT,
                youtube_id TEXT,
                match_confidence REAL,
                download_status TEXT NOT NULL DEFAULT 'pending',
                error_reason TEXT,
                audio_path TEXT,
                file_ext TEXT,
                codec TEXT,
                sample_rate INT,
                channels INT,
                bit_rate INT,
                duration_sec REAL,
                updated_at TIMESTAMPTZ DEFAULT now()
            );

            CREATE TABLE IF NOT EXISTS csi.dataset_runs (
                dataset_name TEXT PRIMARY KEY,
                target_works INT NOT NULL,
                recs_per_work INT NOT NULL,
                reports_dir TEXT NOT NULL,
                created_at TIMESTAMPTZ DEFAULT now(),
                updated_at TIMESTAMPTZ DEFAULT now()
            );

            CREATE TABLE IF NOT EXISTS csi.dataset_items (
                dataset_name TEXT NOT NULL REFERENCES csi.dataset_runs(dataset_name) ON DELETE CASCADE,
                work_mbid UUID NOT NULL,
                recording_mbid UUID NOT NULL REFERENCES csi.audio_pool(recording_mbid) ON DELETE CASCADE,
                work_title TEXT,
                artist_name TEXT,
                is_inferred_original BOOLEAN DEFAULT FALSE,
                is_live BOOLEAN DEFAULT FALSE,
                max_popularity INT,
                duration_ms INT,
                selected BOOLEAN NOT NULL DEFAULT TRUE,
                PRIMARY KEY (dataset_name, recording_mbid)
            );
        """)


def seed_pool_from_legacy(conn, dataset_name: str, recs_per_work: int) -> None:
    """Import already downloaded tracks from mb.track_youtube_map into csi.audio_pool."""
    with conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO csi.audio_pool (
                recording_mbid, work_mbid, best_spotify_id, youtube_id,
                match_confidence, download_status, audio_path, file_ext
            )
            SELECT DISTINCT ON (m.recording_mbid)
                m.recording_mbid,
                m.work_mbid,
                m.best_spotify_id,
                m.youtube_id,
                m.match_confidence,
                'downloaded',
                m.audio_path,
                NULLIF(LOWER(SPLIT_PART(REVERSE(m.audio_path), '.', 1)), '')
            FROM mb.track_youtube_map m
            WHERE m.download_status = 'downloaded'
              AND m.audio_path IS NOT NULL
            ON CONFLICT (recording_mbid) DO NOTHING;
        """)
        pool_added = cur.rowcount

        cur.execute(
            """
            INSERT INTO csi.dataset_items (
                dataset_name, work_mbid, recording_mbid, work_title,
                artist_name, is_inferred_original, is_live, max_popularity, duration_ms, selected
            )
            SELECT DISTINCT ON (m.recording_mbid)
                %s, m.work_mbid, m.recording_mbid, p.work_title,
                p.performing_artists, p.is_inferred_original, p.is_live, p.max_popularity,
                (p.duration_sec * 1000)::INT, TRUE
            FROM mb.track_youtube_map m
            JOIN mb.mart_mb_csi_pilot80 p ON p.recording_mbid = m.recording_mbid
            WHERE m.download_status = 'downloaded'
            ON CONFLICT (dataset_name, recording_mbid) DO NOTHING;
            """,
            (dataset_name,),
        )
        items_added = cur.rowcount

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            SELECT recording_mbid::text, audio_path
            FROM csi.audio_pool
            WHERE download_status = 'downloaded'
              AND codec IS NULL
              AND audio_path IS NOT NULL;
        """)
        to_probe = cur.fetchall()

    for row in tqdm(to_probe, desc="Probing legacy audio (ffprobe)", unit="file"):
        if os.path.exists(row["audio_path"]):
            meta = probe_audio(row["audio_path"])
            with conn, conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE csi.audio_pool
                    SET codec = %s, sample_rate = %s, channels = %s,
                        bit_rate = %s, duration_sec = %s, updated_at = now()
                    WHERE recording_mbid = %s::uuid;
                    """,
                    (
                        meta["codec"],
                        meta["sample_rate"],
                        meta["channels"],
                        meta["bit_rate"],
                        meta["duration_sec"],
                        row["recording_mbid"],
                    ),
                )

    print(
        f"[SEED] Imported into pool={pool_added}, linked to '{dataset_name}'={items_added}, "
        f"ffprobed={len(to_probe)}"
    )


def fetch_new_works(conn, dataset_name: str, min_versions: int, limit: int) -> list[str]:
    """Select MusicBrainz work_mbids not yet assigned to this dataset, prioritizing pool reuse."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT d.work_mbid::text
            FROM mb.mart_mb_csi_dataset d
            LEFT JOIN csi.audio_pool ap
              ON ap.recording_mbid = d.recording_mbid
             AND ap.download_status = 'downloaded'
            WHERE NOT EXISTS (
                SELECT 1 FROM csi.dataset_items i
                WHERE i.dataset_name = %s AND i.work_mbid = d.work_mbid
            )
            GROUP BY d.work_mbid
            HAVING COUNT(d.recording_mbid) >= %s
            ORDER BY COUNT(ap.recording_mbid) DESC, COUNT(d.recording_mbid) DESC
            LIMIT %s;
            """,
            (dataset_name, min_versions, limit),
        )
        return [r[0] for r in cur.fetchall()]


def add_work_candidates(conn, dataset_name: str, work_mbid: str, batch_size: int) -> int:
    """Attach candidate recordings for a work, prioritizing already downloaded pool tracks."""
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            WITH candidates AS (
                SELECT
                    d.work_mbid,
                    d.recording_mbid,
                    d.work_title,
                    d.best_spotify_id,
                    d.performing_artists,
                    d.is_inferred_original,
                    d.is_live,
                    d.max_popularity,
                    (d.duration_sec * 1000)::INT AS duration_ms,
                    COALESCE(ap.download_status, 'new') AS pool_status
                FROM mb.mart_mb_csi_dataset d
                LEFT JOIN csi.audio_pool ap ON ap.recording_mbid = d.recording_mbid
                WHERE d.work_mbid = %s::uuid
                  AND COALESCE(ap.download_status, 'new') != 'failed'
                  AND NOT EXISTS (
                      SELECT 1 FROM csi.dataset_items i
                      WHERE i.dataset_name = %s AND i.recording_mbid = d.recording_mbid
                  )
                ORDER BY
                    (COALESCE(ap.download_status, 'new') = 'downloaded') DESC,
                    d.is_inferred_original DESC,
                    d.is_live ASC,
                    d.max_popularity DESC NULLS LAST,
                    d.recording_mbid ASC
                LIMIT %s
            ),
            ins_pool AS (
                INSERT INTO csi.audio_pool (recording_mbid, work_mbid, best_spotify_id, download_status)
                SELECT recording_mbid, work_mbid, best_spotify_id, 'pending'
                FROM candidates
                ON CONFLICT (recording_mbid) DO NOTHING
            )
            INSERT INTO csi.dataset_items (
                dataset_name, work_mbid, recording_mbid, work_title,
                artist_name, is_inferred_original, is_live, max_popularity, duration_ms, selected
            )
            SELECT
                %s, work_mbid, recording_mbid, work_title,
                performing_artists, is_inferred_original, is_live, max_popularity, duration_ms, TRUE
            FROM candidates
            ON CONFLICT (dataset_name, recording_mbid) DO NOTHING;
            """,
            (work_mbid, dataset_name, batch_size, dataset_name),
        )
        return cur.rowcount


# ---------------------------------------------------------------------------
# YouTube Resolution & Download
# ---------------------------------------------------------------------------
def resolve_pending(conn, dataset_name: str, ytmusic: YTMusic, min_conf: float = 0.80) -> int:
    """Resolve YouTube video IDs via ytmusicapi only for pool entries missing a match."""
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT ap.recording_mbid::text, i.work_title, i.artist_name, i.duration_ms
            FROM csi.dataset_items i
            JOIN csi.audio_pool ap ON ap.recording_mbid = i.recording_mbid
            WHERE i.dataset_name = %s
              AND ap.download_status = 'pending'
              AND ap.youtube_id IS NULL;
            """,
            (dataset_name,),
        )
        rows = cur.fetchall()

    if not rows:
        return 0

    matched, failed = 0, 0
    pbar = tqdm(rows, desc="Resolving YouTube IDs", unit="track")
    for r in pbar:
        query = f"{r['artist_name'] or ''} {r['work_title'] or ''}".strip()
        yt_id, conf, status, err = None, 0.0, "pending", None
        try:
            results = ytmusic.search(query, filter="songs", limit=3)
            if not results:
                results = ytmusic.search(query, filter="videos", limit=3)
            if results:
                best = results[0]
                yt_id = best.get("videoId")
                target_sec = (r["duration_ms"] or 0) / 1000.0
                cand_sec = best.get("duration_seconds") or 0
                if target_sec > 0 and cand_sec > 0:
                    diff = abs(target_sec - cand_sec)
                    conf = 0.95 if diff <= 5 else (0.80 if diff <= 12 else 0.40)
                else:
                    conf = 0.85
                if conf < min_conf:
                    status = "failed"
                    err = f"low_confidence_{conf:.2f}"
            else:
                status = "failed"
                err = "no_youtube_match"
        except Exception as exc:
            status = "failed"
            err = f"resolve_error:{type(exc).__name__}"

        if status == "pending":
            matched += 1
        else:
            failed += 1
        pbar.set_postfix(ok=matched, fail=failed)

        with conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE csi.audio_pool
                SET youtube_id = %s, match_confidence = %s, download_status = %s,
                    error_reason = %s, updated_at = now()
                WHERE recording_mbid = %s::uuid;
                """,
                (yt_id, conf, status, err, r["recording_mbid"]),
            )
        time.sleep(random.uniform(0.3, 0.8))

    return len(rows)


def download_one(row: dict, pool_dir: Path, slow_mode: bool = False) -> tuple[str, Optional[str], str]:
    """Download a single track into the shared audio pool folder."""
    folder = pool_dir / f"{slugify_work(row['work_title'])}__{row['work_mbid']}"
    folder.mkdir(parents=True, exist_ok=True)
    stem = f"{row['best_spotify_id'] or 'no_sp'}__{row['youtube_id']}"
    out_tmpl = str(folder / f"{stem}.%(ext)s")

    cmd = [
        "yt-dlp",
        "-f", "bestaudio[acodec=opus]/bestaudio[ext=m4a]/bestaudio/best",
        "--retries", "4" if slow_mode else "2",
        "--sleep-requests", "2" if slow_mode else "1",
        "--no-playlist",
        "--quiet", "--no-warnings",
        "--print", "after_move:filepath",
        "-o", out_tmpl,
        f"https://www.youtube.com/watch?v={row['youtube_id']}",
    ]
    if slow_mode:
        cmd[1:1] = ["--extractor-args", "youtube:player_client=tv,web_safari"]

    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode == 0 and res.stdout.strip():
        return "downloaded", res.stdout.strip().splitlines()[-1], ""
    err = res.stderr.strip().replace("\n", " ")
    return "failed", None, err


def save_download_result(conn, rec_mbid: str, status: str, filepath: Optional[str], err: Optional[str]) -> None:
    ext = Path(filepath).suffix.lstrip(".").lower() if filepath else None
    meta = probe_audio(filepath) if (status == "downloaded" and filepath) else {}
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE csi.audio_pool
            SET download_status = %s,
                audio_path = %s,
                file_ext = %s,
                error_reason = %s,
                codec = %s,
                sample_rate = %s,
                channels = %s,
                bit_rate = %s,
                duration_sec = %s,
                updated_at = now()
            WHERE recording_mbid = %s::uuid;
            """,
            (
                status,
                filepath,
                ext,
                err,
                meta.get("codec"),
                meta.get("sample_rate"),
                meta.get("channels"),
                meta.get("bit_rate"),
                meta.get("duration_sec"),
                rec_mbid,
            ),
        )


def download_pending(conn, dataset_name: str, pool_dir: Path, cooldown_range=(45.0, 65.0)) -> tuple[int, int]:
    """Download pending tracks for this dataset in two passes (normal + deferred 403 retry)."""
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT ap.recording_mbid::text, ap.work_mbid::text, i.work_title,
                   ap.best_spotify_id, ap.youtube_id
            FROM csi.dataset_items i
            JOIN csi.audio_pool ap ON ap.recording_mbid = i.recording_mbid
            WHERE i.dataset_name = %s
              AND ap.download_status = 'pending'
              AND ap.youtube_id IS NOT NULL
            ORDER BY ap.work_mbid, ap.recording_mbid;
            """,
            (dataset_name,),
        )
        rows = cur.fetchall()

    if not rows:
        return 0, 0

    ok, fail = 0, 0
    retry_403: list[dict] = []

    pbar1 = tqdm(rows, desc="Downloading (Pass 1)", unit="audio")
    for r in pbar1:
        status, filepath, err = download_one(r, pool_dir, slow_mode=False)
        if status == "downloaded":
            ok += 1
            save_download_result(conn, r["recording_mbid"], "downloaded", filepath, None)
        else:
            reason = classify_error(err)
            if reason == "http_403":
                retry_403.append(r)
            else:
                fail += 1
                save_download_result(conn, r["recording_mbid"], "failed", None, reason)
        pbar1.set_postfix(ok=ok, fail=fail, defer_403=len(retry_403))
        time.sleep(random.uniform(1.5, 4.0))

    if retry_403:
        cooldown = random.uniform(*cooldown_range)
        print(f"  [PASS 2] Cooling down {cooldown:.0f}s before retrying {len(retry_403)} deferred 403 tracks...", flush=True)
        time.sleep(cooldown)
        pbar2 = tqdm(retry_403, desc="Retrying 403 (Pass 2)", unit="audio")
        for idx, r in enumerate(pbar2, start=1):
            status, filepath, err = download_one(r, pool_dir, slow_mode=True)
            if status == "downloaded":
                ok += 1
                save_download_result(conn, r["recording_mbid"], "downloaded", filepath, None)
            else:
                fail += 1
                save_download_result(conn, r["recording_mbid"], "failed", None, classify_error(err))
            pbar2.set_postfix(ok=ok, fail=fail)
            if idx < len(retry_403):
                time.sleep(random.uniform(12.0, 22.0))

    return ok, fail


# ---------------------------------------------------------------------------
# Logical Selection & Reporting
# ---------------------------------------------------------------------------
def select_exact_per_work(conn, dataset_name: str, recs_per_work: int) -> int:
    """Mark at most `recs_per_work` downloaded recordings per work as selected=TRUE."""
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE csi.dataset_items SET selected = FALSE WHERE dataset_name = %s;

            WITH ranked AS (
                SELECT i.recording_mbid,
                    ROW_NUMBER() OVER (
                        PARTITION BY i.work_mbid
                        ORDER BY
                            i.is_inferred_original DESC,
                            i.is_live ASC,
                            ap.match_confidence DESC NULLS LAST,
                            i.max_popularity DESC NULLS LAST,
                            i.recording_mbid ASC
                    ) AS rn
                FROM csi.dataset_items i
                JOIN csi.audio_pool ap ON ap.recording_mbid = i.recording_mbid
                WHERE i.dataset_name = %s
                  AND ap.download_status = 'downloaded'
            )
            UPDATE csi.dataset_items i
            SET selected = TRUE
            FROM ranked r
            WHERE i.dataset_name = %s
              AND i.recording_mbid = r.recording_mbid
              AND r.rn <= %s;
            """,
            (dataset_name, dataset_name, dataset_name, recs_per_work),
        )
        cur.execute(
            """
            SELECT COUNT(*) FROM csi.dataset_items i
            JOIN csi.audio_pool ap ON ap.recording_mbid = i.recording_mbid
            WHERE i.dataset_name = %s AND i.selected = TRUE AND ap.download_status = 'downloaded';
            """,
            (dataset_name,),
        )
        return cur.fetchone()[0]


def generate_reports(conn, dataset_name: str, target_works: int, recs_per_work: int, reports_dir: Path) -> None:
    """Export manifest.csv, failed_manual.csv, and report.md for the dataset."""
    reports_dir.mkdir(parents=True, exist_ok=True)
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT
                i.work_mbid::text,
                i.work_title,
                i.recording_mbid::text,
                i.artist_name,
                ap.best_spotify_id,
                ap.youtube_id,
                ap.match_confidence,
                i.is_inferred_original,
                i.is_live,
                i.max_popularity,
                i.selected,
                ap.download_status,
                ap.error_reason,
                ap.file_ext,
                ap.codec,
                ap.sample_rate,
                ap.channels,
                ap.bit_rate,
                ap.duration_sec,
                ap.audio_path
            FROM csi.dataset_items i
            JOIN csi.audio_pool ap ON ap.recording_mbid = i.recording_mbid
            WHERE i.dataset_name = %s
            ORDER BY i.work_mbid, i.selected DESC, ap.download_status, i.recording_mbid;
            """,
            (dataset_name,),
        )
        rows = cur.fetchall()

    fieldnames = list(rows[0].keys()) if rows else []

    manifest_path = reports_dir / "manifest.csv"
    with open(manifest_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    failed_rows = [r for r in rows if r["download_status"] == "failed"]
    failed_path = reports_dir / "failed_manual.csv"
    with open(failed_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(failed_rows)

    ok_by_work = Counter()
    fail_by_work = Counter()
    codec_counts = Counter()
    err_counts = Counter()
    for r in rows:
        if r["selected"] and r["download_status"] == "downloaded":
            ok_by_work[r["work_mbid"]] += 1
            codec_counts[f"{r['file_ext'] or 'unknown'} ({r['codec'] or 'unknown'})"] += 1
        elif r["download_status"] == "failed":
            fail_by_work[r["work_mbid"]] += 1
            err_counts[r["error_reason"] or "unknown"] += 1

    complete_works = sum(1 for c in ok_by_work.values() if c >= recs_per_work)
    incomplete_works = [
        (w, c, fail_by_work[w]) for w, c in ok_by_work.items() if c < recs_per_work
    ]

    report_path = reports_dir / "report.md"
    lines = [
        f"# Dataset Report: `{dataset_name}`",
        f"- **Generated:** {datetime.now().strftime('%Y-%m-%d %H:%M')}",
        f"- **Target:** {target_works} works x {recs_per_work} recordings = **{target_works * recs_per_work}**",
        f"- **Complete works (>= {recs_per_work}):** {complete_works}",
        f"- **Selected downloaded recordings:** {sum(ok_by_work.values())}",
        f"- **Failed recordings (manual review):** {len(failed_rows)}",
        "",
        "## Container / Codec Distribution",
        *[f"- `{k}`: {v}" for k, v in codec_counts.most_common()],
        "",
        "## Failure Breakdown",
        *([f"- `{k}`: {v}" for k, v in err_counts.most_common()] or ["- None"]),
        "",
        "## Incomplete Works",
    ]
    if incomplete_works:
        lines.append("| work_mbid | downloaded_ok | failed |")
        lines.append("| :--- | :---: | :---: |")
        for w, ok_c, fail_c in sorted(incomplete_works, key=lambda x: x[1]):
            lines.append(f"| `{w}` | {ok_c} | {fail_c} |")
    else:
        lines.append("All works reached the target recording count.")

    report_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"\n[REPORTS]\n  Manifest: {manifest_path}\n  Failed:   {failed_path}\n  Summary:  {report_path}")


# ---------------------------------------------------------------------------
# Entry Point
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description="Build balanced CSI datasets using a shared audio pool.")
    parser.add_argument("--dataset-name", required=True, help="Unique dataset identifier")
    parser.add_argument("--num-works", type=int, required=True, help="Target number of complete works")
    parser.add_argument("--recs-per-work", type=int, required=True, help="Target downloaded recordings per work")
    parser.add_argument("--pool-dir", default=DEFAULT_POOL_DIR, help="Shared physical audio pool directory")
    parser.add_argument("--datasets-dir", default=DEFAULT_DATASETS_DIR, help="Directory for dataset manifests/reports")
    parser.add_argument("--max-rounds", type=int, default=4, help="Max replacement/retry rounds")
    parser.add_argument("--seed-from-legacy", action="store_true", help="Import existing downloaded pilot files into csi.audio_pool")
    args = parser.parse_args()

    pool_dir = Path(args.pool_dir)
    reports_dir = Path(args.datasets_dir) / args.dataset_name
    pool_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)

    conn = get_conn()
    ensure_schema(conn)
    ytmusic = YTMusic()

    with conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO csi.dataset_runs (dataset_name, target_works, recs_per_work, reports_dir)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (dataset_name) DO UPDATE
            SET target_works = EXCLUDED.target_works,
                recs_per_work = EXCLUDED.recs_per_work,
                reports_dir = EXCLUDED.reports_dir,
                updated_at = now();
            """,
            (args.dataset_name, args.num_works, args.recs_per_work, str(reports_dir)),
        )

    if args.seed_from_legacy:
        seed_pool_from_legacy(conn, args.dataset_name, args.recs_per_work)

    for round_idx in range(1, args.max_rounds + 1):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT i.work_mbid
                    FROM csi.dataset_items i
                    JOIN csi.audio_pool ap ON ap.recording_mbid = i.recording_mbid
                    WHERE i.dataset_name = %s AND ap.download_status = 'downloaded'
                    GROUP BY i.work_mbid
                    HAVING COUNT(*) >= %s
                ) t;
                """,
                (args.dataset_name, args.recs_per_work),
            )
            complete_now = cur.fetchone()[0]

        needed_works = args.num_works - complete_now
        print(f"\n=== ROUND {round_idx}/{args.max_rounds} | Complete works: {complete_now}/{args.num_works} (need {needed_works}) ===")
        if needed_works <= 0:
            break

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT i.work_mbid::text,
                       COUNT(*) FILTER (WHERE ap.download_status = 'downloaded') AS ok
                FROM csi.dataset_items i
                JOIN csi.audio_pool ap ON ap.recording_mbid = i.recording_mbid
                WHERE i.dataset_name = %s
                GROUP BY i.work_mbid
                HAVING COUNT(*) FILTER (WHERE ap.download_status = 'downloaded') < %s;
                """,
                (args.dataset_name, args.recs_per_work),
            )
            incomplete = cur.fetchall()
        for work_id, ok_c in incomplete:
            add_work_candidates(conn, args.dataset_name, work_id, batch_size=(args.recs_per_work - ok_c) + 4)

        new_works = fetch_new_works(conn, args.dataset_name, min_versions=args.recs_per_work + 2, limit=needed_works)
        for work_id in new_works:
            add_work_candidates(conn, args.dataset_name, work_id, batch_size=args.recs_per_work + 4)

        resolved = resolve_pending(conn, args.dataset_name, ytmusic)
        ok, fail = download_pending(conn, args.dataset_name, pool_dir)
        print(f"  [ROUND SUMMARY] resolved={resolved}, downloaded_ok={ok}, failed={fail}")

    selected_total = select_exact_per_work(conn, args.dataset_name, args.recs_per_work)
    print(f"\n[DONE] Selected {selected_total} recordings for '{args.dataset_name}' (surplus kept safely in pool).")
    generate_reports(conn, args.dataset_name, args.num_works, args.recs_per_work, reports_dir)


if __name__ == "__main__":
    main()