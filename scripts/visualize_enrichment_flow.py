#!/usr/bin/env python3
"""
Visualizes the 4-stage Spotify x MusicBrainz enrichment pipeline in the terminal
for any given ISRC:
  Stage 1: Spotify Track Input & Audio Features (plus sibling tracks sharing the ISRC)
  Stage 2: MusicBrainz ISRC Fan-out & Deduplication Winner (1:1 per work+track)
  Stage 3: Work-Level Canonical Original Resolution (grouped by recording_mbid, ISWCs & ISRCs)
  Stage 4: Final Recording-Level Mart Output, Studio Credits & Fallback Spotify IDs

Usage:
    uv run scripts/visualize_enrichment_flow.py USCA29900551
"""

import argparse
import os
import re
import sys
from google.cloud import bigquery


def normalize_isrc(raw: str) -> str:
    clean = re.sub(r"[^A-Za-z0-9]", "", raw.strip()).upper()
    if len(clean) != 12:
        raise ValueError(f"Invalid ISRC '{raw}': must be 12 alphanumeric characters.")
    return clean


def box(title: str, lines: list[str], width: int = 100) -> str:
    top = f"┌─ {title} " + "─" * max(0, width - len(title) - 4) + "┐"
    bot = "└" + "─" * (width - 2) + "┘"
    body = []
    for line in lines:
        trimmed = line[: width - 4]
        body.append(f"│ {trimmed.ljust(width - 4)} │")
    return "\n".join([top, *body, bot])


def arrow(label: str) -> str:
    return f"        │\n        ▼  {label}"


def run_trace(isrc: str, project_id: str) -> None:
    client = bigquery.Client(project=project_id, location="EU")
    cfg = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("isrc", "STRING", isrc)]
    )

    # 1. Stage 1: Spotify Tracks matching this ISRC
    sp_rows = list(
        client.query(
            """
            SELECT
              t.id AS track_id,
              t.spotify_id,
              t.spotify_name,
              t.spotify_popularity AS popularity,
              ROUND(t.spotify_duration_ms / 1000.0, 2) AS duration_sec,
              a.spotify_name AS album_name,
              a.spotify_release_date AS release_date,
              af.spotify_tempo AS tempo,
              af.spotify_key AS musical_key,
              af.spotify_energy AS energy,
              af.spotify_acousticness AS acousticness,
              COUNT(*) OVER() AS total_sp_tracks_for_isrc
            FROM `spotify-mb-works-covers.spotify_data_raw.dim_tracks` t
            LEFT JOIN `spotify-mb-works-covers.spotify_data_raw.dim_albums` a ON a.id = t.album_id
            LEFT JOIN `spotify-mb-works-covers.spotify_data_raw.fact_track_audio_features` af ON af.track_id = t.id
            WHERE UPPER(REGEXP_REPLACE(TRIM(t.spotify_isrc), r'[^A-Za-z0-9]', '')) = @isrc
            ORDER BY t.spotify_popularity DESC NULLS LAST, t.id ASC
            LIMIT 1
            """,
            job_config=cfg,
        ).result()
    )

    if not sp_rows:
        print(f"No Spotify tracks found for ISRC {isrc}")
        sys.exit(1)

    sp = dict(sp_rows[0])
    print()
    print(
        box(
            f"STAGE 1: SPOTIFY RAW INPUT (ISRC = {isrc})",
            [
                f"Top Track:  {sp['spotify_name']} (spotify_id: {sp['spotify_id']})",
                f"Album:      {sp['album_name']} ({sp['release_date']}) | Popularity: {sp['popularity']} | Sibling Tracks w/ ISRC: {sp['total_sp_tracks_for_isrc']}",
                f"Audio:      {sp['duration_sec']}s | Tempo: {sp['tempo']} BPM | Key: {sp['musical_key']} | Energy: {sp['energy']} | Acousticness: {sp['acousticness']}",
            ],
        )
    )

    # 2. Stage 2: Satellite Fan-out & Winner in Mart
    sat_rows = list(
        client.query(
            """
            WITH candidates AS (
              SELECT
                s.recording_mbid,
                s.recording_title,
                ROUND(s.recording_length_ms / 1000.0, 2) AS rec_sec,
                ROUND(ABS(COALESCE(s.spotify_duration_ms, 0) - COALESCE(s.recording_length_ms, s.spotify_duration_ms, 0)) / 1000.0, 2) AS delta_sec,
                s.effective_recording_year,
                s.work_mbid,
                s.work_title,
                s.recording_disambiguation,
                ROW_NUMBER() OVER (
                  PARTITION BY s.work_mbid, s.track_id
                  ORDER BY
                    CASE WHEN s.recording_disambiguation IS NOT NULL THEN 0 ELSE 1 END ASC,
                    ABS(COALESCE(s.spotify_duration_ms, 0) - COALESCE(s.recording_length_ms, s.spotify_duration_ms, 0)) ASC,
                    COALESCE(s.recording_rating_count, 0) DESC,
                    s.effective_recording_year ASC NULLS LAST,
                    s.recording_mbid ASC
                ) AS dedup_rank
              FROM `spotify-mb-works-covers.spotify_musicbrainz_enriched.sat_track_musicbrainz` s
              WHERE s.track_id = @track_id
            )
            SELECT * FROM candidates ORDER BY (work_mbid IS NULL) ASC, dedup_rank ASC
            """,
            job_config=bigquery.QueryJobConfig(
                query_parameters=[bigquery.ScalarQueryParameter("track_id", "STRING", sp["track_id"])]
            ),
        ).result()
    )

    print(arrow("Exact ISRC match in sat_track_musicbrainz + 1:1 Deduplication per (work_mbid, track_id)"))
    sat_lines = []
    chosen_work_mbid = None
    chosen_rec_mbid = None
    for r in sat_rows:
        rd = dict(r)
        is_winner = rd["work_mbid"] is not None and rd["dedup_rank"] == 1
        if is_winner and not chosen_work_mbid:
            chosen_work_mbid = rd["work_mbid"]
            chosen_rec_mbid = rd["recording_mbid"]
        tag = "[WINNER 1:1]" if is_winner else ("[NO WORK]   " if not rd["work_mbid"] else "[DROPPED]   ")
        disamb = (rd["recording_disambiguation"] or "no disambiguation")[:42]
        sat_lines.append(
            f"{tag} rec={rd['recording_mbid'][:8]}.. | {rd['rec_sec']}s (Δ{rd['delta_sec']}s) | yr={rd['effective_recording_year']} | {disamb}"
        )
    print(box(f"STAGE 2: MUSICBRAINZ SATELLITE FAN-OUT ({len(sat_rows)} candidates)", sat_lines))

    if not chosen_work_mbid:
        print("\nNo linked MusicBrainz Work found for this ISRC.")
        return

    # 3. Stage 3: Work Summary & Canonical Original vs Cover Ranking (recording-level)
    work_summary = dict(
        list(
            client.query(
                """
                SELECT *
                FROM `spotify-mb-works-covers.spotify_data_marts.mart_mb_works_summary`
                WHERE work_mbid = @work_mbid
                """,
                job_config=bigquery.QueryJobConfig(
                    query_parameters=[bigquery.ScalarQueryParameter("work_mbid", "STRING", chosen_work_mbid)]
                ),
            ).result()
        )[0]
    )

    top_versions = list(
        client.query(
            """
            SELECT
              is_inferred_original,
              version_category,
              recording_mbid,
              performing_artists,
              performance_year,
              max_popularity,
              spotify_tracks_count,
              ARRAY_LENGTH(all_isrcs) AS isrcs_count
            FROM `spotify-mb-works-covers.spotify_data_marts.mart_mb_work_versions_detail`
            WHERE work_mbid = @work_mbid
            ORDER BY is_inferred_original DESC, performance_year ASC NULLS LAST, max_popularity DESC
            LIMIT 8
            """,
            job_config=bigquery.QueryJobConfig(
                query_parameters=[bigquery.ScalarQueryParameter("work_mbid", "STRING", chosen_work_mbid)]
            ),
        ).result()
    )

    print(arrow(f"Work-Level Grouping & Canonical Original Selection (work_mbid = {chosen_work_mbid})"))
    work_lines = [
        f"Work:       {work_summary['work_title']} ({work_summary['work_type']}) | ISWCs ({work_summary['iswcs_count']}): {work_summary['all_iswcs'] or 'N/A'} | Lang: {work_summary['work_languages']}",
        f"Creators:   Composers: {work_summary['composers']} | Lyricists: {work_summary['lyricists']}",
        f"Recordings: Total={work_summary['total_mb_recordings']} unique MB recordings | Originals={work_summary['inferred_original_recordings_count']} | Covers={work_summary['inferred_cover_recordings_count']}",
        f"SP Tracks:  Total={work_summary['total_spotify_tracks']} tracks | Original Tracks={work_summary['inferred_original_tracks_count']} | Cover Tracks={work_summary['inferred_cover_tracks_count']}",
        "─" * 96,
    ]
    for v in top_versions:
        vd = dict(v)
        marker = "★ ORIGINAL" if vd["is_inferred_original"] else "  COVER   "
        here = " <-- YOUR RECORDING" if vd["recording_mbid"] == chosen_rec_mbid else ""
        work_lines.append(
            f"{marker} | yr={str(vd['performance_year']).ljust(4)} | pop={str(vd['max_popularity']).rjust(2)} | sp_tracks={str(vd['spotify_tracks_count']).rjust(2)} | isrcs={vd['isrcs_count']} | {vd['performing_artists'][:24].ljust(24)} | {vd['version_category']}{here}"
        )
    print(box("STAGE 3: WORK-LEVEL ORIGINAL VS. COVER RESOLUTION (1 ROW PER RECORDING)", work_lines))

    # 4. Stage 4: Final Recording-Level Mart Row, Studio Credits & Audio Fallback IDs
    final_row = dict(
        list(
            client.query(
                """
                SELECT
                  version_category,
                  is_inferred_original,
                  is_inferred_cover,
                  mb_is_cover_flag,
                  performing_artists,
                  performance_year,
                  spotify_tracks_count,
                  isrcs_str,
                  best_spotify_id,
                  all_spotify_ids,
                  producers,
                  arrangers_conductors,
                  featured_performers_instruments,
                  studio_credits_count
                FROM `spotify-mb-works-covers.spotify_data_marts.mart_mb_work_versions_detail`
                WHERE work_mbid = @work_mbid AND recording_mbid = @recording_mbid
                LIMIT 1
                """,
                job_config=bigquery.QueryJobConfig(
                    query_parameters=[
                        bigquery.ScalarQueryParameter("work_mbid", "STRING", chosen_work_mbid),
                        bigquery.ScalarQueryParameter("recording_mbid", "STRING", chosen_rec_mbid),
                    ]
                ),
            ).result()
        )[0]
    )

    fallback_ids = ", ".join(final_row["all_spotify_ids"][:4])
    if len(final_row["all_spotify_ids"]) > 4:
        fallback_ids += f" ... (+{len(final_row['all_spotify_ids']) - 4} more)"

    print(arrow("Grouped Recording Output in mart_mb_work_versions_detail + mart_mb_recording_credits"))
    print(
        box(
            "STAGE 4: FINAL GROUPED RECORDING MART & AUDIO FALLBACKS",
            [
                f"Classification: {final_row['version_category']} (inferred_original={final_row['is_inferred_original']}, mb_raw_flag={final_row['mb_is_cover_flag']})",
                f"Performer/Year: {final_row['performing_artists']} ({final_row['performance_year']}) | Studio Credits: {final_row['studio_credits_count']}",
                f"Grouped ISRCs:  {final_row['isrcs_str']}",
                f"Spotify IDs:    Best={final_row['best_spotify_id']} ({final_row['spotify_tracks_count']} tracks) | Fallbacks: [{fallback_ids}]",
                f"Producers:      {final_row['producers'] or 'N/A'}",
                f"Arr/Conductors: {final_row['arrangers_conductors'] or 'N/A'}",
                f"Instruments:    {(final_row['featured_performers_instruments'] or 'N/A')[:80]}",
            ],
        )
    )
    print()


def main():
    parser = argparse.ArgumentParser(description="Visualize the 4-stage enrichment flow for an ISRC.")
    parser.add_argument("isrc", help="12-character ISRC (e.g. USCA29900551)")
    parser.add_argument("--project-id", default=os.getenv("GCP_PROJECT_ID", "spotify-mb-works-covers"))
    args = parser.parse_args()
    run_trace(normalize_isrc(args.isrc), args.project_id)


if __name__ == "__main__":
    main()