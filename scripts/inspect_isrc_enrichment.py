"""
Simulate the full Spotify x MusicBrainz enrichment pipeline for a given ISRC.
Queries recording metadata, performing artists, studio credits, linked works,
composers/lyricists, ISWCs, languages, and resolves the canonical original
recording vs. cover versions across the catalog.

Usage:
    python scripts/inspect_isrc_enrichment.py USCA29900551
    python scripts/inspect_isrc_enrichment.py --backend postgres USCA29900551
"""

import argparse
import json
import os
import re
import sys
from typing import Any


def normalize_isrc(raw_isrc: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9]", "", raw_isrc.strip()).upper()
    if len(cleaned) != 12:
        raise ValueError(f"Invalid ISRC '{raw_isrc}': normalized '{cleaned}' must be 12 alphanumeric characters.")
    return cleaned


def inspect_via_bigquery(isrc: str, project_id: str, mb_raw: str, sp_raw: str) -> dict[str, Any]:
    from google.cloud import bigquery

    client = bigquery.Client(project=project_id, location="EU")

    # 1. Spotify Tracks matching this ISRC
    sp_sql = f"""
    SELECT
      t.id AS track_id,
      t.spotify_id,
      t.spotify_name AS track_name,
      t.spotify_popularity AS popularity,
      ROUND(t.spotify_duration_ms / 1000.0, 2) AS duration_sec,
      a.spotify_name AS album_name,
      a.spotify_release_date AS album_release_date,
      a.spotify_label AS record_label,
      af.spotify_tempo AS tempo,
      af.spotify_key AS musical_key,
      af.spotify_mode AS musical_mode,
      af.spotify_energy AS energy,
      af.spotify_danceability AS danceability,
      af.spotify_valence AS valence,
      af.spotify_acousticness AS acousticness
    FROM `{project_id}.{sp_raw}.dim_tracks` t
    LEFT JOIN `{project_id}.{sp_raw}.dim_albums` a ON a.id = t.album_id
    LEFT JOIN `{project_id}.{sp_raw}.fact_track_audio_features` af ON af.track_id = t.id
    WHERE UPPER(REGEXP_REPLACE(TRIM(t.spotify_isrc), r'[^A-Za-z0-9]', '')) = @isrc
    ORDER BY t.spotify_popularity DESC NULLS LAST
    LIMIT 20
    """
    job_cfg = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("isrc", "STRING", isrc)]
    )
    spotify_tracks = [dict(row) for row in client.query(sp_sql, job_config=job_cfg).result()]

    # 2. MusicBrainz Recordings + Performing Artists + Credits + Linked Works
    mb_sql = f"""
    WITH matched_rec AS (
      SELECT DISTINCT
        r.id AS recording_id,
        r.gid AS recording_mbid,
        r.name AS recording_title,
        ROUND(r.length / 1000.0, 2) AS recording_length_sec,
        NULLIF(r.comment, '') AS recording_disambiguation,
        rm.rating AS recording_rating,
        rm.rating_count AS recording_rating_count,
        r.artist_credit
      FROM `{project_id}.{mb_raw}.isrc` i
      JOIN `{project_id}.{mb_raw}.recording` r ON r.id = i.recording
      LEFT JOIN `{project_id}.{mb_raw}.recording_meta` rm ON rm.id = r.id
      WHERE UPPER(TRIM(i.isrc)) = @isrc
    ),
    rec_artists AS (
      SELECT
        mr.recording_id,
        STRING_AGG(CONCAT(a.name, IFNULL(acn.join_phrase, '')), '' ORDER BY acn.position) AS performing_artists,
        ARRAY_AGG(STRUCT(
          a.gid AS artist_mbid,
          a.name AS artist_name,
          atype.name AS artist_type,
          ar.name AS artist_country,
          a.begin_date_year AS active_from
        ) ORDER BY acn.position) AS artists_detail
      FROM matched_rec mr
      JOIN `{project_id}.{mb_raw}.artist_credit_name` acn ON acn.artist_credit = mr.artist_credit
      JOIN `{project_id}.{mb_raw}.artist` a ON a.id = acn.artist
      LEFT JOIN `{project_id}.{mb_raw}.artist_type` atype ON atype.id = a.type
      LEFT JOIN `{project_id}.{mb_raw}.area` ar ON ar.id = a.area
      GROUP BY 1
    ),
    rec_credits AS (
      SELECT
        mr.recording_id,
        ARRAY_AGG(STRUCT(
          lt.name AS role,
          a.name AS artist_name,
          a.gid AS artist_mbid,
          lat.name AS attribute,
          l.begin_date_year AS credit_year
        ) LIMIT 50) AS studio_credits
      FROM matched_rec mr
      JOIN `{project_id}.{mb_raw}.l_artist_recording` lar ON lar.entity1 = mr.recording_id
      JOIN `{project_id}.{mb_raw}.artist` a ON a.id = lar.entity0
      JOIN `{project_id}.{mb_raw}.link` l ON l.id = lar.link
      JOIN `{project_id}.{mb_raw}.link_type` lt ON lt.id = l.link_type
      LEFT JOIN `{project_id}.{mb_raw}.link_attribute` la ON la.link = l.id
      LEFT JOIN `{project_id}.{mb_raw}.link_attribute_type` lat ON lat.id = la.attribute_type
      GROUP BY 1
    ),
    rec_works AS (
      SELECT
        mr.recording_id,
        w.id AS work_id,
        w.gid AS work_mbid,
        w.name AS work_title,
        wt.name AS work_type,
        wm.rating AS work_rating,
        lt.name AS link_type,
        MIN(l.begin_date_year) AS link_begin_year,
        LOGICAL_OR(IFNULL(lat.name = 'cover', FALSE)) AS mb_is_cover,
        LOGICAL_OR(IFNULL(lat.name = 'live', FALSE)) AS is_live,
        LOGICAL_OR(IFNULL(lat.name = 'instrumental', FALSE)) AS is_instrumental,
        LOGICAL_OR(IFNULL(lat.name = 'medley', FALSE)) AS is_medley,
        LOGICAL_OR(IFNULL(lat.name = 'karaoke', FALSE)) AS is_karaoke,
        LOGICAL_OR(IFNULL(lat.name = 'demo', FALSE)) AS is_demo,
        LOGICAL_OR(IFNULL(lat.name = 'acappella', FALSE)) AS is_acappella
      FROM matched_rec mr
      LEFT JOIN `{project_id}.{mb_raw}.l_recording_work` lrw ON lrw.entity0 = mr.recording_id
      LEFT JOIN `{project_id}.{mb_raw}.work` w ON w.id = lrw.entity1
      LEFT JOIN `{project_id}.{mb_raw}.work_type` wt ON wt.id = w.type
      LEFT JOIN `{project_id}.{mb_raw}.work_meta` wm ON wm.id = w.id
      LEFT JOIN `{project_id}.{mb_raw}.link` l ON l.id = lrw.link
      LEFT JOIN `{project_id}.{mb_raw}.link_type` lt ON lt.id = l.link_type
      LEFT JOIN `{project_id}.{mb_raw}.link_attribute` la ON la.link = l.id
      LEFT JOIN `{project_id}.{mb_raw}.link_attribute_type` lat ON lat.id = la.attribute_type
      GROUP BY 1, 2, 3, 4, 5, 6, 7
    )
    SELECT
      mr.recording_mbid,
      mr.recording_title,
      mr.recording_length_sec,
      mr.recording_disambiguation,
      mr.recording_rating,
      mr.recording_rating_count,
      ra.performing_artists,
      ra.artists_detail,
      rc.studio_credits,
      rw.work_id,
      rw.work_mbid,
      rw.work_title,
      rw.work_type,
      rw.work_rating,
      rw.link_type,
      rw.link_begin_year,
      rw.mb_is_cover,
      rw.is_live,
      rw.is_instrumental,
      rw.is_medley,
      rw.is_karaoke,
      rw.is_demo,
      rw.is_acappella
    FROM matched_rec mr
    LEFT JOIN rec_artists ra ON ra.recording_id = mr.recording_id
    LEFT JOIN rec_credits rc ON rc.recording_id = mr.recording_id
    LEFT JOIN rec_works rw ON rw.recording_id = mr.recording_id
    """
    mb_recordings = [dict(row) for row in client.query(mb_sql, job_config=job_cfg).result()]

    # 3. For each linked work_mbid, fetch Work Metadata + Canonical Original Heuristic + Top Covers
    work_mbids = sorted({r["work_mbid"] for r in mb_recordings if r.get("work_mbid")})
    works_analysis = []

    for work_mbid in work_mbids:
        work_sql = f"""
        WITH target_work AS (
          SELECT id, gid, name FROM `{project_id}.{mb_raw}.work` WHERE gid = @work_mbid LIMIT 1
        ),
        creators AS (
          SELECT
            ARRAY_AGG(STRUCT(
              lt.name AS role,
              a.name AS artist_name,
              a.gid AS artist_mbid,
              ar.name AS country
            )) AS creators_list,
            ARRAY_AGG(DISTINCT a.id) AS creator_ids
          FROM target_work tw
          JOIN `{project_id}.{mb_raw}.l_artist_work` law ON law.entity1 = tw.id
          JOIN `{project_id}.{mb_raw}.artist` a ON a.id = law.entity0
          LEFT JOIN `{project_id}.{mb_raw}.area` ar ON ar.id = a.area
          JOIN `{project_id}.{mb_raw}.link` l ON l.id = law.link
          JOIN `{project_id}.{mb_raw}.link_type` lt ON lt.id = l.link_type
        ),
        iswcs AS (
          SELECT ARRAY_AGG(DISTINCT TRIM(i.iswc)) AS iswc_list
          FROM target_work tw
          JOIN `{project_id}.{mb_raw}.iswc` i ON i.work = tw.id
        ),
        langs AS (
          SELECT ARRAY_AGG(DISTINCT lang.name) AS languages
          FROM target_work tw
          JOIN `{project_id}.{mb_raw}.work_language` wl ON wl.work = tw.id
          JOIN `{project_id}.{mb_raw}.language` lang ON lang.id = wl.language
        ),
        all_work_recordings_raw AS (
          SELECT
            r.gid AS recording_mbid,
            r.name AS recording_title,
            NULLIF(r.comment, '') AS recording_disambiguation,
            STRING_AGG(DISTINCT a.name, ', ') AS artists,
            MIN(l.begin_date_year) AS link_begin_year,
            LOGICAL_OR(IFNULL(lat.name = 'cover', FALSE)) AS mb_is_cover,
            LOGICAL_OR(IFNULL(lat.name = 'live', FALSE)) AS is_live,
            LOGICAL_OR(IFNULL(lat.name = 'karaoke', FALSE)) AS is_karaoke,
            LOGICAL_OR(IFNULL(lat.name = 'medley', FALSE)) AS is_medley,
            LOGICAL_OR(a.id IN UNNEST(IFNULL((SELECT creator_ids FROM creators), []))) AS is_work_creator
          FROM target_work tw
          JOIN `{project_id}.{mb_raw}.l_recording_work` lrw ON lrw.entity1 = tw.id
          JOIN `{project_id}.{mb_raw}.recording` r ON r.id = lrw.entity0
          JOIN `{project_id}.{mb_raw}.artist_credit_name` acn ON acn.artist_credit = r.artist_credit
          JOIN `{project_id}.{mb_raw}.artist` a ON a.id = acn.artist
          LEFT JOIN `{project_id}.{mb_raw}.link` l ON l.id = lrw.link
          LEFT JOIN `{project_id}.{mb_raw}.link_attribute` la ON la.link = l.id
          LEFT JOIN `{project_id}.{mb_raw}.link_attribute_type` lat ON lat.id = la.attribute_type
          GROUP BY 1, 2, 3
        ),
        all_work_recordings AS (
          SELECT
            *,
            NULLIF(
              LEAST(
                COALESCE(link_begin_year, 9999),
                COALESCE(SAFE_CAST(REGEXP_EXTRACT(IFNULL(recording_disambiguation, ''), r'\b(19\d{{2}}|20\d{{2}})\b') AS INT64), 9999)
              ),
              9999
            ) AS effective_year
          FROM all_work_recordings_raw
        ),
        ranked_recordings AS (
          SELECT
            *,
            ROW_NUMBER() OVER (
              ORDER BY
                CASE WHEN is_karaoke OR is_medley THEN 1 ELSE 0 END ASC,
                CASE WHEN REGEXP_CONTAINS(LOWER(IFNULL(recording_disambiguation, '')), r'first recording|original') THEN 0 ELSE 1 END ASC,
                effective_year ASC NULLS LAST,
                is_live ASC,
                is_work_creator DESC
            ) AS original_rank
          FROM all_work_recordings
        )
        SELECT
          (SELECT gid FROM target_work) AS work_mbid,
          (SELECT name FROM target_work) AS work_title,
          (SELECT creators_list FROM creators) AS creators,
          (SELECT iswc_list FROM iswcs) AS iswcs,
          (SELECT languages FROM langs) AS languages,
          (SELECT COUNT(*) FROM all_work_recordings) AS total_mb_recordings_for_work,
          ARRAY(
            SELECT AS STRUCT
              original_rank,
              (original_rank = 1) AS is_inferred_original,
              recording_mbid,
              recording_title,
              artists,
              effective_year,
              link_begin_year,
              mb_is_cover,
              is_live,
              is_work_creator,
              recording_disambiguation
            FROM ranked_recordings
            ORDER BY original_rank ASC
            LIMIT 10
          ) AS top_ranked_versions
        """
        w_cfg = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("work_mbid", "STRING", work_mbid)]
        )
        res = [dict(row) for row in client.query(work_sql, job_config=w_cfg).result()]
        if res:
            works_analysis.append(res[0])

    return {
        "queried_isrc": isrc,
        "backend": "bigquery",
        "spotify_tracks": spotify_tracks,
        "musicbrainz_recordings": mb_recordings,
        "works_and_original_resolution": works_analysis,
    }


def inspect_via_postgres(isrc: str) -> dict[str, Any]:
    import psycopg2
    import psycopg2.extras

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "spotify_db"),
        user=os.getenv("POSTGRES_USER", "spotify"),
        password=os.getenv("POSTGRES_PASSWORD", "spotify"),
    )
    with conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT
              t.id AS track_id,
              t.spotify_id,
              t.spotify_name AS track_name,
              t.spotify_popularity AS popularity,
              ROUND(t.spotify_duration_ms / 1000.0, 2) AS duration_sec,
              a.spotify_name AS album_name,
              a.spotify_release_date AS album_release_date,
              a.spotify_label AS record_label
            FROM public.dim_tracks t
            LEFT JOIN public.dim_albums a ON a.id = t.album_id
            WHERE UPPER(REGEXP_REPLACE(TRIM(t.spotify_isrc), '[^A-Za-z0-9]', '', 'g')) = %s
            """,
            (isrc,),
        )
        spotify_tracks = [dict(r) for r in cur.fetchall()]

        cur.execute(
            """
            SELECT *
            FROM mb.sat_track_musicbrainz
            WHERE matched_isrc = %s
            """,
            (isrc,),
        )
        mb_sat = [dict(r) for r in cur.fetchall()]

        rec_mbids = list({str(r["recording_mbid"]) for r in mb_sat})
        credits = []
        artists = []
        if rec_mbids:
            cur.execute(
                """
                SELECT * FROM mb.bridge_recording_artists
                WHERE recording_mbid = ANY(%s::uuid[])
                ORDER BY recording_mbid, position
                """,
                (rec_mbids,),
            )
            artists = [dict(r) for r in cur.fetchall()]

            cur.execute(
                """
                SELECT * FROM mb.bridge_recording_credits
                WHERE recording_mbid = ANY(%s::uuid[])
                ORDER BY role, artist_name
                """,
                (rec_mbids,),
            )
            credits = [dict(r) for r in cur.fetchall()]

        work_mbids = list({str(r["work_mbid"]) for r in mb_sat if r.get("work_mbid")})
        creators = []
        if work_mbids:
            cur.execute(
                """
                SELECT * FROM mb.bridge_work_creators
                WHERE work_mbid = ANY(%s::uuid[])
                """,
                (work_mbids,),
            )
            creators = [dict(r) for r in cur.fetchall()]

    return {
        "queried_isrc": isrc,
        "backend": "postgres",
        "spotify_tracks": spotify_tracks,
        "mb_sat_track_musicbrainz": mb_sat,
        "mb_bridge_recording_artists": artists,
        "mb_bridge_recording_credits": credits,
        "mb_bridge_work_creators": creators,
    }


def main():
    parser = argparse.ArgumentParser(description="Inspect full MusicBrainz enrichment for a single ISRC.")
    parser.add_argument("isrc", help="12-character ISRC code (e.g. USCA29900551 or US-CA2-99-00551)")
    parser.add_argument("--backend", choices=["bigquery", "postgres"], default="bigquery")
    parser.add_argument("--project-id", default=os.getenv("GCP_PROJECT_ID", "spotify-mb-works-covers"))
    parser.add_argument("--mb-raw", default="musicbrainz_raw")
    parser.add_argument("--sp-raw", default="spotify_data_raw")
    args = parser.parse_args()

    try:
        clean_isrc = normalize_isrc(args.isrc)
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        sys.exit(1)

    if args.backend == "bigquery":
        result = inspect_via_bigquery(clean_isrc, args.project_id, args.mb_raw, args.sp_raw)
    else:
        result = inspect_via_postgres(clean_isrc)

    print(json.dumps(result, indent=2, default=str, ensure_ascii=False))


if __name__ == "__main__":
    main()