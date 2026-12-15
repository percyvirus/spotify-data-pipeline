"""
Builds the 15 Spotify descriptive analytical marts in parallel across either
Google BigQuery or PostgreSQL.

Usage:
    uv run scripts/build_spotify_marts.py --backend bigquery
    uv run scripts/build_spotify_marts.py --backend postgres
"""

import argparse
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed


def get_bigquery_marts(p: str, raw: str, marts: str) -> dict[str, str]:
    return {
        "mart_tracks_popularity": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_tracks_popularity` AS
            SELECT spotify_popularity AS popularity_score, COUNT(*) AS song_count
            FROM `{p}.{raw}.dim_tracks`
            WHERE spotify_popularity IS NOT NULL
            GROUP BY 1 ORDER BY 1;
        """,
        "mart_archive_coverage_by_pop": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_archive_coverage_by_pop` AS
            SELECT
              t.spotify_popularity AS popularity_score,
              CASE
                WHEN tf.spotify_status = 'success' THEN 'Archived'
                WHEN tf.spotify_status = 'skipped_isrc_has_download' OR tf.spotify_isrc_has_download = TRUE THEN 'ISRC Copy Archived'
                ELSE 'Not Archived'
              END AS archive_status,
              COUNT(*) AS track_count
            FROM `{p}.{raw}.dim_tracks` t
            LEFT JOIN `{p}.{raw}.fact_track_files` tf ON t.id = tf.track_id
            WHERE t.spotify_popularity IS NOT NULL
            GROUP BY 1, 2 ORDER BY 1, 2;
        """,
        "mart_tracks_duration": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_tracks_duration` AS
            SELECT
              CASE WHEN spotify_duration_ms < 600000 THEN 'Standard (<10 min)' ELSE 'Long (>=10 min)' END AS duration_category,
              CASE
                WHEN spotify_duration_ms < 600000 THEN CAST(FLOOR(spotify_duration_ms / 5000) * 5 AS INT64)
                WHEN spotify_duration_ms >= 18000000 THEN 18000
                ELSE CAST(FLOOR(spotify_duration_ms / 60000) * 60 AS INT64)
              END AS duration_bucket_sec,
              COUNT(*) AS song_count
            FROM `{p}.{raw}.dim_tracks`
            WHERE spotify_duration_ms IS NOT NULL AND spotify_duration_ms >= 0
            GROUP BY 1, 2 ORDER BY 1, 2;
        """,
        "mart_tracks_content_rating": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_tracks_content_rating` AS
            SELECT CASE WHEN spotify_explicit = TRUE THEN 'Explicit' ELSE 'Clean' END AS content_type, COUNT(*) AS song_count
            FROM `{p}.{raw}.dim_tracks`
            GROUP BY 1;
        """,
        "mart_isrc_duplicates": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_isrc_duplicates` AS
            WITH isrc_counts AS (
              SELECT spotify_isrc, COUNT(*) AS copies_count
              FROM `{p}.{raw}.dim_tracks`
              WHERE spotify_isrc IS NOT NULL AND spotify_isrc != ''
              GROUP BY 1
            )
            SELECT
              CASE WHEN copies_count >= 100 THEN 100 ELSE copies_count END AS track_copies_bucket,
              COUNT(*) AS unique_isrc_count,
              SUM(copies_count) AS total_tracks_in_bucket
            FROM isrc_counts
            GROUP BY 1 ORDER BY 1;
        """,
        "mart_markets_availability": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_markets_availability` AS
            WITH market_track_groups AS (
              SELECT spotify_available_markets_id, COUNT(*) AS popular_tracks_count
              FROM `{p}.{raw}.dim_tracks`
              WHERE spotify_popularity >= 10
              GROUP BY 1
            ),
            exploded_markets AS (
              SELECT TRIM(market_code) AS market_code, SUM(g.popular_tracks_count) AS available_songs_count
              FROM market_track_groups g
              JOIN `{p}.{raw}.dim_markets` m ON g.spotify_available_markets_id = m.id
              CROSS JOIN UNNEST(SPLIT(IFNULL(NULLIF(m.spotify_available_markets, ''), 'unavailable'), ',')) AS market_code
              GROUP BY 1
            ),
            ranked_markets AS (
              SELECT
                market_code, available_songs_count,
                RANK() OVER (ORDER BY available_songs_count DESC) AS rank_top,
                RANK() OVER (ORDER BY available_songs_count ASC) AS rank_bottom
              FROM exploded_markets
            )
            SELECT
              market_code, available_songs_count,
              CASE WHEN rank_top <= 20 THEN 'Top 20 Markets' WHEN rank_bottom <= 21 THEN 'Bottom 20 Markets' ELSE 'Middle' END AS market_tier,
              rank_top
            FROM ranked_markets
            ORDER BY available_songs_count DESC;
        """,
        "mart_artists_popularity": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_artists_popularity` AS
            SELECT spotify_popularity AS popularity_score, COUNT(*) AS artist_count
            FROM `{p}.{raw}.dim_artists`
            WHERE spotify_popularity IS NOT NULL
            GROUP BY 1 ORDER BY 1;
        """,
        "mart_albums_by_year": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_albums_by_year` AS
            WITH parsed_years AS (
              SELECT SAFE_CAST(SUBSTR(spotify_release_date, 1, 4) AS INT64) AS release_year
              FROM `{p}.{raw}.dim_albums`
              WHERE spotify_release_date IS NOT NULL AND LENGTH(spotify_release_date) >= 4
            )
            SELECT
              CASE WHEN release_year < 1970 THEN '<1970' ELSE CAST(release_year AS STRING) END AS release_year_label,
              CASE WHEN release_year < 1970 THEN 1969 ELSE release_year END AS sort_year,
              COUNT(*) AS album_count
            FROM parsed_years
            WHERE release_year BETWEEN 1800 AND 2026
            GROUP BY 1, 2 ORDER BY 2;
        """,
        "mart_albums_track_count": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_albums_track_count` AS
            SELECT
              CASE WHEN spotify_total_tracks >= 50 THEN '50+' ELSE CAST(spotify_total_tracks AS STRING) END AS track_count_label,
              CASE WHEN spotify_total_tracks >= 50 THEN 50 ELSE spotify_total_tracks END AS sort_tracks,
              COUNT(*) AS album_count
            FROM `{p}.{raw}.dim_albums`
            WHERE spotify_total_tracks IS NOT NULL AND spotify_total_tracks >= 1
            GROUP BY 1, 2 ORDER BY 2;
        """,
        "mart_upc_duplicates": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_upc_duplicates` AS
            WITH upc_counts AS (
              SELECT spotify_upc, COUNT(*) AS album_copies
              FROM `{p}.{raw}.dim_albums`
              WHERE spotify_upc IS NOT NULL AND spotify_upc != ''
              GROUP BY 1
            )
            SELECT album_copies, COUNT(*) AS unique_upc_count
            FROM upc_counts
            GROUP BY 1 ORDER BY 1;
        """,
        "mart_key_mode_distribution": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_key_mode_distribution` AS
            WITH key_mode_counts AS (
              SELECT
                spotify_key,
                CASE spotify_key
                  WHEN 0 THEN 'C' WHEN 1 THEN 'C#/Db' WHEN 2 THEN 'D' WHEN 3 THEN 'D#/Eb'
                  WHEN 4 THEN 'E' WHEN 5 THEN 'F' WHEN 6 THEN 'F#/Gb' WHEN 7 THEN 'G'
                  WHEN 8 THEN 'G#/Ab' WHEN 9 THEN 'A' WHEN 10 THEN 'A#/Bb' WHEN 11 THEN 'B'
                END AS musical_key,
                CASE spotify_mode WHEN 1 THEN 'Major' WHEN 0 THEN 'Minor' END AS modality,
                COUNT(*) AS song_count
              FROM `{p}.{raw}.fact_track_audio_features`
              WHERE spotify_key BETWEEN 0 AND 11 AND spotify_mode IN (0, 1)
              GROUP BY 1, 2, 3
            )
            SELECT spotify_key, musical_key, modality, song_count, ROUND(song_count * 100.0 / SUM(song_count) OVER (), 2) AS percentage_of_songs
            FROM key_mode_counts
            ORDER BY spotify_key, modality;
        """,
        "mart_audio_features_sample": f"""
            CREATE OR REPLACE TABLE `{p}.{marts}.mart_audio_features_sample` AS
            SELECT
              spotify_tempo AS tempo, spotify_energy AS energy, spotify_valence AS valence,
              spotify_danceability AS danceability, spotify_acousticness AS acousticness,
              spotify_loudness AS loudness, spotify_liveness AS liveness,
              spotify_instrumentalness AS instrumentalness, spotify_speechiness AS speechiness
            FROM `{p}.{raw}.fact_track_audio_features`
            WHERE spotify_null_response = FALSE AND spotify_tempo IS NOT NULL AND RAND() < 0.0015
            LIMIT 250000;
        """,
    }


def get_postgres_marts(raw: str, marts: str) -> dict[str, str]:
    return {
        "mart_tracks_popularity": f"""
            DROP TABLE IF EXISTS {marts}.mart_tracks_popularity;
            CREATE TABLE {marts}.mart_tracks_popularity AS
            SELECT spotify_popularity AS popularity_score, COUNT(*) AS song_count
            FROM {raw}.dim_tracks
            WHERE spotify_popularity IS NOT NULL
            GROUP BY 1 ORDER BY 1;
        """,
        "mart_tracks_duration": f"""
            DROP TABLE IF EXISTS {marts}.mart_tracks_duration;
            CREATE TABLE {marts}.mart_tracks_duration AS
            SELECT
              CASE WHEN spotify_duration_ms < 600000 THEN 'Standard (<10 min)' ELSE 'Long (>=10 min)' END AS duration_category,
              CASE
                WHEN spotify_duration_ms < 600000 THEN (FLOOR(spotify_duration_ms / 5000) * 5)::INT
                WHEN spotify_duration_ms >= 18000000 THEN 18000
                ELSE (FLOOR(spotify_duration_ms / 60000) * 60)::INT
              END AS duration_bucket_sec,
              COUNT(*) AS song_count
            FROM {raw}.dim_tracks
            WHERE spotify_duration_ms IS NOT NULL AND spotify_duration_ms >= 0
            GROUP BY 1, 2 ORDER BY 1, 2;
        """,
        "mart_tracks_content_rating": f"""
            DROP TABLE IF EXISTS {marts}.mart_tracks_content_rating;
            CREATE TABLE {marts}.mart_tracks_content_rating AS
            SELECT CASE WHEN spotify_explicit = TRUE THEN 'Explicit' ELSE 'Clean' END AS content_type, COUNT(*) AS song_count
            FROM {raw}.dim_tracks
            GROUP BY 1;
        """,
        "mart_isrc_duplicates": f"""
            DROP TABLE IF EXISTS {marts}.mart_isrc_duplicates;
            CREATE TABLE {marts}.mart_isrc_duplicates AS
            WITH isrc_counts AS (
              SELECT spotify_isrc, COUNT(*) AS copies_count
              FROM {raw}.dim_tracks
              WHERE spotify_isrc IS NOT NULL AND spotify_isrc != ''
              GROUP BY 1
            )
            SELECT
              CASE WHEN copies_count >= 100 THEN 100 ELSE copies_count END AS track_copies_bucket,
              COUNT(*) AS unique_isrc_count,
              SUM(copies_count) AS total_tracks_in_bucket
            FROM isrc_counts
            GROUP BY 1 ORDER BY 1;
        """,
        "mart_markets_availability": f"""
            DROP TABLE IF EXISTS {marts}.mart_markets_availability;
            CREATE TABLE {marts}.mart_markets_availability AS
            WITH market_track_groups AS (
              SELECT spotify_available_markets_id, COUNT(*) AS popular_tracks_count
              FROM {raw}.dim_tracks
              WHERE spotify_popularity >= 10
              GROUP BY 1
            ),
            exploded_markets AS (
              SELECT TRIM(market_code) AS market_code, SUM(g.popular_tracks_count) AS available_songs_count
              FROM market_track_groups g
              JOIN {raw}.dim_markets m ON g.spotify_available_markets_id = m.id
              CROSS JOIN LATERAL UNNEST(STRING_TO_ARRAY(COALESCE(NULLIF(m.spotify_available_markets, ''), 'unavailable'), ',')) AS market_code
              GROUP BY 1
            ),
            ranked_markets AS (
              SELECT
                market_code, available_songs_count,
                RANK() OVER (ORDER BY available_songs_count DESC) AS rank_top,
                RANK() OVER (ORDER BY available_songs_count ASC) AS rank_bottom
              FROM exploded_markets
            )
            SELECT
              market_code, available_songs_count,
              CASE WHEN rank_top <= 20 THEN 'Top 20 Markets' WHEN rank_bottom <= 21 THEN 'Bottom 20 Markets' ELSE 'Middle' END AS market_tier,
              rank_top
            FROM ranked_markets
            ORDER BY available_songs_count DESC;
        """,
        "mart_artists_popularity": f"""
            DROP TABLE IF EXISTS {marts}.mart_artists_popularity;
            CREATE TABLE {marts}.mart_artists_popularity AS
            SELECT spotify_popularity AS popularity_score, COUNT(*) AS artist_count
            FROM {raw}.dim_artists
            WHERE spotify_popularity IS NOT NULL
            GROUP BY 1 ORDER BY 1;
        """,
        "mart_albums_by_year": f"""
            DROP TABLE IF EXISTS {marts}.mart_albums_by_year;
            CREATE TABLE {marts}.mart_albums_by_year AS
            WITH parsed_years AS (
              SELECT NULLIF(SUBSTRING(spotify_release_date FROM '^[0-9]{{4}}'), '')::INT AS release_year
              FROM {raw}.dim_albums
              WHERE spotify_release_date IS NOT NULL AND LENGTH(spotify_release_date) >= 4
            )
            SELECT
              CASE WHEN release_year < 1970 THEN '<1970' ELSE release_year::TEXT END AS release_year_label,
              CASE WHEN release_year < 1970 THEN 1969 ELSE release_year END AS sort_year,
              COUNT(*) AS album_count
            FROM parsed_years
            WHERE release_year BETWEEN 1800 AND 2026
            GROUP BY 1, 2 ORDER BY 2;
        """,
        "mart_albums_track_count": f"""
            DROP TABLE IF EXISTS {marts}.mart_albums_track_count;
            CREATE TABLE {marts}.mart_albums_track_count AS
            SELECT
              CASE WHEN spotify_total_tracks >= 50 THEN '50+' ELSE spotify_total_tracks::TEXT END AS track_count_label,
              CASE WHEN spotify_total_tracks >= 50 THEN 50 ELSE spotify_total_tracks END AS sort_tracks,
              COUNT(*) AS album_count
            FROM {raw}.dim_albums
            WHERE spotify_total_tracks IS NOT NULL AND spotify_total_tracks >= 1
            GROUP BY 1, 2 ORDER BY 2;
        """,
        "mart_upc_duplicates": f"""
            DROP TABLE IF EXISTS {marts}.mart_upc_duplicates;
            CREATE TABLE {marts}.mart_upc_duplicates AS
            WITH upc_counts AS (
              SELECT spotify_upc, COUNT(*) AS album_copies
              FROM {raw}.dim_albums
              WHERE spotify_upc IS NOT NULL AND spotify_upc != ''
              GROUP BY 1
            )
            SELECT album_copies, COUNT(*) AS unique_upc_count
            FROM upc_counts
            GROUP BY 1 ORDER BY 1;
        """,
        "mart_key_mode_distribution": f"""
            DROP TABLE IF EXISTS {marts}.mart_key_mode_distribution;
            CREATE TABLE {marts}.mart_key_mode_distribution AS
            WITH key_mode_counts AS (
              SELECT
                spotify_key,
                CASE spotify_key
                  WHEN 0 THEN 'C' WHEN 1 THEN 'C#/Db' WHEN 2 THEN 'D' WHEN 3 THEN 'D#/Eb'
                  WHEN 4 THEN 'E' WHEN 5 THEN 'F' WHEN 6 THEN 'F#/Gb' WHEN 7 THEN 'G'
                  WHEN 8 THEN 'G#/Ab' WHEN 9 THEN 'A' WHEN 10 THEN 'A#/Bb' WHEN 11 THEN 'B'
                END AS musical_key,
                CASE spotify_mode WHEN 1 THEN 'Major' WHEN 0 THEN 'Minor' END AS modality,
                COUNT(*) AS song_count
              FROM {raw}.fact_track_audio_features
              WHERE spotify_key BETWEEN 0 AND 11 AND spotify_mode IN (0, 1)
              GROUP BY 1, 2, 3
            )
            SELECT spotify_key, musical_key, modality, song_count, ROUND(song_count * 100.0 / SUM(song_count) OVER (), 2) AS percentage_of_songs
            FROM key_mode_counts
            ORDER BY spotify_key, modality;
        """,
        "mart_audio_features_sample": f"""
            DROP TABLE IF EXISTS {marts}.mart_audio_features_sample;
            CREATE TABLE {marts}.mart_audio_features_sample AS
            SELECT
              spotify_tempo AS tempo, spotify_energy AS energy, spotify_valence AS valence,
              spotify_danceability AS danceability, spotify_acousticness AS acousticness,
              spotify_loudness AS loudness, spotify_liveness AS liveness,
              spotify_instrumentalness AS instrumentalness, spotify_speechiness AS speechiness
            FROM {raw}.fact_track_audio_features
            WHERE spotify_null_response = FALSE AND spotify_tempo IS NOT NULL AND RANDOM() < 0.0015
            LIMIT 250000;
        """,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Spotify descriptive analytical marts.")
    parser.add_argument("--backend", choices=["bigquery", "postgres"], default="bigquery")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--project-id", default=os.getenv("GCP_PROJECT_ID", "spotify-mb-works-covers"))
    parser.add_argument("--location", default="EU")
    parser.add_argument("--raw-dataset", default=os.getenv("BQ_DATASET", "spotify_data_raw"))
    parser.add_argument("--mart-dataset", default="spotify_data_marts")
    parser.add_argument("--pg-raw-schema", default="public")
    parser.add_argument("--pg-mart-schema", default="spotify_data_marts")
    args = parser.parse_args()

    if args.backend == "bigquery":
        from google.cloud import bigquery

        client = bigquery.Client(project=args.project_id, location=args.location)
        ds = bigquery.Dataset(f"{args.project_id}.{args.mart_dataset}")
        ds.location = args.location
        client.create_dataset(ds, exists_ok=True)
        marts = get_bigquery_marts(args.project_id, args.raw_dataset, args.mart_dataset)

        def run_bq(item):
            name, sql = item
            t0 = time.time()
            client.query(sql).result()
            return name, time.time() - t0

        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            for fut in as_completed([pool.submit(run_bq, it) for it in marts.items()]):
                name, dt = fut.result()
                print(f"[BigQuery] Built {name} in {dt:.1f}s", flush=True)
    else:
        import psycopg

        dsn = (
            f"postgresql://{os.getenv('POSTGRES_USER', 'root')}:{os.getenv('POSTGRES_PASSWORD', 'root')}"
            f"@{os.getenv('POSTGRES_HOST', 'localhost')}:{os.getenv('POSTGRES_PORT', '5432')}"
            f"/{os.getenv('POSTGRES_DB', 'spotify_db')}"
        )
        with psycopg.connect(dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {args.pg_mart_schema};")

        marts = get_postgres_marts(args.pg_raw_schema, args.pg_mart_schema)

        def run_pg(item):
            name, sql = item
            t0 = time.time()
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(sql)
            return name, time.time() - t0

        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            for fut in as_completed([pool.submit(run_pg, it) for it in marts.items()]):
                name, dt = fut.result()
                print(f"[PostgreSQL] Built {name} in {dt:.1f}s", flush=True)


if __name__ == "__main__":
    main()