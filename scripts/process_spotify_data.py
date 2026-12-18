"""
Unified PySpark Star Schema ETL for Spotify Catalog Data.
Supports both:
  - BigQuery backend (reads Parquet from GCS -> writes to BigQuery dataset)
  - PostgreSQL backend (reads local Parquet -> writes to PostgreSQL + applies PKs/indexes/tablespace)

Supports dataset tiers:
  - dev:          Local/GCS development subset
  - works_covers: 10 core catalog tables needed for MusicBrainz Works & Covers
  - full:         All Star Schema tables (with optional playlist tables)

Usage:
    uv run scripts/process_spotify_data.py --backend bigquery --dataset-tier works_covers
    uv run scripts/process_spotify_data.py --backend postgres --dataset-tier dev
    uv run scripts/process_spotify_data.py --backend postgres --dataset-tier full --use-external-tablespace
"""

import argparse
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, concat_ws, lit, md5, substring, trim, upper, when

RAW_KAGGLE_PATHS = {
    "markets": "spotify_clean_parquet/available_markets.parquet",
    "artists": "spotify_clean_parquet/artists.parquet",
    "albums": "spotify_clean_parquet/albums.parquet",
    "tracks": "spotify_clean_parquet/tracks.parquet",
    "audio": "spotify_clean_audio_features_parquet/track_audio_features.parquet",
    "track_artists": "spotify_clean_parquet/track_artists.parquet",
    "artist_albums": "spotify_clean_parquet/artist_albums.parquet",
    "artist_genres": "spotify_clean_parquet/artist_genres.parquet",
    "artist_images": "spotify_clean_parquet/artist_images.parquet",
    "album_images": "spotify_clean_parquet/album_images.parquet",
    "track_files": "spotify_clean_track_files_parquet/track_files.parquet",
    "redirects": "spotify_artist_redirects.json",
    "playlists": "spotify_clean_playlists_parquet/playlists.parquet",
    "playlist_images": "spotify_clean_playlists_parquet/playlist_images.parquet",
    "playlist_tracks": "spotify_clean_playlists_parquet/playlist_tracks.parquet",
}

SECONDARY_TABLES = {
    "fact_track_files",
    "sat_album_images",
    "dim_albums",
    "bridge_artist_albums",
    "sat_artist_images",
    "bridge_artist_genres",
    "dim_artist_redirects",
    "dim_playlists",
    "sat_playlist_images",
    "fact_playlist_tracks",
}


def ensure_postgres_tablespace(args: argparse.Namespace) -> bool:
    if args.backend != "postgres" or not args.use_external_tablespace or not args.external_tablespace_dir:
        return False

    import psycopg

    dsn = f"postgresql://{args.pg_user}:{args.pg_password}@{args.pg_host}:{args.pg_port}/{args.pg_db}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE EXTENSION IF NOT EXISTS vector;")
            cur.execute("SELECT 1 FROM pg_tablespace WHERE spcname = 'external_space';")
            if cur.fetchone() is not None:
                return True
            if os.path.isdir(args.external_tablespace_dir):
                try:
                    cur.execute(f"CREATE TABLESPACE external_space LOCATION '{args.external_tablespace_dir}';")
                    print(f"[PostgreSQL] Created tablespace 'external_space' at {args.external_tablespace_dir}.", flush=True)
                    return True
                except Exception as exc:
                    print(f"[WARN] Could not create 'external_space' ({exc}). Using default storage.", flush=True)
    return False

def get_existing_tables(args: argparse.Namespace) -> set[str]:
    if args.backend == "bigquery":
        from google.cloud import bigquery
        client = bigquery.Client(project=args.project_id)
        dataset_ref = f"{args.project_id}.{args.bq_dataset}"
        return {t.table_id for t in client.list_tables(dataset_ref)}
    else:
        import psycopg
        dsn = f"postgresql://{args.pg_user}:{args.pg_password}@{args.pg_host}:{args.pg_port}/{args.pg_db}"
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public';")
                return {row[0] for row in cur.fetchall()}

def generate_uuid_from_rowid(column_name: str):
    hash_col = md5(col(column_name).cast("string"))
    uuid_str = concat_ws(
        "-",
        substring(hash_col, 1, 8),
        substring(hash_col, 9, 4),
        substring(hash_col, 13, 4),
        substring(hash_col, 17, 4),
        substring(hash_col, 21, 12),
    )
    return when(col(column_name).isNotNull(), uuid_str).otherwise(lit(None))


def build_spark_session(args: argparse.Namespace) -> SparkSession:
    builder = (
        SparkSession.builder.appName(f"SpotifyStarSchemaETL-{args.backend}-{args.dataset_tier}")
        .master(args.spark_master)
        .config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.driver.memory", args.spark_driver_memory)
        .config("spark.driver.memoryOverhead", "512m")
        .config("spark.driver.extraJavaOptions", "-XX:+UseG1GC")
        .config("spark.memory.fraction", "0.5")
        .config("spark.sql.shuffle.partitions", "256")
        .config("spark.sql.files.maxPartitionBytes", "33554432")
        .config("spark.ui.showConsoleProgress", "false")
    )

    if args.spark_temp_dir:
        os.makedirs(args.spark_temp_dir, exist_ok=True)
        builder = builder.config("spark.local.dir", args.spark_temp_dir)

    if args.backend == "bigquery":
        builder = (
            builder.config(
                "spark.jars.packages",
                "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.36.1",
            )
            .config(
                "spark.jars",
                "https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar",
            )
            .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
            .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
            .config("temporaryGcsBucket", args.gcs_bucket)
        )
    else:
        builder = builder.config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def resolve_input_uri(key: str, args: argparse.Namespace) -> str:
    rel_path = RAW_KAGGLE_PATHS[key]
    if args.backend == "bigquery":
        folder = "spotify-dev-dataset" if args.dataset_tier == "dev" else "spotify-metadata-by-annas-archive"
        return f"gs://{args.gcs_bucket}/raw/{folder}/{rel_path}"
    return os.path.join(args.local_data_path, rel_path)


def write_table(df: DataFrame, table_name: str, loaded_tables: set[str], args: argparse.Namespace, has_external_space: bool = False) -> None:
    if table_name in args.skip_tables:
        print(f"[SKIP] {table_name} (in --skip-tables)", flush=True)
        return
    if not args.overwrite and table_name in args.existing_tables:
        print(f"[SKIP] {table_name} (already exists and --overwrite is False)", flush=True)
        return

    t0 = time.time()
    if args.backend == "bigquery":
        dest = f"{args.project_id}.{args.bq_dataset}.{table_name}"
        print(f"[BigQuery] Writing {dest}...", flush=True)
        (
            df.write.format("bigquery")
            .option("project", args.project_id)
            .option("parentProject", args.project_id)
            .option("table", dest)
            .option("temporaryGcsBucket", args.gcs_bucket)
            .mode("overwrite")
            .save()
        )
    else:
        target_ts = "external_space" if (has_external_space and table_name in SECONDARY_TABLES) else "pg_default"
        jdbc_url = (f"jdbc:postgresql://{args.pg_host}:{args.pg_port}/{args.pg_db}?reWriteBatchedInserts=true&options=-c%20default_tablespace%3D{target_ts}"
        )
        jdbc_props = {
            "user": args.pg_user,
            "password": args.pg_password,
            "driver": "org.postgresql.Driver",
            "batchsize": "10000",
            "isolationLevel": "NONE",
            "truncate": "true",
        }
        print(f"[PostgreSQL] Writing public.{table_name} (tablespace={target_ts})...", flush=True)
        (
            df.coalesce(args.pg_write_partitions)
            .write.jdbc(url=jdbc_url, table=table_name, mode="overwrite", properties=jdbc_props)
        )

    loaded_tables.add(table_name)
    print(f"  -> Finished {table_name} in {(time.time() - t0) / 60:.2f} min.", flush=True)


def optimize_postgres_storage_and_indexes(loaded_tables: set[str], args: argparse.Namespace, has_external_space: bool) -> None:
    import psycopg

    dsn = f"postgresql://{args.pg_user}:{args.pg_password}@{args.pg_host}:{args.pg_port}/{args.pg_db}"
    print(f"[PostgreSQL] Applying PKs & indexes on {args.pg_db} (external_space={has_external_space})...", flush=True)

    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE EXTENSION IF NOT EXISTS vector;")

            ts_pk = "USING INDEX TABLESPACE external_space" if has_external_space else ""
            ts_idx = "TABLESPACE external_space" if has_external_space else ""

            ddl_plan = [
                ("dim_artists", "ALTER TABLE dim_artists ADD PRIMARY KEY (id);"),
                ("dim_tracks", "ALTER TABLE dim_tracks ADD PRIMARY KEY (id);"),
                ("dim_markets", "ALTER TABLE dim_markets ADD PRIMARY KEY (id);"),
                ("fact_track_audio_features", "ALTER TABLE fact_track_audio_features ADD PRIMARY KEY (id);"),
                ("dim_tracks", "CREATE INDEX IF NOT EXISTS idx_dim_tracks_spotify_id ON dim_tracks(spotify_id);"),
                ("dim_tracks", "CREATE INDEX IF NOT EXISTS idx_dim_tracks_isrc ON dim_tracks(UPPER(TRIM(spotify_isrc)));"),
                ("fact_track_audio_features", "CREATE INDEX IF NOT EXISTS idx_fact_audio_track ON fact_track_audio_features(track_id);"),
                ("bridge_track_artists", "CREATE INDEX IF NOT EXISTS idx_bridge_track_artists_track ON bridge_track_artists(track_id);"),
                ("bridge_track_artists", "CREATE INDEX IF NOT EXISTS idx_bridge_track_artists_artist ON bridge_track_artists(artist_id);"),
                ("fact_track_files", f"ALTER TABLE fact_track_files ADD PRIMARY KEY (id) {ts_pk};"),
                ("dim_albums", f"ALTER TABLE dim_albums ADD PRIMARY KEY (id) {ts_pk};"),
                ("fact_track_files", f"CREATE INDEX IF NOT EXISTS idx_fact_files_track ON fact_track_files(track_id) {ts_idx};"),
                ("dim_tracks", f"CREATE INDEX IF NOT EXISTS idx_dim_tracks_album ON dim_tracks(album_id) {ts_idx};"),
                ("dim_albums", f"CREATE INDEX IF NOT EXISTS idx_dim_albums_market ON dim_albums(spotify_available_markets_id) {ts_idx};"),
                ("bridge_artist_albums", f"CREATE INDEX IF NOT EXISTS idx_bridge_artist_albums_artist ON bridge_artist_albums(artist_id) {ts_idx};"),
                ("bridge_artist_albums", f"CREATE INDEX IF NOT EXISTS idx_bridge_artist_albums_album ON bridge_artist_albums(album_id) {ts_idx};"),
                ("bridge_artist_genres", f"CREATE INDEX IF NOT EXISTS idx_bridge_artist_genres_artist ON bridge_artist_genres(artist_id) {ts_idx};"),
                ("dim_playlists", f"ALTER TABLE dim_playlists ADD PRIMARY KEY (id) {ts_pk};"),
                ("fact_playlist_tracks", f"CREATE INDEX IF NOT EXISTS idx_fact_playlist_tracks_playlist ON fact_playlist_tracks(playlist_id) {ts_idx};"),
                ("fact_playlist_tracks", f"CREATE INDEX IF NOT EXISTS idx_fact_playlist_tracks_track ON fact_playlist_tracks(track_id) {ts_idx};"),
            ]

            for tbl, stmt in ddl_plan:
                if tbl in loaded_tables:
                    t0 = time.time()
                    try:
                        cur.execute(stmt)
                        print(f"  -> {stmt} ({time.time() - t0:.1f}s)", flush=True)
                    except Exception as exc:
                        print(f"  -> [WARN] Skipped '{stmt}': {exc}", flush=True)

            cur.execute("ANALYZE;")
    print("[PostgreSQL] Post-load optimization complete.", flush=True)


def run_etl(args: argparse.Namespace) -> None:
    spark = build_spark_session(args)
    has_external_space = ensure_postgres_tablespace(args)
    args.existing_tables = set() if args.overwrite else get_existing_tables(args)
    if args.existing_tables:
        print(f"[INFO] Found {len(args.existing_tables)} existing table(s) (will skip because --overwrite is False).", flush=True)
    loaded_tables: set[str] = set()

    # 1. Core 10 Star Schema Tables (used by dev, works_covers, and full)
    df_markets = spark.read.parquet(resolve_input_uri("markets", args))
    dim_markets = df_markets.select(
        generate_uuid_from_rowid("rowid").alias("id"),
        col("available_markets").alias("spotify_available_markets"),
    )
    write_table(dim_markets, "dim_markets", loaded_tables, args, has_external_space)

    df_artists = spark.read.parquet(resolve_input_uri("artists", args))
    dim_artists = df_artists.select(
        generate_uuid_from_rowid("rowid").alias("id"),
        col("id").alias("spotify_id"),
        col("fetched_at").cast("long").alias("spotify_fetched_at"),
        col("name").alias("spotify_name"),
        col("followers_total").cast("long").alias("spotify_followers_total"),
        col("popularity").cast("integer").alias("spotify_popularity"),
    )
    write_table(dim_artists, "dim_artists", loaded_tables, args, has_external_space)

    df_albums = spark.read.parquet(resolve_input_uri("albums", args))
    dim_albums = df_albums.select(
        generate_uuid_from_rowid("rowid").alias("id"),
        col("id").alias("spotify_id"),
        col("fetched_at").cast("long").alias("spotify_fetched_at"),
        col("name").alias("spotify_name"),
        col("album_type").alias("spotify_album_type"),
        generate_uuid_from_rowid("available_markets_rowid").alias("spotify_available_markets_id"),
        col("external_id_upc").alias("spotify_upc"),
        col("copyright_c").alias("spotify_copyright_c"),
        col("copyright_p").alias("spotify_copyright_p"),
        col("label").alias("spotify_label"),
        col("popularity").cast("integer").alias("spotify_popularity"),
        col("release_date").alias("spotify_release_date"),
        col("release_date_precision").alias("spotify_release_date_precision"),
        col("total_tracks").cast("integer").alias("spotify_total_tracks"),
        col("external_id_amgid").alias("spotify_amgid"),
    )
    write_table(dim_albums, "dim_albums", loaded_tables, args, has_external_space)

    df_tracks = spark.read.parquet(resolve_input_uri("tracks", args))
    dim_tracks = df_tracks.select(
        generate_uuid_from_rowid("rowid").alias("id"),
        col("id").alias("spotify_id"),
        col("fetched_at").cast("long").alias("spotify_fetched_at"),
        col("name").alias("spotify_name"),
        col("preview_url").alias("spotify_preview_url"),
        generate_uuid_from_rowid("album_rowid").alias("album_id"),
        col("track_number").cast("integer").alias("spotify_track_number"),
        upper(trim(col("external_id_isrc"))).alias("spotify_isrc"),
        col("popularity").cast("integer").alias("spotify_popularity"),
        generate_uuid_from_rowid("available_markets_rowid").alias("spotify_available_markets_id"),
        col("disc_number").cast("integer").alias("spotify_disc_number"),
        col("duration_ms").cast("long").alias("spotify_duration_ms"),
        col("explicit").cast("boolean").alias("spotify_explicit"),
    )
    write_table(dim_tracks, "dim_tracks", loaded_tables, args, has_external_space)

    tracks_lookup = df_tracks.select(col("id"), col("rowid").alias("track_rowid"))

    df_audio = spark.read.parquet(resolve_input_uri("audio", args))
    df_audio_joined = df_audio.join(tracks_lookup, df_audio.track_id == tracks_lookup.id, "inner")
    fact_track_audio_features = df_audio_joined.select(
        generate_uuid_from_rowid("rowid").alias("id"),
        generate_uuid_from_rowid("track_rowid").alias("track_id"),
        col("fetched_at").cast("long").alias("spotify_fetched_at"),
        col("null_response").cast("boolean").alias("spotify_null_response"),
        col("duration_ms").cast("long").alias("spotify_duration_ms"),
        col("time_signature").cast("integer").alias("spotify_time_signature"),
        col("tempo").cast("double").alias("spotify_tempo"),
        col("key").cast("integer").alias("spotify_key"),
        col("mode").cast("integer").alias("spotify_mode"),
        col("danceability").cast("double").alias("spotify_danceability"),
        col("energy").cast("double").alias("spotify_energy"),
        col("loudness").cast("double").alias("spotify_loudness"),
        col("speechiness").cast("double").alias("spotify_speechiness"),
        col("acousticness").cast("double").alias("spotify_acousticness"),
        col("instrumentalness").cast("double").alias("spotify_instrumentalness"),
        col("liveness").cast("double").alias("spotify_liveness"),
        col("valence").cast("double").alias("spotify_valence"),
    )
    write_table(fact_track_audio_features, "fact_track_audio_features", loaded_tables, args, has_external_space)

    df_track_artists = spark.read.parquet(resolve_input_uri("track_artists", args))
    bridge_track_artists = df_track_artists.select(
        generate_uuid_from_rowid("track_rowid").alias("track_id"),
        generate_uuid_from_rowid("artist_rowid").alias("artist_id"),
    )
    write_table(bridge_track_artists, "bridge_track_artists", loaded_tables, args, has_external_space)

    df_artist_albums = spark.read.parquet(resolve_input_uri("artist_albums", args))
    bridge_artist_albums = df_artist_albums.select(
        generate_uuid_from_rowid("artist_rowid").alias("artist_id"),
        generate_uuid_from_rowid("album_rowid").alias("album_id"),
        col("is_appears_on").cast("boolean").alias("spotify_is_appears_on"),
        col("is_implicit_appears_on").cast("boolean").alias("spotify_is_implicit_appears_on"),
        col("index_in_album").cast("integer").alias("spotify_index_in_album"),
    )
    write_table(bridge_artist_albums, "bridge_artist_albums", loaded_tables, args, has_external_space)

    df_artist_genres = spark.read.parquet(resolve_input_uri("artist_genres", args))
    bridge_artist_genres = df_artist_genres.select(
        generate_uuid_from_rowid("artist_rowid").alias("artist_id"),
        col("genre").alias("spotify_genre"),
    )
    write_table(bridge_artist_genres, "bridge_artist_genres", loaded_tables, args, has_external_space)

    df_artist_images = spark.read.parquet(resolve_input_uri("artist_images", args))
    sat_artist_images = df_artist_images.select(
        generate_uuid_from_rowid("artist_rowid").alias("artist_id"),
        col("width").cast("integer").alias("spotify_width"),
        col("height").cast("integer").alias("spotify_height"),
        col("url").alias("spotify_url"),
    )
    write_table(sat_artist_images, "sat_artist_images", loaded_tables, args, has_external_space)

    df_album_images = spark.read.parquet(resolve_input_uri("album_images", args))
    sat_album_images = df_album_images.select(
        generate_uuid_from_rowid("album_rowid").alias("album_id"),
        col("width").cast("integer").alias("spotify_width"),
        col("height").cast("integer").alias("spotify_height"),
        col("url").alias("spotify_url"),
    )
    write_table(sat_album_images, "sat_album_images", loaded_tables, args, has_external_space)

    # 2. Extended Tables (track_files & artist_redirects — included in 'dev' if present and in 'full')
    if args.dataset_tier in ("dev", "works_covers", "full"):
        try:
            df_redirects = spark.read.option("multiLine", "true").json(resolve_input_uri("redirects", args))
            dim_artist_redirects = df_redirects.filter(col("from_id").isNotNull() & col("to_id").isNotNull()).select(
                col("from_id").alias("spotify_from_id"),
                col("to_id").alias("spotify_to_id"),
            )
            write_table(dim_artist_redirects, "dim_artist_redirects", loaded_tables, args, has_external_space)
        except Exception as exc:
            print(f"[WARN] Skipping dim_artist_redirects: {exc}", flush=True)

        try:
            should_skip_files = (
                "fact_track_files" in args.skip_tables
                or (not args.overwrite and "fact_track_files" in args.existing_tables)
            )
            if should_skip_files:
                print("[SKIP] fact_track_files (already exists or in --skip-tables)", flush=True)
            else:
                df_track_files = spark.read.parquet(resolve_input_uri("track_files", args))
                df_files_joined = df_track_files.join(tracks_lookup, df_track_files.track_id == tracks_lookup.id, "inner")
                fact_track_files = df_files_joined.select(
                    generate_uuid_from_rowid("rowid").alias("id"),
                    generate_uuid_from_rowid("track_rowid").alias("track_id"),
                    col("track_id").alias("spotify_track_id"),
                    col("filename").alias("spotify_filename"),
                    col("reencoded_kbit_vbr").cast("integer").alias("spotify_reencoded_kbit_vbr"),
                    col("fetched_at").cast("long").alias("spotify_fetched_at"),
                    col("session_country").alias("spotify_session_country"),
                    col("sha256_original").alias("spotify_sha256_original"),
                    col("sha256_with_embedded_meta").alias("spotify_sha256_with_embedded_meta"),
                    col("status").alias("spotify_status"),
                    col("isrc_has_download").cast("boolean").alias("spotify_isrc_has_download"),
                    col("track_popularity").cast("integer").alias("spotify_track_popularity"),
                    col("secondary_priority").cast("double").alias("spotify_secondary_priority"),
                    col("prefixed_ogg_packet").cast("binary").alias("spotify_prefixed_ogg_packet"),
                    col("alternatives").alias("spotify_alternatives"),
                    col("file_id_ogg_vorbis_96").alias("spotify_file_id_ogg_vorbis_96"),
                    col("file_id_ogg_vorbis_160").alias("spotify_file_id_ogg_vorbis_160"),
                    col("file_id_ogg_vorbis_320").alias("spotify_file_id_ogg_vorbis_320"),
                    col("file_id_aac_24").alias("spotify_file_id_aac_24"),
                    col("language_of_performance").alias("spotify_language_of_performance"),
                    col("artist_roles").alias("spotify_artist_roles"),
                    col("has_lyrics").cast("boolean").alias("spotify_has_lyrics"),
                    col("licensor").alias("spotify_licensor"),
                    col("original_title").alias("spotify_original_title"),
                    col("version_title").alias("spotify_version_title"),
                    col("file_id_mp3_96").alias("spotify_file_id_mp3_96"),
                    col("content_ratings").alias("spotify_content_ratings"),
                    col("filesize_bytes").cast("long").alias("spotify_filesize_bytes"),
                )
                write_table(fact_track_files, "fact_track_files", loaded_tables, args, has_external_space)
        except Exception as exc:
            print(f"[WARN] Skipping fact_track_files: {exc}", flush=True)

    # 3. Optional Playlist Tables (~1.7B rows)
    if args.include_playlists and args.dataset_tier in ("dev", "full"):
        df_playlists = spark.read.parquet(resolve_input_uri("playlists", args))
        dim_playlists = df_playlists.select(
            generate_uuid_from_rowid("rowid").alias("id"),
            col("id").alias("spotify_id"),
            col("snapshot_id").alias("spotify_snapshot_id"),
            col("fetched_at").cast("long").alias("spotify_fetched_at"),
            col("name").alias("spotify_name"),
            col("description").alias("spotify_description"),
            col("collaborative").cast("boolean").alias("spotify_collaborative"),
            col("public").cast("boolean").alias("spotify_public"),
            col("primary_color").alias("spotify_primary_color"),
            col("owner_id").alias("spotify_owner_id"),
            col("owner_display_name").alias("spotify_owner_display_name"),
            col("followers_total").cast("long").alias("spotify_followers_total"),
            col("tracks_total").cast("long").alias("spotify_tracks_total"),
        )
        write_table(dim_playlists, "dim_playlists", loaded_tables, args, has_external_space)

        df_playlist_images = spark.read.parquet(resolve_input_uri("playlist_images", args))
        sat_playlist_images = df_playlist_images.select(
            generate_uuid_from_rowid("playlist_rowid").alias("playlist_id"),
            col("width").cast("integer").alias("spotify_width"),
            col("height").cast("integer").alias("spotify_height"),
            col("url").alias("spotify_url"),
        )
        write_table(sat_playlist_images, "sat_playlist_images", loaded_tables, args, has_external_space)

        df_playlist_tracks = spark.read.parquet(resolve_input_uri("playlist_tracks", args))
        fact_playlist_tracks = df_playlist_tracks.select(
            generate_uuid_from_rowid("playlist_rowid").alias("playlist_id"),
            col("position").cast("integer").alias("spotify_position"),
            col("is_episode").cast("boolean").alias("spotify_is_episode"),
            generate_uuid_from_rowid("track_rowid").alias("track_id"),
            col("id_if_not_in_tracks_table").alias("spotify_id_if_not_in_tracks_table"),
            col("added_at").cast("long").alias("spotify_added_at"),
            col("added_by_id").alias("spotify_added_by_id"),
            col("primary_color").alias("spotify_primary_color"),
            col("video_thumbnail_url").alias("spotify_video_thumbnail_url"),
            col("is_local").cast("boolean").alias("spotify_is_local"),
            col("name_if_is_local").alias("spotify_name_if_is_local"),
            col("uri_if_is_local").alias("spotify_uri_if_is_local"),
            col("album_name_if_is_local").alias("spotify_album_name_if_is_local"),
            col("artists_name_if_is_local").alias("spotify_artists_name_if_is_local"),
            col("duration_ms_if_is_local").cast("long").alias("spotify_duration_ms_if_is_local"),
        )
        write_table(fact_playlist_tracks, "fact_playlist_tracks", loaded_tables, args, has_external_space)

    spark.stop()
    print("Spark JVM stopped.", flush=True)

    if args.backend == "postgres" and loaded_tables and not args.skip_post_sql:
        optimize_postgres_storage_and_indexes(loaded_tables, args, has_external_space)

    print(f"ETL completed ({len(loaded_tables)} tables loaded).", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Unified Spotify PySpark Star Schema ETL (BigQuery & PostgreSQL).")
    parser.add_argument("--backend", choices=["bigquery", "postgres"], default="bigquery")
    parser.add_argument("--dataset-tier", choices=["dev", "works_covers", "full"], default="works_covers")
    parser.add_argument("--include-playlists", action="store_true", default=False)
    parser.add_argument("--skip-tables", default=os.getenv("SKIP_TABLES", ""))
    parser.add_argument("--spark-master", default=os.getenv("SPARK_MASTER", "local[2]"))
    parser.add_argument("--spark-driver-memory", default=os.getenv("SPARK_DRIVER_MEMORY", "2560m"))
    parser.add_argument("--spark-temp-dir", default=os.getenv("SPARK_TEMP_DIR", ""))
    # BigQuery / GCS
    parser.add_argument("--project-id", default=os.getenv("GCP_PROJECT_ID", "spotify-mb-works-covers"))
    parser.add_argument("--gcs-bucket", default=os.getenv("GCS_BUCKET_NAME", "spotify-datalake-spotify-mb-works-covers"))
    parser.add_argument("--bq-dataset", default=os.getenv("BQ_DATASET", "spotify_data_raw"))
    # PostgreSQL / Local
    parser.add_argument("--local-data-path", default=os.getenv("LOCAL_DATA_PATH", "/data"))
    parser.add_argument("--pg-write-partitions", type=int, default=1)
    parser.add_argument("--use-external-tablespace", action="store_true", default=False)
    parser.add_argument("--external-tablespace-dir", default=os.getenv("EXTERNAL_TABLESPACE_DIR", ""))
    parser.add_argument("--skip-post-sql", action="store_true", default=False)
    parser.add_argument("--pg-host", default=os.getenv("POSTGRES_HOST", "localhost"))
    parser.add_argument("--pg-port", default=os.getenv("POSTGRES_PORT", "5432"))
    parser.add_argument("--pg-db", default=os.getenv("POSTGRES_DB", "spotify_db"))
    parser.add_argument("--pg-user", default=os.getenv("POSTGRES_USER", "root"))
    parser.add_argument("--pg-password", default=os.getenv("POSTGRES_PASSWORD", "root"))
    parser.add_argument("--overwrite", action="store_true", default=False, help="Overwrite existing tables in destination (default: skip tables that already exist).",)
    args = parser.parse_args()

    args.skip_tables = {t.strip() for t in args.skip_tables.split(",") if t.strip()}
    run_etl(args)


if __name__ == "__main__":
    main()