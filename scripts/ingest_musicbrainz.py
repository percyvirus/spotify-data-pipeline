"""
Downloads MetaBrainz fullexport dumps (with automatic resume) and loads the
23 core relational tables into PostgreSQL (schema: musicbrainz_raw) and/or
Google Cloud Storage (Parquet) + BigQuery (dataset: musicbrainz_raw).

Usage:
    uv run scripts/ingest_musicbrainz.py --backend bigquery
    uv run scripts/ingest_musicbrainz.py --backend postgres
    uv run scripts/ingest_musicbrainz.py --backend both --dump-tag 20261128-002205 --skip-download
"""

import argparse
import os
import subprocess
import tarfile
import time
import urllib.request

MB_BASE_URL = "https://data.metabrainz.org/pub/musicbrainz/data/fullexport"

CORE_TABLES = {
    "language",
    "work_type",
    "artist_type",
    "area",
    "artist",
    "artist_credit",
    "artist_credit_name",
    "recording",
    "isrc",
    "work",
    "work_language",
    "iswc",
    "link_type",
    "link_attribute_type",
    "link",
    "link_attribute",
    "l_recording_work",
    "l_artist_recording",
    "l_artist_work",
    "l_recording_url",
    "url",
}

DERIVED_TABLES = {
    "recording_meta",
    "work_meta",
}


def get_postgres_ddl(schema: str) -> str:
    return f"""
DROP SCHEMA IF EXISTS {schema} CASCADE;
CREATE SCHEMA {schema};
SET search_path TO {schema};

CREATE UNLOGGED TABLE language (
    id INTEGER NOT NULL,
    iso_code_2t CHAR(3),
    iso_code_2b CHAR(3),
    iso_code_1 CHAR(2),
    name VARCHAR(100) NOT NULL,
    frequency INTEGER NOT NULL DEFAULT 0,
    iso_code_3 CHAR(3)
);

CREATE UNLOGGED TABLE work_type (
    id INTEGER NOT NULL,
    name VARCHAR(255) NOT NULL,
    parent INTEGER,
    child_order INTEGER NOT NULL DEFAULT 0,
    description TEXT,
    gid UUID NOT NULL
);

CREATE UNLOGGED TABLE artist_type (
    id INTEGER NOT NULL,
    name VARCHAR(255) NOT NULL,
    parent INTEGER,
    child_order INTEGER NOT NULL DEFAULT 0,
    description TEXT,
    gid UUID NOT NULL
);

CREATE UNLOGGED TABLE area (
    id INTEGER NOT NULL,
    gid UUID NOT NULL,
    name VARCHAR NOT NULL,
    type INTEGER,
    edits_pending INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ,
    begin_date_year SMALLINT,
    begin_date_month SMALLINT,
    begin_date_day SMALLINT,
    end_date_year SMALLINT,
    end_date_month SMALLINT,
    end_date_day SMALLINT,
    ended BOOLEAN NOT NULL DEFAULT FALSE,
    comment VARCHAR(255) NOT NULL DEFAULT ''
);

CREATE UNLOGGED TABLE artist (
    id INTEGER NOT NULL,
    gid UUID NOT NULL,
    name VARCHAR NOT NULL,
    sort_name VARCHAR NOT NULL,
    begin_date_year SMALLINT,
    begin_date_month SMALLINT,
    begin_date_day SMALLINT,
    end_date_year SMALLINT,
    end_date_month SMALLINT,
    end_date_day SMALLINT,
    type INTEGER,
    area INTEGER,
    gender INTEGER,
    comment VARCHAR(255) NOT NULL DEFAULT '',
    edits_pending INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ,
    ended BOOLEAN NOT NULL DEFAULT FALSE,
    begin_area INTEGER,
    end_area INTEGER
);

CREATE UNLOGGED TABLE artist_credit (
    id INTEGER NOT NULL,
    name VARCHAR NOT NULL,
    artist_count SMALLINT NOT NULL,
    ref_count INTEGER DEFAULT 0,
    created TIMESTAMPTZ,
    edits_pending INTEGER NOT NULL DEFAULT 0,
    gid UUID NOT NULL
);

CREATE UNLOGGED TABLE artist_credit_name (
    artist_credit INTEGER NOT NULL,
    position SMALLINT NOT NULL,
    artist INTEGER NOT NULL,
    name VARCHAR NOT NULL,
    join_phrase TEXT NOT NULL DEFAULT ''
);

CREATE UNLOGGED TABLE recording (
    id INTEGER NOT NULL,
    gid UUID NOT NULL,
    name VARCHAR NOT NULL,
    artist_credit INTEGER NOT NULL,
    length INTEGER,
    comment VARCHAR(255) NOT NULL DEFAULT '',
    edits_pending INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ,
    video BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNLOGGED TABLE isrc (
    id INTEGER NOT NULL,
    recording INTEGER NOT NULL,
    isrc CHAR(12) NOT NULL,
    edits_pending INTEGER NOT NULL DEFAULT 0,
    created TIMESTAMPTZ
);

CREATE UNLOGGED TABLE work (
    id INTEGER NOT NULL,
    gid UUID NOT NULL,
    name VARCHAR NOT NULL,
    type INTEGER,
    comment VARCHAR(255) NOT NULL DEFAULT '',
    edits_pending INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ
);

CREATE UNLOGGED TABLE work_language (
    work INTEGER NOT NULL,
    language INTEGER NOT NULL,
    edits_pending INTEGER NOT NULL DEFAULT 0,
    created TIMESTAMPTZ
);

CREATE UNLOGGED TABLE iswc (
    id INTEGER NOT NULL,
    work INTEGER NOT NULL,
    iswc CHARACTER(15),
    edits_pending INTEGER NOT NULL DEFAULT 0,
    created TIMESTAMPTZ
);

CREATE UNLOGGED TABLE link_type (
    id INTEGER NOT NULL,
    parent INTEGER,
    child_order INTEGER NOT NULL DEFAULT 0,
    gid UUID NOT NULL,
    entity_type0 VARCHAR(50) NOT NULL,
    entity_type1 VARCHAR(50) NOT NULL,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    link_phrase VARCHAR(255) NOT NULL,
    reverse_link_phrase VARCHAR(255) NOT NULL,
    long_link_phrase VARCHAR(255) NOT NULL,
    last_updated TIMESTAMPTZ,
    is_deprecated BOOLEAN NOT NULL DEFAULT FALSE,
    has_dates BOOLEAN NOT NULL DEFAULT TRUE,
    entity0_cardinality SMALLINT NOT NULL DEFAULT 0,
    entity1_cardinality SMALLINT NOT NULL DEFAULT 0
);

CREATE UNLOGGED TABLE link_attribute_type (
    id INTEGER NOT NULL,
    parent INTEGER,
    root INTEGER NOT NULL,
    child_order INTEGER NOT NULL DEFAULT 0,
    gid UUID NOT NULL,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    last_updated TIMESTAMPTZ
);

CREATE UNLOGGED TABLE link (
    id INTEGER NOT NULL,
    link_type INTEGER NOT NULL,
    begin_date_year SMALLINT,
    begin_date_month SMALLINT,
    begin_date_day SMALLINT,
    end_date_year SMALLINT,
    end_date_month SMALLINT,
    end_date_day SMALLINT,
    attribute_count INTEGER NOT NULL DEFAULT 0,
    created TIMESTAMPTZ,
    ended BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNLOGGED TABLE link_attribute (
    link INTEGER NOT NULL,
    attribute_type INTEGER NOT NULL,
    created TIMESTAMPTZ
);

CREATE UNLOGGED TABLE l_recording_work (
    id INTEGER NOT NULL,
    link INTEGER NOT NULL,
    entity0 INTEGER NOT NULL,
    entity1 INTEGER NOT NULL,
    edits_pending INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ,
    link_order INTEGER NOT NULL DEFAULT 0,
    entity0_credit TEXT NOT NULL DEFAULT '',
    entity1_credit TEXT NOT NULL DEFAULT ''
);

CREATE UNLOGGED TABLE l_artist_recording (
    id INTEGER NOT NULL,
    link INTEGER NOT NULL,
    entity0 INTEGER NOT NULL,
    entity1 INTEGER NOT NULL,
    edits_pending INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ,
    link_order INTEGER NOT NULL DEFAULT 0,
    entity0_credit TEXT NOT NULL DEFAULT '',
    entity1_credit TEXT NOT NULL DEFAULT ''
);

CREATE UNLOGGED TABLE l_artist_work (
    id INTEGER NOT NULL,
    link INTEGER NOT NULL,
    entity0 INTEGER NOT NULL,
    entity1 INTEGER NOT NULL,
    edits_pending INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ,
    link_order INTEGER NOT NULL DEFAULT 0,
    entity0_credit TEXT NOT NULL DEFAULT '',
    entity1_credit TEXT NOT NULL DEFAULT ''
);

CREATE UNLOGGED TABLE recording_meta (
    id INTEGER NOT NULL,
    rating SMALLINT,
    rating_count INTEGER
);

CREATE UNLOGGED TABLE work_meta (
    id INTEGER NOT NULL,
    rating SMALLINT,
    rating_count INTEGER
);

CREATE UNLOGGED TABLE url (
    id INTEGER NOT NULL,
    gid UUID NOT NULL,
    url TEXT NOT NULL,
    edits_pending INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ
);

CREATE UNLOGGED TABLE l_recording_url (
    id INTEGER NOT NULL,
    link INTEGER NOT NULL,
    entity0 INTEGER NOT NULL,
    entity1 INTEGER NOT NULL,
    edits_pending INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ,
    link_order INTEGER NOT NULL DEFAULT 0,
    entity0_credit TEXT NOT NULL DEFAULT '',
    entity1_credit TEXT NOT NULL DEFAULT ''
);
"""


def get_postgres_indexes(schema: str) -> str:
    return f"""
SET search_path TO {schema};

ALTER TABLE language ADD PRIMARY KEY (id);
ALTER TABLE work_type ADD PRIMARY KEY (id);
ALTER TABLE artist_type ADD PRIMARY KEY (id);
ALTER TABLE area ADD PRIMARY KEY (id);
ALTER TABLE artist ADD PRIMARY KEY (id);
ALTER TABLE artist_credit ADD PRIMARY KEY (id);
ALTER TABLE recording ADD PRIMARY KEY (id);
ALTER TABLE work ADD PRIMARY KEY (id);
ALTER TABLE link_type ADD PRIMARY KEY (id);
ALTER TABLE link_attribute_type ADD PRIMARY KEY (id);
ALTER TABLE link ADD PRIMARY KEY (id);

CREATE INDEX idx_mb_isrc_code ON isrc(UPPER(TRIM(isrc)));
CREATE INDEX idx_mb_isrc_recording ON isrc(recording);
CREATE INDEX idx_mb_iswc_work ON iswc(work);
CREATE INDEX idx_mb_iswc_code ON iswc(iswc);
CREATE INDEX idx_mb_recording_gid ON recording(gid);
CREATE INDEX idx_mb_recording_ac ON recording(artist_credit);
CREATE INDEX idx_mb_acn_ac ON artist_credit_name(artist_credit);
CREATE INDEX idx_mb_acn_artist ON artist_credit_name(artist);
CREATE INDEX idx_mb_work_gid ON work(gid);
CREATE INDEX idx_mb_work_lang_work ON work_language(work);
CREATE INDEX idx_mb_lrw_rec ON l_recording_work(entity0);
CREATE INDEX idx_mb_lrw_work ON l_recording_work(entity1);
CREATE INDEX idx_mb_lar_rec ON l_artist_recording(entity1);
CREATE INDEX idx_mb_lar_artist ON l_artist_recording(entity0);
CREATE INDEX idx_mb_law_work ON l_artist_work(entity1);
CREATE INDEX idx_mb_law_artist ON l_artist_work(entity0);
CREATE INDEX idx_mb_link_attr_link ON link_attribute(link);

ALTER TABLE url ADD PRIMARY KEY (id);
CREATE INDEX idx_mb_lru_rec ON l_recording_url(entity0);
CREATE INDEX idx_mb_lru_url ON l_recording_url(entity1);

ANALYZE;
"""


def get_arrow_schemas():
    import pyarrow as pa

    return {
        "language": pa.schema([
            ("id", pa.int64()), ("iso_code_2t", pa.string()), ("iso_code_2b", pa.string()),
            ("iso_code_1", pa.string()), ("name", pa.string()), ("frequency", pa.int64()), ("iso_code_3", pa.string()),
        ]),
        "work_type": pa.schema([
            ("id", pa.int64()), ("name", pa.string()), ("parent", pa.int64()),
            ("child_order", pa.int64()), ("description", pa.string()), ("gid", pa.string()),
        ]),
        "artist_type": pa.schema([
            ("id", pa.int64()), ("name", pa.string()), ("parent", pa.int64()),
            ("child_order", pa.int64()), ("description", pa.string()), ("gid", pa.string()),
        ]),
        "area": pa.schema([
            ("id", pa.int64()), ("gid", pa.string()), ("name", pa.string()), ("type", pa.int64()),
            ("edits_pending", pa.int64()), ("last_updated", pa.string()),
            ("begin_date_year", pa.int64()), ("begin_date_month", pa.int64()), ("begin_date_day", pa.int64()),
            ("end_date_year", pa.int64()), ("end_date_month", pa.int64()), ("end_date_day", pa.int64()),
            ("ended", pa.string()), ("comment", pa.string()),
        ]),
        "artist": pa.schema([
            ("id", pa.int64()), ("gid", pa.string()), ("name", pa.string()), ("sort_name", pa.string()),
            ("begin_date_year", pa.int64()), ("begin_date_month", pa.int64()), ("begin_date_day", pa.int64()),
            ("end_date_year", pa.int64()), ("end_date_month", pa.int64()), ("end_date_day", pa.int64()),
            ("type", pa.int64()), ("area", pa.int64()), ("gender", pa.int64()), ("comment", pa.string()),
            ("edits_pending", pa.int64()), ("last_updated", pa.string()), ("ended", pa.string()),
            ("begin_area", pa.int64()), ("end_area", pa.int64()),
        ]),
        "artist_credit": pa.schema([
            ("id", pa.int64()), ("name", pa.string()), ("artist_count", pa.int64()),
            ("ref_count", pa.int64()), ("created", pa.string()), ("edits_pending", pa.int64()), ("gid", pa.string()),
        ]),
        "artist_credit_name": pa.schema([
            ("artist_credit", pa.int64()), ("position", pa.int64()), ("artist", pa.int64()),
            ("name", pa.string()), ("join_phrase", pa.string()),
        ]),
        "recording": pa.schema([
            ("id", pa.int64()), ("gid", pa.string()), ("name", pa.string()), ("artist_credit", pa.int64()),
            ("length", pa.int64()), ("comment", pa.string()), ("edits_pending", pa.int64()),
            ("last_updated", pa.string()), ("video", pa.string()),
        ]),
        "isrc": pa.schema([
            ("id", pa.int64()), ("recording", pa.int64()), ("isrc", pa.string()),
            ("edits_pending", pa.int64()), ("created", pa.string()),
        ]),
        "work": pa.schema([
            ("id", pa.int64()), ("gid", pa.string()), ("name", pa.string()), ("type", pa.int64()),
            ("comment", pa.string()), ("edits_pending", pa.int64()), ("last_updated", pa.string()),
        ]),
        "work_language": pa.schema([
            ("work", pa.int64()), ("language", pa.int64()), ("edits_pending", pa.int64()), ("created", pa.string()),
        ]),
        "iswc": pa.schema([
            ("id", pa.int64()), ("work", pa.int64()), ("iswc", pa.string()),
            ("edits_pending", pa.int64()), ("created", pa.string()),
        ]),
        "link_type": pa.schema([
            ("id", pa.int64()), ("parent", pa.int64()), ("child_order", pa.int64()), ("gid", pa.string()),
            ("entity_type0", pa.string()), ("entity_type1", pa.string()), ("name", pa.string()),
            ("description", pa.string()), ("link_phrase", pa.string()), ("reverse_link_phrase", pa.string()),
            ("long_link_phrase", pa.string()), ("last_updated", pa.string()), ("is_deprecated", pa.string()),
            ("has_dates", pa.string()), ("entity0_cardinality", pa.int64()), ("entity1_cardinality", pa.int64()),
        ]),
        "link_attribute_type": pa.schema([
            ("id", pa.int64()), ("parent", pa.int64()), ("root", pa.int64()), ("child_order", pa.int64()),
            ("gid", pa.string()), ("name", pa.string()), ("description", pa.string()), ("last_updated", pa.string()),
        ]),
        "link": pa.schema([
            ("id", pa.int64()), ("link_type", pa.int64()),
            ("begin_date_year", pa.int64()), ("begin_date_month", pa.int64()), ("begin_date_day", pa.int64()),
            ("end_date_year", pa.int64()), ("end_date_month", pa.int64()), ("end_date_day", pa.int64()),
            ("attribute_count", pa.int64()), ("created", pa.string()), ("ended", pa.string()),
        ]),
        "link_attribute": pa.schema([
            ("link", pa.int64()), ("attribute_type", pa.int64()), ("created", pa.string()),
        ]),
        "l_recording_work": pa.schema([
            ("id", pa.int64()), ("link", pa.int64()), ("entity0", pa.int64()), ("entity1", pa.int64()),
            ("edits_pending", pa.int64()), ("last_updated", pa.string()), ("link_order", pa.int64()),
            ("entity0_credit", pa.string()), ("entity1_credit", pa.string()),
        ]),
        "l_artist_recording": pa.schema([
            ("id", pa.int64()), ("link", pa.int64()), ("entity0", pa.int64()), ("entity1", pa.int64()),
            ("edits_pending", pa.int64()), ("last_updated", pa.string()), ("link_order", pa.int64()),
            ("entity0_credit", pa.string()), ("entity1_credit", pa.string()),
        ]),
        "l_artist_work": pa.schema([
            ("id", pa.int64()), ("link", pa.int64()), ("entity0", pa.int64()), ("entity1", pa.int64()),
            ("edits_pending", pa.int64()), ("last_updated", pa.string()), ("link_order", pa.int64()),
            ("entity0_credit", pa.string()), ("entity1_credit", pa.string()),
        ]),
        "recording_meta": pa.schema([
            ("id", pa.int64()), ("rating", pa.int64()), ("rating_count", pa.int64()),
        ]),
        "work_meta": pa.schema([
            ("id", pa.int64()), ("rating", pa.int64()), ("rating_count", pa.int64()),
        ]),
        "url": pa.schema([
            ("id", pa.int64()), ("gid", pa.string()), ("url", pa.string()),
            ("edits_pending", pa.int64()), ("last_updated", pa.string()),
        ]),
        "l_recording_url": pa.schema([
            ("id", pa.int64()), ("link", pa.int64()), ("entity0", pa.int64()), ("entity1", pa.int64()),
            ("edits_pending", pa.int64()), ("last_updated", pa.string()), ("link_order", pa.int64()),
            ("entity0_credit", pa.string()), ("entity1_credit", pa.string()),
        ]),
    }


def get_latest_dump_tag() -> str:
    with urllib.request.urlopen(f"{MB_BASE_URL}/LATEST", timeout=30) as resp:
        return resp.read().decode("utf-8").strip()


def download_archive_if_needed(url: str, dest_path: str, max_retries: int = 10) -> None:
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    req = urllib.request.Request(url, method="HEAD")
    with urllib.request.urlopen(req, timeout=30) as resp:
        remote_size = int(resp.headers.get("Content-Length", 0))

    if os.path.exists(dest_path) and remote_size > 0 and os.path.getsize(dest_path) == remote_size:
        print(f"[SKIP] {os.path.basename(dest_path)} already cached ({remote_size / (1024**3):.2f} GB).", flush=True)
        return

    print(f"[DOWNLOAD] Fetching {url} ({remote_size / (1024**3):.2f} GB) with automatic resume...", flush=True)
    start_time = time.time()

    for attempt in range(1, max_retries + 1):
        cmd = [
            "curl", "-sS", "-L", "-C", "-",
            "--speed-limit", "10240",
            "--speed-time", "60",
            "--connect-timeout", "30",
            "-o", dest_path,
            url,
        ]
        result = subprocess.run(cmd)
        current_size = os.path.getsize(dest_path) if os.path.exists(dest_path) else 0

        if result.returncode == 0 and (remote_size == 0 or current_size == remote_size):
            elapsed = (time.time() - start_time) / 60
            print(f"[DONE] Downloaded {os.path.basename(dest_path)} in {elapsed:.2f} min.", flush=True)
            return

        print(
            f"[WARN] Attempt {attempt}/{max_retries} interrupted at "
            f"{current_size / (1024**3):.2f} / {remote_size / (1024**3):.2f} GB. Retrying in 10s...",
            flush=True,
        )
        time.sleep(10)

    raise RuntimeError(f"Failed to download {url} after {max_retries} attempts.")


def stream_tar_to_postgres(tar_path: str, target_tables: set[str], schema: str, conn) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] Streaming {os.path.basename(tar_path)} -> PostgreSQL ({schema})...", flush=True)
    with tarfile.open(tar_path, mode="r:bz2") as tf:
        for member in tf:
            if not member.isfile():
                continue
            table_name = os.path.basename(member.name)
            if table_name not in target_tables:
                continue

            start_t = time.time()
            print(f"[{time.strftime('%H:%M:%S')}] COPY {schema}.{table_name}...", flush=True)
            extracted = tf.extractfile(member)
            if extracted is None:
                continue

            with conn.cursor() as cur:
                copy_sql = f"COPY {schema}.{table_name} FROM STDIN WITH (FORMAT text, DELIMITER E'\\t', NULL '\\N')"
                with cur.copy(copy_sql) as copy:
                    while True:
                        block = extracted.read(4 * 1024 * 1024)
                        if not block:
                            break
                        copy.write(block)
            conn.commit()
            print(f"  -> Loaded {schema}.{table_name} in {time.time() - start_t:.1f}s", flush=True)


def run_postgres_load(core_tar: str, derived_tar: str, args: argparse.Namespace) -> None:
    import psycopg

    dsn = (
        f"postgresql://{args.pg_user}:{args.pg_password}"
        f"@{args.pg_host}:{args.pg_port}/{args.pg_db}"
    )
    schema = args.pg_mb_raw_schema

    print(f"[{time.strftime('%H:%M:%S')}] Initializing schema '{schema}' in PostgreSQL ({args.pg_host}:{args.pg_port}/{args.pg_db})...", flush=True)
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(get_postgres_ddl(schema))

    with psycopg.connect(dsn, autocommit=False) as conn:
        stream_tar_to_postgres(core_tar, CORE_TABLES, schema, conn)
        stream_tar_to_postgres(derived_tar, DERIVED_TABLES, schema, conn)

    print(f"[{time.strftime('%H:%M:%S')}] Building primary keys & indexes on '{schema}'...", flush=True)
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(get_postgres_indexes(schema))

    print("[PostgreSQL] MusicBrainz ingestion complete.", flush=True)


def run_bigquery_load(core_tar: str, derived_tar: str, dump_tag: str, args: argparse.Namespace) -> None:
    import pyarrow.csv as pv
    import pyarrow.parquet as pq
    from google.cloud import bigquery, storage

    os.makedirs(args.work_dir, exist_ok=True)
    schemas = get_arrow_schemas()

    gcs_client = storage.Client(project=args.project_id)
    bq_client = bigquery.Client(project=args.project_id, location=args.location)

    dataset_ref = bigquery.Dataset(f"{args.project_id}.{args.bq_mb_dataset}")
    dataset_ref.location = args.location
    bq_client.create_dataset(dataset_ref, exists_ok=True)

    bucket = gcs_client.bucket(args.gcs_bucket)

    for tar_path in (core_tar, derived_tar):
        with tarfile.open(tar_path, mode="r:bz2") as tf:
            for member in tf:
                if not member.isfile():
                    continue
                table_name = os.path.basename(member.name)
                if table_name not in schemas:
                    continue

                t0 = time.time()
                schema = schemas[table_name]
                print(f"[BigQuery] Processing {table_name} -> Parquet -> GCS -> BQ...", flush=True)
                extracted = tf.extractfile(member)
                if extracted is None:
                    continue

                local_pq = os.path.join(args.work_dir, f"{table_name}.parquet")
                read_opts = pv.ReadOptions(column_names=schema.names, block_size=32 * 1024 * 1024)
                parse_opts = pv.ParseOptions(delimiter="\t", quote_char=False, escape_char=False, newlines_in_values=False)
                convert_opts = pv.ConvertOptions(column_types=schema, null_values=["\\N"], strings_can_be_null=True)

                reader = pv.open_csv(extracted, read_options=read_opts, parse_options=parse_opts, convert_options=convert_opts)
                with pq.ParquetWriter(local_pq, schema, compression="snappy") as writer:
                    for batch in reader:
                        writer.write_batch(batch)

                blob_name = f"raw/musicbrainz/{dump_tag}/{table_name}.parquet"
                bucket.blob(blob_name).upload_from_filename(local_pq)
                os.remove(local_pq)

                table_id = f"{args.project_id}.{args.bq_mb_dataset}.{table_name}"
                job_config = bigquery.LoadJobConfig(
                    source_format=bigquery.SourceFormat.PARQUET,
                    write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                )
                load_job = bq_client.load_table_from_uri(
                    f"gs://{args.gcs_bucket}/{blob_name}", table_id, job_config=job_config
                )
                load_job.result()
                print(f"  -> {table_id} loaded ({load_job.output_rows:,} rows) in {time.time() - t0:.1f}s", flush=True)

    print("[BigQuery] MusicBrainz ingestion complete.", flush=True)


def main() -> None:
    skip_default = os.getenv("MB_SKIP_DOWNLOAD", "false").strip().lower() in ("1", "true", "yes")
    parser = argparse.ArgumentParser(description="Ingest MetaBrainz fullexport into PostgreSQL and/or BigQuery.")
    parser.add_argument("--backend", choices=["bigquery", "postgres", "both"], default="bigquery")
    parser.add_argument("--dump-tag", default=os.getenv("MB_DUMP_TAG", ""), help="MetaBrainz folder tag (empty = LATEST)")
    parser.add_argument("--skip-download", action="store_true", default=skip_default)
    parser.add_argument("--download-dir", default=os.getenv("MB_DOWNLOAD_DIR", "./data/musicbrainz_dumps"))
    parser.add_argument("--work-dir", default=os.getenv("MB_WORK_DIR", "/tmp/mb_gcs_parquet"))
    # BigQuery options
    parser.add_argument("--project-id", default=os.getenv("GCP_PROJECT_ID", "spotify-mb-works-covers"))
    parser.add_argument("--gcs-bucket", default=os.getenv("GCS_BUCKET_NAME", "spotify-datalake-spotify-mb-works-covers"))
    parser.add_argument("--bq-mb-dataset", default=os.getenv("BQ_MB_DATASET", "musicbrainz_raw"))
    parser.add_argument("--location", default="EU")
    # PostgreSQL options (single spotify_db instance with musicbrainz_raw schema)
    parser.add_argument("--pg-host", default=os.getenv("POSTGRES_HOST", "localhost"))
    parser.add_argument("--pg-port", default=os.getenv("POSTGRES_PORT", "5432"))
    parser.add_argument("--pg-db", default=os.getenv("POSTGRES_DB", os.getenv("SPOTIFY_POSTGRES_DB", "spotify_db")))
    parser.add_argument("--pg-user", default=os.getenv("POSTGRES_USER", os.getenv("SPOTIFY_POSTGRES_USER", "root")))
    parser.add_argument("--pg-password", default=os.getenv("POSTGRES_PASSWORD", os.getenv("SPOTIFY_POSTGRES_PASSWORD", "root")))
    parser.add_argument("--pg-mb-raw-schema", default=os.getenv("PG_MB_RAW_SCHEMA", "musicbrainz_raw"))
    args = parser.parse_args()

    dump_tag = args.dump_tag.strip() or get_latest_dump_tag()
    print(f"Using MusicBrainz fullexport tag: {dump_tag} (backend={args.backend})", flush=True)

    core_tar = os.path.join(args.download_dir, dump_tag, "mbdump.tar.bz2")
    derived_tar = os.path.join(args.download_dir, dump_tag, "mbdump-derived.tar.bz2")

    if not args.skip_download:
        download_archive_if_needed(f"{MB_BASE_URL}/{dump_tag}/mbdump.tar.bz2", core_tar)
        download_archive_if_needed(f"{MB_BASE_URL}/{dump_tag}/mbdump-derived.tar.bz2", derived_tar)

    if args.backend in ("postgres", "both"):
        run_postgres_load(core_tar, derived_tar, args)

    if args.backend in ("bigquery", "both"):
        run_bigquery_load(core_tar, derived_tar, dump_tag, args)


if __name__ == "__main__":
    main()