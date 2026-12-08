import os
import subprocess
import tarfile
import time
import urllib.request

import pyarrow as pa
import pyarrow.csv as pv
import pyarrow.parquet as pq
from google.cloud import bigquery, storage

MB_BASE_URL = "https://data.metabrainz.org/pub/musicbrainz/data/fullexport"
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "spotify-data-pipeline-513809")
GCS_BUCKET_NAME = os.getenv("GCS_BUCKET_NAME", "spotify-datalake-spotify-data-pipeline-513809")
BQ_MB_DATASET = os.getenv("BQ_MB_DATASET", "musicbrainz_raw")
DOWNLOAD_DIR = os.getenv("MB_DOWNLOAD_DIR", "/app/data/musicbrainz_dumps")
WORK_DIR = os.getenv("MB_WORK_DIR", "/tmp/mb_gcs_parquet")
DUMP_TAG = os.getenv("MB_DUMP_TAG", "").strip()
SKIP_DOWNLOAD = os.getenv("MB_SKIP_DOWNLOAD", "false").strip().lower() in ("1", "true", "yes")

# Explicit PyArrow schemas matching MetaBrainz fullexport TSV columns
TABLE_SCHEMAS: dict[str, pa.Schema] = {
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
}


def get_latest_dump_tag() -> str:
    with urllib.request.urlopen(f"{MB_BASE_URL}/LATEST", timeout=30) as resp:
        return resp.read().decode("utf-8").strip()


def download_archive_if_needed(url: str, dest_path: str, max_retries: int = 10):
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
            "curl",
            "-L",
            "-C", "-",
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


def convert_stream_to_parquet(fileobj, schema: pa.Schema, out_parquet: str):
    # Disable escape_char so PostgreSQL COPY null token '\N' is matched literally by null_values
    read_opts = pv.ReadOptions(column_names=schema.names, block_size=32 * 1024 * 1024)
    parse_opts = pv.ParseOptions(delimiter="\t", quote_char=False, escape_char=False, newlines_in_values=False)
    convert_opts = pv.ConvertOptions(column_types=schema, null_values=["\\N"], strings_can_be_null=True)

    reader = pv.open_csv(fileobj, read_options=read_opts, parse_options=parse_opts, convert_options=convert_opts)
    with pq.ParquetWriter(out_parquet, schema, compression="snappy") as writer:
        for batch in reader:
            writer.write_batch(batch)


def process_tar_to_gcs_and_bq(
    tar_path: str,
    dump_tag: str,
    gcs_client: storage.Client,
    bq_client: bigquery.Client,
):
    bucket = gcs_client.bucket(GCS_BUCKET_NAME)
    with tarfile.open(tar_path, mode="r:bz2") as tf:
        for member in tf:
            if not member.isfile():
                continue
            table_name = os.path.basename(member.name)
            if table_name not in TABLE_SCHEMAS:
                continue

            t0 = time.time()
            print(f"Processing {table_name} -> Parquet -> GCS -> BigQuery...", flush=True)
            extracted = tf.extractfile(member)
            if extracted is None:
                continue

            local_pq = os.path.join(WORK_DIR, f"{table_name}.parquet")
            convert_stream_to_parquet(extracted, TABLE_SCHEMAS[table_name], local_pq)

            blob_name = f"raw/musicbrainz/{dump_tag}/{table_name}.parquet"
            blob = bucket.blob(blob_name)
            blob.upload_from_filename(local_pq)
            os.remove(local_pq)

            table_id = f"{GCP_PROJECT_ID}.{BQ_MB_DATASET}.{table_name}"
            job_config = bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            )
            load_job = bq_client.load_table_from_uri(
                f"gs://{GCS_BUCKET_NAME}/{blob_name}", table_id, job_config=job_config
            )
            load_job.result()
            print(f"  -> {table_id} loaded ({load_job.output_rows:,} rows) in {time.time() - t0:.1f}s", flush=True)


def main():
    os.makedirs(WORK_DIR, exist_ok=True)
    dump_tag = DUMP_TAG or get_latest_dump_tag()
    print(f"MusicBrainz Cloud ETL using dump tag: {dump_tag}", flush=True)

    gcs_client = storage.Client(project=GCP_PROJECT_ID)
    bq_client = bigquery.Client(project=GCP_PROJECT_ID)

    dataset_ref = bigquery.Dataset(f"{GCP_PROJECT_ID}.{BQ_MB_DATASET}")
    dataset_ref.location = "EU"
    bq_client.create_dataset(dataset_ref, exists_ok=True)

    for archive_name in ("mbdump.tar.bz2", "mbdump-derived.tar.bz2"):
        local_tar = os.path.join(DOWNLOAD_DIR, dump_tag, archive_name)
        if not SKIP_DOWNLOAD:
            download_archive_if_needed(f"{MB_BASE_URL}/{dump_tag}/{archive_name}", local_tar)
        process_tar_to_gcs_and_bq(local_tar, dump_tag, gcs_client, bq_client)

    print("MusicBrainz GCS + BigQuery Raw ingestion complete.", flush=True)


if __name__ == "__main__":
    main()