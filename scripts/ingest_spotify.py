"""
Unified Spotify Metadata Ingestion Pipeline (Kaggle -> Local Disk and/or GCS Data Lake).
Downloads Parquet files one-by-one to minimize temporary disk usage, verifies byte sizes
against Kaggle metadata, and skips files that are already synchronized.

Usage:
    uv run scripts/ingest_spotify.py --destination local --dataset-tier works_covers --local-dir ./data/spotify-metadata-by-annas-archive
    uv run scripts/ingest_spotify.py --destination gcs --dataset-tier works_covers
    uv run scripts/ingest_spotify.py --destination both --dataset-tier full
"""

import argparse
import os
import shutil
from kaggle.api.kaggle_api_extended import KaggleApi

KAGGLE_DATASET = "lordpatil/spotify-metadata-by-annas-archive"
DATASET_FOLDER = KAGGLE_DATASET.split("/")[-1]
ALLOWED_EXTENSIONS = (".parquet", ".json")

WORKS_COVERS_ALLOWLIST = {
    "spotify_clean_parquet/artists.parquet",
    "spotify_clean_parquet/artist_genres.parquet",
    "spotify_clean_parquet/artist_images.parquet",
    "spotify_clean_parquet/artist_albums.parquet",
    "spotify_clean_parquet/available_markets.parquet",
    "spotify_clean_parquet/albums.parquet",
    "spotify_clean_parquet/album_images.parquet",
    "spotify_clean_parquet/tracks.parquet",
    "spotify_clean_parquet/track_artists.parquet",
    "spotify_clean_audio_features_parquet/track_audio_features.parquet",
    "spotify_artist_redirects.json",
    "spotify_clean_track_files_parquet/track_files.parquet",
}


def is_allowed_file(filename: str) -> bool:
    basename = os.path.basename(filename)
    if basename.startswith((".", "._")) or basename in (".DS_Store", "Thumbs.db"):
        return False
    return filename.lower().endswith(ALLOWED_EXTENSIONS)


def is_selected_for_tier(rel_path: str, dataset_tier: str) -> bool:
    normalized = rel_path.replace("\\", "/").lstrip("/")
    if dataset_tier == "works_covers":
        return normalized in WORKS_COVERS_ALLOWLIST
    return True


def get_kaggle_state(api: KaggleApi, dataset: str, dataset_tier: str) -> dict[str, int]:
    """Return {rel_path: size_in_bytes} for selected files in Kaggle."""
    state: dict[str, int] = {}
    files = api.dataset_list_files(dataset)
    file_list = getattr(files, "files", files)

    for f in file_list:
        if isinstance(f, dict):
            name = str(f.get("name", ""))
            size = f.get("total_bytes") or f.get("totalBytes") or f.get("size")
        else:
            name = str(getattr(f, "name", ""))
            size = getattr(f, "total_bytes", None) or getattr(f, "totalBytes", None) or getattr(f, "size", None)

        rel_path = name.replace("\\", "/").lstrip("/")
        if not is_allowed_file(rel_path) or not is_selected_for_tier(rel_path, dataset_tier):
            continue
        if size is None:
            raise ValueError(f"Could not determine size for Kaggle file: {rel_path}")
        state[rel_path] = int(size)

    if not state:
        raise RuntimeError(f"Kaggle returned no files for {dataset} (tier={dataset_tier})")
    return state


def get_local_state(base_dir: str) -> dict[str, int]:
    """Return {rel_path: size_in_bytes} for files currently cached in base_dir."""
    state: dict[str, int] = {}
    if not os.path.exists(base_dir):
        return state
    for root, _, files in os.walk(base_dir):
        for f in files:
            if not is_allowed_file(f):
                continue
            full_path = os.path.join(root, f)
            rel_path = os.path.relpath(full_path, base_dir).replace("\\", "/")
            state[rel_path] = os.path.getsize(full_path)
    return state


def get_gcs_state(client, bucket_name: str, prefix: str) -> dict[str, int]:
    """Return {rel_path: size_in_bytes} for files currently in GCS under prefix."""
    state: dict[str, int] = {}
    bucket = client.bucket(bucket_name)
    for blob in bucket.list_blobs(prefix=prefix):
        if is_allowed_file(blob.name) and blob.name.startswith(prefix):
            rel_path = blob.name[len(prefix):]
            state[rel_path] = blob.size
    return state


def download_single_file_from_kaggle(
    api: KaggleApi,
    rel_path: str,
    expected_size: int,
    dest_path: str,
    staging_dir: str,
) -> None:
    """Download one file from Kaggle into staging_dir, unpack if zipped, verify size, and move to dest_path."""
    shutil.rmtree(staging_dir, ignore_errors=True)
    os.makedirs(staging_dir, exist_ok=True)

    print(f"  -> Downloading {rel_path} ({expected_size / (1024**3):.2f} GB)...", flush=True)
    api.dataset_download_file(
        KAGGLE_DATASET,
        file_name=rel_path,
        path=staging_dir,
        force=True,
        quiet=True,
    )

    for entry in os.listdir(staging_dir):
        if entry.endswith(".zip"):
            zip_path = os.path.join(staging_dir, entry)
            print(f"     Unpacking {entry}...", flush=True)
            shutil.unpack_archive(zip_path, staging_dir)
            os.remove(zip_path)

    found_files = []
    for root, _, files in os.walk(staging_dir):
        for f in files:
            if is_allowed_file(f):
                found_files.append(os.path.join(root, f))

    if len(found_files) != 1:
        raise RuntimeError(f"Expected 1 unpacked file for {rel_path}, found {len(found_files)}: {found_files}")

    actual_path = found_files[0]
    actual_size = os.path.getsize(actual_path)
    if actual_size != expected_size:
        raise RuntimeError(f"Size mismatch for {rel_path}: expected={expected_size}, got={actual_size}")

    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    shutil.move(actual_path, dest_path)
    shutil.rmtree(staging_dir, ignore_errors=True)


def upload_to_gcs(client, bucket_name: str, source_path: str, blob_name: str) -> None:
    from google.api_core import retry

    upload_retry = retry.Retry(initial=2.0, maximum=60.0, multiplier=2.0, deadline=600.0)
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name, chunk_size=16 * 1024 * 1024)
    blob.upload_from_filename(source_path, timeout=300, retry=upload_retry)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest Spotify dataset from Kaggle to Local Disk and/or GCS.")
    parser.add_argument("--destination", choices=["local", "gcs", "both"], default="gcs")
    parser.add_argument("--dataset-tier", choices=["works_covers", "full"], default="works_covers")
    parser.add_argument("--local-dir", default=os.getenv("LOCAL_DATA_PATH", "./data/spotify-metadata-by-annas-archive"))
    parser.add_argument("--staging-dir", default="/tmp/spotify_kaggle_staging")
    parser.add_argument("--project-id", default=os.getenv("GCP_PROJECT_ID", "spotify-mb-works-covers"))
    parser.add_argument("--gcs-bucket", default=os.getenv("GCS_BUCKET_NAME", "spotify-datalake-spotify-mb-works-covers"))
    parser.add_argument("--force", "-f", action="store_true", help="Force re-download/re-upload even if sizes match")
    args = parser.parse_args()

    use_local = args.destination in ("local", "both")
    use_gcs = args.destination in ("gcs", "both")

    print(f"Authenticating Kaggle API [destination={args.destination}, tier={args.dataset_tier}]...", flush=True)
    kaggle_api = KaggleApi()
    kaggle_api.authenticate()

    gcs_client = None
    gcs_prefix = f"raw/{DATASET_FOLDER}/"
    if use_gcs:
        from google.cloud import storage

        gcs_client = storage.Client(project=args.project_id)

    kaggle_state = get_kaggle_state(kaggle_api, KAGGLE_DATASET, args.dataset_tier)
    local_state = get_local_state(args.local_dir) if use_local else {}
    gcs_state = get_gcs_state(gcs_client, args.gcs_bucket, gcs_prefix) if use_gcs else {}

    print(f"Target Kaggle files: {len(kaggle_state)}", flush=True)
    if use_local:
        print(f"Cached local files ({args.local_dir}): {len(local_state)}", flush=True)
    if use_gcs:
        print(f"Existing GCS files (gs://{args.gcs_bucket}/{gcs_prefix}): {len(gcs_state)}", flush=True)

    processed = 0
    for rel_path, expected_size in sorted(kaggle_state.items()):
        local_target = (os.path.join(args.local_dir, rel_path) if use_local else os.path.join(f"{args.staging_dir}_out", rel_path))
        local_ok = (not args.force) and (local_state.get(rel_path) == expected_size)
        gcs_ok = (not args.force) and (gcs_state.get(rel_path) == expected_size)

        need_local = use_local and not local_ok
        need_gcs = use_gcs and not gcs_ok

        if not need_local and not need_gcs:
            print(f"[SKIP] {rel_path} already synchronized.", flush=True)
            continue

        # Ensure file is available locally (either already cached on disk or freshly downloaded)
        has_valid_local_copy = os.path.exists(local_target) and os.path.getsize(local_target) == expected_size and not args.force
        if not has_valid_local_copy:
            download_single_file_from_kaggle(kaggle_api, rel_path, expected_size, local_target, args.staging_dir)

        if need_gcs:
            blob_name = f"{gcs_prefix}{rel_path}"
            print(f"     Uploading {rel_path} -> gs://{args.gcs_bucket}/{blob_name}...", flush=True)
            upload_to_gcs(gcs_client, args.gcs_bucket, local_target, blob_name)

        # Clean up ephemeral copy if user only requested GCS
        if not use_local and os.path.exists(local_target):
            os.remove(local_target)

        processed += 1

    shutil.rmtree(args.staging_dir, ignore_errors=True)
    if not use_local:
        shutil.rmtree(f"{args.staging_dir}_out", ignore_errors=True)
    print(f"\nIngestion complete! Synchronized {processed} file(s).", flush=True)

if __name__ == "__main__":
    main()