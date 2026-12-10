# 🎵 Spotify Metadata Data Pipeline (End-to-End Data Engineering)

An end-to-end, containerized **Data Engineering** pipeline designed to ingest, process, model, enrich, and analyze the complete **Spotify Metadata Archive** (~256M tracks, 15.43M artists, 58.6M albums, and 1.7B playlist-track records) combined with relational **MusicBrainz** metadata (41.1M recordings, 6.7M ISRCs, 2.9M works, and 541K ISWCs).

The architecture supports a **multi-track workflow**—a **Local Track** (PostgreSQL 18 + `pgvector`, supporting both a curated dev subset and a memory-tuned full-catalog loader), a **Cloud Production Track** (GCS + BigQuery), and a **MusicBrainz Enrichment Track** (resolving recordings, musical works, cover/live flags, ISWCs, and studio/work credits across both PostgreSQL and BigQuery)—fully orchestrated with **Kestra**, provisioned via **Terraform**, and processed at scale with **Apache Spark (PySpark)**, **PyArrow**, and streaming `psycopg` pipelines.

---

## 📐 Architecture Overview

                           ┌──────────────────────────────────────────┐
                           │   Kaggle / Anna's Archive (256M Tracks)  │
                           └────────────────────┬─────────────────────┘
                                                │
                           (Flow 01 / 07: Incremental Sync via Python)
                                                ▼
                           ┌──────────────────────────────────────────┐
                           │    Google Cloud Storage (Data Lake)      │
                           │    gs://spotify-datalake-.../raw/        │
                           └──────────┬────────────────────┬──────────┘
                                      │                    │
           ┌──────────────────────────┘                    └────────────────────────────┐
           ▼ (Local Track: Flow 02 Local / Local Full)                                  ▼ (Cloud Prod Track: Flow 02 / 07 GCS)
    ┌─────────────────────────────────────────┐                             ┌───────────────────────────────────────────┐
    │   PySpark (Dev Subset or Full Catalog)  │                             │   PySpark 3.5.3 + Hadoop GCS Connector    │
    └────────────────────┬────────────────────┘                             └─────────────────────┬─────────────────────┘
                         ▼                                                                        ▼
    ┌─────────────────────────────────────────┐                             ┌───────────────────────────────────────────┐
    │  PostgreSQL 18: spotify_db (public.*)   │                             │  Google BigQuery: spotify_data_raw        │
    │  • 15 Normalized Tables + PKs & Indexes │                             │  • 15 Full / 10 Core Star Schema Tables   │
    └────────────────────┬────────────────────┘                             └─────────────────────┬─────────────────────┘
                         ▲                                                                        │
                         │ (Flow 06: Streaming ISRC Cross-DB Join)                                │ (Flow 05 & 06 Cloud: BQ)
    ┌────────────────────┴────────────────────┐                                                   ▼
    │  PostgreSQL 18: musicbrainz_db          │                             ┌───────────────────────────────────────────┐
    │  • Flow 05: MusicBrainz Staging Dump    │                             │  Google BigQuery: spotify_data_marts      │
    │  • Enriches mb.* (16.84M Tracks, 1.17M  │                             │  • 13 Core Marts + 3 MusicBrainz Marts   │
    │    Works, 783K Covers, 6.5M Credits)    │                             └─────────────────────┬─────────────────────┘
    └─────────────────────────────────────────┘                                                   │
                                                                                                  ▼
                                                                            ┌───────────────────────────────────────────┐
                                                                            │  Data Studio BI & 9x9 Audio Heatmap       │
                                                                            └───────────────────────────────────────────┘

---

## 🛠️ Tech Stack & Infrastructure

- **Orchestration:** [Kestra v1.1](https://kestra.io/) (Dockerized standalone server with PostgreSQL 18 backend & Docker task runner).
- **Infrastructure as Code (IaC):** [Terraform](https://www.terraform.io/) (Parameterized GCP Storage Bucket with lifecycle policies and BigQuery datasets).
- **Distributed & Streaming Processing:** [Apache Spark / PySpark 3.5.3](https://spark.apache.org/) (Hadoop GCS `2.2.5` & BigQuery `0.35.0` connectors), `PyArrow` streaming TSV-to-Parquet conversion, and Python `psycopg` v3 server-side cursor streaming (`COPY FROM STDIN`).
- **Cloud Data Platform:** Google Cloud Storage (Data Lake) & Google BigQuery (Data Warehouse & Analytical Marts, `EU` multi-region).
- **Local Data Warehouse:** PostgreSQL 18 with [`pgvector`](https://github.com/pgvector/pgvector) (`pgvector/pgvector:pg18`), dedicated `musicbrainz_db` staging service (`postgres:18`), pgAdmin 4, optional multi-disk `TABLESPACE` partitioning (`docker-compose.storage.yml`), and a referentially intact developer dataset subset published on Kaggle.
- **Visualization & Analytics:** Data Studio & Python (`Matplotlib`, `NumPy`, `Pandas`) for 2D log-density correlation matrices.

---

## 📂 Repository Structure

    spotify-data-pipeline/
    ├── assets/
    │   └── audio_features_correlation_matrix.png                    # 9x9 2D Log-Density & Histogram output
    ├── kestra/
    │   └── flows/
    │       ├── main_company.team.00_gcp_kv_setup.yaml               # Centralized GCP & Postgres KV Store configuration
    │       ├── main_company.team.01_spotify_ingest.yaml             # Incremental Kaggle-to-GCS ingestion (byte-size validation)
    │       ├── main_company.team.02_spotify_process_local.yaml      # Local Dev PySpark ETL -> PostgreSQL + PKs/Indexes
    │       ├── main_company.team.02_spotify_process_local_full.yaml # Local Full-Catalog PySpark ETL -> Multi-Disk PostgreSQL
    │       ├── main_company.team.02_spotify_process_gcs.yaml        # Cloud Prod PySpark ETL -> BigQuery Raw (Full 256M catalog)
    │       ├── main_company.team.03_spotify_bigquery_marts.yaml     # Parallel BigQuery Analytical Marts + 9x9 Heatmap
    │       ├── main_company.team.04_spotify_full_pipeline.yaml      # End-to-End Spotify Orchestrator (Subflow chaining)
    │       ├── main_company.team.05_musicbrainz_staging.yaml        # MusicBrainz official dump loader -> local musicbrainz_db
    │       ├── main_company.team.05_musicbrainz_ingest_gcs.yaml     # MusicBrainz TSV-to-Parquet loader -> GCS & BigQuery Raw
    │       ├── main_company.team.06_musicbrainz_enrichment.yaml     # Local Cross-DB ISRC enrichment -> spotify_db (mb.*)
    │       ├── main_company.team.06_musicbrainz_enrichment_bq.yaml  # Cloud BigQuery enrichment & Data Studio Works/Covers Marts
    │       └── main_company.team.07_full_cloud_e2e_pipeline.yaml    # Lightweight E2E Cloud Pipeline (10 core Spotify tables + MusicBrainz)
    ├── scripts/
    │   ├── lib/
    │   │   └── gcs-connector-hadoop3-2.2.5.jar                      # Official Google Cloud Storage connector for Hadoop 3
    │   ├── create_dev_dataset.py                                    # Referential-integrity subset builder (Popularity >= 30)
    │   ├── ingest_to_gcs.py                                         # Idempotent Kaggle-to-GCS sync script ('all' & 'works_covers' modes)
    │   ├── process_data_local.py                                    # Local Dev PySpark Star Schema loader (PostgreSQL)
    │   ├── process_data_local_full.py                               # Memory-tuned full-catalog loader (Local PostgreSQL)
    │   ├── process_data_gcs.py                                      # Distributed PySpark Star Schema loader (BigQuery)
    │   ├── ingest_musicbrainz_staging.py                            # Streams & indexes 21 core MusicBrainz tables into staging DB
    │   ├── ingest_musicbrainz_to_gcs.py                             # Streams MusicBrainz dump to Snappy Parquet in GCS & BigQuery
    │   ├── enrich_spotify_from_musicbrainz.py                       # Streaming cross-DB enrichment (ISRCs, Works, Covers, Credits)
    │   └── plot_audio_correlations.py                               # 9x9 2D Log-Density & Histogram matrix generator
    ├── terraform/
    │   ├── main.tf                                                  # GCS Data Lake & BigQuery dataset provisioning
    │   └── variables.tf                                             # Configurable GCP project, bucket, and region variables
    ├── docker-compose.yml                                           # Portable Kestra, spotify_db, musicbrainz_db & pgAdmin stack
    ├── docker-compose.storage.yml                                   # Optional external disk tablespace bind-mount override
    ├── .env.example                                                 # Environment variable template (copy to .env)
    └── README.md

---

## 🗄️ Data Modeling

### 1. Core Spotify Warehouse Layer (`public.*` / `spotify_data_raw`)
Raw Parquet and JSON files are transformed via PySpark into a **15-table Star Schema** (or a **10-table Core Catalog Schema** when running `PROCESS_MODE=works_covers`, excluding playlists, raw track files, and redirects) using deterministic MD5-based UUIDs derived from source `rowid` keys to guarantee cross-table referential integrity:

- **Dimensions (6):** `dim_tracks`, `dim_albums`, `dim_artists`, `dim_markets` *(plus `dim_playlists`, `dim_artist_redirects` in full mode)*
- **Facts (3):** `fact_track_audio_features` *(plus `fact_track_files`, `fact_playlist_tracks` in full mode)*
- **Bridges (3):** `bridge_track_artists`, `bridge_artist_albums`, `bridge_artist_genres`
- **Satellites (3):** `sat_artist_images`, `sat_album_images` *(plus `sat_playlist_images` in full mode)*

### 2. MusicBrainz Enrichment Layer (`mb.*` in `spotify_db` / `spotify_musicbrainz_enriched`)
Resolved via exact 12-character ISRC matching between `dim_tracks` and MusicBrainz (enriching **16.84M unique Spotify tracks**, **5.61M recordings**, and **1.17M musical works** across the full catalog):

- **`mb.sat_track_musicbrainz` (19.39M rows):** 1:N bridge resolving `track_id` to `recording_mbid` and `work_mbid` (preserving medleys/multi-work recordings), release years (`link_begin_year`), and relationship flags (`is_cover`, `is_live`, `is_partial`, `is_instrumental`, `is_medley`, `is_karaoke`, `is_demo`, `is_acappella`).
- **`mb.bridge_recording_artists`:** Canonical credited recording artists (`artist_mbid`, `position`, `join_phrase`, `artist_type`, `artist_area`).
- **`mb.bridge_recording_credits` (6.53M rows):** Studio, engineering, vocal, and instrument credits (`producer`, `mix`, `mastering`, `recording`, `instrument`, `vocal`, etc.) with instrument/role attribute arrays.
- **`mb.bridge_work_creators` (2.20M rows):** Intellectual work authors (`composer`, `lyricist`, `writer`, `arranger`, `translator`) with relationship qualifiers.
- **`mb.sat_work_iswc` & `mb.sat_work_languages`:** 1:N tables storing all ISWC codes and ISO-639 languages linked to matched musical works.
- **`mb.v_spotify_covers_and_originals`:** Analytical view grouping original recordings and cover versions by `work_mbid` across the Spotify catalog.

### 3. Cloud Analytical Marts Layer (`spotify_data_marts`)
Orchestrated in parallel by Kestra (`03_spotify_bigquery_marts` & `06_musicbrainz_enrichment_bq`), these 16 pre-aggregated tables power sub-second Data Studio dashboards:

| Mart Table | Analytical Purpose & BI Visualization |
| :--- | :--- |
| `mart_tracks_popularity` | Track count distribution across popularity scores (`0–100`) for linear and log-scale plots. |
| `mart_artists_popularity` | Artist count distribution across popularity scores (`0–100`, log scale). |
| `mart_archive_coverage_by_pop` | Preservation coverage breakdown (`Archived`, `ISRC Copy Archived`, `Not Archived`) by popularity. |
| `mart_tracks_duration` | Track length distribution (`5s` buckets for `<10 min`; `1m` buckets up to `5h+` for long tracks). |
| `mart_tracks_content_rating` | Catalog split between `Explicit` and `Clean` tracks. |
| `mart_isrc_duplicates` | Recording duplication frequency (`1` to `100+` track IDs sharing the same ISRC). |
| `mart_upc_duplicates` | Album release duplication frequency (`1` to `N` album IDs sharing the same UPC). |
| `mart_markets_availability` | Top 20 vs. Bottom 20 markets ranked by song availability (`popularity >= 10`). |
| `mart_genres_hierarchy` | Top genres (`>500` artists) classified into 18 macro-genres via regex taxonomy rules. |
| `mart_albums_by_year` | Historical album release volume from `<1970` through `2025`. |
| `mart_albums_track_count` | Distribution of album sizes (`1` track singles up to `50+` track compilations). |
| `mart_key_mode_distribution` | Musical pitch class distribution (`C` through `B`) segmented by modality (`Major` vs. `Minor`). |
| `mart_audio_features_sample` | Stratified 250k random sample feeding the 9x9 audio feature correlation heatmap. |
| `mart_mb_works_summary` | Musical work-level aggregation comparing original recordings vs. cover volume, popularity, language, ISWC, and creators. |
| `mart_mb_work_versions_detail` | Recording-level explorer joining original and cover versions with Spotify audio features for drill-down analysis. |
| `mart_mb_artist_cover_profile` | Artist-level repertoire breakdown measuring total works performed, works covered, original works, and cover ratio (%). |

---

### 📊 Audio Features Correlation Matrix (256M Catalog Sample)

![Audio Features Correlation Matrix](assets/audio_features_correlation_matrix.png)

## 📦 Developer Dataset Subset (Kaggle)

Processing the full 256M-track dataset requires substantial compute and storage. To make local development and testing accessible, **`scripts/create_dev_dataset.py`** extracts a **referentially intact subset** filtering tracks with `popularity >= 30` and top 50,000 playlists, cascading joins across all 15 dimension, fact, bridge, and satellite tables into clean single-file `.parquet` outputs.

- **Kaggle Dev Dataset:** *(https://www.kaggle.com/datasets/percyvirus/annas-archive-spotify-2025-07-metadata-subset/data)*

---

## 🧩 Engineering Challenges & Solutions

1. **PySpark 4.0 / Hadoop 3.4 Compatibility (`NumberFormatException: "64m"`):**
   - *Challenge:* Modern PySpark builds ship with Hadoop 3.4+, whose `core-default.xml` introduces string unit suffixes (`"64m"`) that break older GCS connectors (`gcs-connector-hadoop3-2.2.5.jar`).
   - *Solution:* Pinned `pyspark==3.5.3` inside the Kestra Docker runner and explicitly initialized the Hadoop filesystem layer via `SparkConf` and `SparkContext`.
2. **Keyless GCP Authentication (`constraints/iam.disableServiceAccountKeyCreation`):**
   - *Challenge:* Organization security policies blocked exporting static Service Account JSON keys.
   - *Solution:* Configured user Application Default Credentials (`gcloud auth application-default login`), mounted `~/.config/gcloud` read-only into Kestra's Docker containers, and explicitly injected `project` and `parentProject` options into the Spark BigQuery connector.
3. **Container Memory Tuning at Scale (OOM Prevention):**
   - *Challenge:* Running `local[*]` with redundant `.dropDuplicates(["id"])` shuffles across 256M rows triggered Docker's Linux OOM killer (`Py4JNetworkError: Answer from Java side is empty`).
   - *Solution:* Constrained concurrency to `local[2]`, calibrated `spark.driver.memory=5g` (`spark.driver.memoryOverhead=1g`, `spark.memory.fraction=0.5`, `-XX:+UseG1GC`), increased `spark.sql.shuffle.partitions=256`, and removed redundant `.dropDuplicates(["id"])` calls on tables whose primary key (`MD5(rowid)`) is already unique at the source.
4. **Resumable Chunked GCS Uploads for Multi-Gigabyte Parquet Files:**
   - *Challenge:* Single-stream HTTP uploads of large Parquet files (`13–22 GB`) were vulnerable to transient socket resets.
   - *Solution:* Configured `16 MB` resumable chunks (`chunk_size=16 * 1024 * 1024`) with exponential backoff retries (`google.api_core.retry.Retry`) and per-file streaming cleanup in `scripts/ingest_to_gcs.py`.
5. **Memory-Constrained Local Full-Catalog Deployment & Multi-Disk Tablespaces:**
   - *Challenge:* Ingesting and indexing 326+ GB of core catalog data (excluding 1.7B playlist rows) on local hardware with 8 GB RAM and limited primary SSD space caused Linux OOM kills during wide JDBC writes (`dim_albums`) and risked primary disk exhaustion during B-tree index creation.
   - *Solution:* Tuned PySpark for low-memory execution (`spark.driver.memory=2048m`, `coalesce(1)`, `batchsize=10000`, `-XX:+UseG1GC`), explicitly stopped the JVM prior to DDL execution, and architected a PostgreSQL `TABLESPACE` split (`pg_default` on primary SSD for low-latency track/ISRC/vector lookups; `external_space` on an external drive via `docker-compose.storage.yml` for secondary album, image, and MusicBrainz enrichment metadata).
6. **Cross-Database Streaming & Deferred Indexing for 256M-Track MusicBrainz Enrichment:**
   - *Challenge:* Fetching 256M ISRCs into client memory exhausted application RAM, while maintaining 13 B-tree/unique indexes active during `COPY` onto secondary storage saturated random IOPS (`DataFileRead` bottlenecks).
   - *Solution:* Implemented server-side named cursors (`itersize=50,000`–`100,000`) streaming directly into `COPY ... FROM STDIN` with constant `<50 MB` Python memory footprint, and deferred all index/primary-key builds until after bulk data loading, cutting full-catalog enrichment from >12 hours to under 1 hour.

---

## 🚀 Getting Started

### Prerequisites
- Docker & Docker Compose *(allocate at least 10–12 GB RAM in Docker Desktop for full-catalog PySpark jobs)*
- Python (`>= 3.10`) & [`uv`](https://docs.astral.sh/uv/) (for local PySpark execution and dependency management)
- **Java Runtime / JDK (`11` or `17`)** (required by Apache Spark / PySpark JVM; e.g., `sudo apt install -y openjdk-17-jre-headless`)
- Terraform (`>= 1.5`) *(for Cloud Prod Track)*
- Google Cloud SDK (`gcloud`) *(for Cloud Prod Track)*
- Kaggle API token (`KAGGLE_API_TOKEN`)

### 1. Configure Credentials & Environment Variables (`.env`)

1. **Create your local `.env` file** from the template (`.env` is gitignored so your credentials stay private):
   ```bash
   cp .env.example .env
   ```
   Fill in the variables inside `.env`:
   - `GCP_PROJECT_ID`: Your Google Cloud project ID (e.g., `spotify-mb-works-covers`).
   - `GCS_BUCKET_NAME`: Globally unique GCS bucket name for the Data Lake (e.g., `spotify-datalake-spotify-mb-works-covers`).
   - `SPOTIFY_TABLESPACE`: Leave empty for standard single-disk setups, or set to `external_space` when using multi-disk PostgreSQL storage.
   - `KAGGLE_API_TOKEN`: Your Kaggle API token generated from *Kaggle -> Settings -> API -> Create New Token*.

2. **Authenticate Google Cloud Application Default Credentials (ADC)** *(required for Cloud Track)*:
   ```bash
   gcloud auth login
   gcloud config set project <YOUR_GCP_PROJECT_ID>
   gcloud auth application-default login
   gcloud auth application-default set-quota-project <YOUR_GCP_PROJECT_ID>
   gcloud services enable storage.googleapis.com bigquery.googleapis.com
   ```
   *(Docker Compose mounts `~/.config/gcloud` read-only into Kestra task containers so no static Service Account JSON keys are needed).*

### 2. Provision Cloud Infrastructure *(Optional — Cloud Prod Track)*

    cd terraform
    terraform init
    terraform workspace new works-covers  # Isolate state per GCP project
    terraform apply \
      -var="project=<YOUR_GCP_PROJECT_ID>" \
      -var="gcs_bucket_name=<YOUR_GCS_BUCKET_NAME>"

### 3. Start Kestra & PostgreSQL Services

For standard local deployments:

    docker compose --profile musicbrainz up -d

For local full-catalog deployments using an external storage tablespace (`/mnt/local_storage/pg_external_tablespace`):

    docker compose -f docker-compose.yml -f docker-compose.storage.yml --profile musicbrainz up -d

Access Kestra UI at `http://localhost:8080` (`admin@kestra.io` / `Admin1234!`) and pgAdmin at `http://localhost:8085`.

### 4. Run the Pipeline
1. **Initialize KV Store:** Update `GCP_PROJECT_ID` and `GCS_BUCKET_NAME` in **`00_gcp_kv_setup`** (`company.team` namespace) and execute it in Kestra.
2. **Cloud End-to-End Track — Works & Covers (`07_full_cloud_e2e_pipeline`):**
   - Execute **`07_full_cloud_e2e_pipeline`** to ingest the 10 core Spotify catalog Parquet tables (`INGEST_MODE=works_covers`, skipping 1.7B playlist rows and raw audio files), load them into `spotify_data_raw`, ingest MetaBrainz fullexport dumps into `musicbrainz_raw` (`05_musicbrainz_ingest_gcs`), and materialize `spotify_musicbrainz_enriched` plus the 3 Data Studio marts (`06_musicbrainz_enrichment_bq`).
3. **Full Cloud Track — All 15 Spotify Tables & 13 Core Marts (`04_spotify_full_pipeline`):**
   - Execute **`04_spotify_full_pipeline`** (toggling `run_ingestion` and `run_pyspark_etl` as needed) to load the complete 15-table Spotify Star Schema, build all 13 core analytical marts, and generate `assets/audio_features_correlation_matrix.png`.
4. **Local Track (`spotify_db` + `musicbrainz_db`):**
   - **Local Dev Subset:** Download the Kaggle dev subset and run **`02_spotify_process_local`** to populate PostgreSQL with primary keys and foreign-key indexes.
   - **Local Full-Catalog (100% Core Catalog):** Place the full Parquet archive under `/mnt/local_storage/datasets/spotify-metadata-by-annas-archive`, optionally prepare `/mnt/local_storage/pg_external_tablespace` (`chown 999:999`), and run via Kestra (**`02_spotify_process_local_full`**) or CLI:
     ```bash
     uv sync
     nohup uv run python scripts/process_data_local_full.py > ingest_local_full.log 2>&1 &
     ```
   - **Local MusicBrainz Enrichment:** Run **`05_musicbrainz_staging`** followed by **`06_musicbrainz_enrichment`** (setting `spotify_tablespace: external_space` if using multi-disk storage) to populate the `mb.*` schema in `spotify_db`.