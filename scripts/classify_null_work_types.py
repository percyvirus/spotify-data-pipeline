"""
Hybrid classifier for NULL work_type in mart_mb_works_summary:
1. Deterministic + audio-feature filter for Spoken / Audiobooks.
2. Multimodal Song vs Classical classifier using:
   - Multilingual Sentence-BERT embeddings (work_title | original_artists | composers)
   - Character n-gram TF-IDF on work_title (captures op., BWV, K., L., Roman numerals, etc.)
   - Aggregated Spotify audio features (instrumentalness, acousticness, speechiness, energy, duration)
   - MusicBrainz recording credit role flags (conductor/orchestra, classical strings/piano, pop band)

Usage:
    uv run --extra ml scripts/classify_null_work_types.py
"""

import numpy as np
import pandas as pd
from google.cloud import bigquery
from scipy.sparse import csr_matrix, hstack
from sentence_transformers import SentenceTransformer
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import classification_report
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler

PROJECT_ID = "spotify-mb-works-covers"
WORKS_TABLE = f"{PROJECT_ID}.spotify_data_marts.mart_mb_works_summary"
VERSIONS_TABLE = f"{PROJECT_ID}.spotify_data_marts.mart_mb_work_versions_detail"
CREDITS_TABLE = f"{PROJECT_ID}.spotify_data_marts.mart_mb_recording_credits"
AUDIO_TABLE = f"{PROJECT_ID}.spotify_data_raw.fact_track_audio_features"
DEST_TABLE = f"{PROJECT_ID}.spotify_data_marts.mart_mb_work_type_predictions"

MODEL_NAME = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"

SPOKEN_REGEX = r"(gelesen|erzählt|read by|narrated by|audiobook|hörbuch|kapitel\s*\d|chapter\s*\d)"

AUDIO_NUM_COLS = [
    "avg_instrumentalness",
    "avg_acousticness",
    "avg_speechiness",
    "avg_energy",
    "avg_duration_sec",
    "std_duration_sec",
    "has_conductor_or_orchestra",
    "has_classical_instrument",
    "has_pop_band_role",
]


def build_text(df: pd.DataFrame) -> list[str]:
    return (
        df["work_title"].fillna("")
        + " | Artist: "
        + df["original_artists"].fillna("")
        + " | Composer: "
        + df["composers"].fillna("")
    ).tolist()


def fetch_features_cte() -> str:
    return f"""
        work_audio AS (
          SELECT
            vd.work_mbid,
            AVG(af.spotify_instrumentalness) AS avg_instrumentalness,
            AVG(af.spotify_acousticness) AS avg_acousticness,
            AVG(af.spotify_speechiness) AS avg_speechiness,
            AVG(af.spotify_energy) AS avg_energy,
            AVG(vd.duration_sec) AS avg_duration_sec,
            STDDEV(vd.duration_sec) AS std_duration_sec
          FROM `{VERSIONS_TABLE}` vd
          LEFT JOIN `{AUDIO_TABLE}` af ON af.track_id = vd.best_track_id
          GROUP BY vd.work_mbid
        ),
        work_credits AS (
          SELECT
            vd.work_mbid,
            MAX(IF(rc.role IN ('conductor', 'orchestra', 'choir', 'chorus master'), 1, 0)) AS has_conductor_or_orchestra,
            MAX(IF(
              rc.role = 'instrument'
              AND EXISTS(
                SELECT 1 FROM UNNEST(IFNULL(rc.attributes, [])) attr
                WHERE LOWER(attr) IN ('violin', 'viola', 'cello', 'harpsichord', 'oboe', 'bassoon', 'french horn', 'harp', 'flute')
              ),
              1, 0
            )) AS has_classical_instrument,
            MAX(IF(
              rc.role IN ('producer', 'recording', 'mix', 'mastering')
              OR (
                rc.role = 'instrument'
                AND EXISTS(
                  SELECT 1 FROM UNNEST(IFNULL(rc.attributes, [])) attr
                  WHERE LOWER(attr) IN ('electric guitar', 'bass guitar', 'drums', 'drum kit', 'synthesizer', 'electric bass')
                )
              ),
              1, 0
            )) AS has_pop_band_role
          FROM `{VERSIONS_TABLE}` vd
          JOIN `{CREDITS_TABLE}` rc ON rc.recording_mbid = vd.recording_mbid
          GROUP BY vd.work_mbid
        )
    """


def main() -> None:
    client = bigquery.Client(project=PROJECT_ID, location="EU")
    cte = fetch_features_cte()

    print("1/5 Loading labeled training data (Song vs Classical) with audio & credit features...")
    train_query = f"""
        WITH {cte},
        labeled AS (
          SELECT
            ws.work_mbid,
            ws.work_title,
            ws.original_artists,
            ws.composers,
            wa.avg_instrumentalness,
            wa.avg_acousticness,
            wa.avg_speechiness,
            wa.avg_energy,
            wa.avg_duration_sec,
            wa.std_duration_sec,
            COALESCE(wc.has_conductor_or_orchestra, 0) AS has_conductor_or_orchestra,
            COALESCE(wc.has_classical_instrument, 0) AS has_classical_instrument,
            COALESCE(wc.has_pop_band_role, 0) AS has_pop_band_role,
            CASE
              WHEN ws.work_type = 'Song' THEN 'Song'
              WHEN ws.work_type IN (
                'Aria', 'Sonata', 'Concerto', 'Symphony', 'Overture', 'Opera',
                'Étude', 'Suite', 'Mass', 'Cantata', 'Quartet', 'Motet',
                'Symphonic poem', 'Oratorio', 'Ballet', 'Partita', 'Madrigal'
              ) THEN 'Classical'
              ELSE NULL
            END AS target_class
          FROM `{WORKS_TABLE}` ws
          LEFT JOIN work_audio wa ON wa.work_mbid = ws.work_mbid
          LEFT JOIN work_credits wc ON wc.work_mbid = ws.work_mbid
          WHERE ws.work_type IS NOT NULL
            AND ws.inferred_cover_recordings_count >= 1
        )
        (SELECT * FROM labeled WHERE target_class = 'Song' ORDER BY FARM_FINGERPRINT(work_mbid) LIMIT 20000)
        UNION ALL
        (SELECT * FROM labeled WHERE target_class = 'Classical');
    """
    train_df = client.query(train_query).to_dataframe()
    print(train_df["target_class"].value_counts().to_dict())

    print("2/5 Loading NULL work_type rows with audio & credit features...")
    null_query = f"""
        WITH {cte}
        SELECT
          ws.work_mbid,
          ws.work_title,
          ws.original_artists,
          ws.composers,
          ws.inferred_cover_recordings_count,
          wa.avg_instrumentalness,
          wa.avg_acousticness,
          wa.avg_speechiness,
          wa.avg_energy,
          wa.avg_duration_sec,
          wa.std_duration_sec,
          COALESCE(wc.has_conductor_or_orchestra, 0) AS has_conductor_or_orchestra,
          COALESCE(wc.has_classical_instrument, 0) AS has_classical_instrument,
          COALESCE(wc.has_pop_band_role, 0) AS has_pop_band_role
        FROM `{WORKS_TABLE}` ws
        LEFT JOIN work_audio wa ON wa.work_mbid = ws.work_mbid
        LEFT JOIN work_credits wc ON wc.work_mbid = ws.work_mbid
        WHERE ws.work_type IS NULL
          AND ws.inferred_cover_recordings_count >= 1;
    """
    null_df = client.query(null_query).to_dataframe()
    print(f"Found {len(null_df):,} works with NULL work_type.")

    # Separate Spoken / Audiobooks deterministically before Song vs Classical ML
    spoken_text_mask = (
        null_df["original_artists"].fillna("").str.lower().str.contains(SPOKEN_REGEX, regex=True)
        | null_df["work_title"].fillna("").str.lower().str.contains(SPOKEN_REGEX, regex=True)
    )
    spoken_audio_mask = (
        null_df["avg_speechiness"].fillna(0) >= 0.66
    ) & (
        null_df["avg_instrumentalness"].fillna(0) < 0.1
    )
    is_spoken = spoken_text_mask | spoken_audio_mask
    print(f"Flagged {int(is_spoken.sum()):,} works as Spoken/Audiobook (rule + speechiness).")

    print(f"3/5 Computing embeddings with {MODEL_NAME}...")
    model = SentenceTransformer(MODEL_NAME)
    emb_train = model.encode(build_text(train_df), batch_size=128, show_progress_bar=True, normalize_embeddings=True)
    emb_null = model.encode(build_text(null_df), batch_size=128, show_progress_bar=True, normalize_embeddings=True)

    # Character n-grams on title capture classical catalog markers (L. 113, op., BWV, K., I., II., etc.)
    tfidf = TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5), max_features=4000, sublinear_tf=True)
    tfidf_train = tfidf.fit_transform(train_df["work_title"].fillna(""))
    tfidf_null = tfidf.transform(null_df["work_title"].fillna(""))

    # Numeric audio + credit features
    imputer = SimpleImputer(strategy="median")
    scaler = StandardScaler()
    num_train = scaler.fit_transform(imputer.fit_transform(train_df[AUDIO_NUM_COLS].to_numpy(dtype=float)))
    num_null = scaler.transform(imputer.transform(null_df[AUDIO_NUM_COLS].to_numpy(dtype=float)))

    X_train_all = hstack([csr_matrix(emb_train), tfidf_train, csr_matrix(num_train * 0.5)]).tocsr()
    X_null_all = hstack([csr_matrix(emb_null), tfidf_null, csr_matrix(num_null * 0.5)]).tocsr()
    y_train_all = train_df["target_class"].to_numpy(dtype=str)

    print("4/5 Training & validating hybrid LogisticRegression (Song vs Classical)...")
    X_tr, X_val, y_tr, y_val = train_test_split(
        X_train_all, y_train_all, test_size=0.2, random_state=42, stratify=y_train_all
    )
    clf = LogisticRegression(class_weight="balanced", max_iter=1000, C=1.5)
    clf.fit(X_tr, y_tr)

    print("\nValidation report (Song vs Classical):")
    print(classification_report(y_val, clf.predict(X_val)))

    # Refit on 100% of labeled data
    clf.fit(X_train_all, y_train_all)
    probs = clf.predict_proba(X_null_all)
    classes = list(clf.classes_)
    ml_preds = clf.predict(X_null_all)

    prob_song = probs[:, classes.index("Song")]
    prob_classical = probs[:, classes.index("Classical")]

    final_type = np.where(is_spoken.to_numpy(), "Spoken", ml_preds)
    final_prob_song = np.where(is_spoken.to_numpy(), 0.0, prob_song)
    final_prob_classical = np.where(is_spoken.to_numpy(), 0.0, prob_classical)
    final_prob_spoken = np.where(is_spoken.to_numpy(), 1.0, 0.0)

    out_df = pd.DataFrame({
        "work_mbid": null_df["work_mbid"],
        "work_title": null_df["work_title"],
        "original_artists": null_df["original_artists"],
        "predicted_type": final_type,
        "prob_song": final_prob_song,
        "prob_classical": final_prob_classical,
        "prob_spoken": final_prob_spoken,
        "avg_speechiness": null_df["avg_speechiness"],
        "avg_instrumentalness": null_df["avg_instrumentalness"],
        "has_conductor_or_orchestra": null_df["has_conductor_or_orchestra"],
        "inferred_cover_recordings_count": null_df["inferred_cover_recordings_count"],
    })

    print(f"5/5 Uploading {len(out_df):,} predictions to {DEST_TABLE}...")
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
    client.load_table_from_dataframe(out_df, DEST_TABLE, job_config=job_config).result()
    print("Done.")


if __name__ == "__main__":
    main()