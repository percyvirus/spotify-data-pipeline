import argparse
import os
import time

import psycopg

# --- Source: MusicBrainz Staging DB ---
MB_HOST = os.getenv("MB_POSTGRES_HOST", "localhost")
MB_PORT = os.getenv("MB_POSTGRES_PORT", "5433")
MB_DB = os.getenv("MB_POSTGRES_DB", "musicbrainz_db")
MB_USER = os.getenv("MB_POSTGRES_USER", "musicbrainz")
MB_PASSWORD = os.getenv("MB_POSTGRES_PASSWORD", "musicbrainz")

MB_DSN = f"postgresql://{MB_USER}:{MB_PASSWORD}@{MB_HOST}:{MB_PORT}/{MB_DB}"

# --- Target: Spotify Production DB ---
SP_HOST = os.getenv("SPOTIFY_POSTGRES_HOST", "spotify_db")
SP_PORT = os.getenv("SPOTIFY_POSTGRES_PORT", "5432")
SP_DB = os.getenv("SPOTIFY_POSTGRES_DB", "spotify_db")
SP_USER = os.getenv("SPOTIFY_POSTGRES_USER", "root")
SP_PASSWORD = os.getenv("SPOTIFY_POSTGRES_PASSWORD", "root")
SP_TABLESPACE = os.getenv("SPOTIFY_TABLESPACE", "").strip()

SP_DSN = f"postgresql://{SP_USER}:{SP_PASSWORD}@{SP_HOST}:{SP_PORT}/{SP_DB}"

TBL_TS_CLAUSE = f"TABLESPACE {SP_TABLESPACE}" if SP_TABLESPACE else ""
PK_TS_CLAUSE = f"USING INDEX TABLESPACE {SP_TABLESPACE}" if SP_TABLESPACE else ""

TARGET_TABLES_DDL = """
CREATE SCHEMA IF NOT EXISTS mb;

-- 1. Track <-> MusicBrainz Recording & Work (1:N for medleys/multi-work recordings & multi-ISRC)
CREATE TABLE IF NOT EXISTS mb.sat_track_musicbrainz (
    track_id TEXT NOT NULL,
    matched_isrc CHAR(12) NOT NULL,
    recording_mbid UUID NOT NULL,
    recording_title TEXT NOT NULL,
    recording_length_ms INTEGER,
    recording_disambiguation TEXT,
    recording_rating SMALLINT,
    recording_rating_count INTEGER,
    work_mbid UUID,
    work_title TEXT,
    work_type TEXT,
    work_rating SMALLINT,
    work_rating_count INTEGER,
    link_type TEXT,
    link_begin_year SMALLINT,
    link_end_year SMALLINT,
    is_cover BOOLEAN NOT NULL DEFAULT FALSE,
    is_live BOOLEAN NOT NULL DEFAULT FALSE,
    is_partial BOOLEAN NOT NULL DEFAULT FALSE,
    is_instrumental BOOLEAN NOT NULL DEFAULT FALSE,
    is_medley BOOLEAN NOT NULL DEFAULT FALSE,
    is_karaoke BOOLEAN NOT NULL DEFAULT FALSE,
    is_demo BOOLEAN NOT NULL DEFAULT FALSE,
    is_acappella BOOLEAN NOT NULL DEFAULT FALSE,
    match_method TEXT NOT NULL DEFAULT 'isrc_exact',
    enriched_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
) {TBL_TS_CLAUSE};

-- 2. Main credited artists on the Recording (artist_credit_name)
CREATE TABLE IF NOT EXISTS mb.bridge_recording_artists (
    recording_mbid UUID NOT NULL,
    position SMALLINT NOT NULL,
    artist_mbid UUID NOT NULL,
    artist_name TEXT NOT NULL,
    credited_as TEXT,
    join_phrase TEXT,
    artist_type TEXT,
    artist_area TEXT
) {TBL_TS_CLAUSE};

-- 3. Production, engineering, vocal, and instrument credits on the Recording (l_artist_recording)
CREATE TABLE IF NOT EXISTS mb.bridge_recording_credits (
    recording_mbid UUID NOT NULL,
    artist_mbid UUID NOT NULL,
    artist_name TEXT NOT NULL,
    artist_sort_name TEXT,
    artist_type TEXT,
    artist_area TEXT,
    role TEXT NOT NULL,
    attributes TEXT[] NOT NULL DEFAULT '{}',
    credited_as TEXT,
    begin_year SMALLINT,
    end_year SMALLINT
) {TBL_TS_CLAUSE};

-- 4. All ISWC codes linked to matched Works (1:N)
CREATE TABLE IF NOT EXISTS mb.sat_work_iswc (
    work_mbid UUID NOT NULL,
    iswc CHAR(15) NOT NULL
) {TBL_TS_CLAUSE};

-- 5. All languages linked to matched Works (1:N)
CREATE TABLE IF NOT EXISTS mb.sat_work_languages (
    work_mbid UUID NOT NULL,
    language_iso3 CHAR(3),
    language_name TEXT NOT NULL
) {TBL_TS_CLAUSE};

-- 6. Composers, lyricists, writers, arrangers, translators linked to matched Works (1:N)
CREATE TABLE IF NOT EXISTS mb.bridge_work_creators (
    work_mbid UUID NOT NULL,
    artist_mbid UUID NOT NULL,
    artist_name TEXT NOT NULL,
    artist_sort_name TEXT,
    artist_type TEXT,
    artist_area TEXT,
    role TEXT NOT NULL,
    attributes TEXT[] NOT NULL DEFAULT '{}',
    credited_as TEXT
) {TBL_TS_CLAUSE};
"""

DROP_INDEXES_SQL = """
DROP VIEW IF EXISTS mb.v_spotify_covers_and_originals;

DROP INDEX IF EXISTS mb.uq_sat_track_mb_rec_work;
DROP INDEX IF EXISTS mb.idx_sat_track_mb_track_id;
DROP INDEX IF EXISTS mb.idx_sat_track_mb_work_mbid;
DROP INDEX IF EXISTS mb.idx_sat_track_mb_recording_mbid;
DROP INDEX IF EXISTS mb.idx_sat_track_mb_is_cover;

ALTER TABLE mb.bridge_recording_artists DROP CONSTRAINT IF EXISTS bridge_recording_artists_pkey;
DROP INDEX IF EXISTS mb.idx_bridge_rec_artists_artist;

DROP INDEX IF EXISTS mb.idx_bridge_rec_credits_rec;
DROP INDEX IF EXISTS mb.idx_bridge_rec_credits_artist;
DROP INDEX IF EXISTS mb.idx_bridge_rec_credits_role;

ALTER TABLE mb.sat_work_iswc DROP CONSTRAINT IF EXISTS sat_work_iswc_pkey;
ALTER TABLE mb.sat_work_languages DROP CONSTRAINT IF EXISTS sat_work_languages_pkey;
DROP INDEX IF EXISTS mb.idx_bridge_work_creators_work;
DROP INDEX IF EXISTS mb.idx_bridge_work_creators_artist;
"""

BUILD_INDEXES_AND_VIEWS_SQL = """
CREATE UNIQUE INDEX IF NOT EXISTS uq_sat_track_mb_rec_work
    ON mb.sat_track_musicbrainz (
        track_id,
        recording_mbid,
        COALESCE(work_mbid, '00000000-0000-0000-0000-000000000000'::uuid)
    ) {TBL_TS_CLAUSE};

CREATE INDEX IF NOT EXISTS idx_sat_track_mb_track_id
    ON mb.sat_track_musicbrainz (track_id) {TBL_TS_CLAUSE};

CREATE INDEX IF NOT EXISTS idx_sat_track_mb_work_mbid
    ON mb.sat_track_musicbrainz (work_mbid)
    {TBL_TS_CLAUSE}
    WHERE work_mbid IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_sat_track_mb_recording_mbid
    ON mb.sat_track_musicbrainz (recording_mbid) {TBL_TS_CLAUSE};

CREATE INDEX IF NOT EXISTS idx_sat_track_mb_is_cover
    ON mb.sat_track_musicbrainz (work_mbid, is_cover)
    {TBL_TS_CLAUSE}
    WHERE work_mbid IS NOT NULL;

ALTER TABLE mb.bridge_recording_artists
    ADD PRIMARY KEY (recording_mbid, position) {PK_TS_CLAUSE};

CREATE INDEX IF NOT EXISTS idx_bridge_rec_artists_artist
    ON mb.bridge_recording_artists (artist_mbid) {TBL_TS_CLAUSE};

CREATE INDEX IF NOT EXISTS idx_bridge_rec_credits_rec
    ON mb.bridge_recording_credits (recording_mbid) {TBL_TS_CLAUSE};

CREATE INDEX IF NOT EXISTS idx_bridge_rec_credits_artist
    ON mb.bridge_recording_credits (artist_mbid) {TBL_TS_CLAUSE};

CREATE INDEX IF NOT EXISTS idx_bridge_rec_credits_role
    ON mb.bridge_recording_credits (role) {TBL_TS_CLAUSE};

ALTER TABLE mb.sat_work_iswc
    ADD PRIMARY KEY (work_mbid, iswc) {PK_TS_CLAUSE};

ALTER TABLE mb.sat_work_languages
    ADD PRIMARY KEY (work_mbid, language_name) {PK_TS_CLAUSE};

CREATE INDEX IF NOT EXISTS idx_bridge_work_creators_work
    ON mb.bridge_work_creators (work_mbid) {TBL_TS_CLAUSE};

CREATE INDEX IF NOT EXISTS idx_bridge_work_creators_artist
    ON mb.bridge_work_creators (artist_mbid) {TBL_TS_CLAUSE};

CREATE OR REPLACE VIEW mb.v_spotify_covers_and_originals AS
SELECT
    m.work_mbid,
    m.work_title,
    t.id AS track_id,
    t.spotify_id,
    t.spotify_name AS track_name,
    t.spotify_isrc,
    t.spotify_popularity,
    t.spotify_duration_ms,
    m.recording_mbid,
    m.recording_title,
    m.link_begin_year,
    m.is_cover,
    m.is_live,
    m.is_partial,
    m.is_instrumental,
    m.is_medley,
    m.is_karaoke,
    m.is_demo,
    m.is_acappella,
    COUNT(*) OVER (PARTITION BY m.work_mbid) AS versions_in_catalog
FROM mb.sat_track_musicbrainz m
JOIN public.dim_tracks t ON t.id = m.track_id
WHERE m.work_mbid IS NOT NULL;
"""


def prepare_target_tables(sp_conn: psycopg.Connection):
    print(f"[{time.strftime('%H:%M:%S')}] Preparing target schema & dropping old indexes on ({SP_HOST})...", flush=True)
    with sp_conn.cursor() as cur:
        # Drop old schema tables if schema evolved (e.g. new columns added)
        cur.execute("""
            DROP TABLE IF EXISTS mb.sat_track_musicbrainz CASCADE;
            DROP TABLE IF EXISTS mb.bridge_recording_artists CASCADE;
            DROP TABLE IF EXISTS mb.bridge_recording_credits CASCADE;
            DROP TABLE IF EXISTS mb.sat_work_iswc CASCADE;
            DROP TABLE IF EXISTS mb.sat_work_languages CASCADE;
            DROP TABLE IF EXISTS mb.bridge_work_creators CASCADE;
        """)
        cur.execute(TARGET_TABLES_DDL.format(TBL_TS_CLAUSE=TBL_TS_CLAUSE))
        cur.execute(DROP_INDEXES_SQL)
    sp_conn.commit()


def stream_spotify_isrcs_to_mb(sp_conn: psycopg.Connection, mb_conn: psycopg.Connection, limit: int | None = None):
    limit_msg = f" (LIMIT {limit:,})" if limit else ""
    print(f"[{time.strftime('%H:%M:%S')}] Streaming distinct (track_id, isrc) from {SP_HOST}{limit_msg}...", flush=True)
    limit_clause = f"LIMIT {int(limit)}" if limit else ""
    query = f"""
        SELECT id, UPPER(REGEXP_REPLACE(TRIM(spotify_isrc), '[^A-Za-z0-9]', '', 'g')) AS clean_isrc
        FROM public.dim_tracks
        WHERE spotify_isrc IS NOT NULL
          AND LENGTH(REGEXP_REPLACE(TRIM(spotify_isrc), '[^A-Za-z0-9]', '', 'g')) = 12
        {limit_clause}
    """
    count = 0
    with mb_conn.cursor() as mb_cur:
        mb_cur.execute("""
            CREATE TEMP TABLE tmp_spotify_tracks (
                track_id TEXT NOT NULL,
                isrc CHAR(12) NOT NULL
            ) ON COMMIT PRESERVE ROWS;
        """)
        with sp_conn.cursor(name="sp_isrc_stream") as sp_cur, mb_cur.copy(
            "COPY tmp_spotify_tracks (track_id, isrc) FROM STDIN"
        ) as copy:
            sp_cur.itersize = 100_000
            sp_cur.execute(query)
            for row in sp_cur:
                copy.write_row(row)
                count += 1
                if count % 1_000_000 == 0:
                    print(f"  -> Staged {count:,} Spotify track ISRCs...", flush=True)

        print(f"[{time.strftime('%H:%M:%S')}] Indexing {count:,} staged ISRCs in MusicBrainz...", flush=True)
        mb_cur.execute("CREATE INDEX idx_tmp_sp_isrc ON tmp_spotify_tracks (isrc);")
        mb_cur.execute("ANALYZE tmp_spotify_tracks;")
    mb_conn.commit()


def transfer_track_matches(mb_conn: psycopg.Connection, sp_conn: psycopg.Connection) -> tuple[set[str], set[str]]:
    print(f"[{time.strftime('%H:%M:%S')}] Resolving Recording & Work matches in MusicBrainz...", flush=True)
    resolve_sql = """
        WITH matched_recordings AS (
            SELECT DISTINCT
                st.track_id,
                st.isrc AS matched_isrc,
                r.id AS recording_id,
                r.gid AS recording_mbid,
                r.name AS recording_title,
                r.length AS recording_length_ms,
                NULLIF(r.comment, '') AS recording_disambiguation,
                rm.rating AS recording_rating,
                rm.rating_count AS recording_rating_count
            FROM tmp_spotify_tracks st
            JOIN musicbrainz.isrc i ON i.isrc = st.isrc
            JOIN musicbrainz.recording r ON r.id = i.recording
            LEFT JOIN musicbrainz.recording_meta rm ON rm.id = r.id
        )
        SELECT
            mr.track_id,
            mr.matched_isrc,
            mr.recording_mbid,
            mr.recording_title,
            mr.recording_length_ms,
            mr.recording_disambiguation,
            mr.recording_rating,
            mr.recording_rating_count,
            w.gid AS work_mbid,
            w.name AS work_title,
            wt.name AS work_type,
            wm.rating AS work_rating,
            wm.rating_count AS work_rating_count,
            lt.name AS link_type,
            MIN(l.begin_date_year) AS link_begin_year,
            MAX(l.end_date_year) AS link_end_year,
            COALESCE(BOOL_OR(lat.name = 'cover'), FALSE) AS is_cover,
            COALESCE(BOOL_OR(lat.name = 'live'), FALSE) AS is_live,
            COALESCE(BOOL_OR(lat.name = 'partial'), FALSE) AS is_partial,
            COALESCE(BOOL_OR(lat.name = 'instrumental'), FALSE) AS is_instrumental,
            COALESCE(BOOL_OR(lat.name = 'medley'), FALSE) AS is_medley,
            COALESCE(BOOL_OR(lat.name = 'karaoke'), FALSE) AS is_karaoke,
            COALESCE(BOOL_OR(lat.name = 'demo'), FALSE) AS is_demo,
            COALESCE(BOOL_OR(lat.name = 'acappella'), FALSE) AS is_acappella
        FROM matched_recordings mr
        LEFT JOIN musicbrainz.l_recording_work lrw ON lrw.entity0 = mr.recording_id
        LEFT JOIN musicbrainz.work w ON w.id = lrw.entity1
        LEFT JOIN musicbrainz.work_type wt ON wt.id = w.type
        LEFT JOIN musicbrainz.work_meta wm ON wm.id = w.id
        LEFT JOIN musicbrainz.link l ON l.id = lrw.link
        LEFT JOIN musicbrainz.link_type lt ON lt.id = l.link_type
        LEFT JOIN musicbrainz.link_attribute la ON la.link = l.id
        LEFT JOIN musicbrainz.link_attribute_type lat ON lat.id = la.attribute_type
        GROUP BY
            mr.track_id, mr.matched_isrc, mr.recording_id, mr.recording_mbid,
            mr.recording_title, mr.recording_length_ms, mr.recording_disambiguation,
            mr.recording_rating, mr.recording_rating_count,
            w.id, w.gid, w.name, wt.name, wm.rating, wm.rating_count, lt.name;
    """

    matched_recording_mbids: set[str] = set()
    matched_work_mbids: set[str] = set()
    row_count = 0

    with sp_conn.cursor() as sp_cur:
        copy_sql = """
            COPY mb.sat_track_musicbrainz (
                track_id, matched_isrc, recording_mbid, recording_title,
                recording_length_ms, recording_disambiguation, recording_rating,
                recording_rating_count, work_mbid, work_title, work_type,
                work_rating, work_rating_count, link_type,
                link_begin_year, link_end_year,
                is_cover, is_live, is_partial, is_instrumental,
                is_medley, is_karaoke, is_demo, is_acappella
            ) FROM STDIN
        """
        with mb_conn.cursor(name="mb_track_matches_cursor") as mb_cur, sp_cur.copy(copy_sql) as sp_copy:
            mb_cur.itersize = 50_000
            mb_cur.execute(resolve_sql)
            for row in mb_cur:
                sp_copy.write_row(row)
                row_count += 1
                matched_recording_mbids.add(str(row[2]))
                if row[8] is not None:
                    matched_work_mbids.add(str(row[8]))
                if row_count % 250_000 == 0:
                    print(f"  -> Streamed {row_count:,} enriched track rows to target DB...", flush=True)

    sp_conn.commit()
    print(
        f"[{time.strftime('%H:%M:%S')}] Loaded {row_count:,} track-recording-work rows "
        f"({len(matched_recording_mbids):,} distinct Recordings, {len(matched_work_mbids):,} distinct Works).",
        flush=True,
    )
    return matched_recording_mbids, matched_work_mbids


def transfer_recording_metadata(mb_conn: psycopg.Connection, sp_conn: psycopg.Connection, recording_mbids: set[str]):
    if not recording_mbids:
        return

    print(f"[{time.strftime('%H:%M:%S')}] Staging {len(recording_mbids):,} matched Recording MBIDs for artists & credits...", flush=True)
    with mb_conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE tmp_matched_recordings (recording_mbid UUID PRIMARY KEY) ON COMMIT PRESERVE ROWS;")
        with cur.copy("COPY tmp_matched_recordings (recording_mbid) FROM STDIN") as copy:
            for mbid in recording_mbids:
                copy.write_row((mbid,))
        cur.execute("ANALYZE tmp_matched_recordings;")
    mb_conn.commit()

    # 1. Recording main artist credits (artist_credit_name)
    with sp_conn.cursor() as sp_cur:
        artists_sql = """
            SELECT DISTINCT ON (r.gid, acn.position)
                r.gid AS recording_mbid,
                acn.position,
                a.gid AS artist_mbid,
                a.name AS artist_name,
                NULLIF(acn.name, '') AS credited_as,
                NULLIF(acn.join_phrase, '') AS join_phrase,
                at.name AS artist_type,
                ar.name AS artist_area
            FROM tmp_matched_recordings tmr
            JOIN musicbrainz.recording r ON r.gid = tmr.recording_mbid
            JOIN musicbrainz.artist_credit_name acn ON acn.artist_credit = r.artist_credit
            JOIN musicbrainz.artist a ON a.id = acn.artist
            LEFT JOIN musicbrainz.artist_type at ON at.id = a.type
            LEFT JOIN musicbrainz.area ar ON ar.id = a.area
            ORDER BY r.gid, acn.position
        """
        artist_count = 0
        copy_artists_sql = """
            COPY mb.bridge_recording_artists (
                recording_mbid, position, artist_mbid, artist_name,
                credited_as, join_phrase, artist_type, artist_area
            ) FROM STDIN
        """
        with mb_conn.cursor(name="mb_rec_artists_cursor") as mb_cur, sp_cur.copy(copy_artists_sql) as sp_copy:
            mb_cur.itersize = 50_000
            mb_cur.execute(artists_sql)
            for row in mb_cur:
                sp_copy.write_row(row)
                artist_count += 1
    sp_conn.commit()
    print(f"[{time.strftime('%H:%M:%S')}] Loaded {artist_count:,} Recording main artist credits into target DB.", flush=True)

    # 2. Recording production / instrument / vocal credits (l_artist_recording)
    with sp_conn.cursor() as sp_cur:
        credits_sql = """
            SELECT
                r.gid AS recording_mbid,
                a.gid AS artist_mbid,
                a.name AS artist_name,
                a.sort_name AS artist_sort_name,
                at.name AS artist_type,
                ar.name AS artist_area,
                lt.name AS role,
                COALESCE(ARRAY_AGG(DISTINCT lat.name) FILTER (WHERE lat.name IS NOT NULL), '{}') AS attributes,
                NULLIF(MAX(lar.entity0_credit), '') AS credited_as,
                MIN(l.begin_date_year) AS begin_year,
                MAX(l.end_date_year) AS end_year
            FROM tmp_matched_recordings tmr
            JOIN musicbrainz.recording r ON r.gid = tmr.recording_mbid
            JOIN musicbrainz.l_artist_recording lar ON lar.entity1 = r.id
            JOIN musicbrainz.artist a ON a.id = lar.entity0
            LEFT JOIN musicbrainz.artist_type at ON at.id = a.type
            LEFT JOIN musicbrainz.area ar ON ar.id = a.area
            JOIN musicbrainz.link l ON l.id = lar.link
            JOIN musicbrainz.link_type lt ON lt.id = l.link_type
            LEFT JOIN musicbrainz.link_attribute la ON la.link = l.id
            LEFT JOIN musicbrainz.link_attribute_type lat ON lat.id = la.attribute_type
            GROUP BY
                r.gid, a.gid, a.name, a.sort_name, at.name, ar.name, lt.name, lar.id
        """
        credit_count = 0
        copy_credits_sql = """
            COPY mb.bridge_recording_credits (
                recording_mbid, artist_mbid, artist_name, artist_sort_name,
                artist_type, artist_area, role, attributes,
                credited_as, begin_year, end_year
            ) FROM STDIN
        """
        with mb_conn.cursor(name="mb_rec_credits_cursor") as mb_cur, sp_cur.copy(copy_credits_sql) as sp_copy:
            mb_cur.itersize = 50_000
            mb_cur.execute(credits_sql)
            for row in mb_cur:
                sp_copy.write_row(row)
                credit_count += 1
                if credit_count % 250_000 == 0:
                    print(f"  -> Streamed {credit_count:,} recording credit rows to target DB...", flush=True)
    sp_conn.commit()
    print(f"[{time.strftime('%H:%M:%S')}] Loaded {credit_count:,} Recording production/instrument credits into target DB.", flush=True)


def transfer_work_metadata(mb_conn: psycopg.Connection, sp_conn: psycopg.Connection, work_mbids: set[str]):
    if not work_mbids:
        return

    print(f"[{time.strftime('%H:%M:%S')}] Staging {len(work_mbids):,} matched Work MBIDs for ISWC, languages & creators...", flush=True)
    with mb_conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE tmp_matched_works (work_mbid UUID PRIMARY KEY) ON COMMIT PRESERVE ROWS;")
        with cur.copy("COPY tmp_matched_works (work_mbid) FROM STDIN") as copy:
            for mbid in work_mbids:
                copy.write_row((mbid,))
        cur.execute("ANALYZE tmp_matched_works;")
    mb_conn.commit()

    # 1. All Work ISWCs (1:N)
    with sp_conn.cursor() as sp_cur:
        iswc_sql = """
            SELECT DISTINCT w.gid AS work_mbid, TRIM(i.iswc) AS iswc
            FROM tmp_matched_works tmw
            JOIN musicbrainz.work w ON w.gid = tmw.work_mbid
            JOIN musicbrainz.iswc i ON i.work = w.id
            WHERE i.iswc IS NOT NULL
        """
        iswc_count = 0
        with mb_conn.cursor() as mb_cur, sp_cur.copy("COPY mb.sat_work_iswc (work_mbid, iswc) FROM STDIN") as sp_copy:
            mb_cur.execute(iswc_sql)
            for row in mb_cur:
                sp_copy.write_row(row)
                iswc_count += 1
    sp_conn.commit()
    print(f"[{time.strftime('%H:%M:%S')}] Loaded {iswc_count:,} Work ISWC records into target DB.", flush=True)

    # 2. All Work Languages (1:N)
    with sp_conn.cursor() as sp_cur:
        langs_sql = """
            SELECT DISTINCT
                w.gid AS work_mbid,
                COALESCE(lang.iso_code_3, lang.iso_code_2t, lang.iso_code_1) AS language_iso3,
                lang.name AS language_name
            FROM tmp_matched_works tmw
            JOIN musicbrainz.work w ON w.gid = tmw.work_mbid
            JOIN musicbrainz.work_language wl ON wl.work = w.id
            JOIN musicbrainz.language lang ON lang.id = wl.language
        """
        lang_count = 0
        with mb_conn.cursor() as mb_cur, sp_cur.copy("COPY mb.sat_work_languages (work_mbid, language_iso3, language_name) FROM STDIN") as sp_copy:
            mb_cur.execute(langs_sql)
            for row in mb_cur:
                sp_copy.write_row(row)
                lang_count += 1
    sp_conn.commit()
    print(f"[{time.strftime('%H:%M:%S')}] Loaded {lang_count:,} Work language records into target DB.", flush=True)

    # 3. All Work Creators + relationship attributes (1:N)
    with sp_conn.cursor() as sp_cur:
        creators_sql = """
            SELECT
                w.gid AS work_mbid,
                a.gid AS artist_mbid,
                a.name AS artist_name,
                a.sort_name AS artist_sort_name,
                at.name AS artist_type,
                ar.name AS artist_area,
                lt.name AS role,
                COALESCE(ARRAY_AGG(DISTINCT lat.name) FILTER (WHERE lat.name IS NOT NULL), '{}') AS attributes,
                NULLIF(MAX(law.entity0_credit), '') AS credited_as
            FROM tmp_matched_works tmw
            JOIN musicbrainz.work w ON w.gid = tmw.work_mbid
            JOIN musicbrainz.l_artist_work law ON law.entity1 = w.id
            JOIN musicbrainz.artist a ON a.id = law.entity0
            LEFT JOIN musicbrainz.artist_type at ON at.id = a.type
            LEFT JOIN musicbrainz.area ar ON ar.id = a.area
            JOIN musicbrainz.link l ON l.id = law.link
            JOIN musicbrainz.link_type lt ON lt.id = l.link_type
            LEFT JOIN musicbrainz.link_attribute la ON la.link = l.id
            LEFT JOIN musicbrainz.link_attribute_type lat ON lat.id = la.attribute_type
            GROUP BY
                w.gid, a.gid, a.name, a.sort_name, at.name, ar.name, lt.name, law.id
        """
        creator_count = 0
        copy_creators_sql = """
            COPY mb.bridge_work_creators (
                work_mbid, artist_mbid, artist_name, artist_sort_name,
                artist_type, artist_area, role, attributes, credited_as
            ) FROM STDIN
        """
        with mb_conn.cursor(name="mb_work_creators_cursor") as mb_cur, sp_cur.copy(copy_creators_sql) as sp_copy:
            mb_cur.itersize = 50_000
            mb_cur.execute(creators_sql)
            for row in mb_cur:
                sp_copy.write_row(row)
                creator_count += 1
    sp_conn.commit()
    print(f"[{time.strftime('%H:%M:%S')}] Loaded {creator_count:,} Work creator links into target DB.", flush=True)


def parse_args():
    parser = argparse.ArgumentParser(description="Enrich Spotify catalog with MusicBrainz metadata")
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional limit of Spotify tracks to process (e.g. 1000000 for a quick test)",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    start = time.time()

    with psycopg.connect(MB_DSN) as mb_conn, psycopg.connect(SP_DSN) as sp_conn:
        prepare_target_tables(sp_conn)
        stream_spotify_isrcs_to_mb(sp_conn, mb_conn, limit=args.limit)
        matched_recordings, matched_works = transfer_track_matches(mb_conn, sp_conn)
        transfer_recording_metadata(mb_conn, sp_conn, matched_recordings)
        transfer_work_metadata(mb_conn, sp_conn, matched_works)

    print(f"[{time.strftime('%H:%M:%S')}] Building indexes and views on target DB...", flush=True)
    with psycopg.connect(SP_DSN, autocommit=True) as sp_conn:  # noqa: SIM117
        with sp_conn.cursor() as cur:
            cur.execute(BUILD_INDEXES_AND_VIEWS_SQL.format(TBL_TS_CLAUSE=TBL_TS_CLAUSE, PK_TS_CLAUSE=PK_TS_CLAUSE,))
            cur.execute("ANALYZE mb.sat_track_musicbrainz;")
            cur.execute("ANALYZE mb.bridge_recording_artists;")
            cur.execute("ANALYZE mb.bridge_recording_credits;")
            cur.execute("ANALYZE mb.sat_work_iswc;")
            cur.execute("ANALYZE mb.sat_work_languages;")
            cur.execute("ANALYZE mb.bridge_work_creators;")

    print(f"Enrichment completed in {(time.time() - start) / 60:.2f} min.", flush=True)


if __name__ == "__main__":
    main()