"""
Unified Spotify x MusicBrainz Enrichment & Data Mart Builder.
Supports both Google BigQuery and PostgreSQL backends from a single source of truth.

Builds 5 tables:
1. sat_track_musicbrainz         (ISRC -> recording -> work master satellite)
2. mart_mb_recording_credits     (Studio personnel & instrumentation per recording)
3. mart_mb_works_summary         (Work-level canonical original & mutually exclusive counts)
4. mart_mb_work_versions_detail  (Grouped 1:1 per work+recording with audio & fallback IDs)
5. mart_mb_artist_cover_profile  (Artist repertoire & cover ratio metrics)

Usage:
    uv run scripts/run_musicbrainz_enrichment.py --backend bigquery --step all
    uv run scripts/run_musicbrainz_enrichment.py --backend postgres --step all
"""

import argparse
import os
import time


def get_bigquery_queries(project_id: str, sp_raw: str, mb_raw: str, sp_enriched: str, sp_marts: str) -> dict[str, str]:
    p = project_id
    return {
        "ensure_schemas": f"""
            CREATE SCHEMA IF NOT EXISTS `{p}.{sp_enriched}` OPTIONS(location = "EU");
            CREATE SCHEMA IF NOT EXISTS `{p}.{sp_marts}` OPTIONS(location = "EU");
        """,
        "sat_track": f"""
            DROP TABLE IF EXISTS `{p}.{sp_enriched}.sat_track_musicbrainz`;
            CREATE TABLE `{p}.{sp_enriched}.sat_track_musicbrainz`
            CLUSTER BY work_mbid, is_cover AS
            WITH clean_spotify_tracks AS (
              SELECT
                id AS track_id,
                spotify_id,
                spotify_name,
                spotify_popularity,
                spotify_duration_ms,
                album_id,
                UPPER(REGEXP_REPLACE(TRIM(spotify_isrc), r'[^A-Za-z0-9]', '')) AS clean_isrc
              FROM `{p}.{sp_raw}.dim_tracks`
              WHERE spotify_isrc IS NOT NULL
                AND LENGTH(REGEXP_REPLACE(TRIM(spotify_isrc), r'[^A-Za-z0-9]', '')) = 12
            ),
            matched_recordings AS (
              SELECT
                st.track_id,
                st.spotify_id,
                st.spotify_name,
                st.spotify_popularity,
                st.spotify_duration_ms,
                st.album_id,
                st.clean_isrc AS matched_isrc,
                r.id AS recording_id,
                r.gid AS recording_mbid,
                r.name AS recording_title,
                r.length AS recording_length_ms,
                NULLIF(r.comment, '') AS recording_disambiguation,
                rm.rating AS recording_rating,
                rm.rating_count AS recording_rating_count,
                SAFE_CAST(SUBSTR(TRIM(al.spotify_release_date), 1, 4) AS INT64) AS first_release_year
              FROM clean_spotify_tracks st
              LEFT JOIN `{p}.{sp_raw}.dim_albums` al ON al.id = st.album_id
              JOIN `{p}.{mb_raw}.isrc` i
                ON UPPER(REGEXP_REPLACE(TRIM(i.isrc), r'[^A-Za-z0-9]', '')) = st.clean_isrc
              JOIN `{p}.{mb_raw}.recording` r ON r.id = i.recording
              LEFT JOIN `{p}.{mb_raw}.recording_meta` rm ON rm.id = r.id
            )
            SELECT
              mr.track_id,
              mr.spotify_id,
              mr.spotify_name,
              mr.spotify_popularity,
              mr.spotify_duration_ms,
              mr.album_id,
              mr.matched_isrc,
              mr.recording_id,
              mr.recording_mbid,
              mr.recording_title,
              mr.recording_length_ms,
              mr.recording_disambiguation,
              mr.recording_rating,
              mr.recording_rating_count,
              mr.first_release_year,
              w.id AS work_id,
              w.gid AS work_mbid,
              w.name AS work_title,
              wt.name AS work_type,
              wm.rating AS work_rating,
              wm.rating_count AS work_rating_count,
              lt.name AS link_type,
              MIN(l.begin_date_year) AS link_begin_year,
              MAX(l.end_date_year) AS link_end_year,
              NULLIF(
                LEAST(
                  COALESCE(MIN(l.begin_date_year), 9999),
                  COALESCE(mr.first_release_year, 9999),
                  COALESCE(SAFE_CAST(REGEXP_EXTRACT(IFNULL(mr.recording_disambiguation, ''), r'\\b(19\\d{{2}}|20\\d{{2}})\\b') AS INT64), 9999)
                ),
                9999
              ) AS effective_recording_year,
              LOGICAL_OR(IFNULL(lat.name = 'cover', FALSE)) AS is_cover,
              LOGICAL_OR(IFNULL(lat.name = 'live', FALSE)) AS is_live,
              LOGICAL_OR(IFNULL(lat.name = 'partial', FALSE)) AS is_partial,
              LOGICAL_OR(IFNULL(lat.name = 'instrumental', FALSE)) AS is_instrumental,
              LOGICAL_OR(IFNULL(lat.name = 'medley', FALSE)) AS is_medley,
              LOGICAL_OR(IFNULL(lat.name = 'karaoke', FALSE)) AS is_karaoke,
              LOGICAL_OR(IFNULL(lat.name = 'demo', FALSE)) AS is_demo,
              LOGICAL_OR(IFNULL(lat.name = 'acappella', FALSE)) AS is_acappella
            FROM matched_recordings mr
            LEFT JOIN `{p}.{mb_raw}.l_recording_work` lrw ON lrw.entity0 = mr.recording_id
            LEFT JOIN `{p}.{mb_raw}.work` w ON w.id = lrw.entity1
            LEFT JOIN `{p}.{mb_raw}.work_type` wt ON wt.id = w.type
            LEFT JOIN `{p}.{mb_raw}.work_meta` wm ON wm.id = w.id
            LEFT JOIN `{p}.{mb_raw}.link` l ON l.id = lrw.link
            LEFT JOIN `{p}.{mb_raw}.link_type` lt ON lt.id = l.link_type
            LEFT JOIN `{p}.{mb_raw}.link_attribute` la ON la.link = l.id
            LEFT JOIN `{p}.{mb_raw}.link_attribute_type` lat ON lat.id = la.attribute_type
            GROUP BY
              mr.track_id, mr.spotify_id, mr.spotify_name, mr.spotify_popularity,
              mr.spotify_duration_ms, mr.album_id, mr.matched_isrc,
              mr.recording_id, mr.recording_mbid, mr.recording_title, mr.recording_length_ms,
              mr.recording_disambiguation, mr.recording_rating, mr.recording_rating_count,
              mr.first_release_year,
              w.id, w.gid, w.name, wt.name, wm.rating, wm.rating_count, lt.name;
        """,
        "recording_credits": f"""
            DROP TABLE IF EXISTS `{p}.{sp_marts}.mart_mb_recording_credits`;
            CREATE TABLE `{p}.{sp_marts}.mart_mb_recording_credits`
            CLUSTER BY recording_mbid, role AS
            WITH enriched_recordings AS (
              SELECT DISTINCT recording_id, recording_mbid
              FROM `{p}.{sp_enriched}.sat_track_musicbrainz`
            )
            SELECT
              er.recording_mbid,
              a.gid AS artist_mbid,
              a.name AS artist_name,
              atype.name AS artist_type,
              ar.name AS artist_country,
              lt.name AS role,
              ARRAY_AGG(DISTINCT lat.name IGNORE NULLS ORDER BY lat.name) AS attributes,
              MIN(l.begin_date_year) AS credit_begin_year,
              MAX(l.end_date_year) AS credit_end_year
            FROM enriched_recordings er
            JOIN `{p}.{mb_raw}.l_artist_recording` lar ON lar.entity1 = er.recording_id
            JOIN `{p}.{mb_raw}.artist` a ON a.id = lar.entity0
            LEFT JOIN `{p}.{mb_raw}.artist_type` atype ON atype.id = a.type
            LEFT JOIN `{p}.{mb_raw}.area` ar ON ar.id = a.area
            JOIN `{p}.{mb_raw}.link` l ON l.id = lar.link
            JOIN `{p}.{mb_raw}.link_type` lt ON lt.id = l.link_type
            LEFT JOIN `{p}.{mb_raw}.link_attribute` la ON la.link = l.id
            LEFT JOIN `{p}.{mb_raw}.link_attribute_type` lat ON lat.id = la.attribute_type
            GROUP BY
              er.recording_mbid, a.gid, a.name, atype.name, ar.name, lt.name;
        """,
        "works_summary": f"""
            DROP TABLE IF EXISTS `{p}.{sp_marts}.mart_mb_works_summary`;
            CREATE TABLE `{p}.{sp_marts}.mart_mb_works_summary`
            CLUSTER BY inferred_cover_recordings_count, work_mbid AS
            WITH canonical_track_work AS (
              SELECT
                s.*,
                ROW_NUMBER() OVER (
                  PARTITION BY s.work_mbid, s.track_id
                  ORDER BY
                    CASE WHEN s.recording_disambiguation IS NOT NULL THEN 0 ELSE 1 END ASC,
                    ABS(COALESCE(s.spotify_duration_ms, 0) - COALESCE(s.recording_length_ms, s.spotify_duration_ms, 0)) ASC,
                    COALESCE(s.recording_rating_count, 0) DESC,
                    s.effective_recording_year ASC NULLS LAST,
                    s.recording_mbid ASC
                ) AS rn_track_rec
              FROM `{p}.{sp_enriched}.sat_track_musicbrainz` s
              WHERE s.work_mbid IS NOT NULL
            ),
            dedup_track_rec AS (
              SELECT * EXCEPT(rn_track_rec)
              FROM canonical_track_work
              WHERE rn_track_rec = 1
            ),
            recording_level AS (
              SELECT
                work_id,
                work_mbid,
                ANY_VALUE(work_title) AS work_title,
                ANY_VALUE(work_type) AS work_type,
                recording_mbid,
                ANY_VALUE(recording_title) AS recording_title,
                ANY_VALUE(recording_disambiguation) AS recording_disambiguation,
                REGEXP_EXTRACT(IFNULL(ANY_VALUE(recording_disambiguation), ''), r'\\b((?:19|20)\\d{{2}}-\\d{{2}}-\\d{{2}})\\b') AS exact_session_date,
                MIN(effective_recording_year) AS effective_recording_year,
                MAX(spotify_popularity) AS max_spotify_popularity,
                COUNT(DISTINCT track_id) AS spotify_tracks_count,
                ARRAY_AGG(DISTINCT matched_isrc IGNORE NULLS ORDER BY matched_isrc) AS isrcs,
                ARRAY_AGG(spotify_id IGNORE NULLS ORDER BY spotify_popularity DESC NULLS LAST, spotify_id ASC)[OFFSET(0)] AS best_spotify_id,
                ARRAY_AGG(spotify_name IGNORE NULLS ORDER BY spotify_popularity DESC NULLS LAST, spotify_id ASC)[OFFSET(0)] AS best_track_name,
                ARRAY_AGG(DISTINCT spotify_id IGNORE NULLS) AS all_spotify_ids,
                LOGICAL_OR(is_cover) AS mb_is_cover,
                LOGICAL_OR(is_live) AS is_live,
                LOGICAL_OR(is_partial) AS is_partial,
                LOGICAL_OR(is_instrumental) AS is_instrumental,
                LOGICAL_OR(is_medley) AS is_medley,
                LOGICAL_OR(is_karaoke) AS is_karaoke
              FROM dedup_track_rec
              GROUP BY work_id, work_mbid, recording_mbid
            ),
            rec_artists AS (
              SELECT
                r.gid AS recording_mbid,
                STRING_AGG(CONCAT(a.name, IFNULL(acn.join_phrase, '')), '' ORDER BY acn.position) AS performing_artists,
                ARRAY_AGG(DISTINCT a.id IGNORE NULLS) AS mb_artist_ids
              FROM `{p}.{mb_raw}.recording` r
              JOIN `{p}.{mb_raw}.artist_credit_name` acn ON acn.artist_credit = r.artist_credit
              JOIN `{p}.{mb_raw}.artist` a ON a.id = acn.artist
              WHERE r.gid IN (SELECT DISTINCT recording_mbid FROM recording_level)
              GROUP BY r.gid
            ),
            work_creators AS (
              SELECT
                law.entity1 AS work_id,
                ARRAY_AGG(DISTINCT a.id) AS creator_artist_ids,
                ARRAY_AGG(DISTINCT IF(lt.name = 'premiere', a.id, NULL) IGNORE NULLS) AS premiere_artist_ids,
                STRING_AGG(DISTINCT IF(lt.name IN ('composer', 'writer'), a.name, NULL), ', ' ORDER BY IF(lt.name IN ('composer', 'writer'), a.name, NULL)) AS composers,
                STRING_AGG(DISTINCT IF(lt.name IN ('lyricist', 'writer'), a.name, NULL), ', ' ORDER BY IF(lt.name IN ('lyricist', 'writer'), a.name, NULL)) AS lyricists,
                STRING_AGG(DISTINCT IF(lt.name IN ('translator', 'arranger'), CONCAT(a.name, ' (', lt.name, ')'), NULL), ', ') AS adapters_arrangers,
                STRING_AGG(DISTINCT CONCAT(a.name, ' (', lt.name, ')'), '; ' ORDER BY CONCAT(a.name, ' (', lt.name, ')')) AS creators_list
              FROM `{p}.{mb_raw}.l_artist_work` law
              JOIN `{p}.{mb_raw}.artist` a ON a.id = law.entity0
              JOIN `{p}.{mb_raw}.link` l ON l.id = law.link
              JOIN `{p}.{mb_raw}.link_type` lt ON lt.id = l.link_type
              GROUP BY law.entity1
            ),
            work_iswcs AS (
              SELECT
                work AS work_id,
                MIN(TRIM(iswc)) AS primary_iswc,
                STRING_AGG(DISTINCT TRIM(iswc), ', ' ORDER BY TRIM(iswc)) AS all_iswcs,
                COUNT(DISTINCT TRIM(iswc)) AS iswcs_count
              FROM `{p}.{mb_raw}.iswc`
              GROUP BY work
            ),
            work_langs AS (
              SELECT
                wl.work AS work_id,
                STRING_AGG(DISTINCT lang.name, ', ' ORDER BY lang.name) AS work_languages
              FROM `{p}.{mb_raw}.work_language` wl
              JOIN `{p}.{mb_raw}.language` lang ON lang.id = wl.language
              GROUP BY wl.work
            ),
            candidate_recordings AS (
              SELECT
                rl.*,
                ra.performing_artists,
                ROW_NUMBER() OVER (
                  PARTITION BY rl.work_mbid
                  ORDER BY
                    CASE WHEN rl.is_karaoke OR rl.is_medley OR rl.is_partial THEN 1 ELSE 0 END ASC,
                    CASE WHEN REGEXP_CONTAINS(LOWER(IFNULL(rl.recording_disambiguation, '')), r'first recording|original') THEN 0 ELSE 1 END ASC,
                    CASE WHEN EXISTS(
                      SELECT 1 FROM UNNEST(IFNULL(ra.mb_artist_ids, [])) aid
                      WHERE aid IN UNNEST(IFNULL(wc.premiere_artist_ids, []))
                    ) THEN 0 ELSE 1 END ASC,
                    rl.effective_recording_year ASC NULLS LAST,
                    rl.is_live ASC,
                    CASE WHEN EXISTS(
                      SELECT 1 FROM UNNEST(IFNULL(ra.mb_artist_ids, [])) aid
                      WHERE aid IN UNNEST(IFNULL(wc.creator_artist_ids, []))
                    ) THEN 0 ELSE 1 END ASC,
                    rl.max_spotify_popularity DESC NULLS LAST,
                    rl.recording_mbid ASC
                ) AS rn_original
              FROM recording_level rl
              LEFT JOIN rec_artists ra ON ra.recording_mbid = rl.recording_mbid
              LEFT JOIN work_creators wc ON wc.work_id = rl.work_id
            ),
            canonical_originals AS (
              SELECT
                work_mbid,
                recording_mbid AS original_recording_mbid,
                performing_artists AS original_artists,
                exact_session_date AS original_session_date,
                best_spotify_id AS original_spotify_id,
                all_spotify_ids AS original_all_spotify_ids,
                best_track_name AS original_track_name,
                effective_recording_year AS original_year,
                max_spotify_popularity AS original_popularity
              FROM candidate_recordings
              WHERE rn_original = 1
            ),
            classified_recordings AS (
              SELECT
                rl.*,
                ra.performing_artists,
                COALESCE(
                  rl.recording_mbid = co.original_recording_mbid
                  OR (
                    co.original_session_date IS NOT NULL
                    AND rl.exact_session_date = co.original_session_date
                    AND LOWER(IFNULL(ra.performing_artists, '')) = LOWER(IFNULL(co.original_artists, ''))
                  ),
                  FALSE
                ) AS is_inferred_original
              FROM recording_level rl
              JOIN canonical_originals co ON co.work_mbid = rl.work_mbid
              LEFT JOIN rec_artists ra ON ra.recording_mbid = rl.recording_mbid
            )
            SELECT
              cr.work_mbid,
              ANY_VALUE(cr.work_title) AS work_title,
              ANY_VALUE(cr.work_type) AS work_type,
              ANY_VALUE(wi.primary_iswc) AS primary_iswc,
              ANY_VALUE(wi.all_iswcs) AS all_iswcs,
              COALESCE(ANY_VALUE(wi.iswcs_count), 0) AS iswcs_count,
              ANY_VALUE(wl.work_languages) AS work_languages,
              ANY_VALUE(wc.composers) AS composers,
              ANY_VALUE(wc.lyricists) AS lyricists,
              ANY_VALUE(wc.adapters_arrangers) AS adapters_arrangers,
              ANY_VALUE(wc.creators_list) AS creators_list,
              ANY_VALUE(co.original_recording_mbid) AS original_recording_mbid,
              ANY_VALUE(co.original_spotify_id) AS original_spotify_id,
              ANY_VALUE(co.original_all_spotify_ids) AS original_all_spotify_ids,
              ANY_VALUE(co.original_track_name) AS original_track_name,
              ANY_VALUE(co.original_artists) AS original_artists,
              ANY_VALUE(co.original_session_date) AS original_session_date,
              ANY_VALUE(co.original_year) AS original_year,
              ANY_VALUE(co.original_popularity) AS original_popularity,
              COUNT(DISTINCT cr.recording_mbid) AS total_mb_recordings,
              SUM(cr.spotify_tracks_count) AS total_spotify_tracks,
              COUNT(DISTINCT IF(cr.is_inferred_original, cr.recording_mbid, NULL)) AS inferred_original_recordings_count,
              COUNT(DISTINCT IF(NOT cr.is_inferred_original, cr.recording_mbid, NULL)) AS inferred_cover_recordings_count,
              SUM(IF(cr.is_inferred_original, cr.spotify_tracks_count, 0)) AS inferred_original_tracks_count,
              SUM(IF(NOT cr.is_inferred_original, cr.spotify_tracks_count, 0)) AS inferred_cover_tracks_count,
              COUNT(DISTINCT IF(cr.mb_is_cover, cr.recording_mbid, NULL)) AS mb_flagged_cover_recordings_count,
              COUNT(DISTINCT IF(cr.is_live, cr.recording_mbid, NULL)) AS live_recordings_count,
              COUNT(DISTINCT IF(cr.is_instrumental, cr.recording_mbid, NULL)) AS instrumental_recordings_count,
              MIN(cr.effective_recording_year) AS earliest_year,
              MAX(cr.effective_recording_year) AS latest_year
            FROM classified_recordings cr
            JOIN canonical_originals co ON co.work_mbid = cr.work_mbid
            LEFT JOIN work_creators wc ON wc.work_id = cr.work_id
            LEFT JOIN work_iswcs wi ON wi.work_id = cr.work_id
            LEFT JOIN work_langs wl ON wl.work_id = cr.work_id
            GROUP BY cr.work_mbid;
        """,
        "versions_detail": f"""
            DROP TABLE IF EXISTS `{p}.{sp_marts}.mart_mb_work_versions_detail`;
            CREATE TABLE `{p}.{sp_marts}.mart_mb_work_versions_detail`
            CLUSTER BY work_mbid, is_inferred_original, max_popularity AS
            WITH canonical_track_work AS (
              SELECT
                s.*,
                ROW_NUMBER() OVER (
                  PARTITION BY s.work_mbid, s.track_id
                  ORDER BY
                    CASE WHEN s.recording_disambiguation IS NOT NULL THEN 0 ELSE 1 END ASC,
                    ABS(COALESCE(s.spotify_duration_ms, 0) - COALESCE(s.recording_length_ms, s.spotify_duration_ms, 0)) ASC,
                    COALESCE(s.recording_rating_count, 0) DESC,
                    s.effective_recording_year ASC NULLS LAST,
                    s.recording_mbid ASC
                ) AS rn_track_rec
              FROM `{p}.{sp_enriched}.sat_track_musicbrainz` s
              WHERE s.work_mbid IS NOT NULL
            ),
            dedup_track_rec AS (
              SELECT * EXCEPT(rn_track_rec)
              FROM canonical_track_work
              WHERE rn_track_rec = 1
            ),
            recording_grouped AS (
              SELECT
                work_mbid,
                recording_mbid,
                ANY_VALUE(recording_title) AS recording_title,
                ANY_VALUE(recording_disambiguation) AS recording_disambiguation,
                ANY_VALUE(recording_length_ms) AS recording_length_ms,
                REGEXP_EXTRACT(IFNULL(ANY_VALUE(recording_disambiguation), ''), r'\\b((?:19|20)\\d{{2}}-\\d{{2}}-\\d{{2}})\\b') AS exact_session_date,
                MIN(effective_recording_year) AS performance_year,
                MIN(first_release_year) AS first_release_year,
                MIN(link_begin_year) AS link_begin_year,
                LOGICAL_OR(is_cover) AS mb_is_cover_flag,
                LOGICAL_OR(is_live) AS is_live,
                LOGICAL_OR(is_partial) AS is_partial,
                LOGICAL_OR(is_instrumental) AS is_instrumental,
                LOGICAL_OR(is_medley) AS is_medley,
                LOGICAL_OR(is_karaoke) AS is_karaoke,
                LOGICAL_OR(is_demo) AS is_demo,
                LOGICAL_OR(is_acappella) AS is_acappella,
                COUNT(DISTINCT track_id) AS spotify_tracks_count,
                MAX(spotify_popularity) AS max_popularity,
                ARRAY_AGG(DISTINCT matched_isrc IGNORE NULLS ORDER BY matched_isrc) AS all_isrcs,
                STRING_AGG(DISTINCT matched_isrc, ', ' ORDER BY matched_isrc) AS isrcs_str,
                ARRAY_AGG(track_id ORDER BY spotify_popularity DESC NULLS LAST, track_id ASC)[OFFSET(0)] AS best_track_id,
                ARRAY_AGG(spotify_id ORDER BY spotify_popularity DESC NULLS LAST, spotify_id ASC)[OFFSET(0)] AS best_spotify_id,
                ARRAY_AGG(spotify_name ORDER BY spotify_popularity DESC NULLS LAST, spotify_id ASC)[OFFSET(0)] AS best_track_name,
                ARRAY_AGG(DISTINCT track_id) AS all_track_ids,
                ARRAY_AGG(DISTINCT spotify_id) AS all_spotify_ids
              FROM dedup_track_rec
              GROUP BY work_mbid, recording_mbid
            ),
            rec_artists AS (
              SELECT
                r.gid AS recording_mbid,
                STRING_AGG(CONCAT(a.name, IFNULL(acn.join_phrase, '')), '' ORDER BY acn.position) AS performing_artists,
                ANY_VALUE(ar.name) AS artist_country,
                ANY_VALUE(atype.name) AS artist_type
              FROM `{p}.{mb_raw}.recording` r
              JOIN `{p}.{mb_raw}.artist_credit_name` acn ON acn.artist_credit = r.artist_credit
              JOIN `{p}.{mb_raw}.artist` a ON a.id = acn.artist
              LEFT JOIN `{p}.{mb_raw}.area` ar ON ar.id = a.area
              LEFT JOIN `{p}.{mb_raw}.artist_type` atype ON atype.id = a.type
              WHERE r.gid IN (SELECT DISTINCT recording_mbid FROM recording_grouped)
              GROUP BY r.gid
            ),
            rec_credits_summary AS (
              SELECT
                recording_mbid,
                STRING_AGG(DISTINCT IF(role = 'producer', artist_name, NULL), ', ') AS producers,
                STRING_AGG(DISTINCT IF(role IN ('arranger', 'instrument arranger', 'conductor'), CONCAT(artist_name, ' (', role, ')'), NULL), ', ') AS arrangers_conductors,
                STRING_AGG(
                  DISTINCT IF(
                    role IN ('instrument', 'vocal'),
                    CONCAT(artist_name, IF(ARRAY_LENGTH(attributes) > 0, CONCAT(' [', ARRAY_TO_STRING(attributes, ', '), ']'), ' [vocal]')),
                    NULL
                  ),
                  '; '
                  LIMIT 15
                ) AS featured_performers_instruments,
                COUNT(*) AS studio_credits_count
              FROM `{p}.{sp_marts}.mart_mb_recording_credits`
              GROUP BY recording_mbid
            ),
            version_flags AS (
              SELECT
                rg.*,
                ws.work_title AS canonical_work_title,
                ws.original_recording_mbid,
                ws.original_artists,
                ws.original_session_date,
                ra.performing_artists,
                ra.artist_country,
                ra.artist_type,
                rcs.producers,
                rcs.arrangers_conductors,
                rcs.featured_performers_instruments,
                COALESCE(rcs.studio_credits_count, 0) AS studio_credits_count,
                COALESCE(
                  rg.recording_mbid = ws.original_recording_mbid
                  OR (
                    ws.original_session_date IS NOT NULL
                    AND rg.exact_session_date = ws.original_session_date
                    AND LOWER(IFNULL(ra.performing_artists, '')) = LOWER(IFNULL(ws.original_artists, ''))
                  ),
                  FALSE
                ) AS is_inferred_original
              FROM recording_grouped rg
              JOIN `{p}.{sp_marts}.mart_mb_works_summary` ws ON ws.work_mbid = rg.work_mbid
              LEFT JOIN rec_artists ra ON ra.recording_mbid = rg.recording_mbid
              LEFT JOIN rec_credits_summary rcs ON rcs.recording_mbid = rg.recording_mbid
            )
            SELECT
              vf.work_mbid,
              vf.canonical_work_title AS work_title,
              vf.recording_mbid,
              vf.recording_title,
              vf.recording_disambiguation,
              vf.is_inferred_original,
              NOT vf.is_inferred_original AS is_inferred_cover,
              CASE
                WHEN vf.is_inferred_original THEN 'Original Recording'
                WHEN vf.is_karaoke THEN 'Karaoke'
                WHEN vf.is_medley THEN 'Medley'
                WHEN vf.is_partial THEN 'Partial'
                WHEN vf.is_live AND vf.is_instrumental THEN 'Live Instrumental Cover'
                WHEN vf.is_live THEN 'Live Cover'
                WHEN vf.is_instrumental THEN 'Instrumental Cover'
                WHEN vf.is_acappella THEN 'A Cappella Cover'
                WHEN vf.is_demo THEN 'Demo'
                ELSE 'Studio Cover'
              END AS version_category,
              vf.mb_is_cover_flag,
              vf.is_live,
              vf.is_partial,
              vf.is_instrumental,
              vf.is_medley,
              vf.is_karaoke,
              vf.performing_artists,
              vf.artist_country,
              vf.artist_type,
              vf.producers,
              vf.arrangers_conductors,
              vf.featured_performers_instruments,
              vf.studio_credits_count,
              vf.performance_year,
              vf.first_release_year,
              vf.link_begin_year,
              vf.spotify_tracks_count,
              vf.isrcs_str,
              vf.all_isrcs,
              vf.best_track_id,
              vf.best_spotify_id,
              vf.best_track_name,
              vf.all_track_ids,
              vf.all_spotify_ids,
              vf.max_popularity,
              ROUND(COALESCE(vf.recording_length_ms, af.spotify_duration_ms) / 1000.0, 2) AS duration_sec,
              af.spotify_tempo AS tempo,
              af.spotify_energy AS energy,
              af.spotify_valence AS valence,
              af.spotify_danceability AS danceability,
              af.spotify_acousticness AS acousticness,
              af.spotify_key AS musical_key,
              af.spotify_mode AS musical_mode
            FROM version_flags vf
            LEFT JOIN `{p}.{sp_raw}.fact_track_audio_features` af ON af.track_id = vf.best_track_id;
        """,
        "artist_profile": f"""
            DROP TABLE IF EXISTS `{p}.{sp_marts}.mart_mb_artist_cover_profile`;
            CREATE TABLE `{p}.{sp_marts}.mart_mb_artist_cover_profile`
            CLUSTER BY total_works_performed, artist_mbid AS
            WITH artist_versions AS (
              SELECT
                a.gid AS artist_mbid,
                a.name AS artist_name,
                atype.name AS artist_type,
                ar.name AS artist_country,
                vd.work_mbid,
                vd.is_inferred_original,
                vd.is_inferred_cover,
                vd.is_live,
                vd.max_popularity
              FROM `{p}.{sp_marts}.mart_mb_work_versions_detail` vd
              JOIN `{p}.{mb_raw}.recording` r ON r.gid = vd.recording_mbid
              JOIN `{p}.{mb_raw}.artist_credit_name` acn ON acn.artist_credit = r.artist_credit
              JOIN `{p}.{mb_raw}.artist` a ON a.id = acn.artist
              LEFT JOIN `{p}.{mb_raw}.artist_type` atype ON atype.id = a.type
              LEFT JOIN `{p}.{mb_raw}.area` ar ON ar.id = a.area
            )
            SELECT
              artist_mbid,
              ANY_VALUE(artist_name) AS artist_name,
              ANY_VALUE(artist_type) AS artist_type,
              ANY_VALUE(artist_country) AS artist_country,
              COUNT(DISTINCT work_mbid) AS total_works_performed,
              COUNT(DISTINCT IF(is_inferred_original, work_mbid, NULL)) AS original_works_count,
              COUNT(DISTINCT IF(is_inferred_cover, work_mbid, NULL)) AS covered_works_count,
              ROUND(
                SAFE_DIVIDE(
                  COUNT(DISTINCT IF(is_inferred_cover, work_mbid, NULL)) * 100.0,
                  COUNT(DISTINCT work_mbid)
                ),
                2
              ) AS cover_ratio_pct,
              COUNTIF(is_live) AS live_performances_count,
              MAX(max_popularity) AS max_track_popularity
            FROM artist_versions
            GROUP BY artist_mbid
            HAVING COUNT(DISTINCT work_mbid) >= 5;
        """,
        "csi_dataset": f"""
            CREATE OR REPLACE TABLE `{p}.{sp_marts}.mart_mb_csi_dataset` AS
            WITH eligible_works AS (
              SELECT
                ws.work_mbid,
                CASE
                  WHEN ws.work_type IS NOT NULL THEN ws.work_type
                  ELSE p.predicted_type
                END AS resolved_type,
                CASE
                  WHEN ws.work_type IS NOT NULL THEN 'musicbrainz'
                  ELSE 'ml_predicted'
                END AS type_source,
                COALESCE(p.prob_song, IF(ws.work_type = 'Song', 1.0, 0.0)) AS prob_song,
                COALESCE(
                  p.prob_classical,
                  IF(
                    ws.work_type IN (
                      'Aria', 'Sonata', 'Concerto', 'Symphony', 'Overture', 'Opera',
                      'Étude', 'Suite', 'Mass', 'Cantata', 'Quartet', 'Motet',
                      'Symphonic poem', 'Oratorio', 'Ballet', 'Partita', 'Madrigal'
                    ),
                    1.0,
                    0.0
                  )
                ) AS prob_classical
              FROM `{p}.{sp_marts}.mart_mb_works_summary` ws
              LEFT JOIN `{p}.{sp_marts}.mart_mb_work_type_predictions` p
                ON p.work_mbid = ws.work_mbid
              WHERE ws.inferred_cover_recordings_count >= 1
                AND COALESCE(ws.work_type, '') NOT IN ('Prose', 'Audio drama', 'Poem', 'Play')
                AND NOT (ws.work_type IS NULL AND p.predicted_type = 'Spoken')
                AND LOWER(TRIM(ws.work_title)) NOT IN ('4′33″', "4'33\\"", 'vexations', 'canto ostinato')
            )
            SELECT
              vd.*,
              ew.resolved_type,
              ew.type_source,
              ew.prob_song,
              ew.prob_classical
            FROM `{p}.{sp_marts}.mart_mb_work_versions_detail` vd
            JOIN eligible_works ew ON ew.work_mbid = vd.work_mbid
            WHERE vd.version_category NOT IN ('Karaoke', 'Medley', 'Partial')
            QUALIFY COUNTIF(vd.is_inferred_cover) OVER (PARTITION BY vd.work_mbid) >= 1;
        """,
    }


def get_postgres_queries(sp_schema: str, mb_raw_schema: str, out_schema: str) -> dict[str, str]:
    return {
        "ensure_schemas": f"CREATE SCHEMA IF NOT EXISTS {out_schema};",
        "sat_track": f"""
            DROP TABLE IF EXISTS {out_schema}.sat_track_musicbrainz CASCADE;
            CREATE TABLE {out_schema}.sat_track_musicbrainz AS
            WITH clean_spotify_tracks AS (
              SELECT
                id AS track_id,
                spotify_id,
                spotify_name,
                spotify_popularity,
                spotify_duration_ms,
                album_id,
                UPPER(REGEXP_REPLACE(TRIM(spotify_isrc), '[^A-Za-z0-9]', '', 'g')) AS clean_isrc
              FROM {sp_schema}.dim_tracks
              WHERE spotify_isrc IS NOT NULL
                AND LENGTH(REGEXP_REPLACE(TRIM(spotify_isrc), '[^A-Za-z0-9]', '', 'g')) = 12
            ),
            matched_recordings AS (
              SELECT
                st.track_id,
                st.spotify_id,
                st.spotify_name,
                st.spotify_popularity,
                st.spotify_duration_ms,
                st.album_id,
                st.clean_isrc AS matched_isrc,
                r.id AS recording_id,
                r.gid AS recording_mbid,
                r.name AS recording_title,
                r.length AS recording_length_ms,
                NULLIF(r.comment, '') AS recording_disambiguation,
                rm.rating AS recording_rating,
                rm.rating_count AS recording_rating_count,
                NULLIF(SUBSTRING(TRIM(al.spotify_release_date) FROM '^[0-9]{{4}}'), '')::INT AS first_release_year
              FROM clean_spotify_tracks st
              LEFT JOIN {sp_schema}.dim_albums al ON al.id = st.album_id
              JOIN {mb_raw_schema}.isrc i
                ON UPPER(REGEXP_REPLACE(TRIM(i.isrc), '[^A-Za-z0-9]', '', 'g')) = st.clean_isrc
              JOIN {mb_raw_schema}.recording r ON r.id = i.recording
              LEFT JOIN {mb_raw_schema}.recording_meta rm ON rm.id = r.id
            )
            SELECT
              mr.track_id,
              mr.spotify_id,
              mr.spotify_name,
              mr.spotify_popularity,
              mr.spotify_duration_ms,
              mr.album_id,
              mr.matched_isrc,
              mr.recording_id,
              mr.recording_mbid,
              mr.recording_title,
              mr.recording_length_ms,
              mr.recording_disambiguation,
              mr.recording_rating,
              mr.recording_rating_count,
              mr.first_release_year,
              w.id AS work_id,
              w.gid AS work_mbid,
              w.name AS work_title,
              wt.name AS work_type,
              wm.rating AS work_rating,
              wm.rating_count AS work_rating_count,
              lt.name AS link_type,
              MIN(l.begin_date_year) AS link_begin_year,
              MAX(l.end_date_year) AS link_end_year,
              NULLIF(
                LEAST(
                  COALESCE(MIN(l.begin_date_year), 9999),
                  COALESCE(mr.first_release_year, 9999),
                  COALESCE(NULLIF(SUBSTRING(COALESCE(mr.recording_disambiguation, '') FROM '\\m(19[0-9]{{2}}|20[0-9]{{2}})\\M'), '')::INT, 9999)
                ),
                9999
              ) AS effective_recording_year,
              BOOL_OR(COALESCE(lat.name = 'cover', FALSE)) AS is_cover,
              BOOL_OR(COALESCE(lat.name = 'live', FALSE)) AS is_live,
              BOOL_OR(COALESCE(lat.name = 'partial', FALSE)) AS is_partial,
              BOOL_OR(COALESCE(lat.name = 'instrumental', FALSE)) AS is_instrumental,
              BOOL_OR(COALESCE(lat.name = 'medley', FALSE)) AS is_medley,
              BOOL_OR(COALESCE(lat.name = 'karaoke', FALSE)) AS is_karaoke,
              BOOL_OR(COALESCE(lat.name = 'demo', FALSE)) AS is_demo,
              BOOL_OR(COALESCE(lat.name = 'acappella', FALSE)) AS is_acappella
            FROM matched_recordings mr
            LEFT JOIN {mb_raw_schema}.l_recording_work lrw ON lrw.entity0 = mr.recording_id
            LEFT JOIN {mb_raw_schema}.work w ON w.id = lrw.entity1
            LEFT JOIN {mb_raw_schema}.work_type wt ON wt.id = w.type
            LEFT JOIN {mb_raw_schema}.work_meta wm ON wm.id = w.id
            LEFT JOIN {mb_raw_schema}.link l ON l.id = lrw.link
            LEFT JOIN {mb_raw_schema}.link_type lt ON lt.id = l.link_type
            LEFT JOIN {mb_raw_schema}.link_attribute la ON la.link = l.id
            LEFT JOIN {mb_raw_schema}.link_attribute_type lat ON lat.id = la.attribute_type
            GROUP BY
              mr.track_id, mr.spotify_id, mr.spotify_name, mr.spotify_popularity,
              mr.spotify_duration_ms, mr.album_id, mr.matched_isrc,
              mr.recording_id, mr.recording_mbid, mr.recording_title, mr.recording_length_ms,
              mr.recording_disambiguation, mr.recording_rating, mr.recording_rating_count,
              mr.first_release_year,
              w.id, w.gid, w.name, wt.name, wm.rating, wm.rating_count, lt.name;
            CREATE INDEX idx_sat_mb_work ON {out_schema}.sat_track_musicbrainz (work_mbid);
            CREATE INDEX idx_sat_mb_rec ON {out_schema}.sat_track_musicbrainz (recording_mbid);
        """,
        "recording_credits": f"""
            DROP TABLE IF EXISTS {out_schema}.mart_mb_recording_credits CASCADE;
            CREATE TABLE {out_schema}.mart_mb_recording_credits AS
            WITH enriched_recordings AS (
              SELECT DISTINCT recording_id, recording_mbid
              FROM {out_schema}.sat_track_musicbrainz
            )
            SELECT
              er.recording_mbid,
              a.gid AS artist_mbid,
              a.name AS artist_name,
              atype.name AS artist_type,
              ar.name AS artist_country,
              lt.name AS role,
              ARRAY_AGG(DISTINCT lat.name ORDER BY lat.name) FILTER (WHERE lat.name IS NOT NULL) AS attributes,
              MIN(l.begin_date_year) AS credit_begin_year,
              MAX(l.end_date_year) AS credit_end_year
            FROM enriched_recordings er
            JOIN {mb_raw_schema}.l_artist_recording lar ON lar.entity1 = er.recording_id
            JOIN {mb_raw_schema}.artist a ON a.id = lar.entity0
            LEFT JOIN {mb_raw_schema}.artist_type atype ON atype.id = a.type
            LEFT JOIN {mb_raw_schema}.area ar ON ar.id = a.area
            JOIN {mb_raw_schema}.link l ON l.id = lar.link
            JOIN {mb_raw_schema}.link_type lt ON lt.id = l.link_type
            LEFT JOIN {mb_raw_schema}.link_attribute la ON la.link = l.id
            LEFT JOIN {mb_raw_schema}.link_attribute_type lat ON lat.id = la.attribute_type
            GROUP BY
              er.recording_mbid, a.gid, a.name, atype.name, ar.name, lt.name;
            CREATE INDEX idx_mart_rec_credits_rec ON {out_schema}.mart_mb_recording_credits (recording_mbid);
        """,
        "works_summary": f"""
            DROP TABLE IF EXISTS {out_schema}.mart_mb_works_summary CASCADE;
            CREATE TABLE {out_schema}.mart_mb_works_summary AS
            WITH canonical_track_work AS (
              SELECT
                s.*,
                ROW_NUMBER() OVER (
                  PARTITION BY s.work_mbid, s.track_id
                  ORDER BY
                    CASE WHEN s.recording_disambiguation IS NOT NULL THEN 0 ELSE 1 END ASC,
                    ABS(COALESCE(s.spotify_duration_ms, 0) - COALESCE(s.recording_length_ms, s.spotify_duration_ms, 0)) ASC,
                    COALESCE(s.recording_rating_count, 0) DESC,
                    s.effective_recording_year ASC NULLS LAST,
                    s.recording_mbid ASC
                ) AS rn_track_rec
              FROM {out_schema}.sat_track_musicbrainz s
              WHERE s.work_mbid IS NOT NULL
            ),
            dedup_track_rec AS (
              SELECT * FROM canonical_track_work WHERE rn_track_rec = 1
            ),
            recording_level AS (
              SELECT
                work_id,
                work_mbid,
                MAX(work_title) AS work_title,
                MAX(work_type) AS work_type,
                recording_mbid,
                MAX(recording_title) AS recording_title,
                MAX(recording_disambiguation) AS recording_disambiguation,
                SUBSTRING(COALESCE(MAX(recording_disambiguation), '') FROM '\\m((?:19|20)[0-9]{{2}}-[0-9]{{2}}-[0-9]{{2}})\\M') AS exact_session_date,
                MIN(effective_recording_year) AS effective_recording_year,
                MAX(spotify_popularity) AS max_spotify_popularity,
                COUNT(DISTINCT track_id) AS spotify_tracks_count,
                ARRAY_AGG(DISTINCT matched_isrc ORDER BY matched_isrc) FILTER (WHERE matched_isrc IS NOT NULL) AS isrcs,
                (ARRAY_AGG(spotify_id ORDER BY spotify_popularity DESC NULLS LAST, spotify_id ASC))[1] AS best_spotify_id,
                (ARRAY_AGG(spotify_name ORDER BY spotify_popularity DESC NULLS LAST, spotify_id ASC))[1] AS best_track_name,
                ARRAY_AGG(DISTINCT spotify_id) FILTER (WHERE spotify_id IS NOT NULL) AS all_spotify_ids,
                BOOL_OR(is_cover) AS mb_is_cover,
                BOOL_OR(is_live) AS is_live,
                BOOL_OR(is_partial) AS is_partial,
                BOOL_OR(is_instrumental) AS is_instrumental,
                BOOL_OR(is_medley) AS is_medley,
                BOOL_OR(is_karaoke) AS is_karaoke
              FROM dedup_track_rec
              GROUP BY work_id, work_mbid, recording_mbid
            ),
            rec_artists AS (
              SELECT
                r.gid AS recording_mbid,
                STRING_AGG(CONCAT(a.name, COALESCE(acn.join_phrase, '')), '' ORDER BY acn.position) AS performing_artists,
                ARRAY_AGG(DISTINCT a.id) AS mb_artist_ids
              FROM {mb_raw_schema}.recording r
              JOIN {mb_raw_schema}.artist_credit_name acn ON acn.artist_credit = r.artist_credit
              JOIN {mb_raw_schema}.artist a ON a.id = acn.artist
              WHERE r.gid IN (SELECT DISTINCT recording_mbid FROM recording_level)
              GROUP BY r.gid
            ),
            work_creators AS (
              SELECT
                law.entity1 AS work_id,
                ARRAY_AGG(DISTINCT a.id) AS creator_artist_ids,
                ARRAY_AGG(DISTINCT a.id) FILTER (WHERE lt.name = 'premiere') AS premiere_artist_ids,
                STRING_AGG(DISTINCT a.name, ', ' ORDER BY a.name) FILTER (WHERE lt.name IN ('composer', 'writer')) AS composers,
                STRING_AGG(DISTINCT a.name, ', ' ORDER BY a.name) FILTER (WHERE lt.name IN ('lyricist', 'writer')) AS lyricists,
                STRING_AGG(DISTINCT CONCAT(a.name, ' (', lt.name, ')'), ', ') FILTER (WHERE lt.name IN ('translator', 'arranger')) AS adapters_arrangers,
                STRING_AGG(DISTINCT CONCAT(a.name, ' (', lt.name, ')'), '; ') AS creators_list
              FROM {mb_raw_schema}.l_artist_work law
              JOIN {mb_raw_schema}.artist a ON a.id = law.entity0
              JOIN {mb_raw_schema}.link l ON l.id = law.link
              JOIN {mb_raw_schema}.link_type lt ON lt.id = l.link_type
              GROUP BY law.entity1
            ),
            work_iswcs AS (
              SELECT
                work AS work_id,
                MIN(TRIM(iswc)) AS primary_iswc,
                STRING_AGG(DISTINCT TRIM(iswc), ', ' ORDER BY TRIM(iswc)) AS all_iswcs,
                COUNT(DISTINCT TRIM(iswc)) AS iswcs_count
              FROM {mb_raw_schema}.iswc
              GROUP BY work
            ),
            work_langs AS (
              SELECT
                wl.work AS work_id,
                STRING_AGG(DISTINCT lang.name, ', ' ORDER BY lang.name) AS work_languages
              FROM {mb_raw_schema}.work_language wl
              JOIN {mb_raw_schema}.language lang ON lang.id = wl.language
              GROUP BY wl.work
            ),
            candidate_recordings AS (
              SELECT
                rl.*,
                ra.performing_artists,
                ROW_NUMBER() OVER (
                  PARTITION BY rl.work_mbid
                  ORDER BY
                    CASE WHEN rl.is_karaoke OR rl.is_medley OR rl.is_partial THEN 1 ELSE 0 END ASC,
                    CASE WHEN LOWER(COALESCE(rl.recording_disambiguation, '')) ~ '(first recording|original)' THEN 0 ELSE 1 END ASC,
                    CASE WHEN COALESCE(ra.mb_artist_ids, ARRAY[]::INT[]) && COALESCE(wc.premiere_artist_ids, ARRAY[]::INT[]) THEN 0 ELSE 1 END ASC,
                    rl.effective_recording_year ASC NULLS LAST,
                    rl.is_live ASC,
                    CASE WHEN COALESCE(ra.mb_artist_ids, ARRAY[]::INT[]) && COALESCE(wc.creator_artist_ids, ARRAY[]::INT[]) THEN 0 ELSE 1 END ASC,
                    rl.max_spotify_popularity DESC NULLS LAST,
                    rl.recording_mbid ASC
                ) AS rn_original
              FROM recording_level rl
              LEFT JOIN rec_artists ra ON ra.recording_mbid = rl.recording_mbid
              LEFT JOIN work_creators wc ON wc.work_id = rl.work_id
            ),
            canonical_originals AS (
              SELECT
                work_mbid,
                recording_mbid AS original_recording_mbid,
                performing_artists AS original_artists,
                exact_session_date AS original_session_date,
                best_spotify_id AS original_spotify_id,
                all_spotify_ids AS original_all_spotify_ids,
                best_track_name AS original_track_name,
                effective_recording_year AS original_year,
                max_spotify_popularity AS original_popularity
              FROM candidate_recordings
              WHERE rn_original = 1
            ),
            classified_recordings AS (
              SELECT
                rl.*,
                ra.performing_artists,
                COALESCE(
                  rl.recording_mbid = co.original_recording_mbid
                  OR (
                    co.original_session_date IS NOT NULL
                    AND rl.exact_session_date = co.original_session_date
                    AND LOWER(COALESCE(ra.performing_artists, '')) = LOWER(COALESCE(co.original_artists, ''))
                  ),
                  FALSE
                ) AS is_inferred_original
              FROM recording_level rl
              JOIN canonical_originals co ON co.work_mbid = rl.work_mbid
              LEFT JOIN rec_artists ra ON ra.recording_mbid = rl.recording_mbid
            )
            SELECT
              cr.work_mbid,
              MAX(cr.work_title) AS work_title,
              MAX(cr.work_type) AS work_type,
              MAX(wi.primary_iswc) AS primary_iswc,
              MAX(wi.all_iswcs) AS all_iswcs,
              COALESCE(MAX(wi.iswcs_count), 0) AS iswcs_count,
              MAX(wl.work_languages) AS work_languages,
              MAX(wc.composers) AS composers,
              MAX(wc.lyricists) AS lyricists,
              MAX(wc.adapters_arrangers) AS adapters_arrangers,
              MAX(wc.creators_list) AS creators_list,
              MAX(co.original_recording_mbid::TEXT)::UUID AS original_recording_mbid,
              MAX(co.original_spotify_id) AS original_spotify_id,
              MAX(co.original_track_name) AS original_track_name,
              MAX(co.original_artists) AS original_artists,
              MAX(co.original_session_date) AS original_session_date,
              MAX(co.original_year) AS original_year,
              MAX(co.original_popularity) AS original_popularity,
              COUNT(DISTINCT cr.recording_mbid) AS total_mb_recordings,
              SUM(cr.spotify_tracks_count) AS total_spotify_tracks,
              COUNT(DISTINCT cr.recording_mbid) FILTER (WHERE cr.is_inferred_original) AS inferred_original_recordings_count,
              COUNT(DISTINCT cr.recording_mbid) FILTER (WHERE NOT cr.is_inferred_original) AS inferred_cover_recordings_count,
              SUM(CASE WHEN cr.is_inferred_original THEN cr.spotify_tracks_count ELSE 0 END) AS inferred_original_tracks_count,
              SUM(CASE WHEN NOT cr.is_inferred_original THEN cr.spotify_tracks_count ELSE 0 END) AS inferred_cover_tracks_count,
              COUNT(DISTINCT cr.recording_mbid) FILTER (WHERE cr.mb_is_cover) AS mb_flagged_cover_recordings_count,
              COUNT(DISTINCT cr.recording_mbid) FILTER (WHERE cr.is_live) AS live_recordings_count,
              COUNT(DISTINCT cr.recording_mbid) FILTER (WHERE cr.is_instrumental) AS instrumental_recordings_count,
              MIN(cr.effective_recording_year) AS earliest_year,
              MAX(cr.effective_recording_year) AS latest_year
            FROM classified_recordings cr
            JOIN canonical_originals co ON co.work_mbid = cr.work_mbid
            LEFT JOIN work_creators wc ON wc.work_id = cr.work_id
            LEFT JOIN work_iswcs wi ON wi.work_id = cr.work_id
            LEFT JOIN work_langs wl ON wl.work_id = cr.work_id
            GROUP BY cr.work_mbid;
            CREATE UNIQUE INDEX idx_mart_works_summary_pk ON {out_schema}.mart_mb_works_summary (work_mbid);
        """,
        "versions_detail": f"""
            DROP TABLE IF EXISTS {out_schema}.mart_mb_work_versions_detail CASCADE;
            CREATE TABLE {out_schema}.mart_mb_work_versions_detail AS
            WITH canonical_track_work AS (
              SELECT
                s.*,
                ROW_NUMBER() OVER (
                  PARTITION BY s.work_mbid, s.track_id
                  ORDER BY
                    CASE WHEN s.recording_disambiguation IS NOT NULL THEN 0 ELSE 1 END ASC,
                    ABS(COALESCE(s.spotify_duration_ms, 0) - COALESCE(s.recording_length_ms, s.spotify_duration_ms, 0)) ASC,
                    COALESCE(s.recording_rating_count, 0) DESC,
                    s.effective_recording_year ASC NULLS LAST,
                    s.recording_mbid ASC
                ) AS rn_track_rec
              FROM {out_schema}.sat_track_musicbrainz s
              WHERE s.work_mbid IS NOT NULL
            ),
            dedup_track_rec AS (
              SELECT * FROM canonical_track_work WHERE rn_track_rec = 1
            ),
            recording_grouped AS (
              SELECT
                work_mbid,
                recording_mbid,
                MAX(recording_title) AS recording_title,
                MAX(recording_disambiguation) AS recording_disambiguation,
                MAX(recording_length_ms) AS recording_length_ms,
                SUBSTRING(COALESCE(MAX(recording_disambiguation), '') FROM '\\m((?:19|20)[0-9]{{2}}-[0-9]{{2}}-[0-9]{{2}})\\M') AS exact_session_date,
                MIN(effective_recording_year) AS performance_year,
                MIN(first_release_year) AS first_release_year,
                MIN(link_begin_year) AS link_begin_year,
                BOOL_OR(is_cover) AS mb_is_cover_flag,
                BOOL_OR(is_live) AS is_live,
                BOOL_OR(is_partial) AS is_partial,
                BOOL_OR(is_instrumental) AS is_instrumental,
                BOOL_OR(is_medley) AS is_medley,
                BOOL_OR(is_karaoke) AS is_karaoke,
                BOOL_OR(is_demo) AS is_demo,
                BOOL_OR(is_acappella) AS is_acappella,
                COUNT(DISTINCT track_id) AS spotify_tracks_count,
                MAX(spotify_popularity) AS max_popularity,
                ARRAY_AGG(DISTINCT matched_isrc ORDER BY matched_isrc) FILTER (WHERE matched_isrc IS NOT NULL) AS all_isrcs,
                STRING_AGG(DISTINCT matched_isrc, ', ' ORDER BY matched_isrc) AS isrcs_str,
                (ARRAY_AGG(track_id ORDER BY spotify_popularity DESC NULLS LAST, track_id ASC))[1] AS best_track_id,
                (ARRAY_AGG(spotify_id ORDER BY spotify_popularity DESC NULLS LAST, spotify_id ASC))[1] AS best_spotify_id,
                (ARRAY_AGG(spotify_name ORDER BY spotify_popularity DESC NULLS LAST, spotify_id ASC))[1] AS best_track_name,
                ARRAY_AGG(DISTINCT track_id) AS all_track_ids,
                ARRAY_AGG(DISTINCT spotify_id) AS all_spotify_ids
              FROM dedup_track_rec
              GROUP BY work_mbid, recording_mbid
            ),
            rec_artists AS (
              SELECT
                r.gid AS recording_mbid,
                STRING_AGG(CONCAT(a.name, COALESCE(acn.join_phrase, '')), '' ORDER BY acn.position) AS performing_artists,
                MAX(ar.name) AS artist_country,
                MAX(atype.name) AS artist_type
              FROM {mb_raw_schema}.recording r
              JOIN {mb_raw_schema}.artist_credit_name acn ON acn.artist_credit = r.artist_credit
              JOIN {mb_raw_schema}.artist a ON a.id = acn.artist
              LEFT JOIN {mb_raw_schema}.area ar ON ar.id = a.area
              LEFT JOIN {mb_raw_schema}.artist_type atype ON atype.id = a.type
              WHERE r.gid IN (SELECT DISTINCT recording_mbid FROM recording_grouped)
              GROUP BY r.gid
            ),
            rec_credits_summary AS (
              SELECT
                recording_mbid,
                STRING_AGG(DISTINCT artist_name, ', ') FILTER (WHERE role = 'producer') AS producers,
                STRING_AGG(DISTINCT CONCAT(artist_name, ' (', role, ')'), ', ') FILTER (WHERE role IN ('arranger', 'instrument arranger', 'conductor')) AS arrangers_conductors,
                STRING_AGG(
                  DISTINCT CONCAT(artist_name, CASE WHEN COALESCE(ARRAY_LENGTH(attributes, 1), 0) > 0 THEN CONCAT(' [', ARRAY_TO_STRING(attributes, ', '), ']') ELSE ' [vocal]' END),
                  '; '
                ) FILTER (WHERE role IN ('instrument', 'vocal')) AS featured_performers_instruments,
                COUNT(*) AS studio_credits_count
              FROM {out_schema}.mart_mb_recording_credits
              GROUP BY recording_mbid
            ),
            version_flags AS (
              SELECT
                rg.*,
                ws.work_title AS canonical_work_title,
                ws.original_recording_mbid,
                ws.original_artists,
                ws.original_session_date,
                ra.performing_artists,
                ra.artist_country,
                ra.artist_type,
                rcs.producers,
                rcs.arrangers_conductors,
                rcs.featured_performers_instruments,
                COALESCE(rcs.studio_credits_count, 0) AS studio_credits_count,
                COALESCE(
                  rg.recording_mbid = ws.original_recording_mbid
                  OR (
                    ws.original_session_date IS NOT NULL
                    AND rg.exact_session_date = ws.original_session_date
                    AND LOWER(COALESCE(ra.performing_artists, '')) = LOWER(COALESCE(ws.original_artists, ''))
                  ),
                  FALSE
                ) AS is_inferred_original
              FROM recording_grouped rg
              JOIN {out_schema}.mart_mb_works_summary ws ON ws.work_mbid = rg.work_mbid
              LEFT JOIN rec_artists ra ON ra.recording_mbid = rg.recording_mbid
              LEFT JOIN rec_credits_summary rcs ON rcs.recording_mbid = rg.recording_mbid
            )
            SELECT
              vf.work_mbid,
              vf.canonical_work_title AS work_title,
              vf.recording_mbid,
              vf.recording_title,
              vf.recording_disambiguation,
              vf.is_inferred_original,
              NOT vf.is_inferred_original AS is_inferred_cover,
              CASE
                WHEN vf.is_inferred_original THEN 'Original Recording'
                WHEN vf.is_karaoke THEN 'Karaoke'
                WHEN vf.is_medley THEN 'Medley'
                WHEN vf.is_partial THEN 'Partial'
                WHEN vf.is_live AND vf.is_instrumental THEN 'Live Instrumental Cover'
                WHEN vf.is_live THEN 'Live Cover'
                WHEN vf.is_instrumental THEN 'Instrumental Cover'
                WHEN vf.is_acappella THEN 'A Cappella Cover'
                WHEN vf.is_demo THEN 'Demo'
                ELSE 'Studio Cover'
              END AS version_category,
              vf.mb_is_cover_flag,
              vf.is_live,
              vf.is_partial,
              vf.is_instrumental,
              vf.is_medley,
              vf.is_karaoke,
              vf.performing_artists,
              vf.artist_country,
              vf.artist_type,
              vf.producers,
              vf.arrangers_conductors,
              vf.featured_performers_instruments,
              vf.studio_credits_count,
              vf.performance_year,
              vf.first_release_year,
              vf.link_begin_year,
              vf.spotify_tracks_count,
              vf.isrcs_str,
              vf.all_isrcs,
              vf.best_track_id,
              vf.best_spotify_id,
              vf.best_track_name,
              vf.all_track_ids,
              vf.all_spotify_ids,
              vf.max_popularity,
              ROUND(COALESCE(vf.recording_length_ms, af.spotify_duration_ms) / 1000.0, 2) AS duration_sec,
              af.spotify_tempo AS tempo,
              af.spotify_energy AS energy,
              af.spotify_valence AS valence,
              af.spotify_danceability AS danceability,
              af.spotify_acousticness AS acousticness,
              af.spotify_key AS musical_key,
              af.spotify_mode AS musical_mode
            FROM version_flags vf
            LEFT JOIN (
              SELECT DISTINCT ON (track_id) *
              FROM {sp_schema}.fact_track_audio_features
              ORDER BY track_id, spotify_null_response ASC NULLS LAST
            ) af ON af.track_id = vf.best_track_id;
            CREATE INDEX idx_mart_versions_work ON {out_schema}.mart_mb_work_versions_detail (work_mbid);
        """,
        "artist_profile": f"""
            DROP TABLE IF EXISTS {out_schema}.mart_mb_artist_cover_profile CASCADE;
            CREATE TABLE {out_schema}.mart_mb_artist_cover_profile AS
            WITH artist_versions AS (
              SELECT
                a.gid AS artist_mbid,
                a.name AS artist_name,
                atype.name AS artist_type,
                ar.name AS artist_country,
                vd.work_mbid,
                vd.is_inferred_original,
                vd.is_inferred_cover,
                vd.is_live,
                vd.max_popularity
              FROM {out_schema}.mart_mb_work_versions_detail vd
              JOIN {mb_raw_schema}.recording r ON r.gid = vd.recording_mbid
              JOIN {mb_raw_schema}.artist_credit_name acn ON acn.artist_credit = r.artist_credit
              JOIN {mb_raw_schema}.artist a ON a.id = acn.artist
              LEFT JOIN {mb_raw_schema}.artist_type atype ON atype.id = a.type
              LEFT JOIN {mb_raw_schema}.area ar ON ar.id = a.area
            )
            SELECT
              artist_mbid,
              MAX(artist_name) AS artist_name,
              MAX(artist_type) AS artist_type,
              MAX(artist_country) AS artist_country,
              COUNT(DISTINCT work_mbid) AS total_works_performed,
              COUNT(DISTINCT work_mbid) FILTER (WHERE is_inferred_original) AS original_works_count,
              COUNT(DISTINCT work_mbid) FILTER (WHERE is_inferred_cover) AS covered_works_count,
              ROUND(
                (COUNT(DISTINCT work_mbid) FILTER (WHERE is_inferred_cover) * 100.0) / NULLIF(COUNT(DISTINCT work_mbid), 0),
                2
              ) AS cover_ratio_pct,
              COUNT(*) FILTER (WHERE is_live) AS live_performances_count,
              MAX(max_popularity) AS max_track_popularity
            FROM artist_versions
            GROUP BY artist_mbid
            HAVING COUNT(DISTINCT work_mbid) >= 5;
            CREATE UNIQUE INDEX idx_mart_artist_profile_pk ON {out_schema}.mart_mb_artist_cover_profile (artist_mbid);
        """,
        "csi_dataset": f"""
            CREATE TABLE IF NOT EXISTS {out_schema}.mart_mb_work_type_predictions (
              work_mbid UUID,
              work_title TEXT,
              original_artists TEXT,
              predicted_type TEXT,
              prob_song DOUBLE PRECISION,
              prob_classical DOUBLE PRECISION,
              prob_spoken DOUBLE PRECISION,
              avg_speechiness DOUBLE PRECISION,
              avg_instrumentalness DOUBLE PRECISION,
              has_conductor_or_orchestra INT,
              inferred_cover_recordings_count BIGINT
            );

            DROP TABLE IF EXISTS {out_schema}.mart_mb_csi_dataset CASCADE;
            CREATE TABLE {out_schema}.mart_mb_csi_dataset AS
            WITH eligible_works AS (
              SELECT
                ws.work_mbid,
                CASE
                  WHEN ws.work_type IS NOT NULL THEN ws.work_type
                  ELSE p.predicted_type
                END AS resolved_type,
                CASE
                  WHEN ws.work_type IS NOT NULL THEN 'musicbrainz'
                  WHEN p.predicted_type IS NOT NULL THEN 'ml_predicted'
                  ELSE 'unclassified'
                END AS type_source,
                COALESCE(p.prob_song, CASE WHEN ws.work_type = 'Song' THEN 1.0 ELSE 0.0 END) AS prob_song,
                COALESCE(
                  p.prob_classical,
                  CASE
                    WHEN ws.work_type IN (
                      'Aria', 'Sonata', 'Concerto', 'Symphony', 'Overture', 'Opera',
                      'Étude', 'Suite', 'Mass', 'Cantata', 'Quartet', 'Motet',
                      'Symphonic poem', 'Oratorio', 'Ballet', 'Partita', 'Madrigal'
                    ) THEN 1.0
                    ELSE 0.0
                  END
                ) AS prob_classical
              FROM {out_schema}.mart_mb_works_summary ws
              LEFT JOIN {out_schema}.mart_mb_work_type_predictions p
                ON p.work_mbid = ws.work_mbid
              WHERE ws.inferred_cover_recordings_count >= 1
                AND COALESCE(ws.work_type, '') NOT IN ('Prose', 'Audio drama', 'Poem', 'Play')
                AND NOT (ws.work_type IS NULL AND COALESCE(p.predicted_type, '') = 'Spoken')
                AND LOWER(TRIM(ws.work_title)) NOT IN ('4′33″', '4''33"', 'vexations', 'canto ostinato')
            ),
            filtered_versions AS (
              SELECT
                vd.*,
                ew.resolved_type,
                ew.type_source,
                ew.prob_song,
                ew.prob_classical,
                COUNT(*) FILTER (WHERE vd.is_inferred_cover) OVER (PARTITION BY vd.work_mbid) AS valid_cover_count
              FROM {out_schema}.mart_mb_work_versions_detail vd
              JOIN eligible_works ew ON ew.work_mbid = vd.work_mbid
              WHERE vd.version_category NOT IN ('Karaoke', 'Medley', 'Partial')
            )
            SELECT
              work_mbid, work_title, recording_mbid, recording_title, recording_disambiguation,
              is_inferred_original, is_inferred_cover, version_category, mb_is_cover_flag,
              is_live, is_partial, is_instrumental, is_medley, is_karaoke,
              performing_artists, artist_country, artist_type, producers, arrangers_conductors,
              featured_performers_instruments, studio_credits_count,
              performance_year, first_release_year, link_begin_year,
              spotify_tracks_count, isrcs_str, all_isrcs,
              best_track_id, best_spotify_id, best_track_name, all_track_ids, all_spotify_ids,
              max_popularity, duration_sec, tempo, energy, valence, danceability, acousticness,
              musical_key, musical_mode,
              resolved_type, type_source, prob_song, prob_classical
            FROM filtered_versions
            WHERE valid_cover_count >= 1;
            CREATE INDEX idx_mart_csi_work ON {out_schema}.mart_mb_csi_dataset (work_mbid);
            CREATE INDEX idx_mart_csi_type ON {out_schema}.mart_mb_csi_dataset (resolved_type, type_source);
        """,
    }


def run_bigquery(args: argparse.Namespace) -> None:
    from google.cloud import bigquery

    client = bigquery.Client(project=args.project_id, location=args.location)
    queries = get_bigquery_queries(
        args.project_id, args.sp_raw, args.mb_raw, args.sp_enriched, args.sp_marts
    )
    steps = (
        ["ensure_schemas", "sat_track", "recording_credits", "works_summary", "versions_detail", "artist_profile", "csi_dataset"]
        if args.step == "all"
        else ["ensure_schemas", args.step]
    )

    for step in steps:
        t0 = time.time()
        print(f"[BigQuery] Running step: {step} ...")
        job = client.query(queries[step])
        job.result()
        print(f"[BigQuery] Completed {step} in {time.time() - t0:.1f}s")


def run_postgres(args: argparse.Namespace) -> None:
    import psycopg2

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "spotify_db"),
        user=os.getenv("POSTGRES_USER", "spotify"),
        password=os.getenv("POSTGRES_PASSWORD", "spotify"),
    )
    queries = get_postgres_queries(args.pg_sp_schema, args.pg_mb_raw_schema, args.pg_out_schema)
    steps = (
        ["ensure_schemas", "sat_track", "recording_credits", "works_summary", "versions_detail", "artist_profile", "csi_dataset"]
        if args.step == "all"
        else ["ensure_schemas", args.step]
    )

    with conn, conn.cursor() as cur:
        cur.execute("SET max_parallel_workers_per_gather = 0;")
        cur.execute("SET work_mem = '512MB';")
        for step in steps:
          t0 = time.time()
          print(f"[PostgreSQL] Running step: {step} ...", flush=True)
          if step == "versions_detail":
              cur.execute("SET enable_nestloop = off;")
          cur.execute(queries[step])
          if step == "versions_detail":
              cur.execute("SET enable_nestloop = on;")
          print(f"[PostgreSQL] Completed {step} in {time.time() - t0:.1f}s", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Spotify x MusicBrainz enrichment pipeline.")
    parser.add_argument("--backend", choices=["bigquery", "postgres"], default="bigquery")
    parser.add_argument(
        "--step",
        choices=["all", "sat_track", "recording_credits", "works_summary", "versions_detail", "artist_profile", "csi_dataset"],
        default="all",
    )
    # BigQuery options
    parser.add_argument("--project-id", default=os.getenv("GCP_PROJECT_ID", "spotify-mb-works-covers"))
    parser.add_argument("--location", default="EU")
    parser.add_argument("--sp-raw", default="spotify_data_raw")
    parser.add_argument("--mb-raw", default="musicbrainz_raw")
    parser.add_argument("--sp-enriched", default="spotify_musicbrainz_enriched")
    parser.add_argument("--sp-marts", default="spotify_data_marts")
    # PostgreSQL options
    parser.add_argument("--pg-sp-schema", default="public")
    parser.add_argument("--pg-mb-raw-schema", default="musicbrainz_raw")
    parser.add_argument("--pg-out-schema", default="mb")
    args = parser.parse_args()

    if args.backend == "bigquery":
        run_bigquery(args)
    else:
        run_postgres(args)


if __name__ == "__main__":
    main()