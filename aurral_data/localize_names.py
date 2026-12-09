import asyncio
import json
import os
import tempfile
from pathlib import Path

import asyncpg

import build
from build import LATIN_RE, clean, clean_list, connect, localize_credits, log, preferred_name

DSN = os.environ.get("MUSICBRAINZ_DSN", "postgresql://musicbrainz:musicbrainz@127.0.0.1:5432/musicbrainz_db")
PG_BATCH = 20_000


async def fetch_pg_localization(non_latin_recordings: list[str]) -> tuple[
    dict[str, str],
    dict[str, str],
    dict[str, list[str]],
    dict[str, str],
    dict[str, list[str]],
    dict[str, str],
]:
    db = await asyncpg.connect(DSN)
    try:
        log("localize: fetching English/Latin artist aliases from Postgres")
        artist_rows = await db.fetch("""
            SELECT DISTINCT ON (a.gid) a.gid::text AS gid, aa.name
            FROM artist_alias aa
            JOIN artist a ON a.id = aa.artist
            WHERE (aa.locale LIKE 'en%' AND aa.primary_for_locale)
               OR (
                 a.name !~ '[A-Za-z]'
                 AND (aa.type IS NULL OR aa.type = 1)
                 AND (aa.locale IS NULL OR aa.locale LIKE 'en%')
                 AND aa.name ~ '[A-Za-z]'
                 AND aa.name !~ '[^\\x00-\\x7F\\u00C0-\\u024F\\u1E00-\\u1EFF]'
               )
            ORDER BY
              a.gid,
              (aa.locale LIKE 'en%' AND aa.primary_for_locale) DESC,
              (aa.locale = 'en') DESC,
              (aa.locale LIKE 'en%') DESC,
              (aa.type = 1) DESC,
              aa.type NULLS LAST,
              aa.id ASC
        """)
        artist_en = {row["gid"]: row["name"] for row in artist_rows if clean(row["name"])}
        log(f"localize: {len(artist_en)} English/Latin artist aliases")

        log("localize: fetching release_group aliases from Postgres")
        rg_en_rows = await db.fetch("""
            SELECT DISTINCT ON (rg.gid) rg.gid::text AS gid, rga.name
            FROM release_group_alias rga
            JOIN release_group rg ON rg.id = rga.release_group
            WHERE (rga.locale LIKE 'en%' AND rga.primary_for_locale)
               OR (
                 rg.name !~ '[A-Za-z]'
                 AND (rga.type IS NULL OR rga.type = 1)
                 AND (rga.locale IS NULL OR rga.locale LIKE 'en%')
                 AND rga.name ~ '[A-Za-z]'
                 AND rga.name !~ '[^\\x00-\\x7F\\u00C0-\\u024F\\u1E00-\\u1EFF]'
               )
            ORDER BY
              rg.gid,
              (rga.locale LIKE 'en%' AND rga.primary_for_locale) DESC,
              (rga.locale = 'en') DESC,
              (rga.locale LIKE 'en%') DESC,
              (rga.type = 1) DESC,
              rga.type NULLS LAST,
              rga.id ASC
        """)
        rg_en = {row["gid"]: row["name"] for row in rg_en_rows if clean(row["name"])}

        rg_alias_rows = await db.fetch("""
            SELECT rg.gid::text AS gid, array_agg(DISTINCT rga.name) AS aliases
            FROM release_group_alias rga
            JOIN release_group rg ON rg.id = rga.release_group
            WHERE rga.type IS NULL OR rga.type = 1
            GROUP BY rg.gid
        """)
        rg_aliases = {row["gid"]: clean_list(row["aliases"]) for row in rg_alias_rows}
        log(f"localize: {len(rg_en)} English/Latin album aliases, {len(rg_aliases)} albums with aliases")

        log("localize: fetching recording aliases from Postgres")
        rec_en_rows = await db.fetch("""
            SELECT DISTINCT ON (r.gid) r.gid::text AS gid, ra.name
            FROM recording_alias ra
            JOIN recording r ON r.id = ra.recording
            WHERE (ra.locale LIKE 'en%' AND ra.primary_for_locale)
               OR (
                 r.name !~ '[A-Za-z]'
                 AND (ra.type IS NULL OR ra.type = 1)
                 AND (ra.locale IS NULL OR ra.locale LIKE 'en%')
                 AND ra.name ~ '[A-Za-z]'
                 AND ra.name !~ '[^\\x00-\\x7F\\u00C0-\\u024F\\u1E00-\\u1EFF]'
               )
            ORDER BY
              r.gid,
              (ra.locale LIKE 'en%' AND ra.primary_for_locale) DESC,
              (ra.locale = 'en') DESC,
              (ra.locale LIKE 'en%') DESC,
              (ra.type = 1) DESC,
              ra.type NULLS LAST,
              ra.id ASC
        """)
        rec_en = {row["gid"]: row["name"] for row in rec_en_rows if clean(row["name"])}

        rec_alias_rows = await db.fetch("""
            SELECT r.gid::text AS gid, array_agg(DISTINCT ra.name) AS aliases
            FROM recording_alias ra
            JOIN recording r ON r.id = ra.recording
            GROUP BY r.gid
        """)
        rec_aliases = {row["gid"]: clean_list(row["aliases"]) for row in rec_alias_rows}
        log(f"localize: {len(rec_en)} primary en recording aliases, {len(rec_aliases)} recordings with aliases")

        rec_latin: dict[str, str] = {}
        log(f"localize: checking Latin recording.name for {len(non_latin_recordings)} non-Latin recordings")
        for start in range(0, len(non_latin_recordings), PG_BATCH):
            chunk = non_latin_recordings[start : start + PG_BATCH]
            rows = await db.fetch(
                "SELECT gid::text AS gid, name FROM recording WHERE gid = ANY($1::uuid[])",
                chunk,
            )
            for row in rows:
                name = clean(row["name"])
                if name and LATIN_RE.search(name):
                    rec_latin[row["gid"]] = name
        log(f"localize: {len(rec_latin)} non-Latin recordings have Latin recording.name")

        return artist_en, rg_en, rg_aliases, rec_en, rec_aliases, rec_latin
    finally:
        await db.close()


def temp_jsonl() -> Path:
    tmp_dir = build.work / "tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    fd, path = tempfile.mkstemp(suffix=".jsonl", dir=str(tmp_dir))
    os.close(fd)
    return Path(path)


def write_alias_table(con, table: str, key_col: str, mapping: dict[str, list[str]]) -> int:
    rows = [(k, v) for k, v in mapping.items() if v]
    if not rows:
        con.execute(f"CREATE OR REPLACE TABLE {table} ({key_col} UUID, aliases VARCHAR[])")
        return 0
    tmp_path = temp_jsonl()
    try:
        with tmp_path.open("w") as tmp:
            for key, aliases in rows:
                tmp.write(json.dumps({key_col: key, "aliases": aliases}, separators=(",", ":"), ensure_ascii=False))
                tmp.write("\n")
        cols = f"{{'{key_col}': 'UUID', 'aliases': 'VARCHAR[]'}}"
        con.execute(
            f"CREATE OR REPLACE TABLE {table} AS "
            f"SELECT * FROM read_json('{tmp_path}', format='newline_delimited', columns={cols})"
        )
    finally:
        if tmp_path.exists():
            tmp_path.unlink()
    return con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def apply_localization(
    con,
    artist_en: dict[str, str],
    rg_en: dict[str, str],
    rg_aliases: dict[str, list[str]],
    rec_en: dict[str, str],
    rec_aliases: dict[str, list[str]],
    rec_latin: dict[str, str],
) -> dict[str, int]:
    con.execute("CREATE OR REPLACE TEMP TABLE en_artists (id UUID, en VARCHAR)")
    if artist_en:
        con.executemany("INSERT INTO en_artists VALUES (?, ?)", list(artist_en.items()))
    artist_rows = con.execute("""
        SELECT c.id::VARCHAR, c.name, c.doc, e.en
        FROM core c
        JOIN en_artists e ON e.id = c.id
    """).fetchall()
    con.execute("DROP TABLE en_artists")

    artist_updates: list[tuple[str, str, str]] = []
    changed_artists: dict[str, str] = {}
    localized_artists: dict[str, str] = {}
    for mbid, old_name, doc_str, en_name in artist_rows:
        resolved, extra = preferred_name(old_name, en_name)
        if resolved != clean(old_name):
            doc = json.loads(doc_str)
            doc["name"] = resolved
            doc["aliases"] = clean_list([*(doc.get("aliases") or []), *extra])
            if not clean(doc.get("sortName")):
                doc["sortName"] = resolved
            artist_updates.append((mbid, resolved, json.dumps(doc, ensure_ascii=False)))
            changed_artists[mbid] = resolved
            localized_artists[mbid] = resolved
        elif clean(old_name) == clean(en_name) and LATIN_RE.search(old_name or ""):
            localized_artists[mbid] = clean(old_name)

    if artist_updates:
        con.execute("CREATE OR REPLACE TEMP TABLE upd_core (id UUID, name VARCHAR, doc VARCHAR)")
        con.executemany("INSERT INTO upd_core VALUES (?, ?, ?)", artist_updates)
        con.execute("UPDATE core SET name = u.name, doc = u.doc FROM upd_core u WHERE core.id = u.id")
        con.execute("DROP TABLE upd_core")
    log(f"localize: updated {len(artist_updates)} artists in core ({len(localized_artists)} total localized)")

    con.execute("CREATE OR REPLACE TEMP TABLE en_rgs (rg UUID, en VARCHAR)")
    if rg_en:
        con.executemany("INSERT INTO en_rgs VALUES (?, ?)", list(rg_en.items()))
    rg_rows = con.execute("""
        SELECT s.rg::VARCHAR, s.title, e.en
        FROM summaries s
        JOIN en_rgs e ON e.rg = s.rg
    """).fetchall()
    con.execute("DROP TABLE en_rgs")

    changed_rgs: dict[str, str] = {}
    localized_rgs: dict[str, str] = {}
    for rg, old_title, en_title in rg_rows:
        resolved, extra = preferred_name(old_title, en_title)
        if resolved != clean(old_title):
            changed_rgs[rg] = resolved
            localized_rgs[rg] = resolved
            if extra:
                rg_aliases[rg] = clean_list([*rg_aliases.get(rg, []), *extra])
        elif clean(old_title) == clean(en_title) and LATIN_RE.search(old_title or ""):
            localized_rgs[rg] = clean(old_title)

    if changed_rgs:
        con.execute("CREATE OR REPLACE TEMP TABLE upd_summaries (rg UUID, title VARCHAR)")
        con.executemany("INSERT INTO upd_summaries VALUES (?, ?)", list(changed_rgs.items()))
        con.execute("UPDATE summaries SET title = u.title FROM upd_summaries u WHERE summaries.rg = u.rg")
        con.execute("DROP TABLE upd_summaries")
    log(f"localize: updated {len(changed_rgs)} album titles in summaries ({len(localized_rgs)} total localized)")

    candidate_recs = set(rec_en) | set(rec_latin)
    con.execute("CREATE OR REPLACE TEMP TABLE cand_recs (recording UUID)")
    if candidate_recs:
        con.executemany("INSERT INTO cand_recs VALUES (?)", [(r,) for r in candidate_recs])
    rec_rows = con.execute("""
        SELECT DISTINCT r.recording::VARCHAR, r.title
        FROM recordings r
        JOIN cand_recs c ON c.recording = r.recording
    """).fetchall()
    con.execute("DROP TABLE cand_recs")

    rec_updates: list[tuple[str, str, str]] = []
    changed_recs: set[str] = set()
    for rec, old_title in rec_rows:
        resolved, extra = preferred_name(old_title, rec_en.get(rec), rec_latin.get(rec))
        if resolved == clean(old_title):
            continue
        rec_updates.append((rec, old_title, resolved))
        changed_recs.add(rec)
        if extra:
            rec_aliases[rec] = clean_list([*rec_aliases.get(rec, []), *extra])

    if rec_updates:
        con.execute("CREATE OR REPLACE TEMP TABLE upd_recs (recording UUID, old_title VARCHAR, new_title VARCHAR)")
        con.executemany("INSERT INTO upd_recs VALUES (?, ?, ?)", rec_updates)
        con.execute(
            "UPDATE recordings SET title = u.new_title FROM upd_recs u "
            "WHERE recordings.recording = u.recording AND recordings.title = u.old_title"
        )
        con.execute("DROP TABLE upd_recs")
    log(f"localize: updated {len(rec_updates)} recording title variants ({len(changed_recs)} recordings)")

    existing_album_aliases: dict[str, list[str]] = {}
    if con.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = 'main' AND table_name = 'album_aliases'"
    ).fetchone():
        for rg, aliases in con.execute("SELECT rg::VARCHAR, aliases FROM album_aliases").fetchall():
            existing_album_aliases[rg] = aliases or []
    for rg, aliases in existing_album_aliases.items():
        rg_aliases[rg] = clean_list([*rg_aliases.get(rg, []), *aliases])

    existing_rec_aliases: dict[str, list[str]] = {}
    if con.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = 'main' AND table_name = 'recording_aliases'"
    ).fetchone():
        for rec, aliases in con.execute("SELECT recording::VARCHAR, aliases FROM recording_aliases").fetchall():
            existing_rec_aliases[rec] = aliases or []
    for rec, aliases in existing_rec_aliases.items():
        rec_aliases[rec] = clean_list([*rec_aliases.get(rec, []), *aliases])

    album_alias_count = write_alias_table(con, "album_aliases", "rg", rg_aliases)
    log(f"localize: album_aliases has {album_alias_count} rows")

    rec_alias_count = write_alias_table(con, "recording_aliases", "recording", rec_aliases)
    log(f"localize: recording_aliases has {rec_alias_count} rows")

    non_latin_alias_recs = {
        rec for rec, aliases in rec_aliases.items()
        if any(not LATIN_RE.search(a) for a in aliases)
    }
    rg_aliases.clear()
    rec_aliases.clear()
    existing_album_aliases.clear()
    existing_rec_aliases.clear()

    rec_resolved: dict[str, str] = {}
    if non_latin_alias_recs:
        nl_path = temp_jsonl()
        try:
            with nl_path.open("w") as tmp:
                for rec in non_latin_alias_recs:
                    tmp.write(f'{{"recording":"{rec}"}}\n')
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE nl_recs AS "
                f"SELECT recording FROM read_json('{nl_path}', format='newline_delimited', columns={{'recording': 'UUID'}})"
            )
        finally:
            if nl_path.exists():
                nl_path.unlink()
        for rec, title in con.execute("""
            SELECT DISTINCT r.recording::VARCHAR, r.title
            FROM recordings r
            JOIN nl_recs n ON n.recording = r.recording
            WHERE regexp_matches(r.title, '[A-Za-z\\x{00C0}-\\x{024F}\\x{1E00}-\\x{1EFF}]')
        """).fetchall():
            rec_resolved[rec] = title
        con.execute("DROP TABLE nl_recs")

    affected_rgs: set[str] = set(changed_rgs)
    if localized_artists:
        con.execute("CREATE OR REPLACE TEMP TABLE loc_artists (artist UUID)")
        con.executemany("INSERT INTO loc_artists VALUES (?)", [(a,) for a in localized_artists])
        for (rg,) in con.execute("""
            SELECT DISTINCT rg::VARCHAR FROM summaries s JOIN loc_artists a ON a.artist = s.artistId
            UNION
            SELECT DISTINCT rg::VARCHAR FROM artist_albums aa JOIN loc_artists a ON a.artist = aa.artist
            UNION
            SELECT DISTINCT rg::VARCHAR FROM credits c JOIN loc_artists a ON a.artist = c.artist
        """).fetchall():
            affected_rgs.add(rg)
        con.execute("DROP TABLE loc_artists")

    if changed_recs:
        con.execute("CREATE OR REPLACE TEMP TABLE loc_recs (recording UUID)")
        tmp_recs_path = temp_jsonl()
        try:
            with tmp_recs_path.open("w") as tmp:
                for rec in changed_recs:
                    tmp.write(f'{{"recording":"{rec}"}}\n')
            con.execute(
                f"INSERT INTO loc_recs SELECT recording FROM read_json('{tmp_recs_path}', "
                "format='newline_delimited', columns={'recording': 'UUID'})"
            )
        finally:
            if tmp_recs_path.exists():
                tmp_recs_path.unlink()
        for (rg,) in con.execute(
            "SELECT DISTINCT r.rg::VARCHAR FROM recordings r JOIN loc_recs c ON c.recording = r.recording"
        ).fetchall():
            affected_rgs.add(rg)
        con.execute("DROP TABLE loc_recs")

    log(f"localize: scanning {len(affected_rgs)} candidate album_docs in one pass")
    docs_updated = 0
    if affected_rgs:
        rgs_path = temp_jsonl()
        con.execute("CREATE OR REPLACE TEMP TABLE target_rgs (rg UUID)")
        try:
            with rgs_path.open("w") as tmp:
                for rg in affected_rgs:
                    tmp.write(f'{{"rg":"{rg}"}}\n')
            con.execute(
                f"INSERT INTO target_rgs SELECT rg FROM read_json('{rgs_path}', "
                "format='newline_delimited', columns={'rg': 'UUID'})"
            )
        finally:
            if rgs_path.exists():
                rgs_path.unlink()

        upd_path = temp_jsonl()
        with upd_path.open("w") as out_file:
            cursor = con.execute("""
                SELECT d.rg::VARCHAR, d.doc
                FROM album_docs d
                JOIN target_rgs t ON t.rg = d.rg
            """)
            scanned = 0
            while rows := cursor.fetchmany(5_000):
                for rg, doc_str in rows:
                    scanned += 1
                    doc = json.loads(doc_str)
                    changed = False

                    known_names_by_id: dict[str, set[str]] = {}
                    local_artist_names: dict[str, str] = {}
                    for artist in doc.get("artists") or []:
                        aid = artist.get("id")
                        old_name = clean(artist.get("name"))
                        if aid in localized_artists:
                            resolved_artist, extra_artist = preferred_name(old_name, localized_artists[aid])
                            if resolved_artist != old_name:
                                artist["name"] = resolved_artist
                                artist["aliases"] = clean_list([*(artist.get("aliases") or []), *extra_artist])
                                changed = True
                        known = {
                            n.lower()
                            for n in [clean(artist.get("name")), old_name, *(artist.get("aliases") or [])]
                            if n
                        }
                        if aid:
                            known_names_by_id[aid] = known
                            if clean(artist.get("name")):
                                local_artist_names[aid] = clean(artist.get("name"))

                    if rg in localized_rgs:
                        cur_title = clean(doc.get("title"))
                        resolved_title, extra_title = preferred_name(cur_title, localized_rgs[rg])
                        if resolved_title != cur_title:
                            doc["title"] = resolved_title
                            doc["aliases"] = clean_list([*(doc.get("aliases") or []), *extra_title])
                            changed = True

                    for release in doc.get("releases") or []:
                        for track in release.get("tracks") or []:
                            rec = clean(track.get("recordingId"))
                            cur_track = clean(track.get("title"))
                            if rec:
                                resolved_track, extra_track_aliases = preferred_name(
                                    cur_track, rec_en.get(rec), rec_latin.get(rec), rec_resolved.get(rec)
                                )
                                if resolved_track and resolved_track != cur_track:
                                    track["title"] = resolved_track
                                    if extra_track_aliases and not clean(track.get("nativeTitle")):
                                        track["nativeTitle"] = extra_track_aliases[0]
                                    changed = True
                            credits = track.get("credits")
                            if isinstance(credits, list) and credits:
                                localized = localize_credits(credits, localized_artists, local_artist_names)
                                if localized != credits:
                                    track["credits"] = localized
                                    credits = localized
                                    changed = True
                                if len(credits) == 1:
                                    c0 = credits[0]
                                    artist_id = track.get("artistId")
                                    if c0.get("id") == artist_id:
                                        cname = clean(c0.get("name")).lower()
                                        if cname and cname in known_names_by_id.get(artist_id or "", set()):
                                            track.pop("credits", None)
                                            changed = True

                    if changed:
                        docs_updated += 1
                        out_file.write(json.dumps(
                            {"rg": rg, "doc": json.dumps(doc, ensure_ascii=False)},
                            separators=(",", ":"),
                            ensure_ascii=False,
                        ))
                        out_file.write("\n")
                if scanned % 50_000 == 0:
                    log(f"localize: scanned {scanned}/{len(affected_rgs)} album_docs ({docs_updated} changed)")

        con.execute("DROP TABLE target_rgs")
        log(f"localize: applying {docs_updated} updated album_docs")
        try:
            if docs_updated:
                con.execute(
                    f"CREATE OR REPLACE TABLE _localize_upd_docs AS "
                    f"SELECT * FROM read_json('{upd_path}', format='newline_delimited', "
                    f"columns={{'rg': 'UUID', 'doc': 'VARCHAR'}}, maximum_object_size=268435456)"
                )
                try:
                    chunk_size = 25_000
                    for offset in range(0, docs_updated, chunk_size):
                        con.execute(
                            f"UPDATE album_docs SET doc = u.doc, dirty = true "
                            f"FROM (SELECT rg, doc FROM _localize_upd_docs LIMIT {chunk_size} OFFSET {offset}) u "
                            f"WHERE album_docs.rg = u.rg"
                        )
                        con.execute("CHECKPOINT")
                        log(f"localize: applied {min(offset + chunk_size, docs_updated)}/{docs_updated} album_docs")
                finally:
                    con.execute("DROP TABLE IF EXISTS _localize_upd_docs")
        finally:
            if upd_path.exists():
                upd_path.unlink()

    return {
        "artists": len(artist_updates),
        "summaries": len(changed_rgs),
        "recordings": len(rec_updates),
        "album_docs": docs_updated,
    }


def main() -> None:
    con = connect()
    try:
        log("localize: finding non-Latin recordings in build.duckdb")
        non_latin_recs = [
            rec
            for (rec,) in con.execute("""
                SELECT DISTINCT recording::VARCHAR
                FROM recordings
                WHERE length(trim(coalesce(title, ''))) > 0
                  AND NOT regexp_matches(title, '[A-Za-z\\x{00C0}-\\x{024F}\\x{1E00}-\\x{1EFF}]')
            """).fetchall()
        ]
        log(f"localize: {len(non_latin_recs)} distinct non-Latin recordings in DuckDB")
        artist_en, rg_en, rg_aliases, rec_en, rec_aliases, rec_latin = asyncio.run(
            fetch_pg_localization(non_latin_recs)
        )
        counts = apply_localization(con, artist_en, rg_en, rg_aliases, rec_en, rec_aliases, rec_latin)
        log(f"localize: complete {counts}")
    finally:
        con.close()


if __name__ == "__main__":
    main()
