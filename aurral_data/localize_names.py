import asyncio
import json
import os
import tempfile
from pathlib import Path

import asyncpg

from build import LATIN_RE, clean, clean_list, connect, log, preferred_name

DSN = os.environ.get("MUSICBRAINZ_DSN", "postgresql://musicbrainz:musicbrainz@127.0.0.1:5432/musicbrainz_db")
PG_BATCH = 20_000
ALBUM_BATCH = 10_000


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
        log("localize: fetching primary en artist aliases from Postgres")
        artist_rows = await db.fetch("""
            SELECT DISTINCT ON (a.gid) a.gid::text AS gid, aa.name
            FROM artist_alias aa
            JOIN artist a ON a.id = aa.artist
            WHERE aa.locale LIKE 'en%' AND aa.primary_for_locale
            ORDER BY a.gid, (aa.locale = 'en') DESC, aa.type NULLS LAST
        """)
        artist_en = {row["gid"]: row["name"] for row in artist_rows if clean(row["name"])}
        log(f"localize: {len(artist_en)} primary en artist aliases")

        log("localize: fetching release_group aliases from Postgres")
        rg_en_rows = await db.fetch("""
            SELECT DISTINCT ON (rg.gid) rg.gid::text AS gid, rga.name
            FROM release_group_alias rga
            JOIN release_group rg ON rg.id = rga.release_group
            WHERE rga.locale LIKE 'en%' AND rga.primary_for_locale
            ORDER BY rg.gid, (rga.locale = 'en') DESC, rga.type NULLS LAST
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
        log(f"localize: {len(rg_en)} primary en album aliases, {len(rg_aliases)} albums with aliases")

        log("localize: fetching recording aliases from Postgres")
        rec_en_rows = await db.fetch("""
            SELECT DISTINCT ON (r.gid) r.gid::text AS gid, ra.name
            FROM recording_alias ra
            JOIN recording r ON r.id = ra.recording
            WHERE ra.locale LIKE 'en%' AND ra.primary_for_locale
            ORDER BY r.gid, (ra.locale = 'en') DESC, ra.type NULLS LAST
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


def write_alias_table(con, table: str, key_col: str, mapping: dict[str, list[str]]) -> int:
    rows = [(k, v) for k, v in mapping.items() if v]
    if not rows:
        con.execute(f"CREATE OR REPLACE TABLE {table} ({key_col} UUID, aliases VARCHAR[])")
        return 0
    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as tmp:
        tmp_path = Path(tmp.name)
        for key, aliases in rows:
            tmp.write(json.dumps({key_col: key, "aliases": aliases}, separators=(",", ":"), ensure_ascii=False))
            tmp.write("\n")
    try:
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
    changed_artists: dict[str, tuple[str, str]] = {}
    for mbid, old_name, doc_str, en_name in artist_rows:
        resolved, extra = preferred_name(old_name, en_name)
        if resolved == clean(old_name):
            continue
        doc = json.loads(doc_str)
        doc["name"] = resolved
        doc["aliases"] = clean_list([*(doc.get("aliases") or []), *extra])
        if not clean(doc.get("sortName")):
            doc["sortName"] = resolved
        artist_updates.append((mbid, resolved, json.dumps(doc, ensure_ascii=False)))
        changed_artists[mbid] = (old_name, resolved)

    if artist_updates:
        con.execute("CREATE OR REPLACE TEMP TABLE upd_core (id UUID, name VARCHAR, doc VARCHAR)")
        con.executemany("INSERT INTO upd_core VALUES (?, ?, ?)", artist_updates)
        con.execute("UPDATE core SET name = u.name, doc = u.doc FROM upd_core u WHERE core.id = u.id")
        con.execute("DROP TABLE upd_core")
    log(f"localize: updated {len(artist_updates)} artists in core")

    con.execute("CREATE OR REPLACE TEMP TABLE en_rgs (rg UUID, en VARCHAR)")
    if rg_en:
        con.executemany("INSERT INTO en_rgs VALUES (?, ?)", list(rg_en.items()))
    rg_rows = con.execute("""
        SELECT s.rg::VARCHAR, s.title, e.en
        FROM summaries s
        JOIN en_rgs e ON e.rg = s.rg
    """).fetchall()
    con.execute("DROP TABLE en_rgs")

    changed_rgs: dict[str, tuple[str, str]] = {}
    for rg, old_title, en_title in rg_rows:
        resolved, extra = preferred_name(old_title, en_title)
        if resolved == clean(old_title):
            continue
        changed_rgs[rg] = (old_title, resolved)
        if extra:
            rg_aliases[rg] = clean_list([*rg_aliases.get(rg, []), *extra])

    if changed_rgs:
        con.execute("CREATE OR REPLACE TEMP TABLE upd_summaries (rg UUID, title VARCHAR)")
        con.executemany("INSERT INTO upd_summaries VALUES (?, ?)", [(rg, new) for rg, (_, new) in changed_rgs.items()])
        con.execute("UPDATE summaries SET title = u.title FROM upd_summaries u WHERE summaries.rg = u.rg")
        con.execute("DROP TABLE upd_summaries")
    log(f"localize: updated {len(changed_rgs)} album titles in summaries")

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

    album_alias_count = write_alias_table(con, "album_aliases", "rg", rg_aliases)
    log(f"localize: album_aliases has {album_alias_count} rows")

    rec_alias_count = write_alias_table(con, "recording_aliases", "recording", rec_aliases)
    log(f"localize: recording_aliases has {rec_alias_count} rows")

    affected_rgs: set[str] = set(changed_rgs)
    if changed_artists:
        con.execute("CREATE OR REPLACE TEMP TABLE ch_artists (artist UUID)")
        con.executemany("INSERT INTO ch_artists VALUES (?)", [(a,) for a in changed_artists])
        for (rg,) in con.execute("""
            SELECT DISTINCT rg::VARCHAR FROM summaries s JOIN ch_artists a ON a.artist = s.artistId
            UNION
            SELECT DISTINCT rg::VARCHAR FROM artist_albums aa JOIN ch_artists a ON a.artist = aa.artist
            UNION
            SELECT DISTINCT rg::VARCHAR FROM credits c JOIN ch_artists a ON a.artist = c.artist
        """).fetchall():
            affected_rgs.add(rg)
        con.execute("DROP TABLE ch_artists")

    if changed_recs:
        con.execute("CREATE OR REPLACE TEMP TABLE ch_recs (recording UUID)")
        con.executemany("INSERT INTO ch_recs VALUES (?)", [(r,) for r in changed_recs])
        for (rg,) in con.execute(
            "SELECT DISTINCT r.rg::VARCHAR FROM recordings r JOIN ch_recs c ON c.recording = r.recording"
        ).fetchall():
            affected_rgs.add(rg)
        con.execute("DROP TABLE ch_recs")

    affected_list = sorted(affected_rgs)
    log(f"localize: updating {len(affected_list)} affected album_docs")

    docs_updated = 0
    for start in range(0, len(affected_list), ALBUM_BATCH):
        chunk = affected_list[start : start + ALBUM_BATCH]
        con.execute("CREATE OR REPLACE TEMP TABLE batch_rgs (rg UUID)")
        con.executemany("INSERT INTO batch_rgs VALUES (?)", [(rg,) for rg in chunk])
        rows = con.execute("""
            SELECT d.rg::VARCHAR, d.doc
            FROM album_docs d
            JOIN batch_rgs b ON b.rg = d.rg
        """).fetchall()
        con.execute("DROP TABLE batch_rgs")

        batch_updates: list[tuple[str, str]] = []
        for rg, doc_str in rows:
            doc = json.loads(doc_str)
            changed = False

            known_names_by_id: dict[str, set[str]] = {}
            for artist in doc.get("artists") or []:
                aid = artist.get("id")
                old_name = clean(artist.get("name"))
                if aid in changed_artists:
                    prev, new = changed_artists[aid]
                    if old_name != new:
                        artist["name"] = new
                        artist["aliases"] = clean_list([*(artist.get("aliases") or []), old_name, prev])
                        changed = True
                known = {
                    n.lower()
                    for n in [clean(artist.get("name")), old_name, *(artist.get("aliases") or [])]
                    if n
                }
                if aid in changed_artists:
                    known.add(changed_artists[aid][0].lower())
                    known.add(changed_artists[aid][1].lower())
                if aid:
                    known_names_by_id[aid] = known

            if rg in changed_rgs:
                old_title, new_title = changed_rgs[rg]
                cur_title = clean(doc.get("title"))
                if cur_title != new_title:
                    doc["title"] = new_title
                    doc["aliases"] = clean_list([*(doc.get("aliases") or []), cur_title, old_title])
                    changed = True

            for release in doc.get("releases") or []:
                for track in release.get("tracks") or []:
                    rec = clean(track.get("recordingId"))
                    cur_track = clean(track.get("title"))
                    if rec:
                        resolved_track, _ = preferred_name(cur_track, rec_en.get(rec), rec_latin.get(rec))
                        if resolved_track and resolved_track != cur_track:
                            track["title"] = resolved_track
                            changed = True
                    credits = track.get("credits")
                    if isinstance(credits, list) and len(credits) == 1:
                        c0 = credits[0]
                        artist_id = track.get("artistId")
                        if c0.get("id") == artist_id:
                            cname = clean(c0.get("name")).lower()
                            if cname and cname in known_names_by_id.get(artist_id or "", set()):
                                track.pop("credits", None)
                                changed = True

            if changed:
                batch_updates.append((rg, json.dumps(doc, ensure_ascii=False)))

        if batch_updates:
            con.execute("CREATE OR REPLACE TEMP TABLE upd_docs (rg UUID, doc VARCHAR)")
            con.executemany("INSERT INTO upd_docs VALUES (?, ?)", batch_updates)
            con.execute(
                "UPDATE album_docs SET doc = u.doc, dirty = true FROM upd_docs u WHERE album_docs.rg = u.rg"
            )
            con.execute("DROP TABLE upd_docs")
            docs_updated += len(batch_updates)
        if (start + ALBUM_BATCH) % 50_000 == 0 or start + ALBUM_BATCH >= len(affected_list):
            log(f"localize: album_docs {min(start + ALBUM_BATCH, len(affected_list))}/{len(affected_list)} ({docs_updated} changed)")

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
