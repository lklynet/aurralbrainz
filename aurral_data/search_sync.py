import hashlib
import json
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

from build import check_limit
from origin_sync import push_delta, write_labels_delta, write_search_delta
from search_index import (
    MAX_ALIASES,
    MAX_GENRES,
    TRACK_MIN_LISTENERS,
    albums_query,
    connect_duckdb,
    fold_key,
    folded_tokens,
    label_releases,
    label_rows,
    log,
    parse_json_aliases,
    search_folded,
    table_exists,
    tracks_query,
)

root = Path(os.environ.get("DATA_DIR", Path(__file__).resolve().parent))
work = Path(os.environ.get("WORK", root / "work"))
STATE_DB = Path(os.environ.get("SEARCH_STATE_DB", work / "search-state.db"))
SEARCH_LIMIT = int(os.environ.get("SEARCH_LIMIT", "100000"))
TABLES = {
    "artists": ("id", "name", "name_key", "sort_name", "type", "disambiguation", "genres", "aliases", "folded", "image", "listeners"),
    "albums": ("id", "title", "title_key", "artist_id", "artist_name", "type", "secondary_types", "release_date", "cover", "folded", "listeners"),
    "tracks": ("id", "title", "title_key", "artist_id", "artist_name", "album_id", "album_title", "cover", "duration_ms", "folded", "listeners"),
    "labels": ("id", "name", "name_key", "type", "country", "disambiguation", "aliases", "links", "folded", "release_count", "listeners"),
}


def row_hash(values: tuple) -> str:
    payload = json.dumps(values, separators=(",", ":"), ensure_ascii=False).encode()
    return hashlib.sha1(payload).hexdigest()


def open_state() -> sqlite3.Connection:
    STATE_DB.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(str(STATE_DB), timeout=120)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA busy_timeout=120000")
    for kind in TABLES:
        db.execute(
            f"CREATE TABLE IF NOT EXISTS {kind} (id TEXT PRIMARY KEY, rowid INTEGER NOT NULL, hash TEXT NOT NULL)"
        )
    db.commit()
    return db


def iter_duckdb_rows(con, kind: str):
    if kind == "artists":
        cursor = con.execute("""
            WITH dedup_core AS (
                SELECT DISTINCT ON (id) id, name, image, genres, doc FROM core
            ),
            dedup_stats AS (
                SELECT artist, max(listeners) AS listeners FROM artist_stats GROUP BY artist
            )
            SELECT
                c.id::VARCHAR,
                c.name,
                json_extract_string(c.doc, '$.sortName'),
                json_extract_string(c.doc, '$.type'),
                coalesce(json_extract_string(c.doc, '$.disambiguation'), ''),
                c.genres,
                json_extract(c.doc, '$.aliases'),
                c.image,
                coalesce(s.listeners, 0) AS listeners
            FROM dedup_core c
            LEFT JOIN dedup_stats s ON s.artist = c.id
            WHERE length(trim(coalesce(c.name, ''))) > 0
        """)
        while rows := cursor.fetchmany(25_000):
            for mbid, name, sort_name, kind_val, disambig, genres, aliases_json, image, listeners in rows:
                raw_aliases = json.loads(aliases_json) if aliases_json else []
                name_lower = name.lower()
                aliases = [a for a in raw_aliases if a and a.lower() != name_lower][:MAX_ALIASES]
                genre_list = [g for g in (genres or []) if g][:MAX_GENRES]
                yield (
                    mbid,
                    name,
                    fold_key(name),
                    sort_name or name,
                    kind_val,
                    disambig,
                    json.dumps(genre_list, separators=(",", ":"), ensure_ascii=False),
                    json.dumps(aliases, separators=(",", ":"), ensure_ascii=False),
                    folded_tokens(name, *aliases),
                    image,
                    int(listeners or 0),
                )
    elif kind == "albums":
        cursor = con.execute(albums_query(con))
        while rows := cursor.fetchmany(25_000):
            for rg, title, artist_id, artist_name, kind_val, sec_types, rel_date, cover, listeners, artist_aliases, title_aliases in rows:
                yield (
                    rg,
                    title,
                    fold_key(title),
                    artist_id,
                    artist_name,
                    kind_val,
                    json.dumps(sec_types or [], separators=(",", ":"), ensure_ascii=False),
                    rel_date,
                    cover,
                    search_folded(
                        (title, artist_name),
                        ((title, parse_json_aliases(title_aliases)), (artist_name, parse_json_aliases(artist_aliases))),
                    ),
                    int(listeners or 0),
                )
    elif kind == "tracks":
        cursor = con.execute(tracks_query(TRACK_MIN_LISTENERS, con))
        while rows := cursor.fetchmany(25_000):
            for rec_id, title, artist_id, artist_name, album_id, album_title, cover, duration_ms, listeners, artist_aliases, rec_aliases in rows:
                yield (
                    rec_id,
                    title,
                    fold_key(title),
                    artist_id,
                    artist_name,
                    album_id,
                    album_title,
                    cover,
                    int(duration_ms) if duration_ms is not None else None,
                    search_folded(
                        (title, artist_name),
                        ((title, parse_json_aliases(rec_aliases)), (artist_name, parse_json_aliases(artist_aliases))),
                    ),
                    int(listeners or 0),
                )
    elif kind == "labels":
        yield from label_rows(con)


def sync(kind: str, bulk: bool = False, dry_run: bool = False) -> None:
    cols = TABLES[kind]
    with connect_duckdb() as con, closing(open_state()) as state:
        if kind == "labels" and not table_exists(con, kind):
            log("sync/labels: labels table not present in build.duckdb, skipping")
            return
        existing = {
            entity_id: (rowid, digest)
            for entity_id, rowid, digest in state.execute(f"SELECT id, rowid, hash FROM {kind}")
        }
        next_rowid = state.execute(f"SELECT coalesce(max(rowid), 0) FROM {kind}").fetchone()[0] + 1
        upserts = []
        state_updates = []
        redirects = []
        changed = 0
        for row in iter_duckdb_rows(con, kind):
            entity_id = row[0]
            prev = existing.pop(entity_id, None)
            digest = row_hash(row)
            if prev is not None and prev[1] == digest:
                continue
            changed += 1
            if dry_run or (not bulk and changed > SEARCH_LIMIT):
                continue
            if kind == "labels":
                redirects.extend((old, entity_id) for old in row[-1])
                row = row[:-2]
            rowid = prev[0] if prev else next_rowid
            if not prev:
                next_rowid += 1
            upserts.append(row)
            state_updates.append((entity_id, rowid, digest))

        log(f"sync/{kind}: {changed} upserts, {len(existing)} deletes")
        if dry_run or not (changed or existing):
            return
        check_limit(f"sync/{kind}", changed + len(existing), SEARCH_LIMIT, bulk)
        deleted = list(existing)
        path = work / "tmp" / f"delta-search-{kind}-{os.getpid()}.sqlite"
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            if kind == "labels":
                releases = ()
                if upserts:
                    con.execute("CREATE TEMP TABLE touched_labels AS SELECT unnest(?::UUID[]) AS label",
                                [[row[0] for row in upserts]])
                    releases = label_releases(con, "AND lr.label IN (SELECT label FROM touched_labels)")
                write_labels_delta(path, cols, upserts, deleted, releases, redirects)
            else:
                write_search_delta(path, cols, upserts, deleted)
            push_delta(kind, path)
        finally:
            path.unlink(missing_ok=True)
        state.executemany(f"INSERT OR REPLACE INTO {kind} VALUES (?, ?, ?)", state_updates)
        state.executemany(f"DELETE FROM {kind} WHERE id = ?", ((eid,) for eid in deleted))
        state.commit()
        log(f"sync/{kind}: pushed to origin")


def record_state(kind: str, sqlite_path: Path) -> None:
    with closing(sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)) as src, closing(open_state()) as state:
        state.execute(f"DELETE FROM {kind}")
        if kind == "labels":
            with connect_duckdb() as con:
                rowids = dict(src.execute("SELECT id, rowid FROM labels"))
                state.executemany("INSERT INTO labels VALUES (?, ?, ?)", (
                    (row[0], rowids[row[0]], row_hash(row)) for row in iter_duckdb_rows(con, kind)
                ))
        else:
            cols = ", ".join(TABLES[kind])
            cursor = src.execute(f"SELECT rowid, {cols} FROM {kind} ORDER BY rowid")
            state.executemany(f"INSERT INTO {kind} VALUES (?, ?, ?)", (
                (row[1], row[0], row_hash(row[1:])) for row in cursor
            ))
        state.commit()
        log(f"record-state/{kind}: recorded {state.total_changes} changes from {sqlite_path}")


def main() -> None:
    cmd = sys.argv[1]
    if cmd == "record-state":
        kind = sys.argv[2]
        sqlite_path = Path(sys.argv[3])
        record_state(kind, sqlite_path)
    elif cmd == "sync":
        bulk = os.environ.get("ALLOW_BULK") == "1"
        dry_run = os.environ.get("DRY_RUN") == "1"
        kinds = list(TABLES) if len(sys.argv) < 3 or sys.argv[2] == "all" else [sys.argv[2]]
        for kind in kinds:
            sync(kind, bulk=bulk, dry_run=dry_run)
    else:
        raise SystemExit(f"Unknown command: {cmd}")


if __name__ == "__main__":
    main()
