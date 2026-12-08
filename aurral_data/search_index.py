import json
import os
import re
import sqlite3
import sys
import time
import unicodedata
from pathlib import Path

import duckdb

from songs import songs

root = Path(os.environ.get("DATA_DIR", Path(__file__).resolve().parent))
work = Path(os.environ.get("WORK", root / "work"))
TRACK_MIN_LISTENERS = int(os.environ.get("TRACK_MIN_LISTENERS", "25"))
MAX_ALIASES = 20
MAX_GENRES = 8
NON_ALNUM_RE = re.compile(r"[^\w]+|_", re.UNICODE)
WORD_PUNCT_RE = re.compile(r"[^\w]|_", re.UNICODE)


def log(message: str) -> None:
    print(time.strftime("%H:%M:%S"), message, flush=True)


def strip_diacritics(text: str) -> str:
    return "".join(
        ch for ch in unicodedata.normalize("NFKD", text.lower()) if unicodedata.category(ch) != "Mn"
    )


def fold_key(text: str) -> str:
    raw = (text or "").strip()
    if not raw:
        return ""
    folded = NON_ALNUM_RE.sub("", strip_diacritics(raw).replace("&", " and "))
    return folded or raw.lower()


def folded_tokens(*texts: str) -> str:
    extras: list[str] = []
    seen: set[str] = set()
    for text in texts:
        if not text:
            continue
        for token in text.split():
            if not WORD_PUNCT_RE.search(token):
                continue
            stripped = strip_diacritics(token)
            compact = NON_ALNUM_RE.sub("", stripped)
            if compact and compact not in seen:
                seen.add(compact)
                extras.append(compact)
            if "$" in stripped:
                dollar_s = NON_ALNUM_RE.sub("", stripped.replace("$", "s"))
                if dollar_s and dollar_s not in seen:
                    seen.add(dollar_s)
                    extras.append(dollar_s)
    return " ".join(extras)


def connect_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(work / "build.duckdb"), read_only=True)
    con.execute(f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY', '6GB')}'")
    con.execute(f"SET threads={os.environ.get('DUCKDB_THREADS', '4')}")
    con.execute(f"SET temp_directory='{work / 'tmp'}'")
    con.execute("SET preserve_insertion_order=false")
    return con


def init_sqlite(path: Path, schema_sql: str) -> sqlite3.Connection:
    if path.exists():
        path.unlink()
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(str(path))
    db.execute("PRAGMA journal_mode=OFF")
    db.execute("PRAGMA synchronous=OFF")
    db.execute("PRAGMA temp_store=MEMORY")
    db.execute("PRAGMA cache_size=-131072")
    db.executescript(schema_sql)
    return db


ARTISTS_SCHEMA = """
CREATE TABLE artists (
    rowid INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    name_key TEXT NOT NULL,
    sort_name TEXT NOT NULL,
    type TEXT,
    disambiguation TEXT NOT NULL DEFAULT '',
    genres TEXT NOT NULL DEFAULT '[]',
    aliases TEXT NOT NULL DEFAULT '[]',
    folded TEXT NOT NULL DEFAULT '',
    image TEXT,
    listeners INTEGER NOT NULL DEFAULT 0
);
"""

ARTISTS_INDEXES = """
CREATE INDEX idx_artists_name_key ON artists(name_key, rowid);
CREATE VIRTUAL TABLE artists_fts USING fts5(
    name,
    aliases,
    folded,
    content='artists',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
INSERT INTO artists_fts(artists_fts) VALUES('rebuild');
CREATE TRIGGER artists_ai AFTER INSERT ON artists BEGIN
    INSERT INTO artists_fts(rowid, name, aliases, folded) VALUES (new.rowid, new.name, new.aliases, new.folded);
END;
CREATE TRIGGER artists_ad AFTER DELETE ON artists BEGIN
    INSERT INTO artists_fts(artists_fts, rowid, name, aliases, folded) VALUES ('delete', old.rowid, old.name, old.aliases, old.folded);
END;
CREATE TRIGGER artists_au AFTER UPDATE OF name, aliases, folded ON artists
WHEN old.name IS NOT new.name OR old.aliases IS NOT new.aliases OR old.folded IS NOT new.folded BEGIN
    INSERT INTO artists_fts(artists_fts, rowid, name, aliases, folded) VALUES ('delete', old.rowid, old.name, old.aliases, old.folded);
    INSERT INTO artists_fts(rowid, name, aliases, folded) VALUES (new.rowid, new.name, new.aliases, new.folded);
END;
"""

ALBUMS_SCHEMA = """
CREATE TABLE albums (
    rowid INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    title_key TEXT NOT NULL,
    artist_id TEXT,
    artist_name TEXT NOT NULL DEFAULT '',
    type TEXT NOT NULL DEFAULT 'Album',
    secondary_types TEXT NOT NULL DEFAULT '[]',
    release_date TEXT,
    cover TEXT,
    folded TEXT NOT NULL DEFAULT '',
    listeners INTEGER NOT NULL DEFAULT 0
);
"""

ALBUMS_INDEXES = """
CREATE INDEX idx_albums_title_key ON albums(title_key, rowid);
CREATE VIRTUAL TABLE albums_fts USING fts5(
    title,
    artist_name,
    folded,
    content='albums',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
INSERT INTO albums_fts(albums_fts) VALUES('rebuild');
CREATE TRIGGER albums_ai AFTER INSERT ON albums BEGIN
    INSERT INTO albums_fts(rowid, title, artist_name, folded) VALUES (new.rowid, new.title, new.artist_name, new.folded);
END;
CREATE TRIGGER albums_ad AFTER DELETE ON albums BEGIN
    INSERT INTO albums_fts(albums_fts, rowid, title, artist_name, folded) VALUES ('delete', old.rowid, old.title, old.artist_name, old.folded);
END;
CREATE TRIGGER albums_au AFTER UPDATE OF title, artist_name, folded ON albums
WHEN old.title IS NOT new.title OR old.artist_name IS NOT new.artist_name OR old.folded IS NOT new.folded BEGIN
    INSERT INTO albums_fts(albums_fts, rowid, title, artist_name, folded) VALUES ('delete', old.rowid, old.title, old.artist_name, old.folded);
    INSERT INTO albums_fts(rowid, title, artist_name, folded) VALUES (new.rowid, new.title, new.artist_name, new.folded);
END;
"""

TRACKS_SCHEMA = """
CREATE TABLE tracks (
    rowid INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    title_key TEXT NOT NULL,
    artist_id TEXT,
    artist_name TEXT NOT NULL DEFAULT '',
    album_id TEXT,
    album_title TEXT NOT NULL DEFAULT '',
    cover TEXT,
    duration_ms INTEGER,
    folded TEXT NOT NULL DEFAULT '',
    listeners INTEGER NOT NULL DEFAULT 0
);
"""

TRACKS_INDEXES = """
CREATE INDEX idx_tracks_title_key ON tracks(title_key, rowid);
CREATE VIRTUAL TABLE tracks_fts USING fts5(
    title,
    artist_name,
    folded,
    content='tracks',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
INSERT INTO tracks_fts(tracks_fts) VALUES('rebuild');
CREATE TRIGGER tracks_ai AFTER INSERT ON tracks BEGIN
    INSERT INTO tracks_fts(rowid, title, artist_name, folded) VALUES (new.rowid, new.title, new.artist_name, new.folded);
END;
CREATE TRIGGER tracks_ad AFTER DELETE ON tracks BEGIN
    INSERT INTO tracks_fts(tracks_fts, rowid, title, artist_name, folded) VALUES ('delete', old.rowid, old.title, old.artist_name, old.folded);
END;
CREATE TRIGGER tracks_au AFTER UPDATE OF title, artist_name, folded ON tracks
WHEN old.title IS NOT new.title OR old.artist_name IS NOT new.artist_name OR old.folded IS NOT new.folded BEGIN
    INSERT INTO tracks_fts(tracks_fts, rowid, title, artist_name, folded) VALUES ('delete', old.rowid, old.title, old.artist_name, old.folded);
    INSERT INTO tracks_fts(rowid, title, artist_name, folded) VALUES (new.rowid, new.title, new.artist_name, new.folded);
END;
"""


def build_artists_db(con: duckdb.DuckDBPyConnection, out_path: Path) -> int:
    log("search/artists: querying build.duckdb")
    db = init_sqlite(out_path, ARTISTS_SCHEMA)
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
        ORDER BY listeners DESC, c.id ASC
    """)
    rowid = 0
    while rows := cursor.fetchmany(25_000):
        batch = []
        for mbid, name, sort_name, kind, disambig, genres, aliases_json, image, listeners in rows:
            rowid += 1
            raw_aliases = json.loads(aliases_json) if aliases_json else []
            name_lower = name.lower()
            aliases = [a for a in raw_aliases if a and a.lower() != name_lower][:MAX_ALIASES]
            genre_list = [g for g in (genres or []) if g][:MAX_GENRES]
            batch.append((
                rowid,
                mbid,
                name,
                fold_key(name),
                sort_name or name,
                kind,
                disambig,
                json.dumps(genre_list, separators=(",", ":"), ensure_ascii=False),
                json.dumps(aliases, separators=(",", ":"), ensure_ascii=False),
                folded_tokens(name, *aliases),
                image,
                int(listeners or 0),
            ))
        db.executemany(
            "INSERT INTO artists VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            batch,
        )
        db.commit()
        if rowid % 500_000 == 0:
            log(f"search/artists: inserted {rowid}")
    log(f"search/artists: building indexes & FTS5 ({rowid} rows)")
    db.executescript(ARTISTS_INDEXES)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.commit()
    db.close()
    log(f"search/artists: done ({out_path.stat().st_size / 1_048_576:.1f} MiB)")
    return rowid


def build_albums_db(con: duckdb.DuckDBPyConnection, out_path: Path) -> int:
    log("search/albums: querying build.duckdb")
    db = init_sqlite(out_path, ALBUMS_SCHEMA)
    cursor = con.execute("""
        WITH dedup_core AS (
            SELECT DISTINCT ON (id) id, name FROM core
        ),
        dedup_summaries AS (
            SELECT DISTINCT ON (rg) rg, title, artistId, type, secondaryTypes, firstReleaseDate, cover, bootlegOnly
            FROM summaries
        ),
        dedup_stats AS (
            SELECT rg, max(listeners) AS listeners FROM album_stats GROUP BY rg
        )
        SELECT
            s.rg::VARCHAR,
            s.title,
            s.artistId::VARCHAR,
            coalesce(c.name, ''),
            coalesce(s.type, 'Album'),
            s.secondaryTypes,
            s.firstReleaseDate,
            s.cover,
            coalesce(st.listeners, 0) AS listeners
        FROM dedup_summaries s
        LEFT JOIN dedup_core c ON c.id = s.artistId
        LEFT JOIN dedup_stats st ON st.rg = s.rg
        WHERE NOT s.bootlegOnly AND length(trim(coalesce(s.title, ''))) > 0
        ORDER BY listeners DESC, s.rg ASC
    """)
    rowid = 0
    while rows := cursor.fetchmany(25_000):
        batch = []
        for rg, title, artist_id, artist_name, kind, sec_types, rel_date, cover, listeners in rows:
            rowid += 1
            batch.append((
                rowid,
                rg,
                title,
                fold_key(title),
                artist_id,
                artist_name,
                kind,
                json.dumps(sec_types or [], separators=(",", ":"), ensure_ascii=False),
                rel_date,
                cover,
                folded_tokens(title, artist_name),
                int(listeners or 0),
            ))
        db.executemany(
            "INSERT INTO albums VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            batch,
        )
        db.commit()
        if rowid % 500_000 == 0:
            log(f"search/albums: inserted {rowid}")
    log(f"search/albums: building indexes & FTS5 ({rowid} rows)")
    db.executescript(ALBUMS_INDEXES)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.commit()
    db.close()
    log(f"search/albums: done ({out_path.stat().st_size / 1_048_576:.1f} MiB)")
    return rowid


def tracks_query(min_listeners: int) -> str:
    return f"""
        WITH dedup_core AS (
            SELECT DISTINCT ON (id) id, name FROM core
        )
        SELECT
            t.recording::VARCHAR,
            t.title,
            t.artist::VARCHAR,
            coalesce(c.name, ''),
            t.rg::VARCHAR,
            coalesce(s.title, ''),
            s.cover,
            t.durationMs,
            t.listeners
        FROM ({songs()}) t
        JOIN summaries s ON s.rg = t.rg
        LEFT JOIN dedup_core c ON c.id = t.artist
        WHERE t.listeners >= {min_listeners}
        QUALIFY row_number() OVER (PARTITION BY t.recording ORDER BY t.listeners DESC) = 1
    """


def build_tracks_db(con: duckdb.DuckDBPyConnection, out_path: Path, min_listeners: int) -> int:
    log(f"search/tracks: querying build.duckdb (min_listeners={min_listeners})")
    db = init_sqlite(out_path, TRACKS_SCHEMA)
    cursor = con.execute(tracks_query(min_listeners) + " ORDER BY t.listeners DESC, t.recording ASC")
    rowid = 0
    while rows := cursor.fetchmany(25_000):
        batch = []
        for rec_id, title, artist_id, artist_name, album_id, album_title, cover, duration_ms, listeners in rows:
            rowid += 1
            batch.append((
                rowid,
                rec_id,
                title,
                fold_key(title),
                artist_id,
                artist_name,
                album_id,
                album_title,
                cover,
                int(duration_ms) if duration_ms is not None else None,
                folded_tokens(title, artist_name),
                int(listeners or 0),
            ))
        db.executemany(
            "INSERT INTO tracks VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            batch,
        )
        db.commit()
        if rowid % 500_000 == 0:
            log(f"search/tracks: inserted {rowid}")
    log(f"search/tracks: building indexes & FTS5 ({rowid} rows)")
    db.executescript(TRACKS_INDEXES)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.commit()
    db.close()
    log(f"search/tracks: done ({out_path.stat().st_size / 1_048_576:.1f} MiB)")
    return rowid


def main() -> None:
    out_dir = Path(sys.argv[1]) if len(sys.argv) > 1 else (work / "search-db")
    target = sys.argv[2] if len(sys.argv) > 2 else "all"
    con = connect_duckdb()
    if target in ("all", "artists"):
        build_artists_db(con, out_dir / "artists.sqlite")
    if target in ("all", "albums"):
        build_albums_db(con, out_dir / "albums.sqlite")
    if target in ("all", "tracks"):
        build_tracks_db(con, out_dir / "tracks.sqlite", TRACK_MIN_LISTENERS)
    con.close()


if __name__ == "__main__":
    main()
