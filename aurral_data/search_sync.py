import hashlib
import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from build import HELD_EXIT, send_gotify
from origin_sync import origin_enabled, push_delta, write_labels_delta, write_search_delta
from search_index import (
    ALBUMS_SCHEMA,
    ARTISTS_SCHEMA,
    LABELS_SCHEMA,
    MAX_ALIASES,
    MAX_GENRES,
    TRACK_MIN_LISTENERS,
    TRACKS_SCHEMA,
    albums_query,
    connect_duckdb,
    fold_key,
    folded_tokens,
    label_releases_query,
    labels_query,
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
ROW_PRICE_PER_MILLION = 1.00
SEED_CHUNK_ROWS = int(os.environ.get("D1_SEED_CHUNK_ROWS", "150000"))
FTS_CHUNK_ROWS = int(os.environ.get("D1_FTS_CHUNK_ROWS", "250000"))
ROWS_PER_INSERT = 40

TABLES = {
    "artists": {
        "env_id": "D1_ARTISTS_ID",
        "schema": ARTISTS_SCHEMA,
        "columns": (
            "rowid",
            "id",
            "name",
            "name_key",
            "sort_name",
            "type",
            "disambiguation",
            "genres",
            "aliases",
            "folded",
            "image",
            "listeners",
        ),
        "fts_cols": ("name", "aliases", "folded"),
        "index_sql": "CREATE INDEX IF NOT EXISTS idx_artists_name_key ON artists(name_key, rowid);",
        "fts_sql": """
CREATE VIRTUAL TABLE IF NOT EXISTS artists_fts USING fts5(
    name,
    aliases,
    folded,
    content='artists',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
""",
    },
    "albums": {
        "env_id": "D1_ALBUMS_ID",
        "schema": ALBUMS_SCHEMA,
        "columns": (
            "rowid",
            "id",
            "title",
            "title_key",
            "artist_id",
            "artist_name",
            "type",
            "secondary_types",
            "release_date",
            "cover",
            "folded",
            "listeners",
        ),
        "fts_cols": ("title", "artist_name", "folded"),
        "index_sql": "CREATE INDEX IF NOT EXISTS idx_albums_title_key ON albums(title_key, rowid);",
        "fts_sql": """
CREATE VIRTUAL TABLE IF NOT EXISTS albums_fts USING fts5(
    title,
    artist_name,
    folded,
    content='albums',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
""",
    },
    "tracks": {
        "env_id": "D1_TRACKS_ID",
        "schema": TRACKS_SCHEMA,
        "columns": (
            "rowid",
            "id",
            "title",
            "title_key",
            "artist_id",
            "artist_name",
            "album_id",
            "album_title",
            "cover",
            "duration_ms",
            "folded",
            "listeners",
        ),
        "fts_cols": ("title", "artist_name", "folded"),
        "index_sql": "CREATE INDEX IF NOT EXISTS idx_tracks_title_key ON tracks(title_key, rowid);",
        "fts_sql": """
CREATE VIRTUAL TABLE IF NOT EXISTS tracks_fts USING fts5(
    title,
    artist_name,
    folded,
    content='tracks',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
""",
    },
    "labels": {
        "env_id": "D1_LABELS_ID",
        "schema": LABELS_SCHEMA,
        "columns": (
            "rowid",
            "id",
            "name",
            "name_key",
            "type",
            "country",
            "disambiguation",
            "aliases",
            "links",
            "folded",
            "release_count",
            "listeners",
        ),
        "fts_cols": ("name", "aliases", "folded"),
        "index_sql": "CREATE INDEX IF NOT EXISTS idx_labels_name_key ON labels(name_key, rowid);",
        "fts_sql": """
CREATE VIRTUAL TABLE IF NOT EXISTS labels_fts USING fts5(
    name,
    aliases,
    folded,
    content='labels',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
""",
    },
}


def insert_trigger(kind: str) -> str:
    cols = TABLES[kind]["fts_cols"]
    return f"""
CREATE TRIGGER IF NOT EXISTS {kind}_ai AFTER INSERT ON {kind} BEGIN
    INSERT INTO {kind}_fts(rowid, {", ".join(cols)}) VALUES (new.rowid, {", ".join(f"new.{col}" for col in cols)});
END;
"""


def delete_trigger(kind: str) -> str:
    cols = TABLES[kind]["fts_cols"]
    return f"""
CREATE TRIGGER IF NOT EXISTS {kind}_ad AFTER DELETE ON {kind} BEGIN
    INSERT INTO {kind}_fts({kind}_fts, rowid, {", ".join(cols)}) VALUES ('delete', old.rowid, {", ".join(f"old.{col}" for col in cols)});
END;
"""


def update_trigger(kind: str) -> str:
    cols = TABLES[kind]["fts_cols"]
    return f"""
CREATE TRIGGER IF NOT EXISTS {kind}_au AFTER UPDATE OF {", ".join(cols)} ON {kind}
WHEN {" OR ".join(f"old.{col} IS NOT new.{col}" for col in cols)} BEGIN
    INSERT INTO {kind}_fts({kind}_fts, rowid, {", ".join(cols)}) VALUES ('delete', old.rowid, {", ".join(f"old.{col}" for col in cols)});
    INSERT INTO {kind}_fts(rowid, {", ".join(cols)}) VALUES (new.rowid, {", ".join(f"new.{col}" for col in cols)});
END;
"""


def reindex_only_changed_text(client: "D1Client", kind: str) -> None:
    [statement] = client.query("SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?", [f"{kind}_au"])
    if any("WHEN" in row["sql"] for row in statement["results"]):
        return
    client.import_sql(f"DROP TRIGGER IF EXISTS {kind}_au;{update_trigger(kind)}", f"{kind}-update-trigger.sql")
    log(f"sync/{kind}: update trigger now skips rows whose text did not change")


def sql_literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def row_hash(values: tuple) -> str:
    payload = json.dumps(values, separators=(",", ":"), ensure_ascii=False).encode()
    return hashlib.sha1(payload).hexdigest()


IMPORT_DEADLINE_SECONDS = 600
IMPORT_TRIES = 8
IMPORT_RETRY_SECONDS = 15
IMPORT_RETRY_MAX_SECONDS = 60
UPSERT_CHUNK_SIZE = 10_000


class D1Client:
    def __init__(self, account_id: str, api_token: str, database_id: str):
        self.base = f"https://api.cloudflare.com/client/v4/accounts/{account_id}/d1/database/{database_id}"
        self.token = api_token

    def _request(self, method: str, url: str, body: bytes | None = None, headers: dict[str, str] | None = None):
        req_headers = dict(headers or {})
        if url.startswith(self.base):
            req_headers["Authorization"] = f"Bearer {self.token}"
        for attempt in range(8):
            req = urllib.request.Request(url, data=body, headers=req_headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=120) as resp:
                    raw = resp.read()
                    return resp.status, raw
            except urllib.error.HTTPError as exc:
                err_body = exc.read().decode("utf-8", errors="replace")
                if attempt == 7 or (exc.code != 429 and exc.code < 500):
                    raise RuntimeError(f"HTTP {exc.code} on {method} {url}: {err_body[:500]}") from exc
                wait = min(60, 2 ** attempt)
                log(f"d1: retrying after HTTP {exc.code} in {wait}s")
                time.sleep(wait)
            except (urllib.error.URLError, TimeoutError) as exc:
                if attempt == 7:
                    raise
                wait = min(60, 2 ** attempt)
                log(f"d1: retrying after {exc} in {wait}s")
                time.sleep(wait)

    def query(self, sql: str, params: list | None = None) -> list[dict]:
        payload = json.dumps({"sql": sql, **({"params": params} if params else {})}).encode()
        _, raw = self._request("POST", f"{self.base}/query", payload, {"Content-Type": "application/json"})
        data = json.loads(raw)
        if not data.get("success"):
            raise RuntimeError(f"D1 query failed: {data}")
        return data.get("result") or []

    def import_sql(self, sql_text: str, name: str) -> dict:
        data_bytes = sql_text.encode("utf-8")
        etag = hashlib.md5(data_bytes).hexdigest()
        init_body = json.dumps({"action": "init", "etag": etag}).encode()
        _, raw = self._request("POST", f"{self.base}/import", init_body, {"Content-Type": "application/json"})
        init_res = json.loads(raw)
        if not init_res.get("success"):
            raise RuntimeError(f"D1 import init failed ({name}): {init_res}")
        res = init_res["result"]
        # D1 answers init for a file it already holds by starting the import itself, with no upload URL.
        if res.get("upload_url"):
            self._request("PUT", res["upload_url"], data_bytes, {"Content-Type": "application/octet-stream"})
            ingest_body = json.dumps({"action": "ingest", "etag": etag, "filename": res["filename"]}).encode()
            _, raw = self._request("POST", f"{self.base}/import", ingest_body, {"Content-Type": "application/json"})
            ingest_res = json.loads(raw)
            if not ingest_res.get("success"):
                raise RuntimeError(f"D1 import ingest failed ({name}): {ingest_res}")
            res = ingest_res["result"]
        bookmark = res.get("at_bookmark")
        deadline = time.monotonic() + IMPORT_DEADLINE_SECONDS
        while res.get("status") not in ("complete", "error"):
            if time.monotonic() > deadline:
                raise RuntimeError(f"D1 import never finished ({name}): {json.dumps(res)[:300]}")
            time.sleep(1.5)
            poll = {"action": "poll", **({"current_bookmark": bookmark} if bookmark else {})}
            _, raw = self._request("POST", f"{self.base}/import", json.dumps(poll).encode(), {"Content-Type": "application/json"})
            poll_res = json.loads(raw)
            if not poll_res.get("success"):
                raise RuntimeError(f"D1 import poll failed ({name}): {poll_res}")
            res = poll_res["result"]
            if res.get("success") is False:
                raise RuntimeError(f"D1 import lost ({name}): {json.dumps(res)[:300]}")
            bookmark = res.get("at_bookmark") or bookmark
        if res.get("status") == "error":
            raise RuntimeError(f"D1 import error ({name}): {res}")
        return res


def import_again(client: D1Client, sql: str, name: str) -> None:
    for attempt in range(IMPORT_TRIES):
        try:
            client.import_sql(sql, name)
            return
        except RuntimeError as error:
            if attempt == IMPORT_TRIES - 1:
                raise
            wait = min(IMPORT_RETRY_MAX_SECONDS, IMPORT_RETRY_SECONDS * (attempt + 1))
            log(f"d1: {name} failed, sending it again in {wait}s: {str(error)[:300]}")
            time.sleep(wait)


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


def format_insert_chunk(kind: str, rows: list[tuple]) -> str:
    cols = ", ".join(TABLES[kind]["columns"])
    lines: list[str] = []
    for start in range(0, len(rows), ROWS_PER_INSERT):
        batch = rows[start : start + ROWS_PER_INSERT]
        values = ",\n".join("(" + ",".join(sql_literal(v) for v in row) + ")" for row in batch)
        lines.append(f"INSERT INTO {kind} ({cols}) VALUES\n{values};")
    return "\n".join(lines) + "\n"


def format_upsert_chunk(kind: str, rows: list[tuple]) -> str:
    cols = [c for c in TABLES[kind]["columns"] if c != "rowid"]
    col_list = ", ".join(cols)
    update_cols = [c for c in cols if c != "id"]
    update_clause = ", ".join(f"{c}=excluded.{c}" for c in update_cols)
    lines: list[str] = []
    for start in range(0, len(rows), ROWS_PER_INSERT):
        batch = rows[start : start + ROWS_PER_INSERT]
        values = ",\n".join("(" + ",".join(sql_literal(v) for v in row) + ")" for row in batch)
        lines.append(
            f"INSERT INTO {kind} ({col_list}) VALUES\n{values}\n"
            f"ON CONFLICT(id) DO UPDATE SET {update_clause};"
        )
    return "\n".join(lines) + "\n"


def d1_client(kind: str) -> D1Client:
    return D1Client(
        os.environ["CF_ACCOUNT_ID"],
        os.environ["CF_API_TOKEN"],
        os.environ[TABLES[kind]["env_id"]],
    )


def seed(kind: str, sqlite_path: Path, resume_rowid: int = 0, skip_base: bool = False, skip_fts: bool = False) -> None:
    spec = TABLES[kind]
    client = d1_client(kind)
    src = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
    max_rowid = src.execute(f"SELECT coalesce(max(rowid), 0) FROM {kind}").fetchone()[0]
    log(f"seed/{kind}: source has {max_rowid} rows")

    if not skip_base and resume_rowid == 0:
        reset_sql = f"""
DROP TRIGGER IF EXISTS {kind}_ai;
DROP TRIGGER IF EXISTS {kind}_ad;
DROP TRIGGER IF EXISTS {kind}_au;
DROP TABLE IF EXISTS {kind}_fts;
DROP TABLE IF EXISTS {kind};
{spec['schema']}
{spec['index_sql']}
"""
        log(f"seed/{kind}: initializing base table and key index")
        client.import_sql(reset_sql, f"{kind}-schema.sql")

    state = open_state()
    if not skip_base:
        if resume_rowid == 0:
            state.execute(f"DELETE FROM {kind}")
            state.commit()
        cols = ", ".join(spec["columns"])
        offset = resume_rowid
        total_written = 0
        while offset < max_rowid:
            upper = min(offset + SEED_CHUNK_ROWS, max_rowid)
            rows = src.execute(
                f"SELECT {cols} FROM {kind} WHERE rowid > ? AND rowid <= ? ORDER BY rowid ASC",
                (offset, upper),
            ).fetchall()
            if not rows:
                offset = upper
                continue
            sql_text = format_insert_chunk(kind, rows)
            started = time.time()
            res = client.import_sql(sql_text, f"{kind}-rows-{offset + 1}-{upper}.sql")
            elapsed = time.time() - started
            meta = res.get("result", {}).get("meta", {})
            rows_written = meta.get("rows_written", 0)
            total_written += rows_written
            state.executemany(
                f"INSERT OR REPLACE INTO {kind} VALUES (?, ?, ?)",
                [(r[1], r[0], row_hash(r[1:])) for r in rows],
            )
            state.commit()
            log(
                f"seed/{kind}: rows {offset + 1}..{upper}/{max_rowid} "
                f"({elapsed:.1f}s, d1_rows_written={rows_written}, total_written={total_written})"
            )
            offset = upper

    if not skip_fts:
        log(f"seed/{kind}: creating FTS5 table")
        client.import_sql(spec["fts_sql"], f"{kind}-fts-schema.sql")
        fts_cols = ", ".join(spec["fts_cols"])
        offset = 0
        total_fts_written = 0
        while offset < max_rowid:
            upper = min(offset + FTS_CHUNK_ROWS, max_rowid)
            started = time.time()
            fts_sql = (
                f"INSERT INTO {kind}_fts(rowid, {fts_cols}) "
                f"SELECT rowid, {fts_cols} FROM {kind} WHERE rowid > {offset} AND rowid <= {upper};"
            )
            res = client.import_sql(fts_sql, f"{kind}-fts-{offset + 1}-{upper}.sql")
            elapsed = time.time() - started
            meta = res.get("result", {}).get("meta", {})
            rows_written = meta.get("rows_written", 0)
            total_fts_written += rows_written
            log(
                f"seed/{kind}: fts {offset + 1}..{upper}/{max_rowid} "
                f"({elapsed:.1f}s, d1_rows_written={rows_written}, total_fts_written={total_fts_written})"
            )
            offset = upper
        log(f"seed/{kind}: installing FTS5 maintenance triggers")
        client.import_sql(insert_trigger(kind) + delete_trigger(kind) + update_trigger(kind), f"{kind}-triggers.sql")

    src.close()
    state.close()
    log(f"seed/{kind}: complete")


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


def sync_labels(dry_run: bool = False) -> None:
    if not origin_enabled():
        return
    con = connect_duckdb()
    try:
        if not table_exists(con, "labels"):
            log("sync/labels: labels table not present in build.duckdb, skipping")
            return
        state = open_state()
        try:
            existing = {
                entity_id: (rowid, digest)
                for entity_id, rowid, digest in state.execute("SELECT id, rowid, hash FROM labels").fetchall()
            }
            next_rowid = (state.execute("SELECT coalesce(max(rowid), 0) FROM labels").fetchone()[0]) + 1
            upserts: list[tuple] = []
            state_updates: list[tuple[str, int, str]] = []
            touched_ids: list[str] = []
            redirects: list[tuple[str, str]] = []

            cursor = con.execute(labels_query())
            while rows := cursor.fetchmany(25_000):
                for lid, name, ltype, country, disambig, aliases_raw, links_raw, release_count, listeners, releases_digest, old_ids in rows:
                    aliases_list = [a for a in (aliases_raw or []) if isinstance(a, str) and a.strip()][:MAX_ALIASES]
                    row = (
                        lid,
                        name,
                        fold_key(name),
                        ltype,
                        country,
                        disambig or "",
                        json.dumps(aliases_list, separators=(",", ":"), ensure_ascii=False),
                        links_raw if isinstance(links_raw, str) else "[]",
                        search_folded((name,), ((name, aliases_list),)),
                        int(release_count or 0),
                        int(listeners or 0),
                    )
                    prev = existing.pop(lid, None)
                    digest = row_hash((*row, releases_digest, sorted(old_ids or [])))
                    if prev is not None and prev[1] == digest:
                        continue
                    rowid = prev[0] if prev is not None else next_rowid
                    if prev is None:
                        next_rowid += 1
                    upserts.append(row)
                    touched_ids.append(lid)
                    state_updates.append((lid, rowid, digest))
                    for old_id in old_ids or []:
                        if isinstance(old_id, str) and old_id.strip() and old_id != lid:
                            redirects.append((old_id.strip(), lid))

            deleted = list(existing.keys())
            changed = len(upserts) + len(deleted)
            log(f"sync/labels: {len(upserts)} upserts, {len(deleted)} deletes")
            if dry_run or not changed:
                return

            releases: list[tuple] = []
            if touched_ids:
                con.execute("CREATE OR REPLACE TEMP TABLE touched_labels (label UUID)")
                con.executemany("INSERT INTO touched_labels VALUES (?)", [(lid,) for lid in touched_ids])
                rel_cursor = con.execute(label_releases_query("AND lr.label IN (SELECT label FROM touched_labels)"))
                while rel_rows := rel_cursor.fetchmany(25_000):
                    for label_id, album_id, cat, title, artist_id, artist_name, album_type, sec_types, rel_date, cover, listeners in rel_rows:
                        releases.append((
                            label_id,
                            album_id,
                            cat,
                            title,
                            artist_id,
                            artist_name,
                            album_type,
                            json.dumps(sec_types or [], separators=(",", ":"), ensure_ascii=False),
                            rel_date,
                            cover,
                            int(listeners or 0),
                        ))

            cols = tuple(c for c in TABLES["labels"]["columns"] if c != "rowid")
            delta_path = work / "tmp" / f"delta-search-labels-{os.getpid()}.sqlite"
            delta_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                write_labels_delta(delta_path, cols, upserts, deleted, releases, redirects)
                push_delta("labels", delta_path)
            finally:
                if delta_path.exists():
                    delta_path.unlink()
            if state_updates:
                state.executemany("INSERT OR REPLACE INTO labels VALUES (?, ?, ?)", state_updates)
            if deleted:
                state.executemany("DELETE FROM labels WHERE id = ?", [(eid,) for eid in deleted])
            state.commit()
            log("sync/labels: pushed to origin")
        finally:
            state.close()
    finally:
        con.close()


def sync(kind: str, bulk: bool = False, dry_run: bool = False) -> None:
    if kind == "labels":
        sync_labels(dry_run=dry_run)
        return
    state = open_state()
    try:
        existing = {
            entity_id: (rowid, digest)
            for entity_id, rowid, digest in state.execute(f"SELECT id, rowid, hash FROM {kind}").fetchall()
        }
        next_rowid = (state.execute(f"SELECT coalesce(max(rowid), 0) FROM {kind}").fetchone()[0]) + 1
        con = connect_duckdb()
        try:
            upserts: list[tuple] = []
            state_updates: list[tuple[str, int, str]] = []
            for row in iter_duckdb_rows(con, kind):
                entity_id = row[0]
                prev = existing.pop(entity_id, None)
                digest = row_hash(row)
                if prev is not None and prev[1] == digest:
                    continue
                if prev is not None:
                    rowid = prev[0]
                else:
                    rowid = next_rowid
                    next_rowid += 1
                upserts.append(row)
                state_updates.append((entity_id, rowid, digest))
        finally:
            con.close()

        deleted = list(existing.keys())
        changed = len(upserts) + len(deleted)
        log(f"sync/{kind}: {len(upserts)} upserts, {len(deleted)} deletes")
        if dry_run or not changed:
            return
        if origin_enabled():
            cols = tuple(c for c in TABLES[kind]["columns"] if c != "rowid")
            delta_path = work / "tmp" / f"delta-search-{kind}-{os.getpid()}.sqlite"
            delta_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                write_search_delta(delta_path, cols, upserts, deleted)
                push_delta(kind, delta_path)
            finally:
                if delta_path.exists():
                    delta_path.unlink()
            if state_updates:
                state.executemany(f"INSERT OR REPLACE INTO {kind} VALUES (?, ?, ?)", state_updates)
            if deleted:
                state.executemany(f"DELETE FROM {kind} WHERE id = ?", [(eid,) for eid in deleted])
            state.commit()
            log(f"sync/{kind}: pushed to origin")
            return

        if not bulk and changed > SEARCH_LIMIT:
            cost = changed * ROW_PRICE_PER_MILLION / 1_000_000
            message = (
                f"sync/{kind}: {changed} rows changed ({len(upserts)} upserts, {len(deleted)} deletes), "
                f"over the limit of {SEARCH_LIMIT}. Nothing was sent. "
                f"Past the monthly D1 allowance they cost at least ${cost:.2f}. "
                f"To publish, run daily.sh with ALLOW_BULK=1."
            )
            log(message)
            send_gotify("AurralBrainz search sync held", message)
            raise SystemExit(HELD_EXIT)

        client = d1_client(kind)
        reindex_only_changed_text(client, kind)
        for start in range(0, len(upserts), UPSERT_CHUNK_SIZE):
            chunk = upserts[start : start + UPSERT_CHUNK_SIZE]
            sql_text = format_upsert_chunk(kind, chunk)
            import_again(client, sql_text, f"{kind}-sync-{start}.sql")
            state.executemany(
                f"INSERT OR REPLACE INTO {kind} VALUES (?, ?, ?)",
                state_updates[start : start + UPSERT_CHUNK_SIZE],
            )
            state.commit()

        for start in range(0, len(deleted), 5_000):
            chunk = deleted[start : start + 5_000]
            sql_text = "\n".join(f"DELETE FROM {kind} WHERE id = {sql_literal(eid)};" for eid in chunk) + "\n"
            import_again(client, sql_text, f"{kind}-delete-{start}.sql")
            state.executemany(f"DELETE FROM {kind} WHERE id = ?", [(eid,) for eid in chunk])
            state.commit()

        log(f"sync/{kind}: done")
    finally:
        state.close()


def record_state(kind: str, sqlite_path: Path) -> None:
    spec = TABLES[kind]
    src = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
    state = open_state()
    try:
        state.execute(f"DELETE FROM {kind}")
        cols = ", ".join(spec["columns"])
        cursor = src.execute(f"SELECT {cols} FROM {kind} ORDER BY rowid ASC")
        total = 0
        while rows := cursor.fetchmany(50_000):
            state.executemany(
                f"INSERT OR REPLACE INTO {kind} VALUES (?, ?, ?)",
                [(r[1], r[0], row_hash(r[1:])) for r in rows],
            )
            state.commit()
            total += len(rows)
        log(f"record-state/{kind}: recorded {total} rows from {sqlite_path}")
    finally:
        src.close()
        state.close()


def main() -> None:
    cmd = sys.argv[1]
    if cmd == "seed":
        kind = sys.argv[2]
        sqlite_path = Path(sys.argv[3])
        resume = int(sys.argv[4]) if len(sys.argv) > 4 else 0
        skip_base = "--skip-base" in sys.argv
        skip_fts = "--skip-fts" in sys.argv
        seed(kind, sqlite_path, resume_rowid=resume, skip_base=skip_base, skip_fts=skip_fts)
    elif cmd == "record-state":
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
