import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "aurral_data"))

import build
import ids
import search_index
import search_sync


class OriginSyncTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.origin = self.root / "origin"
        self.origin.mkdir()
        self.state = self.root / "search-state.db"
        for module in (build, search_index, search_sync, ids):
            self.enterContext(mock.patch.object(module, "work", self.root))
        self.enterContext(mock.patch.object(build, "ENRICHMENT", self.root / "enrichment.db"))
        self.enterContext(mock.patch.object(search_sync, "STATE_DB", self.state))
        self.enterContext(mock.patch.dict(os.environ, ORIGIN_LOCAL_DIR=str(self.origin), ALLOW_BULK="0",
                                          ORIGIN_SEED_DB="", MIN_FREE_BYTES="0", SKIP_STATE_UPDATE="0"))
        self.notify = self.enterContext(mock.patch.object(build, "send_gotify"))

    def query(self, path, sql):
        db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            return db.execute(sql).fetchall()
        finally:
            db.close()

    def test_search_guard_counts_deletes_and_replays_unacknowledged_updates(self):
        rows = [(str(i), "Name", "name", "Name", None, "", "[]", "[]", "", None, 10) for i in range(3)]
        self.enterContext(mock.patch.object(search_sync, "SEARCH_LIMIT", 2))
        self.enterContext(mock.patch.object(search_sync, "connect_duckdb"))
        self.enterContext(mock.patch.object(search_sync, "iter_duckdb_rows", side_effect=lambda *_: iter(rows)))
        search_sync.sync("artists", dry_run=True)
        self.notify.assert_not_called()
        with self.assertRaises(SystemExit) as held:
            search_sync.sync("artists")
        self.assertEqual(held.exception.code, 3)
        self.notify.assert_called_once()
        path = self.origin / "artists.sqlite"
        self.assertFalse(path.exists())
        search_sync.sync("artists", bulk=True)
        self.assertEqual(self.query(path, "SELECT count(*) FROM artists"), [(3,)])
        rows.clear()
        with self.assertRaises(SystemExit):
            search_sync.sync("artists")
        self.assertEqual(self.query(self.state, "SELECT count(*) FROM artists"), [(3,)])
        with sqlite3.connect(self.state) as state:
            state.execute("DELETE FROM artists WHERE id='1'")
        state.close()
        rows.append(("1", "Renamed", "renamed", "Renamed", None, "", "[]", "[]", "", None, 10))
        search_sync.sync("artists", bulk=True)
        self.assertEqual(self.query(path, "SELECT id FROM artists JOIN artists_fts f ON artists.rowid=f.rowid WHERE artists_fts MATCH 'renamed'"), [("1",)])
        self.assertEqual(self.query(path, "SELECT id FROM artists"), [("1",)])

    def test_label_sync_tracks_the_whole_catalog_and_removal_of_last_release(self):
        label, album, artist = (str(UUID(int=i)) for i in range(1, 4))
        labels = self.root / "input.jsonl"
        def ingest(releases):
            labels.write_text(json.dumps({"t": "label", "v": {"id": label, "name": "Warp", "releasegroups": releases}}))
            build.ingest_labels(labels)

        with build.connect() as con:
            con.execute("CREATE TABLE core (id UUID, name VARCHAR)")
            con.execute("INSERT INTO core VALUES (?, 'First')", [artist])
            con.execute("CREATE TABLE album_stats (rg UUID, listeners BIGINT)")
            con.execute("CREATE TABLE summaries AS SELECT ?::UUID rg, 'Original' title, ?::UUID artistId, 'Album' AS type, []::VARCHAR[] secondaryTypes, NULL::VARCHAR firstReleaseDate, NULL::VARCHAR cover, false bootlegOnly", [album, artist])
        ingest([{"id": album}])
        with mock.patch.object(search_sync, "SEARCH_LIMIT", 0), self.assertRaises(SystemExit):
            search_sync.sync("labels")
        path = self.origin / "labels.sqlite"
        self.assertFalse(path.exists())
        search_sync.sync("labels", bulk=True)
        with search_index.connect_duckdb() as con:
            search_index.build_labels_db(con, self.root / "seed.sqlite")
        search_sync.record_state("labels", self.root / "seed.sqlite")
        with mock.patch.object(search_sync, "SEARCH_LIMIT", 0):
            search_sync.sync("labels")
        with build.connect() as con:
            con.execute("UPDATE summaries SET title='Corrected', type='EP'")
        search_sync.sync("labels")
        self.assertEqual(self.query(path, "SELECT title, type FROM label_releases"), [("Corrected", "EP")])
        with build.connect() as con:
            con.execute("UPDATE core SET name='Second'")
        search_sync.sync("labels")
        self.assertEqual(self.query(path, "SELECT artist_name FROM label_releases"), [("Second",)])
        snapshot = self.root / "pairs.csv"
        snapshot.write_text(f"{label},{album}\n")
        with build.connect() as con:
            self.assertEqual(build.labels_missing_releases(con, snapshot), set())
            snapshot.write_text(f"{label},{UUID(int=5)}\n")
            self.assertEqual(build.labels_missing_releases(con, snapshot), {label})
        ingest([])
        search_sync.sync("labels")
        self.assertEqual(self.query(path, "SELECT release_count FROM labels"), [(0,)])
        self.assertEqual(self.query(path, "SELECT * FROM label_releases"), [])

    def test_document_limit_holds_all_batches_including_aliases(self):
        self.enterContext(mock.patch.object(build, "UPLOAD_LIMIT", 2))
        self.enterContext(mock.patch.object(build, "ORIGIN_DELTA_BATCH", 1))
        with self.assertRaises(SystemExit) as held:
            publisher = build.Publisher(False)
            publisher.add("artist/a", {"id": "a"})
            publisher.add("artist/b", {"id": "b"}, ["old"])
            publisher.finish("artists")
        self.assertEqual(held.exception.code, 3)
        self.assertFalse((self.origin / "docs.sqlite").exists())
        self.assertEqual(self.query(self.root / "published.db", "SELECT key FROM files"), [])
        with mock.patch.dict(os.environ, ALLOW_BULK="1"):
            publisher = build.Publisher(False)
            publisher.add("artist/a", {"id": "a"})
            publisher.add("artist/b", {"id": "b"}, ["old"])
            publisher.finish("artists")
        self.assertEqual(self.query(self.origin / "docs.sqlite", "SELECT target FROM aliases"), [("v1/artist/b",)])
        self.assertEqual(self.query(self.root / "published.db", "SELECT count(*) FROM files"), [(3,)])

    def test_document_retry_sends_only_unacknowledged_batches(self):
        self.enterContext(mock.patch.object(build, "ORIGIN_DELTA_BATCH", 1))
        push = build.push_delta

        def interrupt(mode, path):
            if (self.origin / "docs.sqlite").exists():
                raise ConnectionError
            return push(mode, path)

        def publish():
            publisher = build.Publisher(False)
            for key in ("a", "b"):
                publisher.add(f"artist/{key}", {"id": key})
            publisher.finish("artists")
            return publisher.uploaded

        with mock.patch.object(build, "push_delta", interrupt), self.assertRaises(ConnectionError):
            publish()
        self.assertEqual(self.query(self.root / "published.db", "SELECT key FROM files"), [("v1/artist/a",)])
        self.assertEqual(publish(), 1)
        self.assertEqual(self.query(self.origin / "docs.sqlite", "SELECT count(*) FROM docs"), [(2,)])

    def test_id_guard_includes_removals_before_pushing_any_chunk(self):
        artist = str(UUID(int=1))
        with build.connect() as db:
            db.execute("CREATE TABLE core AS SELECT ?::UUID AS id", [artist])
            db.execute("CREATE TABLE summaries (rg UUID, type VARCHAR, secondaryTypes VARCHAR[], artistId UUID, bootlegOnly BOOLEAN)")
            db.execute("CREATE TABLE recordings (rg UUID, recording UUID, artist UUID, official BOOLEAN)")
            db.execute("CREATE TABLE recording_stats (recording UUID, listeners BIGINT)")
        with ids.connect() as db:
            db.execute("INSERT INTO sent VALUES ('old', NULL, NULL, uuid())")

        async def export(folder):
            for source in ids.SOURCES:
                (folder / f"{source}.csv").write_text(f"new,{artist}\n")

        with mock.patch.object(ids, "export", export), mock.patch.object(ids, "SEND_LIMIT", 1):
            ids.send(False, True)
            self.assertFalse((self.origin / "tracks.sqlite").exists())
            with self.assertRaises(SystemExit) as held:
                ids.send(False, False)
            self.assertEqual(held.exception.code, 3)
            self.assertFalse((self.origin / "tracks.sqlite").exists())
            ids.send(True, False)
        self.assertEqual(self.query(self.origin / "tracks.sqlite", "SELECT key FROM ids"), [("new",)])
        with ids.connect() as db:
            self.assertEqual(db.execute("SELECT key FROM sent").fetchall(), [("new",)])
