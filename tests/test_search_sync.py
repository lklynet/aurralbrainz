import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRATCH = tempfile.TemporaryDirectory()
os.environ.setdefault("DATA_DIR", SCRATCH.name)
os.environ.setdefault("WORK", SCRATCH.name)
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "aurral_data"))

import build
import search_sync


def artist_rows(count: int) -> list[tuple]:
    return [
        (f"artist-{i}", f"Artist {i}", f"artist {i}", f"Artist {i}", "Person", "", "[]", "[]", f"artist {i}", None, 100)
        for i in range(count)
    ]


class SearchSyncLimitTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state_db = Path(self.tmp.name) / "search-state.db"

    def run_sync(self, rows: list[tuple], *, limit: int = 2, bulk: bool = False, dry_run: bool = False):
        fake_con = mock.Mock()
        fake_client = mock.Mock()
        with (
            mock.patch.object(search_sync, "STATE_DB", self.state_db),
            mock.patch.object(search_sync, "SEARCH_LIMIT", limit),
            mock.patch.object(search_sync, "connect_duckdb", return_value=fake_con),
            mock.patch.object(search_sync, "iter_duckdb_rows", return_value=iter(rows)),
            mock.patch.object(search_sync, "d1_client", return_value=fake_client) as d1_factory,
            mock.patch.object(search_sync, "reindex_only_changed_text") as reindex,
            mock.patch.object(search_sync, "import_again") as import_sql,
            mock.patch.object(search_sync, "send_gotify") as notify,
        ):
            search_sync.sync("artists", bulk=bulk, dry_run=dry_run)
            return d1_factory, reindex, import_sql, notify, fake_con

    def test_holds_and_alerts_over_limit_without_sending(self):
        fake_con = mock.Mock()
        with (
            mock.patch.object(search_sync, "STATE_DB", self.state_db),
            mock.patch.object(search_sync, "SEARCH_LIMIT", 2),
            mock.patch.object(search_sync, "connect_duckdb", return_value=fake_con),
            mock.patch.object(search_sync, "iter_duckdb_rows", return_value=iter(artist_rows(3))),
            mock.patch.object(search_sync, "d1_client") as d1_factory,
            mock.patch.object(search_sync, "import_again") as import_sql,
            mock.patch.object(search_sync, "send_gotify") as notify,
        ):
            with self.assertRaises(SystemExit) as raised:
                search_sync.sync("artists")
        self.assertEqual(raised.exception.code, build.HELD_EXIT)
        d1_factory.assert_not_called()
        import_sql.assert_not_called()
        notify.assert_called_once()
        self.assertIn("3 rows changed", notify.call_args.args[1])
        self.assertIn("ALLOW_BULK=1", notify.call_args.args[1])
        state = sqlite3.connect(self.state_db)
        self.addCleanup(state.close)
        self.assertEqual(state.execute("SELECT count(*) FROM artists").fetchone()[0], 0)

    def test_bulk_sends_over_limit_and_records_state(self):
        d1_factory, reindex, import_sql, notify, _ = self.run_sync(artist_rows(3), limit=2, bulk=True)
        d1_factory.assert_called_once_with("artists")
        reindex.assert_called_once()
        import_sql.assert_called_once()
        notify.assert_not_called()
        state = sqlite3.connect(self.state_db)
        self.addCleanup(state.close)
        self.assertEqual(state.execute("SELECT count(*) FROM artists").fetchone()[0], 3)

    def test_deletes_count_toward_limit(self):
        self.run_sync(artist_rows(3), limit=5, bulk=False)
        with (
            mock.patch.object(search_sync, "STATE_DB", self.state_db),
            mock.patch.object(search_sync, "SEARCH_LIMIT", 2),
            mock.patch.object(search_sync, "connect_duckdb", return_value=mock.Mock()),
            mock.patch.object(search_sync, "iter_duckdb_rows", return_value=iter([])),
            mock.patch.object(search_sync, "d1_client") as d1_factory,
            mock.patch.object(search_sync, "send_gotify") as notify,
        ):
            with self.assertRaises(SystemExit) as raised:
                search_sync.sync("artists")
        self.assertEqual(raised.exception.code, build.HELD_EXIT)
        d1_factory.assert_not_called()
        notify.assert_called_once()
        self.assertIn("3 deletes", notify.call_args.args[1])

    def test_dry_run_over_limit_exits_cleanly_without_sending(self):
        d1_factory, reindex, import_sql, notify, _ = self.run_sync(artist_rows(5), limit=2, dry_run=True)
        d1_factory.assert_not_called()
        reindex.assert_not_called()
        import_sql.assert_not_called()
        notify.assert_not_called()


if __name__ == "__main__":
    unittest.main()
