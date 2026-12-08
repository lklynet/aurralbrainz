import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "aurral_data"))

import origin_sync  # noqa: E402


class OriginSyncTest(unittest.TestCase):
    def test_python_deltas_apply_via_node_and_serve_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "origin-data"
            data_dir.mkdir()

            zdict = origin_sync.build_zdict()
            raw = json.dumps(
                {
                    "id": "a-1",
                    "name": "Radiohead",
                    "sortName": "Radiohead",
                    "listeners": 500000,
                    "albums": [{"id": "rg-1", "title": "OK Computer", "trackCount": 12}],
                },
                separators=(",", ":"),
            ).encode("utf-8")
            body, codec = origin_sync.compress_doc(raw, zdict)
            self.assertEqual(codec, origin_sync.CODEC_DEFLATE_DICT)
            self.assertLess(len(body), len(raw))

            docs_delta = root / "docs.delta.sqlite"
            origin_sync.write_docs_delta(
                docs_delta,
                docs=[("v1/artist/a-1", body, codec, "etag-1")],
                aliases=[("v1/artist/old-a-1", "v1/artist/a-1")],
                meta=[("zdict", zdict)],
            )

            artists_delta = root / "artists.delta.sqlite"
            origin_sync.write_search_delta(
                artists_delta,
                ("id", "name", "name_key", "sort_name", "type", "disambiguation", "genres", "aliases", "folded", "image", "listeners"),
                [("a-1", "Radiohead", "radiohead", "Radiohead", "Group", "", '["rock"]', "[]", "", None, 500000)],
                [],
            )

            albums_delta = root / "albums.delta.sqlite"
            origin_sync.write_search_delta(
                albums_delta,
                ("id", "title", "title_key", "artist_id", "artist_name", "type", "secondary_types", "release_date", "cover", "folded", "listeners"),
                [("rg-1", "OK Computer", "okcomputer", "a-1", "Radiohead", "Album", "[]", "1997-05-21", None, "", 400000)],
                [],
            )

            tracks_delta = root / "tracks.delta.sqlite"
            origin_sync.write_search_delta(
                tracks_delta,
                ("id", "title", "title_key", "artist_id", "artist_name", "album_id", "album_title", "cover", "duration_ms", "folded", "listeners"),
                [("rec-1", "Let Down", "letdown", "a-1", "Radiohead", "rg-1", "OK Computer", None, 299000, "", 300000)],
                [],
            )

            ids_delta = root / "ids.delta.sqlite"
            rec_uuid = uuid.UUID("11111111-2222-3333-4444-555555555555")
            alb_uuid = uuid.UUID("aaaaaaaa-2222-3333-4444-555555555555")
            art_uuid = uuid.UUID("bbbbbbbb-2222-3333-4444-555555555555")
            origin_sync.write_ids_delta(
                ids_delta,
                [("isrc:GBAYE9701371", rec_uuid, alb_uuid, art_uuid)],
                [],
            )

            old_local = os.environ.get("ORIGIN_LOCAL_DIR")
            old_min_free = os.environ.get("MIN_FREE_BYTES")
            try:
                os.environ["ORIGIN_LOCAL_DIR"] = str(data_dir)
                os.environ["MIN_FREE_BYTES"] = "0"
                self.assertEqual(origin_sync.push_delta("docs", docs_delta)["upserts"], 1)
                self.assertEqual(origin_sync.push_delta("artists", artists_delta)["upserts"], 1)
                self.assertEqual(origin_sync.push_delta("albums", albums_delta)["upserts"], 1)
                self.assertEqual(origin_sync.push_delta("tracks", tracks_delta)["upserts"], 1)
                self.assertEqual(origin_sync.push_delta("ids", ids_delta)["upserts"], 1)
            finally:
                if old_local is None:
                    os.environ.pop("ORIGIN_LOCAL_DIR", None)
                else:
                    os.environ["ORIGIN_LOCAL_DIR"] = old_local
                if old_min_free is None:
                    os.environ.pop("MIN_FREE_BYTES", None)
                else:
                    os.environ["MIN_FREE_BYTES"] = old_min_free

            check = subprocess.run(
                [
                    "node",
                    "-e",
                    (
                        "import { openStores, createHandler } from './origin/server.ts';"
                        "import { createServer } from 'node:http';"
                        "const stores = openStores(process.argv[1]);"
                        "const srv = createServer(createHandler(() => stores, { rateLimitPerMin: 0 }));"
                        "await new Promise(r => srv.listen(0, '127.0.0.1', r));"
                        "const { port } = srv.address();"
                        "const doc = await (await fetch(`http://127.0.0.1:${port}/v1/artist/old-a-1`)).json();"
                        "const search = await (await fetch(`http://127.0.0.1:${port}/v1/search?q=radiohead`)).json();"
                        "const ids = await (await fetch(`http://127.0.0.1:${port}/v1/ids?keys=isrc:GBAYE9701371`)).json();"
                        "console.log(JSON.stringify({ doc, search, ids }));"
                        "srv.close(); stores.close();"
                    ),
                    str(data_dir),
                ],
                cwd=str(origin_sync.REPO_ROOT),
                capture_output=True,
                text=True,
                check=True,
            )
            payload = json.loads(check.stdout)
            self.assertEqual(payload["doc"]["name"], "Radiohead")
            self.assertEqual(payload["search"]["artists"][0]["name"], "Radiohead")
            self.assertEqual(payload["search"]["albums"][0]["title"], "OK Computer")
            self.assertEqual(payload["search"]["tracks"][0]["title"], "Let Down")
            self.assertEqual(
                payload["ids"]["ids"]["isrc:GBAYE9701371"]["recordingId"],
                "11111111-2222-3333-4444-555555555555",
            )


if __name__ == "__main__":
    unittest.main()
