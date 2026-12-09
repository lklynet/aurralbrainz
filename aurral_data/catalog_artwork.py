import argparse
from contextlib import closing
from dataclasses import dataclass
import json
import re
import time
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import Request, urlopen

from build import Enrichment, connect, log

APPLE_HOSTS = {"music.apple.com", "itunes.apple.com"}
DEEZER_HOSTS = {"deezer.com", "www.deezer.com"}
APPLE_IMAGE = re.compile(r"(https://is\d+(?:-ssl)?\.mzstatic\.com/image/thumb/[^?#]+/)100x100(bb\.[a-z]+)")
DEEZER_IMAGE = re.compile(r"https://[\w-]+\.dzcdn\.net/images/(?:artist|cover)/[0-9a-f]+/[^/?#]+")
DAY = 24 * 60 * 60
REQUEST_INTERVAL = 3.1
PROVIDER_INTERVAL = {"deezer": 0.3, "apple": 3.1}


@dataclass(frozen=True)
class Source:
    kind: str
    provider: str
    identifier: str
    country: str = "us"

    @property
    def endpoint(self):
        if self.provider == "deezer":
            return f"https://api.deezer.com/{self.kind}/{self.identifier}"
        return "https://itunes.apple.com/lookup?" + urlencode({"id": self.identifier, "country": self.country})


def sources(kind: str, links: list[str]) -> list[Source]:
    matches = set()
    for link in links:
        try:
            url = urlsplit(link)
        except ValueError:
            continue
        if url.scheme not in {"http", "https"}:
            continue
        if url.hostname in DEEZER_HOSTS:
            match = re.fullmatch(rf"/(?:[a-z]{{2}}/)?{kind}/([0-9]+)/?", url.path)
            if match:
                matches.add(Source(kind, "deezer", match[1]))
        if kind == "album" and url.hostname in APPLE_HOSTS and "i" not in parse_qs(url.query):
            match = re.fullmatch(r"/(?:([a-z]{2})/)?album/(?:[^/]+/)?(?:id)?([0-9]+)/?", url.path)
            if match:
                matches.add(Source(kind, "apple", match[2], match[1] or "us"))
    return sorted(matches, key=lambda source: (source.provider != "deezer", source.identifier, source.country))


def document_sources(kind: str, doc: dict) -> list[Source]:
    matches = sources(kind, doc.get("artworkLinks") or [])
    if not matches:
        matches = sources(kind, [link["target"] for link in doc.get("links") or []])
    if kind == "artist":
        deezer = [match for match in matches if match.provider == "deezer"]
        if len(deezer) > 5:
            return []
        return sorted(deezer, key=lambda source: int(source.identifier))
    for provider in ("deezer", "apple"):
        if len({match.identifier for match in matches if match.provider == provider}) > 1:
            return []
    return matches


def artwork_url(source: Source, payload: dict) -> str | None:
    if source.provider == "deezer":
        if error := payload.get("error"):
            if error.get("code") == 800:
                return None
            raise ValueError(f"Deezer API error {error.get('code')}")
        if str(payload.get("id")) != source.identifier:
            raise ValueError("Unexpected Deezer result")
        prefix = "picture" if source.kind == "artist" else "cover"
        for size in ("xl", "big", "medium"):
            url = payload.get(f"{prefix}_{size}")
            if isinstance(url, str) and DEEZER_IMAGE.fullmatch(url):
                return url
        return None
    for item in payload["results"]:
        if item.get("wrapperType") == "collection" and str(item.get("collectionId")) == source.identifier:
            url = item.get("artworkUrl100", "")
            match = APPLE_IMAGE.fullmatch(url) if isinstance(url, str) else None
            return f"{match[1]}600x600{match[2]}" if match else None
    return None


def artwork_result(source: Source, payload: dict) -> tuple[str | None, int]:
    url = artwork_url(source, payload)
    fans = int(payload.get("nb_fan") or 0) if (source.provider == "deezer" and source.kind == "artist" and isinstance(payload, dict)) else 0
    return url, fans


def fetch(source: Source) -> tuple[str | None, int]:
    request = Request(source.endpoint, headers={"User-Agent": "aurral-data/1.0 (https://data.aurral.org)"})
    for attempt in range(4):
        try:
            with urlopen(request, timeout=10) as response:
                payload = json.load(response)
            if source.provider == "deezer" and isinstance(payload, dict) and (payload.get("error") or {}).get("code") == 4:
                if attempt < 3:
                    time.sleep(2.0 * (2**attempt))
                    continue
            return artwork_result(source, payload)
        except HTTPError as error:
            if error.code == 404:
                return None, 0
            if error.code in (429, 500, 502, 503, 504) and attempt < 3:
                time.sleep(2.0 * (2**attempt))
                continue
            raise
        except (URLError, TimeoutError):
            if attempt < 3:
                time.sleep(2.0 * (2**attempt))
                continue
            raise
    return None, 0


def candidates(con, kind: str):
    if kind == "artist":
        return con.execute("""
            SELECT c.id::VARCHAR, c.doc FROM core c
            LEFT JOIN artist_stats s ON s.artist = c.id
            WHERE (c.image IS NULL OR NOT contains(c.image, 'dzcdn.net/'))
              AND contains(c.doc, 'deezer.com/')
            ORDER BY s.listeners DESC NULLS LAST, c.id
        """)
    return con.execute("""
        SELECT d.rg::VARCHAR, d.doc FROM album_docs d JOIN summaries USING (rg)
        LEFT JOIN album_stats s USING (rg)
        WHERE summaries.cover IS NULL AND NOT summaries.bootlegOnly
          AND (contains(d.doc, 'deezer.com/') OR contains(d.doc, 'apple.com/'))
        ORDER BY s.listeners DESC NULLS LAST, d.rg
    """)


def collect(con, db, kind, budget, lookup=fetch, pause=time.sleep):
    updates = []
    unavailable = set()
    results = {}
    last_request: dict[str, float] = {}
    now = int(time.time())
    remaining = budget
    kind_label = "Artist" if kind == "artist" else "Front"
    cursor = candidates(con, kind)
    while batch := cursor.fetchmany(100):
        for mbid, doc_text in batch:
            doc = json.loads(doc_text)
            saved = db.execute("SELECT images FROM enrichment WHERE mbid = ?", (mbid,)).fetchone()
            saved_images = json.loads(saved[0]) if saved else []
            if kind == "artist":
                existing = next(
                    (image["Url"] for image in saved_images if isinstance(image.get("Url"), str) and "dzcdn.net/" in image["Url"]),
                    None,
                )
            else:
                existing = next((image["Url"] for image in saved_images if image["CoverType"] == kind_label), None)
            if existing:
                updates.append((mbid, doc, existing))
                continue
            if remaining == 0:
                return updates, budget
            if db.execute("SELECT 1 FROM catalog_artwork_checked WHERE mbid = ? AND retry_at > ?", (mbid, now)).fetchone():
                continue
            links = document_sources(kind, doc)
            if not any(source.provider not in unavailable for source in links):
                continue
            retry = 30 * DAY
            artist_hits: list[tuple[int, int, str]] = []
            chosen_url: str | None = None
            for source in links:
                if source.provider in unavailable:
                    retry = DAY
                    continue
                if source not in results:
                    if remaining == 0:
                        retry = 0
                        break
                    interval = PROVIDER_INTERVAL.get(source.provider, REQUEST_INTERVAL)
                    prev_ts = last_request.get(source.provider)
                    if prev_ts is not None:
                        wait = interval - (time.monotonic() - prev_ts)
                        if wait > 0:
                            pause(wait)
                    last_request[source.provider] = time.monotonic()
                    remaining -= 1
                    try:
                        looked = lookup(source)
                        results[source] = looked if isinstance(looked, tuple) else (looked, 0)
                    except (URLError, TimeoutError, ValueError, KeyError, TypeError, AttributeError) as error:
                        unavailable.add(source.provider)
                        retry = DAY
                        log(f"catalog artwork: {source.provider} unavailable ({error})")
                        continue
                url, fans = results[source]
                if url:
                    if kind == "artist" and len(links) > 1:
                        artist_hits.append((fans, -int(source.identifier), url))
                    else:
                        chosen_url = url
                        break
            if chosen_url is None and artist_hits:
                artist_hits.sort(reverse=True)
                chosen_url = artist_hits[0][2]
            if chosen_url:
                saved_images.append({"CoverType": kind_label, "Url": chosen_url})
                db.execute("""
                    INSERT INTO enrichment (mbid, overview, images) VALUES (?, NULL, ?)
                    ON CONFLICT (mbid) DO UPDATE SET images = excluded.images
                """, (mbid, json.dumps(saved_images)))
                db.execute("DELETE FROM catalog_artwork_checked WHERE mbid = ?", (mbid,))
                db.commit()
                updates.append((mbid, doc, chosen_url))
            elif retry > 0:
                db.execute("INSERT OR REPLACE INTO catalog_artwork_checked VALUES (?, ?)", (mbid, now + retry))
                db.commit()
            if unavailable >= ({"deezer"} if kind == "artist" else {"deezer", "apple"}):
                return updates, budget - remaining
    return updates, budget - remaining


def apply(con, kind, updates):
    if not updates:
        return
    con.begin()
    try:
        for mbid, doc, url in updates:
            if kind == "artist":
                doc["images"] = [{"kind": "Poster", "url": url}]
                con.execute("UPDATE core SET image = ?, doc = ? WHERE id = ?", (url, json.dumps(doc), mbid))
            else:
                doc.setdefault("images", []).append({"kind": "Front", "url": url})
                doc["cover"] = url
                con.execute("UPDATE summaries SET cover = ? WHERE rg = ?", (url, mbid))
                con.execute("UPDATE album_docs SET doc = ?, dirty = true WHERE rg = ?", (json.dumps(doc), mbid))
        con.commit()
    except Exception:
        con.rollback()
        raise


def run(limit: int, kinds: tuple[str, ...] = ("artist", "album")):
    with closing(Enrichment().db) as db, closing(connect()) as con:
        db.execute("CREATE TABLE IF NOT EXISTS catalog_artwork_checked (mbid TEXT PRIMARY KEY, retry_at INTEGER NOT NULL)")
        for kind in kinds:
            updates, requested = collect(con, db, kind, limit)
            apply(con, kind, updates)
            log(f"catalog artwork: added {len(updates)} {kind} images from {requested} requests")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=50)
    parser.add_argument("--kind", choices=("all", "artist", "album"), default="all")
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be positive")
    kinds = ("artist", "album") if args.kind == "all" else (args.kind,)
    run(args.limit, kinds)
