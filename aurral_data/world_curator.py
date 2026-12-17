import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from editorial_generators import EditorialItem, trim_description
from editorial_recipes import CHANNEL_BY_KEY
from worlds import CATALOG_PATH, load_worlds_catalog

VALID_MOODS = {
    "chill", "sad", "melancholic", "feel-good", "upbeat", "warm", "nocturnal",
    "dark", "focus", "calm", "sleep", "euphoric", "nostalgic", "aggressive",
    "energetic", "dreamy", "romantic", "sensual", "cathartic", "acoustic",
    "hypnotic", "atmospheric", "peaceful", "raw", "party", "cinematic",
}
VALID_MOMENTS = {
    "morning", "coffeehouse", "focus", "late-night", "chill", "road-trip",
    "sleep", "party", "dinner", "workout", "rage", "romance", "feel-good",
}
DECADE_GENRE_RE = re.compile(r"^(?:19|20)?\d0s\s+[a-z\s&-]+$", re.I)
GENRE_STACK_RE = re.compile(r"\s+[+/]\s+")
BANNED_PHRASES = (
    "tapestry",
    "symphony of",
    "sonic journey",
    "musical journey",
    "kaleidoscope",
    "whirlwind",
    "soundscape odyssey",
    "curated collection",
    "elevate your",
    "immerse yourself",
    "delve into",
    "vibes that",
    "\u2014",
)

SYSTEM_PROMPT = """You are a music editor naming playlists for Aurral in Deezer's playful, casual editorial voice.
Examples of great names (inspiration only, do not reuse verbatim): "super sad", "Cozy Coffeeshop", "Techno Tunnel", "Rock & Chill", "Crying on the Dancefloor", "More Banjo, Please!", "90s Skatepark", "Piano Bar", "Planet Stoner", "Main Character Pop", "Basement Fuzz".
Examples of BAD names (never write these): "2000s Rock", "Rock + Indie + Pop", "Indie Rock Essentials", "Late Night Radio", "Sonic Tapestry of Post-Punk", "Melancholic Ethereal Journey".

Rules:
- Base every title and description directly on the cluster's real artists, era, and sound. Never default to generic "Late Night", "Midnight", "Haze", "Radio", or "Vibes" unless the artists are genuinely nocturnal.
- Title: 2 to 32 characters. Playful, specific, grounded in the real scene/artists. Lowercase is allowed when it fits ("super sad", "chill lofi"). Never reuse a name in avoidNames or repeat a name across clusters.
- Description: 12 to 85 characters. One punchy casual sentence describing the exact sound or feeling. Never use em-dashes or AI cliches (no "tapestry", "journey", "symphony of", "elevate", "immerse", "curated collection", "vibes").
- channels: 1 to 2 keys from the allowed list.
- moods: 0 to 2 keys from the allowed list.
- moments: 0 to 2 keys from the allowed list.
- Return ONLY a JSON object: {"worlds": [{"id": "...", "name": "...", "description": "...", "channels": [...], "moods": [...], "moments": [...]}]}.
"""


def resolve_worlds_catalog_path(work_dir: Path, seed_path: Path = CATALOG_PATH) -> Path:
    live_path = work_dir / "worlds_catalog.json"
    if not live_path.exists() and seed_path.exists():
        seed_entries = load_worlds_catalog(seed_path)
        if seed_entries:
            live_path.parent.mkdir(parents=True, exist_ok=True)
            live_path.write_text(
                json.dumps({"version": 1, "worlds": seed_entries}, indent=2, ensure_ascii=False) + "\n",
                encoding="utf-8",
            )
    return live_path


def validate_world_entry(entry: dict, existing_names: set[str]) -> tuple[bool, str]:
    wid = str(entry.get("id") or "").strip()
    name = " ".join(str(entry.get("name") or "").split())
    desc = " ".join(str(entry.get("description") or "").split())
    if not wid:
        return False, "missing id"
    if not (2 <= len(name) <= 32):
        return False, f"name length {len(name)} out of range"
    if not (12 <= len(desc) <= 85):
        return False, f"description length {len(desc)} out of range"
    if GENRE_STACK_RE.search(name):
        return False, "genre stack title"
    if DECADE_GENRE_RE.match(name):
        return False, "generic decade-genre title"
    combined = f"{name} {desc}".lower()
    for phrase in BANNED_PHRASES:
        if phrase in combined:
            return False, f"banned phrase: {phrase}"
    if name.casefold() in existing_names:
        return False, f"duplicate title: {name}"
    channels = [c for c in entry.get("channels") or [] if c in CHANNEL_BY_KEY]
    if not channels:
        return False, "no valid channels"
    return True, ""


def _extract_json_payload(text: str) -> dict:
    cleaned = text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    return json.loads(cleaned)


def _post_chat(payload: dict, *, url: str, api_key: str, timeout: int) -> dict:
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "User-Agent": "aurral-data",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def call_llm(
    batch: list[dict],
    *,
    url: str,
    api_key: str,
    model: str,
    timeout: int = 90,
    avoid_names: list[str] | None = None,
) -> list[dict]:
    user_payload: dict = {
        "allowedChannels": sorted(CHANNEL_BY_KEY),
        "allowedMoods": sorted(VALID_MOODS),
        "allowedMoments": sorted(VALID_MOMENTS),
        "clusters": [
            {
                "id": item["id"],
                "topArtists": item.get("topArtists", [])[:8],
                "topTracks": item.get("topTracks", [])[:6],
                "topGenres": item.get("topGenres", [])[:5],
                "era": item.get("era"),
                "region": item.get("region"),
                "suggestedChannels": item.get("suggestedChannels", []),
                "suggestedMoods": item.get("suggestedMoods", []),
            }
            for item in batch
        ],
    }
    if avoid_names:
        user_payload["avoidNames"] = avoid_names[:150]
    payload = {
        "model": model,
        "temperature": 0.6,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False)},
        ],
    }
    data = None
    for attempt in range(2):
        try:
            data = _post_chat(payload, url=url, api_key=api_key, timeout=timeout)
            break
        except urllib.error.HTTPError as exc:
            if exc.code == 400 and "response_format" in payload:
                payload = {k: v for k, v in payload.items() if k != "response_format"}
                continue
            if exc.code in (429, 500, 502, 503, 504) and attempt == 0:
                time.sleep(3)
                continue
            raise
        except (urllib.error.URLError, TimeoutError):
            if attempt == 0:
                time.sleep(3)
                continue
            raise
    content = data["choices"][0]["message"]["content"]
    parsed = _extract_json_payload(content)
    if isinstance(parsed, dict):
        worlds = parsed.get("worlds")
        if isinstance(worlds, list):
            return worlds
        if len(batch) == 1 and "name" in parsed:
            entry = dict(parsed)
            entry.setdefault("id", batch[0]["id"])
            return [entry]
    return []


def _write_catalog(catalog_path: Path, by_id: dict[str, dict]) -> None:
    ordered = sorted(by_id.values(), key=lambda w: w["id"])
    catalog_path.parent.mkdir(parents=True, exist_ok=True)
    part = catalog_path.with_suffix(".json.part")
    part.write_text(
        json.dumps({"version": 1, "worlds": ordered}, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    part.replace(catalog_path)


def curate_evidence(
    evidence_path: Path,
    catalog_path: Path,
    *,
    url: str,
    api_key: str,
    model: str,
    batch_size: int = 10,
    timeout: int = 180,
    limit: int | None = None,
    dry_run: bool = False,
    seed_path: Path | None = CATALOG_PATH,
    taken_names: set[str] | None = None,
) -> tuple[int, int]:
    if not evidence_path.exists():
        raise FileNotFoundError(f"Evidence file not found: {evidence_path}")
    evidence = [
        json.loads(line)
        for line in evidence_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    existing = load_worlds_catalog(catalog_path, seed_path=seed_path)
    by_id = {entry["id"]: entry for entry in existing}
    existing_names = {entry["name"].casefold() for entry in existing}
    if taken_names:
        existing_names.update(name.casefold() for name in taken_names)
    used_world_names = [entry["name"] for entry in existing]

    pending = [item for item in evidence if item["id"] not in by_id]
    if limit is not None:
        pending = pending[:limit]
    if not pending:
        return 0, 0

    accepted = 0
    rejected = 0
    consecutive_errors = 0
    evidence_by_id = {item["id"]: item for item in pending}

    for start in range(0, len(pending), batch_size):
        batch = pending[start : start + batch_size]
        try:
            responses = call_llm(
                batch,
                url=url,
                api_key=api_key,
                model=model,
                timeout=timeout,
                avoid_names=used_world_names[-150:],
            )
            consecutive_errors = 0
        except (urllib.error.URLError, TimeoutError, ValueError, KeyError, OSError) as exc:
            consecutive_errors += 1
            print(f"world curation batch {start // batch_size + 1} failed: {exc}", file=sys.stderr)
            if consecutive_errors >= 3:
                break
            continue
        batch_accepted = 0
        for raw in responses:
            if not isinstance(raw, dict):
                rejected += 1
                continue
            wid = str(raw.get("id") or (batch[0]["id"] if len(batch) == 1 else "")).strip()
            src = evidence_by_id.get(wid)
            if not src:
                rejected += 1
                continue
            raw_entry = dict(raw, id=wid)
            ok, reason = validate_world_entry(raw_entry, existing_names)
            if not ok:
                rejected += 1
                print(f"rejected {wid}: {reason}", file=sys.stderr)
                continue
            name = " ".join(str(raw_entry["name"]).split())
            desc = " ".join(str(raw_entry["description"]).split())
            channels = [c for c in raw_entry.get("channels") or [] if c in CHANNEL_BY_KEY][:2]
            moods = [m for m in raw_entry.get("moods") or [] if m in VALID_MOODS][:2]
            moments = [m for m in raw_entry.get("moments") or [] if m in VALID_MOMENTS][:2]
            existing_names.add(name.casefold())
            used_world_names.append(name)
            by_id[wid] = {
                "id": wid,
                "name": name,
                "description": desc,
                "channels": channels,
                "moods": moods,
                "moments": moments,
                "region": src.get("region"),
                "coreIds": src.get("coreIds", [])[:30],
            }
            accepted += 1
            batch_accepted += 1
        if not dry_run and batch_accepted > 0:
            _write_catalog(catalog_path, by_id)

    return accepted, rejected


def auto_curate_worlds(
    evidence_path: Path,
    catalog_path: Path,
    items: list[EditorialItem],
    *,
    batch_size: int | None = None,
    seed_path: Path | None = CATALOG_PATH,
    taken_names: set[str] | None = None,
) -> tuple[int, int]:
    url = os.environ.get("EDITORIAL_LLM_URL", "").strip()
    api_key = os.environ.get("EDITORIAL_LLM_API_KEY", "").strip()
    model = os.environ.get("EDITORIAL_LLM_MODEL", "").strip()
    if not (url and api_key and model):
        return 0, 0
    if not evidence_path.exists() or evidence_path.stat().st_size == 0:
        return 0, 0

    if batch_size is None:
        env_batch = os.environ.get("EDITORIAL_LLM_BATCH_SIZE", "").strip()
        if env_batch.isdigit() and int(env_batch) > 0:
            batch_size = int(env_batch)
        elif "127.0.0.1" in url or "localhost" in url:
            batch_size = 1
        else:
            batch_size = 10
    env_timeout = os.environ.get("EDITORIAL_LLM_TIMEOUT", "").strip()
    timeout = int(env_timeout) if env_timeout.isdigit() and int(env_timeout) > 0 else 180

    accepted = 0
    rejected = 0
    try:
        accepted, rejected = curate_evidence(
            evidence_path,
            catalog_path,
            url=url,
            api_key=api_key,
            model=model,
            batch_size=batch_size,
            timeout=timeout,
            seed_path=seed_path,
            taken_names=taken_names,
        )
    except (urllib.error.URLError, TimeoutError, ValueError, KeyError, OSError) as exc:
        print(f"world curation partial or skipped: {exc}", file=sys.stderr)

    by_id = {entry["id"]: entry for entry in load_worlds_catalog(catalog_path, seed_path=seed_path)}
    patched = 0
    for item in items:
        curated = by_id.get(item.id)
        if not curated:
            continue
        if item.name != curated["name"]:
            patched += 1
        item.name = curated["name"]
        item.description = trim_description(curated.get("description") or "")
        channels = [c for c in curated.get("channels") or [] if c in CHANNEL_BY_KEY]
        if channels:
            item.channels = channels
        item.moods = list(curated.get("moods") or [])
        item.moments = list(curated.get("moments") or [])
    if accepted > 0 or rejected > 0:
        print(f"editorial worlds: curated {accepted} new scenes ({rejected} rejected, {patched} updated)", flush=True)
    return accepted, rejected
