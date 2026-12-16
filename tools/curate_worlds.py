#!/usr/bin/env python3
import argparse
import json
import os
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "aurral_data"))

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
    "—",
)

SYSTEM_PROMPT = """You are a music editor naming playlists for Aurral in Deezer's playful, casual editorial voice.
Examples of great names: "super sad", "Cozy Coffeeshop", "Techno Tunnel", "Late Night Soul", "Rock & Chill", "Crying on the Dancefloor", "Bedroom Haze", "Afterhours", "Mirrorball", "More Banjo, Please!", "90s Skatepark", "Piano Bar", "Planet Stoner".
Examples of BAD names (never write these): "2000s Rock", "Rock + Indie + Pop", "Indie Rock Essentials", "Sonic Tapestry of Post-Punk", "Melancholic Ethereal Journey".

Rules:
- Title: 2 to 32 characters. Playful, evocative, grounded in the real scene/artists. Lowercase is allowed when it fits ("super sad", "chill lofi").
- Description: 12 to 85 characters. One punchy casual sentence describing the exact sound or feeling. Never use em-dashes or AI clichés (no "tapestry", "journey", "symphony of", "elevate", "immerse", "curated collection").
- channels: 1 to 2 keys from the allowed list.
- moods: 0 to 2 keys from the allowed list.
- moments: 0 to 2 keys from the allowed list.
- Return ONLY a JSON object: {"worlds": [{"id": "...", "name": "...", "description": "...", "channels": [...], "moods": [...], "moments": [...]}]}.
"""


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


def call_llm(batch: list[dict], *, url: str, api_key: str, model: str, timeout: int = 90) -> list[dict]:
    user_payload = {
        "allowedChannels": sorted(CHANNEL_BY_KEY),
        "allowedMoods": sorted(VALID_MOODS),
        "allowedMoments": sorted(VALID_MOMENTS),
        "clusters": [
            {
                "id": item["id"],
                "topArtists": item.get("topArtists", [])[:10],
                "topTracks": item.get("topTracks", [])[:10],
                "topGenres": item.get("topGenres", [])[:6],
                "era": item.get("era"),
                "region": item.get("region"),
                "suggestedChannels": item.get("suggestedChannels", []),
                "suggestedMoods": item.get("suggestedMoods", []),
            }
            for item in batch
        ],
    }
    body = json.dumps({
        "model": model,
        "temperature": 0.6,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False)},
        ],
    }).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    content = data["choices"][0]["message"]["content"]
    parsed = _extract_json_payload(content)
    worlds = parsed.get("worlds") if isinstance(parsed, dict) else None
    return worlds if isinstance(worlds, list) else []


def curate_evidence(
    evidence_path: Path,
    catalog_path: Path,
    *,
    url: str,
    api_key: str,
    model: str,
    batch_size: int = 10,
    limit: int | None = None,
    dry_run: bool = False,
) -> tuple[int, int]:
    if not evidence_path.exists():
        raise FileNotFoundError(f"Evidence file not found: {evidence_path}")
    evidence = [
        json.loads(line)
        for line in evidence_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    existing = load_worlds_catalog(catalog_path)
    by_id = {entry["id"]: entry for entry in existing}
    existing_names = {entry["name"].casefold() for entry in existing}

    pending = [item for item in evidence if item["id"] not in by_id]
    if limit is not None:
        pending = pending[:limit]

    accepted = 0
    rejected = 0
    evidence_by_id = {item["id"]: item for item in pending}

    for start in range(0, len(pending), batch_size):
        batch = pending[start : start + batch_size]
        responses = call_llm(batch, url=url, api_key=api_key, model=model)
        for raw in responses:
            if not isinstance(raw, dict):
                rejected += 1
                continue
            wid = str(raw.get("id") or "").strip()
            src = evidence_by_id.get(wid)
            if not src:
                rejected += 1
                continue
            ok, reason = validate_world_entry(raw, existing_names)
            if not ok:
                rejected += 1
                print(f"rejected {wid}: {reason}", file=sys.stderr)
                continue
            name = " ".join(str(raw["name"]).split())
            desc = " ".join(str(raw["description"]).split())
            channels = [c for c in raw.get("channels") or [] if c in CHANNEL_BY_KEY][:2]
            moods = [m for m in raw.get("moods") or [] if m in VALID_MOODS][:2]
            moments = [m for m in raw.get("moments") or [] if m in VALID_MOMENTS][:2]
            existing_names.add(name.casefold())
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

    if not dry_run and accepted > 0:
        ordered = sorted(by_id.values(), key=lambda w: w["id"])
        catalog_path.write_text(
            json.dumps({"version": 1, "worlds": ordered}, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
    return accepted, rejected


def main() -> None:
    parser = argparse.ArgumentParser(description="Name discovered graph worlds offline.")
    parser.add_argument("--evidence", type=Path, default=ROOT / "aurral_data" / "work" / "worlds_evidence.jsonl")
    parser.add_argument("--catalog", type=Path, default=CATALOG_PATH)
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    url = os.environ.get("EDITORIAL_LLM_URL", "").strip()
    api_key = os.environ.get("EDITORIAL_LLM_API_KEY", "").strip()
    model = os.environ.get("EDITORIAL_LLM_MODEL", "").strip()
    if not (url and api_key and model):
        sys.exit("Set EDITORIAL_LLM_URL, EDITORIAL_LLM_API_KEY, and EDITORIAL_LLM_MODEL")

    try:
        accepted, rejected = curate_evidence(
            args.evidence,
            args.catalog,
            url=url,
            api_key=api_key,
            model=model,
            batch_size=args.batch_size,
            limit=args.limit,
            dry_run=args.dry_run,
        )
    except urllib.error.URLError as exc:
        sys.exit(f"LLM request failed: {exc}")
    print(f"curated worlds: {accepted} accepted, {rejected} rejected")


if __name__ == "__main__":
    main()
