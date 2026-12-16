import argparse
import json
import os
import re
import subprocess
import tarfile
import urllib.request
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from acoustic import AUDIO_DIMS

UUID_RE = re.compile(r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})", re.I)

FIELD_PATHS = (
    ("danceable", "danceability", "danceable"),
    ("acoustic", "mood_acoustic", "acoustic"),
    ("aggressive", "mood_aggressive", "aggressive"),
    ("electronic", "mood_electronic", "electronic"),
    ("happy", "mood_happy", "happy"),
    ("party", "mood_party", "party"),
    ("relaxed", "mood_relaxed", "relaxed"),
    ("sad", "mood_sad", "sad"),
    ("instrumental", "voice_instrumental", "instrumental"),
    ("bright", "timbre", "bright"),
)


def parse_submission(raw: dict, fallback_name: str = "") -> tuple[str, tuple[float, ...]] | None:
    highlevel = raw.get("highlevel")
    if not isinstance(highlevel, dict):
        return None
    mbid = None
    tags = raw.get("metadata", {}).get("tags", {}) if isinstance(raw.get("metadata"), dict) else {}
    if isinstance(tags, dict):
        rec_ids = tags.get("musicbrainz_recordingid")
        if isinstance(rec_ids, list) and rec_ids and isinstance(rec_ids[0], str):
            m = UUID_RE.search(rec_ids[0])
            if m:
                mbid = m.group(1).lower()
        elif isinstance(rec_ids, str):
            m = UUID_RE.search(rec_ids)
            if m:
                mbid = m.group(1).lower()
    if not mbid and fallback_name:
        m = UUID_RE.search(fallback_name)
        if m:
            mbid = m.group(1).lower()
    if not mbid:
        return None

    values: list[float] = []
    for _, section, key in FIELD_PATHS:
        block = highlevel.get(section)
        prob = block.get("all", {}).get(key) if isinstance(block, dict) and isinstance(block.get("all"), dict) else None
        if not isinstance(prob, (int, float)) or not (0.0 <= float(prob) <= 1.0):
            return None
        values.append(float(prob))
    return mbid, tuple(values)


def _iter_archive(path: Path):
    if path.is_dir():
        for item in sorted(path.rglob("*.json")):
            try:
                yield item.name, json.loads(item.read_bytes())
            except ValueError:
                continue
        return

    if path.name.endswith(".zst") or path.name.endswith(".zstd"):
        proc = subprocess.Popen(
            ["zstd", "-dc", str(path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        assert proc.stdout is not None
        try:
            with tarfile.open(fileobj=proc.stdout, mode="r|*") as archive:
                for member in archive:
                    if not member.isfile() or not member.name.endswith(".json"):
                        continue
                    extracted = archive.extractfile(member)
                    if extracted is None:
                        continue
                    try:
                        yield member.name, json.loads(extracted.read())
                    except ValueError:
                        continue
        finally:
            proc.stdout.close()
            proc.wait()
        return

    with tarfile.open(path, mode="r:*") as archive:
        for member in archive:
            if not member.isfile() or not member.name.endswith(".json"):
                continue
            extracted = archive.extractfile(member)
            if extracted is None:
                continue
            try:
                yield member.name, json.loads(extracted.read())
            except ValueError:
                continue


def parse_source_to_parquet(source: Path, target: Path, batch_size: int = 50_000) -> int:
    con = duckdb.connect(":memory:")
    col_defs = ", ".join(f"{dim} FLOAT" for dim in AUDIO_DIMS)
    con.execute(f"CREATE TABLE raw (recording UUID, {col_defs})")
    batch: list[tuple] = []
    total = 0

    for name, payload in _iter_archive(source):
        parsed = parse_submission(payload, name)
        if parsed is None:
            continue
        mbid, vals = parsed
        batch.append((mbid, *vals))
        total += 1
        if len(batch) >= batch_size:
            con.executemany(
                f"INSERT INTO raw VALUES (?::UUID, {', '.join('?' for _ in AUDIO_DIMS)})",
                batch,
            )
            batch.clear()
    if batch:
        con.executemany(
            f"INSERT INTO raw VALUES (?::UUID, {', '.join('?' for _ in AUDIO_DIMS)})",
            batch,
        )

    avg_cols = ", ".join(f"avg({dim})::FLOAT AS {dim}" for dim in AUDIO_DIMS)
    part = target.with_suffix(".parquet.part")
    con.execute(
        f"COPY (SELECT recording, {avg_cols}, count(*)::INT AS submissions FROM raw GROUP BY recording) "
        f"TO ? (FORMAT parquet, COMPRESSION zstd)",
        [str(part)],
    )
    con.close()
    part.replace(target)
    return total


def merge_shards(shards: list[Path], target: Path) -> int:
    if not shards:
        raise ValueError("No AcousticBrainz shards to merge")
    con = duckdb.connect(":memory:")
    files = [str(p) for p in shards]
    weighted = ", ".join(
        f"(sum({dim} * submissions) / sum(submissions))::FLOAT AS {dim}" for dim in AUDIO_DIMS
    )
    part = target.with_suffix(".parquet.part")
    con.execute(
        f"""
        COPY (
            SELECT recording, {weighted}
            FROM read_parquet(?)
            GROUP BY recording
            ORDER BY recording
        ) TO ? (FORMAT parquet, COMPRESSION zstd)
        """,
        [files, str(part)],
    )
    count = con.execute("SELECT count(*) FROM read_parquet(?)", [str(part)]).fetchone()[0]
    con.close()
    part.replace(target)
    return int(count)


def ingest_sources(sources: list[Path], target: Path, tmp_dir: Path) -> int:
    tmp_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=tmp_dir) as scratch:
        shard_dir = Path(scratch)
        shard_files: list[Path] = []
        for idx, source in enumerate(sources):
            shard_out = shard_dir / f"shard-{idx:03d}.parquet"
            if parse_source_to_parquet(source, shard_out) > 0:
                shard_files.append(shard_out)
        return merge_shards(shard_files, target)


def ingest_urls(urls: list[str], target: Path, tmp_dir: Path) -> int:
    tmp_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=tmp_dir) as scratch:
        scratch_path = Path(scratch)
        shard_files: list[Path] = []
        for idx, url in enumerate(urls):
            name = Path(url.split("?", 1)[0]).name or f"shard-{idx}.tar.zst"
            archive_path = scratch_path / name
            shard_out = scratch_path / f"shard-{idx:03d}.parquet"
            try:
                urllib.request.urlretrieve(url, archive_path)
                if parse_source_to_parquet(archive_path, shard_out) > 0:
                    shard_files.append(shard_out)
            finally:
                if archive_path.exists():
                    archive_path.unlink()
        return merge_shards(shard_files, target)


def main() -> None:
    default_work = Path(os.environ.get("WORK", Path(__file__).resolve().parents[1] / "work"))
    parser = argparse.ArgumentParser(description="Stream AcousticBrainz highlevel archives into ab_moods.parquet.")
    parser.add_argument("--input", type=Path, nargs="*", default=[])
    parser.add_argument("--urls-file", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=default_work / "ab_moods.parquet")
    parser.add_argument("--tmp-dir", type=Path, default=default_work / "tmp")
    args = parser.parse_args()

    if args.urls_file:
        urls = [line.strip() for line in args.urls_file.read_text().splitlines() if line.strip() and not line.startswith("#")]
        count = ingest_urls(urls, args.output, args.tmp_dir)
    elif args.input:
        count = ingest_sources(args.input, args.output, args.tmp_dir)
    else:
        parser.error("Provide --input paths or --urls-file")
    print(f"ab_moods: wrote {count} recordings to {args.output}")


if __name__ == "__main__":
    main()
