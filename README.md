<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/aurralbrainz-on-dark.svg" />
    <img src="assets/aurralbrainz-on-light.svg" width="800" alt="AurralBrainz" />
  </picture>
</p>

AurralBrainz is the metadata server behind [Aurral](https://github.com/lklynet/aurral). Every Aurral install reads artist pages, album details, similar artists, top tracks, genres, fresh releases and catalog search from it at `data.aurral.org`. That's why Aurral works out of the box with no API keys and without every install hitting MusicBrainz.

It's built from open [MetaBrainz](https://metabrainz.org) data: [MusicBrainz](https://musicbrainz.org) for the catalog, [ListenBrainz](https://listenbrainz.org) for popularity and similar artists, and the [Cover Art Archive](https://coverartarchive.org) for covers. A daily job turns that data into static JSON files on R2 and keeps a small search index on Cloudflare D1.

This repo is the whole thing. You can read how every file gets built, or run your own copy and point Aurral at it.

## What it serves

Static files, JSON and gzip-encoded, under `v1/`:

| Path | Contents |
|---|---|
| `v1/artist/<mbid>` | Profile, albums (bootleg-only albums left out), appears-on (100), top tracks (20), similar artists (30) with their genres, listeners |
| `v1/album/<mbid>` | Release group with every release and track, per-track artist credits and popular flags, album listeners |
| `v1/genre/<slug>` | Top 200 artists in the genre by tag fit and listeners |
| `v1/genres` | Genre index |
| `v1/fresh-releases` | Albums, EPs and singles first released in the last 90 days or the next 90, newest first |
| `v1/pool-stats` | Listener-weighted ListenBrainz pool baselines: artist popularity buckets & percentiles, genre shares, and release-decade shares |

A merged MBID gets a copy of the current file, so old IDs keep working. Listener counts keep one significant figure and lists sort on two, so a file only changes when its popularity really moves. Every list has a fixed order, so the same data always builds the same bytes. That keeps uploads small and caches warm.

A Cloudflare Worker in `search/` answers the dynamic routes on the same host:

| Path | Answers |
|---|---|
| `v1/search?q=` | Artists, albums and tracks |
| `v1/search/artist`, `/album`, `/track` | One kind. Track search takes `artist=` to filter |
| `v1/ids?keys=` | Up to 100 keys a request: `isrc:<code>` returns the recording, its best-known album and its artist. `deezer-album:<id>` returns the album and artist. `deezer-artist:<id>` returns the artist |

Search runs on three D1 FTS5 databases (artists, albums, tracks). The ID table lives in the tracks database and comes from MusicBrainz's own ISRCs and Deezer links.

## How it builds

1. **Mirror.** A MusicBrainz database-only mirror from [musicbrainz-docker](https://github.com/metabrainz/musicbrainz-docker), replicated daily.
2. **Export.** `aurral_data/export.py` reads artists and release groups from the mirror as JSON lines. It exports everything (`all`), what changed (`since <ISO time>`), or IDs on stdin. Incremental album exports also compare the mirror's primary types, secondary types, and release statuses with the build store so corrections get through even when timestamps stay the same.
3. **ListenBrainz.** `listenbrainz/reduce_artists.py` and `reduce_tracks.py` reduce one full dump, then each daily incremental, to per-user artist, recording and release counts.
4. **Similar artists.** `similarity/mb_features.sql` exports MusicBrainz relationships, `top_users.py` keeps each user's top 1,000 artists, and `similarity/build.py` scores candidates with the LightGBM model in `similarity/model` and writes `similar.parquet`.
5. **Build.** `aurral_data/build.py` keeps a DuckDB store. `ingest` upserts what an export carries, `stats` refreshes popularity, and `artists`, `albums`, `genres` and `fresh` upload only the files whose content changed. `enrich` seeds bios and images, and later builds reapply them. `wikidata_images.py` fills in artist images from Wikimedia Commons.
6. **Search and IDs.** `search_index.py` builds the search databases, `search_sync.py` sends daily changes to D1, and `ids.py` does the same for the ID table.

`deploy/daily.sh` runs at 05:00, after MusicBrainz replication. It reduces new ListenBrainz incrementals, exports what changed since the last replication watermark, rebuilds, and syncs search and IDs. The first run each month refreshes popularity, and the first run each quarter also rebuilds similar artists (`deploy/monthly.sh`).

## Run your own

You need a Debian host with Docker, an SSD with room for a full MusicBrainz database plus the build store, an R2 or S3 bucket served from a public hostname, and a Cloudflare account if you want search. The DuckDB steps take 5 to 7GB of memory each (`DUCKDB_MEMORY`) and 4 threads (`DUCKDB_THREADS`).

The scripts expect these locations. Override any of them with the variable of the same name.

| Variable | Default | Holds |
|---|---|---|
| `REPO` | `/opt/aurral-data` | This checkout |
| `PY` | `/opt/aurral-data-venv/bin/python` | Python 3.11+ with the dependencies in `pyproject.toml` |
| `DATA_DIR` | `/srv/aurral-data` | Exports, ListenBrainz counts, credentials |
| `WORK` | `/var/lib/aurral-data` | The DuckDB store and publish state. A full build reads it at random, so keep it on an SSD |
| `LAB` | `/srv/similarity-lab` | Similar-artist inputs |
| `MUSICBRAINZ_DSN` | `postgresql://musicbrainz:musicbrainz@127.0.0.1:5432/musicbrainz_db` | The mirror |

The steps below assume these are set:

```sh
export REPO=/opt/aurral-data PY=/opt/aurral-data-venv/bin/python DATA_DIR=/srv/aurral-data WORK=/var/lib/aurral-data LAB=/srv/similarity-lab
```

### 1. Install

```sh
apt install libgomp1 postgresql-client
git clone https://github.com/lklynet/aurralbrainz.git $REPO
python3 -m venv /opt/aurral-data-venv
$PY -m pip install asyncpg boto3 duckdb lightgbm numpy pandas
mkdir -p $DATA_DIR $WORK $LAB
```

LightGBM needs `libgomp1`, and the monthly similar-artist export needs `psql`. Credentials live in `DATA_DIR` as shell files of `KEY=value` lines:

- `.r2` (required): `R2_ENDPOINT`, `R2_BUCKET`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`
- `.cf` (for search and IDs): `CF_ACCOUNT_ID`, `CF_API_TOKEN`, `D1_ARTISTS_ID`, `D1_ALBUMS_ID`, `D1_TRACKS_ID`
- `.gotify` (optional alerts): `GOTIFY_URL`, `GOTIFY_TOKEN`

### 2. Start the MusicBrainz mirror

```sh
git clone https://github.com/metabrainz/musicbrainz-docker.git /opt/musicbrainz-docker
cd /opt/musicbrainz-docker
cp $REPO/mirror/*.yml local/compose/
admin/configure with alt-db-only-mirror
admin/configure add local/compose/memory-settings.yml local/compose/expose-db.yml
docker compose build
docker compose run --rm musicbrainz createdb.sh -fetch
admin/set-replication-token
admin/configure add replication-token replication-cron
docker compose up -d
```

### 3. Seed

Download the latest full ListenBrainz spark dump (`listenbrainz-spark-dump-*-full.tar`) from [data.metabrainz.org](https://data.metabrainz.org/pub/musicbrainz/listenbrainz/fullexport/). Reduce it, mark the incrementals it already covers as done, and build similar artists:

```sh
$PY $REPO/aurral_data/listenbrainz/reduce_tracks.py $DATA_DIR/lb <full-dump>.tar
$PY $REPO/aurral_data/listenbrainz/reduce_artists.py $LAB/reduced <full-dump>.tar
mkdir -p $DATA_DIR/lb-incr
for dump in $(curl -fsS https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/ | grep -oE 'listenbrainz-dump-[0-9]+-[0-9]+-[0-9]+-incremental' | sort -u); do
  touch $DATA_DIR/lb-incr/$dump.done
done
sh $REPO/deploy/monthly.sh
```

Skip the `lb-incr` loop and the first daily run counts those listens twice. Run it right after you download the full dump, so it only marks incrementals the dump already has.

Then export the whole catalog from the mirror and load it. This takes hours:

```sh
sh $REPO/deploy/seed.sh
```

### 4. Set up search

Skip this if you only want the static files. Create the three D1 databases, put their IDs in `.cf`, then build and send the indexes and the ID table:

```sh
set -a; . $DATA_DIR/.cf; set +a
$PY $REPO/aurral_data/search_index.py $WORK/search-db
for kind in artists albums tracks; do
  $PY $REPO/aurral_data/search_sync.py seed $kind $WORK/search-db/$kind.sqlite
done
$PY $REPO/aurral_data/ids.py seed
```

In `search/wrangler.jsonc`, replace the routes with your hostname and the `database_id` values with yours, then run `npx wrangler deploy` from `search/`. Aurral sends search to the same base URL as the files, so the Worker has to sit on the bucket's hostname.

### 5. Publish

The first publish writes millions of files, so allow it explicitly:

```sh
ALLOW_BULK=1 sh $REPO/deploy/daily.sh
```

Then install the timer so it runs every day at 05:00. Before each run, the unit fast-forwards the checkout to `origin/main` (continuing on the current copy if the pull fails). Edit `ExecStartPre` and `ExecStart` if you cloned somewhere else.

```sh
cp $REPO/deploy/aurral-data-daily.* /etc/systemd/system/
systemctl enable --now aurral-data-daily.timer
```

### 6. Point Aurral at it

In Aurral, open Settings, search for **Metadata**, and enter your hostname in **Base URL**. Or set `METADATA_BASE_URL`. See [Metadata and search](https://docs.aurral.org/integrations/metadata/).

## What a run can cost

R2 charges $4.50 per million files written. D1 charges $1.00 per million rows written past the 50 million a month the Workers Paid plan includes. A normal night writes tens of thousands of files and costs nothing. A format change, a lost state file, or the monthly refresh can touch millions, so the build guards against it:

- **Upload limit.** `artists`, `albums` and `genres` each count the files that changed before uploading any. Past `UPLOAD_LIMIT` (default 100,000) the step uploads nothing, sends an alert with the count and the price, and exits with code 3. To publish anyway, run `ALLOW_BULK=1 sh deploy/daily.sh`. `DRY_RUN=1` builds without uploading, logs how many files differ from what's published, and writes samples and content hashes to `WORK`.
- **Search sync limit.** `search_sync.py sync` holds the same way past `SEARCH_LIMIT` (default 100,000) changed rows in a table, sends an alert, and exits with code 3. To send them, run `ALLOW_BULK=1 sh deploy/daily.sh`. `DRY_RUN=1` logs the counts without writing to D1.
- **ID lookup limit.** `ids.py sync` holds the same way past `IDS_LIMIT` (default 200,000) changed rows, and does nothing until `ids.py seed` has sent the first copy. `seed` sends everything that differs, so run it early in a billing month.
- **State.** `published.db`, `search-state.db` and `ids.duckdb` in `WORK` record what Cloudflare already has. Lose them and the next run sends everything again. Each good run copies them to `$DATA_DIR/state-backup/`. To restore, stop the timer and copy them back into `WORK`.
- **Crashes.** The unit restarts a failed run up to three times, five minutes apart. Every step picks up where it stopped. A held upload does not restart.
- **Silence.** A run that never starts sends no alert. `deploy/watch.sh` reads `_meta/status.json` and alerts when the last good run is more than 30 hours old. Run it on a different host than the build: install `jq`, copy the script to `/usr/local/lib/aurral-data-watch.sh`, put `STATUS_URL`, `GOTIFY_URL` and `GOTIFY_TOKEN` in `/etc/aurral-data-watch.env`, and enable `aurral-data-watch.timer`.

## Credits

The MusicBrainz SQL comes from the Lidarr metadata server by way of [blampe/hearring-aid](https://github.com/blampe/hearring-aid) and [statichum/brainzmash-hearring-aid](https://github.com/statichum/brainzmash-hearring-aid). The data comes from [MusicBrainz](https://musicbrainz.org) and [ListenBrainz](https://listenbrainz.org) under their licenses. If AurralBrainz is useful to you, consider [supporting MetaBrainz](https://metabrainz.org/donate).

GPL-3.0, like the code it grew from.
