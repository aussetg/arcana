# Live AA measurement workflow

This is the current full-scale measurement flow for Arcana's single-live AA pipeline.

It measures:

- full `source aa refresh`
- live SQLite corpus size
- live Tantivy index size
- corpus payload codec profile indirectly through SQLite `dbstat` and corpus profile output
- `source aa reindex`
- search benchmark results on the live index
- best-effort block-device I/O deltas for the AA input device and Arcana state device
- optional NVMe SMART read/write deltas when `smartctl` is available with permission

## Prerequisites

- AA input shards available locally
- `arcana config init` already run, or an equivalent config file already present
- `ANNAS_ARCHIVE_SECRET_KEY` exported if you also plan to test downloads

## One-command runner

```sh
bench/measure_live_aa.sh /path/to/aarecords-directory
```

Or with an explicit query file:

```sh
bench/measure_live_aa.sh /path/to/aarecords-directory bench/search_queries.json
```

## Safer canary runner

For exploratory AA canaries, prefer the guarded wrapper:

```sh
bench/canary_live_aa.sh /path/to/aarecords-directory
```

Default canary behavior:

- `--max-shards 4`
- `--language en --language fr`
- cap refresh parallelism with `--jobs 4`
- cap Tantivy writer threads with `--writer-threads 2`
- use a `1024 MiB` Tantivy writer memory budget
- skip the extra standalone `reindex` pass
- skip `search_bench`
- kill refresh if it runs longer than `1200s`
- kill refresh if the Arcana state device writes more than `200 GiB`
- on btrfs, enable NOCOW automatically for the scratch `corpora/` and `indexes/` dirs
- delete the heavy scratch state after the run by default

Useful overrides:

```sh
ARCANA_CANARY_MAX_SHARDS=6 \
ARCANA_CANARY_LANGUAGES=en,fr,de \
ARCANA_CANARY_MAX_SECONDS=1800 \
ARCANA_CANARY_MAX_STATE_WRITTEN_GIB=300 \
bench/canary_live_aa.sh /path/to/aarecords-directory
```

To split corpus-build writes from index-build writes, run a corpus-only refresh and then a guarded reindex:

```sh
ARCANA_CANARY_REFRESH_NO_INDEX=1 \
ARCANA_CANARY_RUN_REINDEX=1 \
ARCANA_CANARY_MAX_STATE_WRITTEN_GIB=40 \
ARCANA_CANARY_REINDEX_MAX_STATE_WRITTEN_GIB=18 \
ARCANA_CANARY_MAX_SECONDS=900 \
ARCANA_CANARY_REINDEX_MAX_SECONDS=600 \
bench/canary_live_aa.sh /path/to/aarecords-directory
```

That keeps the two phases separately guarded and avoids publishing a stale index against a new corpus.

For btrfs hosts, you can make the canary corpus/index scratch area NOCOW:

```sh
ARCANA_CANARY_USE_NOCOW=1 \
bench/canary_live_aa.sh /path/to/aarecords-directory
```

Useful related knobs:

```sh
ARCANA_CANARY_USE_NOCOW=1 \
ARCANA_CANARY_STATE_ROOT="$HOME/.local/state/arcana-canary-nocow-test" \
ARCANA_CANARY_KEEP_STATE=0 \
bench/canary_live_aa.sh /path/to/aarecords-directory
```

Notes:

- the canary runner now uses its own scratch config/state path automatically
- `ARCANA_CANARY_USE_NOCOW=auto` is now the default; on btrfs it applies `chattr +C` to the scratch `corpora/` and `indexes/` dirs before the run
- `ARCANA_CANARY_KEEP_STATE=0` is now the default; it deletes the heavy scratch state after the run while keeping the measurement logs under `bench/canaries/`

The guard is based on `/sys/block/<device>/stat` deltas for the device that backs `state_path`.
If a guard trips, the script kills the refresh, records failure snapshots, and removes the stale AA lock file.

By default it writes results under:

```text
bench/runs/<utc-timestamp>/
```

Files produced:

- `refresh.json`
- `show.json`
- `corpus.du.txt`
- `index.du.txt`
- `corpus_profile.json`
- `corpus_profile.txt`
- `reindex.json`
- `search_bench.json`
- `config.json`
- `timings.env`
- `io/` snapshots for input/state devices before refresh, after refresh, and after reindex

The runner prints best-effort device-I/O summaries for:

- refresh only
- reindex only
- total run

If `smartctl` can read the NVMe device, the summary includes approximate raw device bytes from:

- `Data Units Read`
- `Data Units Written`

Otherwise it still records Linux block-layer deltas from `/sys/block/<device>/stat`.

## Manual workflow

```sh
cargo build --release

/usr/bin/time -f 'refresh_wall_seconds=%e' \
  target/release/arcana source aa refresh --input /path/to/aarecords --no-index --json \
  | tee refresh.json

target/release/arcana source aa show --json | tee show.json

/usr/bin/time -f 'reindex_wall_seconds=%e' \
  target/release/arcana source aa reindex --json \
  | tee reindex.json

cargo run --release --example search_bench -- --queries bench/search_queries.json --json \
  | tee search_bench.json
```

For payload codec experiments, use `payload_codec_bench` before running a corpus canary. It streams records and writes only a small JSON report, so it is much safer than a rebuild:

```sh
cargo run --release --example payload_codec_bench -- \
  --input /path/to/aarecords \
  --max-shards 4 \
  --language en,fr \
  --train-docs 20000 \
  --train-raw-mib 32 \
  --test-docs 50000 \
  --levels 3,6,9 \
  --dict-sizes 65536,262144 \
  --decode-docs 5000 \
  --max-seconds 600 \
  --json \
  | tee payload_codec_bench.json
```

For payload shape experiments, use `payload_shape_bench`. It tests hypothetical compact payload variants and a simulated description hot/cold split without writing corpus/index artifacts:

```sh
cargo run --release --example payload_shape_bench -- \
  --input /path/to/aarecords \
  --max-shards 4 \
  --language en,fr \
  --train-docs 20000 \
  --train-raw-mib 16 \
  --test-docs 100000 \
  --zstd-level 3 \
  --dictionary-size 262144 \
  --decode-docs 1000 \
  --max-seconds 600 \
  --json \
  | tee payload_shape_bench.json
```

`--train-raw-mib` is per variant and for the cold split dictionary. Keep it bounded; this benchmark is meant to answer whether a compact or split payload is worth a later corpus rebuild.

## What to record

At minimum, keep:

- refresh wall time
- reindex wall time
- corpus size
- index size
- document count
- identifier count
- hit@k and latency from `search_bench`

For SSD-wear / workstation-hostility tracking, also keep:

- refresh input-device read delta
- refresh state-device write delta
- corpus profile totals, including router/shard DB sizes and table/page breakdown when SQLite `dbstat` is available
- reindex state-device read/write delta
- total state-device raw write delta when SMART is available

## Notes

- `refresh` rebuilds the live SQLite corpus and live Tantivy index together unless `--no-index` is passed
- `refresh --no-index` publishes the live SQLite corpus and removes any stale live index, so keyword search fails clearly until `reindex`
- `reindex` rebuilds only the live Tantivy index from the current live SQLite corpus
- the live model intentionally replaces old source state instead of keeping generations around
- the I/O snapshotting is best effort; exact raw NVMe totals require `smartctl` access to the device
- `/dev/null` is not a real output target for the corpus or Tantivy index; use the guarded canary runner instead of trying to sink a real rebuild into a null device