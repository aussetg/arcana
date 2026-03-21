# Live AA measurement workflow

This is the current full-scale measurement flow for Arcana's single-live AA pipeline.

It measures:

- full `source aa refresh`
- live SQLite corpus size
- live Tantivy index size
- `source aa reindex`
- search benchmark results on the live index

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

By default it writes results under:

```text
bench/runs/<utc-timestamp>/
```

Files produced:

- `refresh.json`
- `show.json`
- `corpus.du.txt`
- `index.du.txt`
- `reindex.json`
- `search_bench.json`

## Manual workflow

```sh
cargo build --release

/usr/bin/time -f 'refresh_wall_seconds=%e' \
  target/release/arcana source aa refresh --input /path/to/aarecords --json \
  | tee refresh.json

target/release/arcana source aa show --json | tee show.json

/usr/bin/time -f 'reindex_wall_seconds=%e' \
  target/release/arcana source aa reindex --json \
  | tee reindex.json

cargo run --release --example search_bench -- --queries bench/search_queries.json --json \
  | tee search_bench.json
```

## What to record

At minimum, keep:

- refresh wall time
- reindex wall time
- corpus size
- index size
- document count
- identifier count
- hit@k and latency from `search_bench`

## Notes

- `refresh` rebuilds the live SQLite corpus and live Tantivy index together
- `reindex` rebuilds only the live Tantivy index from the current live SQLite corpus
- the live model intentionally replaces old source state instead of keeping generations around