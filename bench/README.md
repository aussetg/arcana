# Search benchmark

This directory holds repeatable benchmark inputs for Arcana.

## Query corpus format

Use a JSON file shaped like `search_queries.example.json`:

```json
{
  "version": 1,
  "cases": [
    {
      "name": "keyword_example",
      "query": "large language models",
      "limit": 10,
      "filters": {
        "language": "en",
        "extension": "pdf",
        "year": 2024
      },
      "expected_any_document_ids": ["aa:aa-id-1", "aa:aa-id-2"],
      "notes": "Optional free-form note"
    }
  ]
}
```

Fields:

- `version`: currently must be `1`
- `cases`: list of benchmark queries
- `name`: stable label used in reports
- `query`: raw search input, exactly like `arcana search ...`
- `limit`: optional result limit, defaults to `10`
- `filters`: optional `language`, `extension`, `year`
- `expected_any_document_ids`: optional list of acceptable `document_id` hits for quality checks
- `notes`: optional annotation

Use exact prefixes inside `query` when needed:

- `isbn:9780131103627`
- `doi:10.1000/example`
- `md5:c84811df7468e86be9e2b9e325326fd0`

`expected_any_document_ids` is used for hit@k scoring. A case with an empty expectation list is still timed, but it does not count toward search-quality metrics.

## Runner

Use the in-process Rust benchmark runner against the live Anna Tantivy index:

```sh
cargo run --release --example search_bench -- \
  --queries bench/search_queries.example.json
```

The first-pass live-AA quality set is:

```sh
cargo run --release --example search_bench -- \
  --queries bench/search_queries.json \
  --json
```

`search_queries.json` is intentionally opinionated: it contains accepted document IDs from an independent first curation pass, including a few known misses that should guide ranking work.

Useful flags:

- `--index-path <PATH>` — run against a specific Tantivy index directory instead of the live AA index from config
- `--corpus-path <PATH>` — run exact `isbn:` / `doi:` / `md5:` cases against a specific corpus directory instead of the live AA corpus from config
- `--repeats N` — timed repetitions per case, default `5`
- `--warmup N` — untimed warmup runs per case, default `1`
- `--hit-ks 1,3,5,10` — hit@k checkpoints to score
- `--json` — emit machine-readable JSON output
- `--fail-on-miss` — exit non-zero if any quality case misses the largest configured hit@k

The runner opens the target Tantivy index and corpus once, then reuses those handles for every warmup and timed repetition. Keyword cases run against Tantivy. Exact `isbn:` / `doi:` / `md5:` cases follow the live CLI path and use the corpus directly.

When either default live path is used, the runner holds the shared AA publication lock for the run so a refresh or reindex cannot replace the target underneath the open handles.

By default it uses the live AA index path from config:

```text
<index_store_path>/aa/tantivy/document_lexical/index
```

or you can pin an explicit directory with `--index-path /path/to/index`.

If you also pin an explicit index from a non-live workspace, pass the matching corpus with `--corpus-path /path/to/corpus` so exact cases and keyword cases target the same build.

## Tiny reproducible fixture benchmark

For a quick sanity check, this repo now includes:

- `tests/fixtures/sample_records.ndjson`
- `bench/sample_fixture_queries.json`

That pair is intentionally tiny.
It is useful for:

- smoke-testing the benchmark runner
- checking that the source/index wiring works end to end
- checking that obvious known-item and exact lookups still work after ranking changes

It is not large enough to say anything meaningful about real production latency or large-corpus ranking quality.

Use the fixture benchmark as a regression check, not as the final evidence for architecture decisions.

## Full live-AA measurement

For full-source measurement of the current single-live pipeline, see:

- `bench/MEASURE_AA.md`
- `bench/canary_live_aa.sh`
- `bench/measure_live_aa.sh`

That measurement flow now also records best-effort block-device I/O snapshots, so you can track how much raw read/write traffic a refresh and reindex cause on the source SSD and the Arcana state SSD.

For safer exploratory runs, use `bench/canary_live_aa.sh`. It wraps the same workflow with conservative defaults for:

- shard count
- language subset
- refresh job count
- Tantivy writer thread count and memory budget
- elapsed-time cutoff
- state-device write-budget cutoff
- skipping the extra standalone reindex pass unless you opt in
- an isolated scratch state/config path so your normal live state does not get clobbered

On btrfs, you can also ask the canary runner to mark the scratch `corpora/` and `indexes/` dirs NOCOW:

```sh
ARCANA_CANARY_USE_NOCOW=1 bench/canary_live_aa.sh /path/to/aarecords-directory
```

That is now the default behavior in `auto` mode on btrfs, and the canary scratch state is deleted after the run unless you set `ARCANA_CANARY_KEEP_STATE=1`.

## Payload codec benchmark

Use `payload_codec_bench` to test normalized-document payload compression without building a SQLite corpus or Tantivy index:

```sh
cargo run --release --example payload_codec_bench -- \
  --input /path/to/aarecords-directory \
  --max-shards 4 \
  --language en,fr \
  --train-docs 20000 \
  --train-raw-mib 32 \
  --test-docs 50000 \
  --levels 3,6,9 \
  --dict-sizes 65536,262144 \
  --decode-docs 5000 \
  --max-seconds 600 \
  --output bench/runs/payload-codec/report.json
```

The benchmark streams records, holds only bounded dictionary-training samples in memory, and writes only a small report. It is meant to answer codec questions before any SSD-heavy corpus canary.

## Payload shape benchmark

Use `payload_shape_bench` to estimate whether a smaller source-specific payload shape is worth implementing. It compares the current full `NormalizedDocument` payload against hypothetical compact variants, with one trained zstd dictionary per variant. It also reports a simulated `split_description` layout: hot payload without `description` plus a cold description-only payload stored only for documents that have one.

```sh
cargo run --release --example payload_shape_bench -- \
  --input /path/to/aarecords-directory \
  --max-shards 4 \
  --language en,fr \
  --train-docs 20000 \
  --train-raw-mib 16 \
  --test-docs 100000 \
  --zstd-level 3 \
  --dictionary-size 262144 \
  --decode-docs 1000 \
  --max-seconds 600 \
  --output bench/runs/payload-shape/report.json
```

This is also stream-only: no SQLite corpus, no Tantivy index, no large output files. `--train-raw-mib` is per payload variant and for the cold split dictionary, so keep it modest when testing many variants.

To measure corpus writes and index writes separately, make the refresh corpus-only and enable the guarded reindex phase:

```sh
ARCANA_CANARY_REFRESH_NO_INDEX=1 \
ARCANA_CANARY_RUN_REINDEX=1 \
ARCANA_CANARY_MAX_STATE_WRITTEN_GIB=40 \
ARCANA_CANARY_REINDEX_MAX_STATE_WRITTEN_GIB=18 \
bench/canary_live_aa.sh /path/to/aarecords-directory
```

`refresh --no-index` removes any stale live index. Exact lookups still use the corpus; keyword search needs the following `reindex`.

## Suggested workflow

1. Build or refresh the live AA source.
2. Add real cases using raw `query` strings that match how you actually use `arcana search`.
3. Leave `expected_any_document_ids` empty while you are still curating.
4. Run `search_bench --json` and inspect each case’s `top_hits`.
5. Fill `expected_any_document_ids` with the acceptable `document_id` values.
6. Re-run `search_bench` while tuning ranking.
7. Compare:
   - hit@k
   - mean / p50 / p95 latency
   - per-case misses and rank shifts
   - top-hit drift in `document_id` order
8. Only keep schema or ranking changes that preserve search quality while improving build or query performance.