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

Useful flags:

- `--index-path <PATH>` — run against a specific Tantivy index directory instead of the live AA index from config
- `--repeats N` — timed repetitions per case, default `5`
- `--warmup N` — untimed warmup runs per case, default `1`
- `--hit-ks 1,3,5,10` — hit@k checkpoints to score
- `--json` — emit machine-readable JSON output
- `--fail-on-miss` — exit non-zero if any quality case misses the largest configured hit@k

The runner resolves the target index once and executes all cases in-process. That makes it suitable for ranking iterations without polluting the numbers with per-query CLI startup overhead.

By default it uses the live AA index path from config:

```text
<index_store_path>/aa/tantivy/document_lexical/index
```

or you can pin an explicit directory with `--index-path /path/to/index`.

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
- `bench/measure_live_aa.sh`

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