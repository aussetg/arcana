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
      "mode": "keyword",
      "value": "large language models",
      "limit": 10,
      "filters": {
        "language": "en",
        "extension": "pdf",
        "year": 2024
      },
      "expected_any": ["aa-id-1", "aa-id-2"],
      "notes": "Optional free-form note"
    }
  ]
}
```

Fields:

- `version`: currently must be `1`
- `cases`: list of benchmark queries
- `name`: stable label used in reports
- `mode`: one of `keyword`, `isbn`, `doi`, `md5`
- `value`: search string or exact identifier value
- `limit`: optional result limit, defaults to `10`
- `filters`: optional `language`, `extension`, `year`
- `expected_any`: optional list of acceptable `aa_id` hits for quality checks
- `notes`: optional annotation

`expected_any` is used for hit@k scoring. A case with an empty `expected_any` list is still timed, but it does not count toward search-quality metrics.

## Runner

Use the in-process Rust benchmark runner against the active Tantivy workspace index:

```sh
cargo run --release --example search_bench -- \
  --workspace /path/to/arcana-workspace \
  --corpus library \
  --engine tantivy \
  --kind document_lexical \
  --queries bench/search_queries.example.json
```

Useful flags:

- `--repeats N` — timed repetitions per case, default `5`
- `--warmup N` — untimed warmup runs per case, default `1`
- `--hit-ks 1,3,5,10` — hit@k checkpoints to score
- `--json` — emit machine-readable JSON output
- `--fail-on-miss` — exit non-zero if any quality case misses the largest configured hit@k

The runner resolves the active index generation once and executes all cases in-process. That makes it suitable for ranking iterations without polluting the numbers with per-query CLI startup overhead.

For workspace-backed Tantivy benchmarks, the runner resolves the active index generation via:

```text
<workspace>/indexes/<corpus>/<engine>/<kind>/current
```

and executes the same query corpus against that active index.

## Tiny reproducible fixture benchmark

For a quick sanity check, this repo now includes:

- `tests/fixtures/sample_records.ndjson`
- `bench/sample_fixture_queries.json`

That pair is intentionally tiny.
It is useful for:

- smoke-testing the benchmark runner
- checking that the workspace/index wiring works end to end
- checking that obvious known-item and exact lookups still work after ranking changes

It is not large enough to say anything meaningful about real production latency or large-corpus ranking quality.

Use the fixture benchmark as a regression check, not as the final evidence for architecture decisions.

## Suggested workflow

1. Build and activate a Tantivy index generation.
2. Run `search_bench` on the same curated query corpus.
3. Compare:
   - hit@k
   - mean / p50 / p95 latency
   - per-case misses and rank shifts
4. Only keep schema or ranking changes that preserve search quality while improving build or query performance.