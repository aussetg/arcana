# Arcana

Arcana is a personal, local-first retrieval CLI for books and papers.

It now follows a retrieval-first pipeline:

- ingest raw source data
- write normalized corpus generations
- build Tantivy index generations
- activate corpus and index generations explicitly
- search the active index
- inspect normalized documents

The project is intentionally rebuild-friendly and does not preserve old command shapes for compatibility's sake.

## Status

The current implementation is centered on:

- Anna's Archive-derived shard ingest
- normalized document snapshots
- explicit corpus and index generations
- Tantivy document-level lexical search
- exact lookup by ISBN / DOI / MD5
- corpus and index lifecycle commands (`list`, `show`, `use`, `rm`)
- inline document inspection from search via `--show-doc`
- local workspace artifacts under `~/.config/arcana/workspace` by default

## Install

```sh
cargo build --release
```

Then run either:

- `arcana ...`
- `target/release/arcana ...`

## Input data

Arcana reads Anna's Archive-derived Elasticsearch shards directly:

- a directory containing `aarecords__*.json.gz`
- or a single `aarecords__*.json.gz` file

## Quick start

Initialize config:

```sh
arcana config init
```

Ingest a corpus generation:

```sh
arcana ingest aa \
  --input ~/Datasets/aa/elasticsearch \
  --corpus library \
  --use
```

Build a Tantivy index generation from the current corpus:

```sh
arcana index build --use
```

Or target a specific corpus generation explicitly:

```sh
arcana index build --from <corpus-generation> --use
```

Search:

```sh
arcana status
arcana search "large language models"
arcana search isbn:9780131103627
arcana search --show-doc "large language models"
arcana doc aa:aa-llm-1
arcana inspect doc aa:aa-llm-1
```

Download from Anna's Archive:

```sh
export ANNAS_ARCHIVE_SECRET_KEY=...

arcana source aa mirrors
arcana source aa download aa:aa-nof1-1
arcana source aa download isbn:9789401771993
arcana source aa download --output-dir ~/Downloads/arcana aa:aa-nof1-1
```

Inspect and manage generations:

```sh
arcana corpus list
arcana corpus show --current
arcana corpus show --latest
arcana corpus use --latest
arcana corpus rm <corpus-generation>

arcana index list
arcana index show --current
arcana index show --latest
arcana index use --latest
arcana index rm <index-generation>
```

## Workspace layout

Illustrative default layout:

```text
~/.config/arcana/workspace/
  corpora/
    library/
      generations/
      current -> generations/<corpus-generation>
  indexes/
    library/
      tantivy/
        document_lexical/
          generations/
          current -> generations/<index-generation>
```

## Configuration

Default config path:

```text
~/.config/arcana/config.yaml
```

Typical config:

```yaml
workspace_path: "~/.config/arcana/workspace"
download_dir: "~/Downloads"
secret_key_env: "ANNAS_ARCHIVE_SECRET_KEY"
fast_download_api_url: "https://annas-archive.gl/dyn/api/fast_download.json"
```

Notes:

- `secret_key_env` should point at your Anna fast-download key environment variable
- `download_dir` is the default destination for `arcana source aa download`
- `fast_download_api_url` is an override; when left at the legacy default, Arcana resolves current Anna mirrors from the Anna's Archive Wikipedia page and tries them in order

Useful config commands:

```sh
arcana config
arcana config path
arcana config --json
arcana config init --force
```

## Main commands

```text
arcana config ...
arcana ingest aa ...
arcana corpus list|show|use|rm ...
arcana index build|list|show|use|rm ...
arcana doc ...
arcana inspect doc ...
arcana search ...
arcana source aa mirrors
arcana source aa download ...
arcana status
```

## Current command highlights

- `arcana ingest aa --use` — ingest and activate a corpus generation
- `arcana corpus show --latest` — inspect the newest corpus generation
- `arcana index build --use` — build from the workspace current corpus and activate the result
- `arcana index show --latest` — inspect the newest index generation
- `arcana doc ...` — short path for normalized document inspection
- `arcana search --show-doc ...` — search and inline normalized document inspection
- `arcana source aa mirrors` — show the currently resolved Anna mirrors / fast-download API URLs
- `arcana source aa download ...` — download a document from Anna using document ids or exact selectors
- `arcana status` — show the workspace current corpus and current index

## Benchmarking

Use the in-process benchmark runner against the active workspace index:

```sh
cargo run --release --example search_bench -- \
  --workspace ~/.config/arcana/workspace \
  --queries bench/search_queries.json
```

See `bench/README.md` for details.