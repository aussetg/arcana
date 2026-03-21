#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "usage: $0 <aa-shard-dir-or-file> [query-file]" >&2
  exit 1
fi

AA_INPUT=$1
QUERY_FILE=${2:-bench/search_queries.json}
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
OUT_DIR=${ARCANA_MEASURE_OUT_DIR:-bench/runs/$STAMP}

mkdir -p "$OUT_DIR"

measure_time() {
  local label=$1
  shift
  local stamp_start stamp_end
  stamp_start=$(date +%s)
  "$@"
  stamp_end=$(date +%s)
  echo "${label}_wall_seconds=$((stamp_end - stamp_start))"
}

echo "== arcana live AA measurement =="
echo "input:      $AA_INPUT"
echo "queries:    $QUERY_FILE"
echo "out_dir:    $OUT_DIR"
echo

echo "== build release binary =="
cargo build --release

echo
echo "== refresh live AA source =="
measure_time refresh \
  target/release/arcana source aa refresh --input "$AA_INPUT" --json \
  | tee "$OUT_DIR/refresh.json"

echo
echo "== source show =="
target/release/arcana source aa show --json | tee "$OUT_DIR/show.json"

CORPUS_PATH=$(python - <<'PY' "$OUT_DIR/show.json"
import json, sys
data = json.load(open(sys.argv[1]))
print(data["state"]["corpus_path"])
PY
)

INDEX_PATH=$(python - <<'PY' "$OUT_DIR/show.json"
import json, sys
data = json.load(open(sys.argv[1]))
print(data["state"]["index_path"])
PY
)

echo
echo "== disk usage =="
du -sh "$CORPUS_PATH" | tee "$OUT_DIR/corpus.du.txt"
du -sh "$INDEX_PATH" | tee "$OUT_DIR/index.du.txt"

echo
echo "== reindex only =="
measure_time reindex \
  target/release/arcana source aa reindex --json \
  | tee "$OUT_DIR/reindex.json"

echo
echo "== search benchmark =="
cargo run --release --example search_bench -- --queries "$QUERY_FILE" --json \
  | tee "$OUT_DIR/search_bench.json"

echo
echo "wrote measurement artifacts to $OUT_DIR"