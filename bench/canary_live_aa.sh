#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "usage: $0 <aa-shard-dir-or-file> [query-file]" >&2
  exit 1
fi

AA_INPUT=$1
QUERY_FILE=${2:-bench/search_queries.json}
STAMP=$(date -u +%Y%m%dT%H%M%SZ)

: "${ARCANA_CANARY_MAX_SHARDS:=4}"
: "${ARCANA_CANARY_LANGUAGES:=en,fr}"
: "${ARCANA_CANARY_MAX_SECONDS:=1200}"
: "${ARCANA_CANARY_MAX_STATE_WRITTEN_GIB:=200}"
: "${ARCANA_CANARY_REINDEX_MAX_SECONDS:=$ARCANA_CANARY_MAX_SECONDS}"
: "${ARCANA_CANARY_REINDEX_MAX_STATE_WRITTEN_GIB:=$ARCANA_CANARY_MAX_STATE_WRITTEN_GIB}"
: "${ARCANA_CANARY_POLL_SECONDS:=1}"
: "${ARCANA_CANARY_RUN_SEARCH_BENCH:=0}"
: "${ARCANA_CANARY_RUN_REINDEX:=0}"
: "${ARCANA_CANARY_REFRESH_NO_INDEX:=0}"
: "${ARCANA_CANARY_REFRESH_JOBS:=4}"
: "${ARCANA_CANARY_TANTIVY_WRITER_THREADS:=2}"
: "${ARCANA_CANARY_TANTIVY_WRITER_MEMORY_MB:=1024}"
: "${ARCANA_CANARY_USE_NOCOW:=auto}"
: "${ARCANA_CANARY_STATE_ROOT:=}"
: "${ARCANA_CANARY_KEEP_STATE:=0}"

SCRIPT_DIR=$(cd -- "$(dirname -- "$0")" && pwd)
CONFIG_ROOT=$(mktemp -d)

cleanup() {
  rm -rf "$CONFIG_ROOT"
  if [[ "$ARCANA_CANARY_KEEP_STATE" != "1" && -n "${CANARY_STATE_ROOT:-}" ]]; then
    rm -rf "$CANARY_STATE_ROOT"
  fi
}

trap cleanup EXIT

apply_nocow() {
  local path=$1
  if ! command -v chattr >/dev/null 2>&1; then
    echo "chattr not found; cannot enable NOCOW on $path" >&2
    exit 1
  fi
  chattr +C "$path"
}

filesystem_for_path() {
  local path=$1
  findmnt -no FSTYPE --target "$path" 2>/dev/null | head -n 1 || true
}

effective_nocow_mode() {
  local requested=$1
  local path=$2
  local fstype
  case "$requested" in
    1|true|yes|on)
      echo 1
      ;;
    0|false|no|off)
      echo 0
      ;;
    auto)
      fstype=$(filesystem_for_path "$path")
      if [[ "$fstype" == "btrfs" ]]; then
        echo 1
      else
        echo 0
      fi
      ;;
    *)
      echo "invalid ARCANA_CANARY_USE_NOCOW value: $requested (use auto|0|1)" >&2
      exit 1
      ;;
  esac
}

if [[ -n "$ARCANA_CANARY_STATE_ROOT" ]]; then
  CANARY_STATE_ROOT=$ARCANA_CANARY_STATE_ROOT
else
  CANARY_STATE_ROOT="${XDG_STATE_HOME:-$HOME/.local/state}/arcana-canary-$STAMP"
fi

if [[ -e "$CANARY_STATE_ROOT" ]]; then
  echo "canary state path already exists: $CANARY_STATE_ROOT" >&2
  echo "use a fresh ARCANA_CANARY_STATE_ROOT or delete the old one first" >&2
  exit 1
fi

STATE_PARENT=$(dirname "$CANARY_STATE_ROOT")
STATE_PARENT_FSTYPE=$(filesystem_for_path "$STATE_PARENT")
CANARY_USE_NOCOW_EFFECTIVE=$(effective_nocow_mode "$ARCANA_CANARY_USE_NOCOW" "$STATE_PARENT")

mkdir -p "$CANARY_STATE_ROOT" \
  "$CANARY_STATE_ROOT/corpora" \
  "$CANARY_STATE_ROOT/indexes" \
  "$CANARY_STATE_ROOT/downloads"

if [[ "$CANARY_USE_NOCOW_EFFECTIVE" == "1" ]]; then
  apply_nocow "$CANARY_STATE_ROOT/corpora"
  apply_nocow "$CANARY_STATE_ROOT/indexes"
fi

mkdir -p "$CONFIG_ROOT/arcana"
cat > "$CONFIG_ROOT/arcana/config.yaml" <<EOF
state_path: "$CANARY_STATE_ROOT"
corpus_store_path: "$CANARY_STATE_ROOT/corpora"
index_store_path: "$CANARY_STATE_ROOT/indexes"
download_dir: "$CANARY_STATE_ROOT/downloads"
secret_key_env: "ANNAS_ARCHIVE_SECRET_KEY"
fast_download_api_url: "https://annas-archive.gl/dyn/api/fast_download.json"
EOF

export XDG_CONFIG_HOME="$CONFIG_ROOT"

export ARCANA_MEASURE_OUT_DIR=${ARCANA_MEASURE_OUT_DIR:-bench/canaries/$STAMP}
export ARCANA_REFRESH_MAX_SHARDS=${ARCANA_REFRESH_MAX_SHARDS:-$ARCANA_CANARY_MAX_SHARDS}
export ARCANA_REFRESH_LANGUAGES=${ARCANA_REFRESH_LANGUAGES:-$ARCANA_CANARY_LANGUAGES}
export ARCANA_REFRESH_NO_INDEX=${ARCANA_REFRESH_NO_INDEX:-$ARCANA_CANARY_REFRESH_NO_INDEX}
export ARCANA_REFRESH_JOBS=${ARCANA_REFRESH_JOBS:-$ARCANA_CANARY_REFRESH_JOBS}
export ARCANA_TANTIVY_WRITER_THREADS=${ARCANA_TANTIVY_WRITER_THREADS:-$ARCANA_CANARY_TANTIVY_WRITER_THREADS}
export ARCANA_TANTIVY_WRITER_MEMORY_MB=${ARCANA_TANTIVY_WRITER_MEMORY_MB:-$ARCANA_CANARY_TANTIVY_WRITER_MEMORY_MB}
export ARCANA_FAILSAFE_REFRESH_MAX_SECONDS=${ARCANA_FAILSAFE_REFRESH_MAX_SECONDS:-$ARCANA_CANARY_MAX_SECONDS}
export ARCANA_FAILSAFE_REFRESH_MAX_STATE_WRITTEN_GIB=${ARCANA_FAILSAFE_REFRESH_MAX_STATE_WRITTEN_GIB:-$ARCANA_CANARY_MAX_STATE_WRITTEN_GIB}
export ARCANA_FAILSAFE_REINDEX_MAX_SECONDS=${ARCANA_FAILSAFE_REINDEX_MAX_SECONDS:-$ARCANA_CANARY_REINDEX_MAX_SECONDS}
export ARCANA_FAILSAFE_REINDEX_MAX_STATE_WRITTEN_GIB=${ARCANA_FAILSAFE_REINDEX_MAX_STATE_WRITTEN_GIB:-$ARCANA_CANARY_REINDEX_MAX_STATE_WRITTEN_GIB}
export ARCANA_FAILSAFE_POLL_SECONDS=${ARCANA_FAILSAFE_POLL_SECONDS:-$ARCANA_CANARY_POLL_SECONDS}

if [[ "$ARCANA_CANARY_RUN_REINDEX" == "1" ]]; then
  export ARCANA_SKIP_REINDEX=0
else
  export ARCANA_SKIP_REINDEX=1
fi

if [[ "$ARCANA_CANARY_RUN_SEARCH_BENCH" == "1" ]]; then
  export ARCANA_SKIP_SEARCH_BENCH=0
else
  export ARCANA_SKIP_SEARCH_BENCH=1
fi

echo "canary_state_path: $CANARY_STATE_ROOT"
echo "canary_state_parent_fstype: ${STATE_PARENT_FSTYPE:-unknown}"
echo "canary_use_nocow_requested: $ARCANA_CANARY_USE_NOCOW"
echo "canary_use_nocow_effective: $CANARY_USE_NOCOW_EFFECTIVE"
echo "canary_keep_state: $ARCANA_CANARY_KEEP_STATE"
echo "canary_refresh_no_index: $ARCANA_REFRESH_NO_INDEX"
echo "canary_refresh_jobs: $ARCANA_REFRESH_JOBS"
echo "canary_tantivy_writer_threads: $ARCANA_TANTIVY_WRITER_THREADS"
echo "canary_tantivy_writer_memory_mb: $ARCANA_TANTIVY_WRITER_MEMORY_MB"
echo "canary_reindex_max_seconds: $ARCANA_FAILSAFE_REINDEX_MAX_SECONDS"
echo "canary_reindex_max_state_written_gib: $ARCANA_FAILSAFE_REINDEX_MAX_STATE_WRITTEN_GIB"

"$SCRIPT_DIR/measure_live_aa.sh" "$AA_INPUT" "$QUERY_FILE"