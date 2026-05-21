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
VERBOSE=${ARCANA_MEASURE_VERBOSE:-0}
REFRESH_MAX_SHARDS=${ARCANA_REFRESH_MAX_SHARDS:-}
REFRESH_MAX_RECORDS=${ARCANA_REFRESH_MAX_RECORDS:-}
REFRESH_LANGUAGES=${ARCANA_REFRESH_LANGUAGES:-}
REFRESH_NO_INDEX=${ARCANA_REFRESH_NO_INDEX:-0}
REFRESH_JOBS=${ARCANA_REFRESH_JOBS:-}
TANTIVY_WRITER_THREADS=${ARCANA_TANTIVY_WRITER_THREADS:-}
TANTIVY_WRITER_MEMORY_MB=${ARCANA_TANTIVY_WRITER_MEMORY_MB:-}
SKIP_REINDEX=${ARCANA_SKIP_REINDEX:-0}
SKIP_SEARCH_BENCH=${ARCANA_SKIP_SEARCH_BENCH:-0}
FAILSAFE_POLL_SECONDS=${ARCANA_FAILSAFE_POLL_SECONDS:-5}
FAILSAFE_REFRESH_MAX_SECONDS=${ARCANA_FAILSAFE_REFRESH_MAX_SECONDS:-0}
FAILSAFE_REFRESH_MAX_STATE_WRITTEN_GIB=${ARCANA_FAILSAFE_REFRESH_MAX_STATE_WRITTEN_GIB:-0}
FAILSAFE_REINDEX_MAX_SECONDS=${ARCANA_FAILSAFE_REINDEX_MAX_SECONDS:-0}
FAILSAFE_REINDEX_MAX_STATE_WRITTEN_GIB=${ARCANA_FAILSAFE_REINDEX_MAX_STATE_WRITTEN_GIB:-0}

mkdir -p "$OUT_DIR"

to_bytes_from_gib() {
  local gib=$1
  if [[ -z "$gib" || "$gib" == "0" ]]; then
    echo 0
  else
    echo $((gib * 1024 * 1024 * 1024))
  fi
}

read_device_written_bytes() {
  local device=$1
  if [[ -z "$device" || ! -r "/sys/block/$device/stat" ]]; then
    return 1
  fi
  awk '{print $7 * 512}' "/sys/block/$device/stat"
}

kill_with_escalation() {
  local pid=$1
  kill "$pid" 2>/dev/null || true
  for _ in 1 2 3 4 5; do
    if ! kill -0 "$pid" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  kill -9 "$pid" 2>/dev/null || true
}

cleanup_aa_lock_if_stale() {
  local lock_path=$1
  if [[ -e "$lock_path" ]]; then
    rm -f "$lock_path"
    echo "removed stale lock: $lock_path" >&2
  fi
}

run_guarded_step() {
  local label=$1
  local stdout_file=$2
  local stderr_file=$3
  local monitor_device=$4
  local max_seconds=$5
  local max_written_bytes=$6
  local lock_path=$7
  shift 7

  local stamp_start stamp_end elapsed pid status killed reason base_written current_written delta_written sleep_seconds remaining
  stamp_start=$(date +%s)
  : >"$stdout_file"
  : >"$stderr_file"

  if [[ "$VERBOSE" == "1" ]]; then
    "$@" >"$stdout_file" 2> >(tee "$stderr_file" >&2) &
  else
    "$@" >"$stdout_file" 2>"$stderr_file" &
  fi
  pid=$!
  killed=0
  reason=""
  base_written=$(read_device_written_bytes "$monitor_device" || echo 0)

  while kill -0 "$pid" 2>/dev/null; do
    elapsed=$(( $(date +%s) - stamp_start ))

    if [[ "$max_seconds" -gt 0 ]]; then
      if [[ "$elapsed" -ge "$max_seconds" ]]; then
        killed=1
        reason="failsafe tripped: $label reached ${max_seconds}s"
      fi
    fi

    if [[ "$killed" -eq 0 && -n "$monitor_device" && "$max_written_bytes" -gt 0 ]]; then
      current_written=$(read_device_written_bytes "$monitor_device" || echo "$base_written")
      delta_written=$((current_written - base_written))
      if [[ "$delta_written" -ge "$max_written_bytes" ]]; then
        killed=1
        reason="failsafe tripped: $label wrote $delta_written bytes to /dev/$monitor_device (limit $max_written_bytes)"
      fi
    fi

    if [[ "$killed" -eq 1 ]]; then
      echo "$reason" | tee -a "$stderr_file" >&2
      printf 'reason=%s\n' "$reason" > "$OUT_DIR/${label}.failsafe.env"
      kill_with_escalation "$pid"
      break
    fi

    sleep_seconds=$FAILSAFE_POLL_SECONDS
    if [[ "$max_seconds" -gt 0 ]]; then
      remaining=$((max_seconds - elapsed))
      if [[ "$remaining" -le 0 ]]; then
        sleep_seconds=1
      elif [[ "$remaining" -lt "$sleep_seconds" ]]; then
        sleep_seconds=$remaining
      fi
    fi
    sleep "$sleep_seconds"
  done

  status=0
  wait "$pid" || status=$?
  stamp_end=$(date +%s)
  elapsed=$((stamp_end - stamp_start))
  printf '%s_wall_seconds=%s\n' "$label" "$elapsed" | tee -a "$OUT_DIR/timings.env"

  if [[ "$killed" -eq 1 ]]; then
    cleanup_aa_lock_if_stale "$lock_path"
    return 124
  fi
  return "$status"
}

run_step() {
  local label=$1
  local stdout_file=$2
  local stderr_file=$3
  shift 3

  local stamp_start stamp_end elapsed
  stamp_start=$(date +%s)
  if [[ "$VERBOSE" == "1" ]]; then
    "$@" >"$stdout_file" 2> >(tee "$stderr_file" >&2)
  else
    "$@" >"$stdout_file" 2>"$stderr_file"
  fi
  stamp_end=$(date +%s)
  elapsed=$((stamp_end - stamp_start))
  printf '%s_wall_seconds=%s\n' "$label" "$elapsed" | tee -a "$OUT_DIR/timings.env"
}

print_refresh_summary() {
  local path=$1
  echo "refresh_summary:"
  python - <<'PY' "$path"
import json, sys
data = json.load(open(sys.argv[1]))
print(f"  refresh_id: {data['refresh_id']}")
print(f"  corpus_path: {data['corpus_path']}")
print(f"  index_path: {data['index_path']}")
print(f"  index_built: {data.get('index_built', True)}")
print(f"  document_count: {data['document_count']}")
print(f"  identifier_count: {data['identifier_count']}")
PY
}

print_show_summary() {
  local path=$1
  echo "show_summary:"
  python - <<'PY' "$path"
import json, sys
data = json.load(open(sys.argv[1]))
state = data['state']
print(f"  refresh_id: {state['refresh_id']}")
print(f"  corpus_size: {data['corpus_size']}")
print(f"  index_size: {data['index_size']}")
print(f"  index_built: {state.get('index_built', True)}")
print(f"  document_count: {state['document_count']}")
print(f"  identifier_count: {state['identifier_count']}")
PY
}

print_reindex_summary() {
  local path=$1
  echo "reindex_summary:"
  python - <<'PY' "$path"
import json, sys
data = json.load(open(sys.argv[1]))
print(f"  refresh_id: {data['refresh_id']}")
print(f"  corpus_path: {data['corpus_path']}")
print(f"  index_path: {data['index_path']}")
print(f"  index_built: {data.get('index_built', True)}")
print(f"  document_count: {data['document_count']}")
print(f"  identifier_count: {data['identifier_count']}")
PY
}

print_search_bench_summary() {
  local path=$1
  echo "search_bench_summary:"
  python - <<'PY' "$path"
import json, sys
data = json.load(open(sys.argv[1]))
totals = data['totals']
latency = totals['latency_ms']
hits = totals['hits']
print(f"  case_count: {totals['case_count']}")
print(f"  quality_case_count: {totals['quality_case_count']}")
print(f"  mean_latency_ms: {latency['mean']:.3f}")
print(f"  p95_latency_ms: {latency['p95']:.3f}")
for key in sorted(hits):
    item = hits[key]
    print(f"  {key}: {item['hits']}/{item['total']} ({item['ratio']:.3f})")
PY
}

resolve_block_device_for_path() {
  local path=$1
  local source device parent
  source=$(findmnt -no SOURCE --target "$path" 2>/dev/null | head -n 1 || true)
  source=${source%%[*}
  if [[ -z "$source" || "$source" != /dev/* ]]; then
    return 1
  fi
  device=$(basename "$source")
  parent=$(lsblk -no PKNAME "$source" 2>/dev/null | head -n 1 || true)
  if [[ -n "$parent" ]]; then
    printf '%s\n' "$parent"
  else
    printf '%s\n' "$device"
  fi
}

capture_device_snapshot() {
  local label=$1
  local device=$2
  local root="$OUT_DIR/io/${label}/${device}"
  mkdir -p "$root"

  {
    echo "label=$label"
    echo "device=$device"
    echo "captured_at=$(date -Is)"
  } > "$root/meta.env"

  if [[ -r "/sys/block/$device/stat" ]]; then
    cat "/sys/block/$device/stat" > "$root/block.stat"
  fi

  {
    echo "device=$device"
    lsblk -o NAME,TYPE,SIZE,MODEL,FSTYPE,MOUNTPOINTS "/dev/$device" 2>/dev/null || true
  } > "$root/lsblk.txt"

  if command -v smartctl >/dev/null 2>&1; then
    if sudo -n smartctl -a "/dev/$device" > "$root/smartctl.txt" 2> "$root/smartctl.err"; then
      :
    elif smartctl -a "/dev/$device" > "$root/smartctl.txt" 2> "$root/smartctl.err"; then
      :
    else
      printf 'smartctl unavailable for /dev/%s without elevated privileges\n' "$device" > "$root/smartctl.txt"
    fi
  else
    printf 'smartctl not found\n' > "$root/smartctl.txt"
  fi
}

capture_named_device_snapshot() {
  local label=$1
  local name=$2
  local device=$3
  if [[ -z "$device" ]]; then
    return 0
  fi
  capture_device_snapshot "${label}-${name}" "$device"
}

print_device_delta_summary() {
  local title=$1
  local name=$2
  local device=$3
  local before_label=$4
  local after_label=$5
  local before_root="$OUT_DIR/io/${before_label}-${name}/${device}"
  local after_root="$OUT_DIR/io/${after_label}-${name}/${device}"
  if [[ ! -f "$before_root/block.stat" || ! -f "$after_root/block.stat" ]]; then
    return 0
  fi

  echo "$title"
  python - <<'PY' "$before_root/block.stat" "$after_root/block.stat" "$before_root/smartctl.txt" "$after_root/smartctl.txt"
import pathlib, re, sys

before_stat, after_stat, before_smart, after_smart = map(pathlib.Path, sys.argv[1:])

def human_size(n):
    units = ['B', 'KiB', 'MiB', 'GiB', 'TiB']
    n = float(n)
    for unit in units:
        if abs(n) < 1024.0 or unit == units[-1]:
            return f"{n:.1f} {unit}"
        n /= 1024.0

def read_stat(path):
    values = [int(part) for part in path.read_text().split()]
    return {
        'sectors_read': values[2],
        'read_ms': values[3],
        'sectors_written': values[6],
        'write_ms': values[7],
        'io_ms': values[9],
        'weighted_io_ms': values[10],
    }

def read_smart_bytes(path, field):
    if not path.exists():
        return None
    text = path.read_text(errors='replace')
    match = re.search(rf'^{re.escape(field)}:\s+([0-9,]+)', text, re.MULTILINE)
    if not match:
        return None
    units = int(match.group(1).replace(',', ''))
    return units * 512000

before = read_stat(before_stat)
after = read_stat(after_stat)
delta_read = (after['sectors_read'] - before['sectors_read']) * 512
delta_written = (after['sectors_written'] - before['sectors_written']) * 512
print(f"  block_read_bytes_delta: {delta_read} ({human_size(delta_read)})")
print(f"  block_written_bytes_delta: {delta_written} ({human_size(delta_written)})")
print(f"  block_write_ms_delta: {after['write_ms'] - before['write_ms']}")
print(f"  block_io_ms_delta: {after['io_ms'] - before['io_ms']}")
print(f"  block_weighted_io_ms_delta: {after['weighted_io_ms'] - before['weighted_io_ms']}")

before_smart_written = read_smart_bytes(before_smart, 'Data Units Written')
after_smart_written = read_smart_bytes(after_smart, 'Data Units Written')
before_smart_read = read_smart_bytes(before_smart, 'Data Units Read')
after_smart_read = read_smart_bytes(after_smart, 'Data Units Read')
if before_smart_written is not None and after_smart_written is not None:
    delta = after_smart_written - before_smart_written
    print(f"  smart_written_bytes_delta: {delta} ({human_size(delta)})")
if before_smart_read is not None and after_smart_read is not None:
    delta = after_smart_read - before_smart_read
    print(f"  smart_read_bytes_delta: {delta} ({human_size(delta)})")
PY
}

profile_corpus() {
  local corpus_path=$1
  local show_json=$2
  local out_json=$3
  local out_text=$4

  python - <<'PY' "$corpus_path" "$show_json" "$out_json" "$out_text"
import json, pathlib, sqlite3, sys, urllib.parse

corpus_path = pathlib.Path(sys.argv[1])
show_json = pathlib.Path(sys.argv[2])
out_json = pathlib.Path(sys.argv[3])
out_text = pathlib.Path(sys.argv[4])

def human_size(n):
    units = ['B', 'KiB', 'MiB', 'GiB', 'TiB']
    n = float(n)
    for unit in units:
        if abs(n) < 1024.0 or unit == units[-1]:
            return f"{n:.1f} {unit}"
        n /= 1024.0

def file_size(path):
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0

def sqlite_profile(path):
    uri = "file:" + urllib.parse.quote(str(path)) + "?mode=ro"
    item = {
        "path": str(path),
        "file_size_bytes": file_size(path),
        "page_size": None,
        "page_count": None,
        "freelist_count": None,
        "page_bytes": None,
        "dbstat_available": False,
        "dbstat": {},
    }
    con = sqlite3.connect(uri, uri=True)
    try:
        con.execute("PRAGMA query_only = ON")
        item["page_size"] = con.execute("PRAGMA page_size").fetchone()[0]
        item["page_count"] = con.execute("PRAGMA page_count").fetchone()[0]
        item["freelist_count"] = con.execute("PRAGMA freelist_count").fetchone()[0]
        item["page_bytes"] = item["page_size"] * item["page_count"]
        try:
            rows = con.execute(
                "SELECT name, sum(pgsize), count(*) FROM dbstat GROUP BY name ORDER BY name"
            ).fetchall()
            item["dbstat_available"] = True
            item["dbstat"] = {
                name: {"bytes": int(size or 0), "pages": int(pages or 0)}
                for name, size, pages in rows
            }
        except sqlite3.DatabaseError as error:
            item["dbstat_error"] = str(error)
    finally:
        con.close()
    return item

def tree_file_bytes(path):
    return sum(file_size(item) for item in path.rglob("*") if item.is_file())

show = json.loads(show_json.read_text())
state = show["state"]
document_count = int(state["document_count"])
identifier_count = int(state["identifier_count"])
router_path = corpus_path / "router.sqlite"
shard_paths = sorted((corpus_path / "shards").glob("*.sqlite"))

router = sqlite_profile(router_path) if router_path.exists() else None
shards = [sqlite_profile(path) for path in shard_paths]

dbstat_totals = {}
for item in ([router] if router else []) + shards:
    for name, stats in item.get("dbstat", {}).items():
        total = dbstat_totals.setdefault(name, {"bytes": 0, "pages": 0})
        total["bytes"] += stats["bytes"]
        total["pages"] += stats["pages"]

total_file_bytes = tree_file_bytes(corpus_path)
router_file_bytes = router["file_size_bytes"] if router else 0
shard_file_bytes = sum(item["file_size_bytes"] for item in shards)
total_page_bytes = (router["page_bytes"] if router else 0) + sum(
    item["page_bytes"] or 0 for item in shards
)
freelist_pages = (router["freelist_count"] if router else 0) + sum(
    item["freelist_count"] or 0 for item in shards
)
page_count = (router["page_count"] if router else 0) + sum(
    item["page_count"] or 0 for item in shards
)

profile = {
    "corpus_path": str(corpus_path),
    "document_count": document_count,
    "identifier_count": identifier_count,
    "total_file_bytes": total_file_bytes,
    "router_file_bytes": router_file_bytes,
    "shard_file_bytes": shard_file_bytes,
    "total_page_bytes": total_page_bytes,
    "page_count": page_count,
    "freelist_pages": freelist_pages,
    "bytes_per_document": total_file_bytes / document_count if document_count else None,
    "bytes_per_identifier": total_file_bytes / identifier_count if identifier_count else None,
    "router": router,
    "shard_count": len(shards),
    "largest_shards": sorted(
        ({"path": item["path"], "file_size_bytes": item["file_size_bytes"]} for item in shards),
        key=lambda item: item["file_size_bytes"],
        reverse=True,
    )[:10],
    "dbstat_available": bool(router and router.get("dbstat_available")) or any(
        item.get("dbstat_available") for item in shards
    ),
    "dbstat_totals": dbstat_totals,
}

out_json.write_text(json.dumps(profile, indent=2, sort_keys=True) + "\n")

lines = []
lines.append("corpus_profile:")
lines.append(f"  total_file_bytes: {total_file_bytes} ({human_size(total_file_bytes)})")
lines.append(f"  router_file_bytes: {router_file_bytes} ({human_size(router_file_bytes)})")
lines.append(f"  shard_file_bytes: {shard_file_bytes} ({human_size(shard_file_bytes)})")
lines.append(f"  shard_count: {len(shards)}")
lines.append(f"  document_count: {document_count}")
lines.append(f"  identifier_count: {identifier_count}")
if profile["bytes_per_document"] is not None:
    lines.append(f"  bytes_per_document: {profile['bytes_per_document']:.1f}")
if profile["bytes_per_identifier"] is not None:
    lines.append(f"  bytes_per_identifier: {profile['bytes_per_identifier']:.1f}")
lines.append(f"  page_count: {page_count}")
lines.append(f"  freelist_pages: {freelist_pages}")
lines.append(f"  dbstat_available: {profile['dbstat_available']}")
if dbstat_totals:
    lines.append("  dbstat_totals:")
    for name, stats in sorted(dbstat_totals.items(), key=lambda pair: pair[1]["bytes"], reverse=True):
        lines.append(f"    {name}: {stats['bytes']} ({human_size(stats['bytes'])}) pages={stats['pages']}")
out_text.write_text("\n".join(lines) + "\n")
print("\n".join(lines))
PY
}

echo "== arcana live AA measurement =="
echo "input:      $AA_INPUT"
echo "queries:    $QUERY_FILE"
echo "out_dir:    $OUT_DIR"
echo "verbose:    $VERBOSE"
echo

echo "== build release binary =="
if [[ "$VERBOSE" == "1" ]]; then
  cargo build --release 2>&1 | tee "$OUT_DIR/build.log"
else
  cargo build --release >"$OUT_DIR/build.log" 2>&1
fi
echo "build_log:  $OUT_DIR/build.log"

echo
echo "== resolve config and devices =="
target/release/arcana config --json > "$OUT_DIR/config.json"
STATE_PATH=$(python - <<'PY' "$OUT_DIR/config.json"
import json, sys
data = json.load(open(sys.argv[1]))
print(data["values"]["state_path"]["value"])
PY
)

AA_LOCK_PATH="$STATE_PATH/sources/aa/lock"
REFRESH_MAX_WRITTEN_BYTES=$(to_bytes_from_gib "$FAILSAFE_REFRESH_MAX_STATE_WRITTEN_GIB")
REINDEX_MAX_WRITTEN_BYTES=$(to_bytes_from_gib "$FAILSAFE_REINDEX_MAX_STATE_WRITTEN_GIB")

INPUT_DEVICE=$(resolve_block_device_for_path "$AA_INPUT" || true)
STATE_DEVICE=$(resolve_block_device_for_path "$STATE_PATH" || true)

echo "state_path: $STATE_PATH"
echo "input_device: ${INPUT_DEVICE:-unknown}"
echo "state_device: ${STATE_DEVICE:-unknown}"
echo "refresh_max_shards: ${REFRESH_MAX_SHARDS:-all}"
echo "refresh_max_records: ${REFRESH_MAX_RECORDS:-all}"
echo "refresh_languages: ${REFRESH_LANGUAGES:-all}"
echo "refresh_no_index: $REFRESH_NO_INDEX"
echo "refresh_jobs: ${REFRESH_JOBS:-default}"
echo "tantivy_writer_threads: ${TANTIVY_WRITER_THREADS:-default}"
echo "tantivy_writer_memory_mb: ${TANTIVY_WRITER_MEMORY_MB:-default}"
echo "failsafe_refresh_max_seconds: ${FAILSAFE_REFRESH_MAX_SECONDS:-0}"
echo "failsafe_refresh_max_state_written_gib: ${FAILSAFE_REFRESH_MAX_STATE_WRITTEN_GIB:-0}"
echo "failsafe_reindex_max_seconds: ${FAILSAFE_REINDEX_MAX_SECONDS:-0}"
echo "failsafe_reindex_max_state_written_gib: ${FAILSAFE_REINDEX_MAX_STATE_WRITTEN_GIB:-0}"
echo "skip_reindex: $SKIP_REINDEX"
echo "skip_search_bench: $SKIP_SEARCH_BENCH"

capture_named_device_snapshot before input "$INPUT_DEVICE"
capture_named_device_snapshot before state "$STATE_DEVICE"

echo
echo "== refresh live AA source =="
refresh_cmd=(target/release/arcana source aa refresh --input "$AA_INPUT" --json)
if [[ "$REFRESH_NO_INDEX" == "1" ]]; then
  refresh_cmd+=(--no-index)
fi
if [[ -n "$REFRESH_MAX_SHARDS" ]]; then
  refresh_cmd+=(--max-shards "$REFRESH_MAX_SHARDS")
fi
if [[ -n "$REFRESH_MAX_RECORDS" ]]; then
  refresh_cmd+=(--max-records "$REFRESH_MAX_RECORDS")
fi
if [[ -n "$REFRESH_JOBS" ]]; then
  refresh_cmd+=(--jobs "$REFRESH_JOBS")
fi
if [[ -n "$TANTIVY_WRITER_THREADS" ]]; then
  refresh_cmd+=(--writer-threads "$TANTIVY_WRITER_THREADS")
fi
if [[ -n "$TANTIVY_WRITER_MEMORY_MB" ]]; then
  refresh_cmd+=(--writer-memory-mb "$TANTIVY_WRITER_MEMORY_MB")
fi
if [[ -n "$REFRESH_LANGUAGES" ]]; then
  IFS=',' read -r -a refresh_languages <<< "$REFRESH_LANGUAGES"
  for language in "${refresh_languages[@]}"; do
    language=$(printf '%s' "$language" | xargs)
    if [[ -n "$language" ]]; then
      refresh_cmd+=(--language "$language")
    fi
  done
fi

if run_guarded_step refresh \
  "$OUT_DIR/refresh.json" \
  "$OUT_DIR/refresh.log" \
  "$STATE_DEVICE" \
  "$FAILSAFE_REFRESH_MAX_SECONDS" \
  "$REFRESH_MAX_WRITTEN_BYTES" \
  "$AA_LOCK_PATH" \
  "${refresh_cmd[@]}"; then
  print_refresh_summary "$OUT_DIR/refresh.json"
  echo "refresh_log: $OUT_DIR/refresh.log"
else
  capture_named_device_snapshot after_refresh_failed input "$INPUT_DEVICE"
  capture_named_device_snapshot after_refresh_failed state "$STATE_DEVICE"
  echo
  print_device_delta_summary "failed_refresh_input_device_io:" input "$INPUT_DEVICE" before after_refresh_failed
  print_device_delta_summary "failed_refresh_state_device_io:" state "$STATE_DEVICE" before after_refresh_failed
  echo
  echo "refresh failed; see $OUT_DIR/refresh.log" >&2
  exit 1
fi

capture_named_device_snapshot after_refresh input "$INPUT_DEVICE"
capture_named_device_snapshot after_refresh state "$STATE_DEVICE"

echo
echo "== source show =="
run_step show \
  "$OUT_DIR/show.json" \
  "$OUT_DIR/show.log" \
  target/release/arcana source aa show --json
print_show_summary "$OUT_DIR/show.json"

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
if [[ -e "$INDEX_PATH" ]]; then
  du -sh "$INDEX_PATH" | tee "$OUT_DIR/index.du.txt"
else
  printf '0\t%s\n' "$INDEX_PATH" | tee "$OUT_DIR/index.du.txt"
fi

echo
echo "== corpus profile =="
profile_corpus "$CORPUS_PATH" "$OUT_DIR/show.json" "$OUT_DIR/corpus_profile.json" "$OUT_DIR/corpus_profile.txt"

echo
print_device_delta_summary "refresh_input_device_io:" input "$INPUT_DEVICE" before after_refresh
print_device_delta_summary "refresh_state_device_io:" state "$STATE_DEVICE" before after_refresh

echo
echo "== reindex only =="
if [[ "$SKIP_REINDEX" == "1" ]]; then
  capture_named_device_snapshot after_reindex input "$INPUT_DEVICE"
  capture_named_device_snapshot after_reindex state "$STATE_DEVICE"
  echo "skipped"
  echo
  print_device_delta_summary "total_input_device_io:" input "$INPUT_DEVICE" before after_reindex
  print_device_delta_summary "total_state_device_io:" state "$STATE_DEVICE" before after_reindex
else
  reindex_cmd=(target/release/arcana source aa reindex --json)
  if [[ -n "$TANTIVY_WRITER_THREADS" ]]; then
    reindex_cmd+=(--writer-threads "$TANTIVY_WRITER_THREADS")
  fi
  if [[ -n "$TANTIVY_WRITER_MEMORY_MB" ]]; then
    reindex_cmd+=(--writer-memory-mb "$TANTIVY_WRITER_MEMORY_MB")
  fi
  if run_guarded_step reindex \
    "$OUT_DIR/reindex.json" \
    "$OUT_DIR/reindex.log" \
    "$STATE_DEVICE" \
    "$FAILSAFE_REINDEX_MAX_SECONDS" \
    "$REINDEX_MAX_WRITTEN_BYTES" \
    "$AA_LOCK_PATH" \
    "${reindex_cmd[@]}"; then
    print_reindex_summary "$OUT_DIR/reindex.json"
    echo "reindex_log: $OUT_DIR/reindex.log"
  else
    capture_named_device_snapshot after_reindex_failed input "$INPUT_DEVICE"
    capture_named_device_snapshot after_reindex_failed state "$STATE_DEVICE"
    echo
    print_device_delta_summary "failed_reindex_input_device_io:" input "$INPUT_DEVICE" after_refresh after_reindex_failed
    print_device_delta_summary "failed_reindex_state_device_io:" state "$STATE_DEVICE" after_refresh after_reindex_failed
    echo
    print_device_delta_summary "total_input_device_io:" input "$INPUT_DEVICE" before after_reindex_failed
    print_device_delta_summary "total_state_device_io:" state "$STATE_DEVICE" before after_reindex_failed
    echo
    echo "reindex failed; see $OUT_DIR/reindex.log" >&2
    exit 1
  fi

  capture_named_device_snapshot after_reindex input "$INPUT_DEVICE"
  capture_named_device_snapshot after_reindex state "$STATE_DEVICE"

  echo
  print_device_delta_summary "reindex_input_device_io:" input "$INPUT_DEVICE" after_refresh after_reindex
  print_device_delta_summary "reindex_state_device_io:" state "$STATE_DEVICE" after_refresh after_reindex
  echo
  print_device_delta_summary "total_input_device_io:" input "$INPUT_DEVICE" before after_reindex
  print_device_delta_summary "total_state_device_io:" state "$STATE_DEVICE" before after_reindex

  echo
  echo "== source show after reindex =="
  run_step show_after_reindex \
    "$OUT_DIR/show_after_reindex.json" \
    "$OUT_DIR/show_after_reindex.log" \
    target/release/arcana source aa show --json
  print_show_summary "$OUT_DIR/show_after_reindex.json"
  FINAL_INDEX_PATH=$(python - <<'PY' "$OUT_DIR/show_after_reindex.json"
import json, sys
data = json.load(open(sys.argv[1]))
print(data["state"]["index_path"])
PY
)
  if [[ -e "$FINAL_INDEX_PATH" ]]; then
    du -sh "$FINAL_INDEX_PATH" | tee "$OUT_DIR/index.after_reindex.du.txt"
  fi
fi

echo
echo "== search benchmark =="
if [[ "$SKIP_SEARCH_BENCH" == "1" ]]; then
  echo "skipped"
else
  run_step search_bench \
    "$OUT_DIR/search_bench.json" \
    "$OUT_DIR/search_bench.log" \
    cargo run --release --example search_bench -- --queries "$QUERY_FILE" --json
  print_search_bench_summary "$OUT_DIR/search_bench.json"
  echo "search_bench_log: $OUT_DIR/search_bench.log"
fi

echo
echo "wrote measurement artifacts to $OUT_DIR"