#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage:
  scripts/run_benchmark_queries.sh [options]

Runs benchmark queries query_1()..query_10() from tests_gen through monitor, one query per run,
and writes a CSV with correctness status + disk IO metrics.

Options:
  --runtime-dir <path>            Runtime directory (default: scratch/runtimes/tpch)
  --compiled-dataset-dir <path>   Compiled dataset dir containing sqlite.db
                                  (default: scratch/compiled_datasets/tpch)
  --monitor-config <path>         Base monitor config path
                                  (default: <runtime-dir>/monitor_config.json)
  --output-csv <path>             Output CSV path
                                  (default: <runtime-dir>/benchmark_metrics.csv)
  --memory-limit-mb <n>           memory_limit_mb for monitor query entry (default: 64)
  --start <n>                     Start benchmark query index (default: 1)
  --end <n>                       End benchmark query index (default: 10)
  -h, --help                      Show help
USAGE
}

RUNTIME_DIR="scratch/runtimes/tpch"
COMPILED_DATASET_DIR="scratch/compiled_datasets/tpch"
MONITOR_CONFIG=""
OUTPUT_CSV=""
MEMORY_LIMIT_MB=64
START_IDX=1
END_IDX=10

while [[ $# -gt 0 ]]; do
  case "$1" in
    --runtime-dir)
      RUNTIME_DIR="$2"; shift 2 ;;
    --compiled-dataset-dir)
      COMPILED_DATASET_DIR="$2"; shift 2 ;;
    --monitor-config)
      MONITOR_CONFIG="$2"; shift 2 ;;
    --output-csv)
      OUTPUT_CSV="$2"; shift 2 ;;
    --memory-limit-mb)
      MEMORY_LIMIT_MB="$2"; shift 2 ;;
    --start)
      START_IDX="$2"; shift 2 ;;
    --end)
      END_IDX="$2"; shift 2 ;;
    -h|--help)
      usage
      exit 0 ;;
    *)
      echo "Unknown arg: $1" >&2
      usage
      exit 1 ;;
  esac
done

if ! [[ "$START_IDX" =~ ^[0-9]+$ ]] || ! [[ "$END_IDX" =~ ^[0-9]+$ ]]; then
  echo "--start and --end must be integers" >&2
  exit 1
fi
if (( START_IDX < 1 || END_IDX > 10 || START_IDX > END_IDX )); then
  echo "Valid range is 1..10 and start <= end" >&2
  exit 1
fi
if ! [[ "$MEMORY_LIMIT_MB" =~ ^[0-9]+$ ]] || (( MEMORY_LIMIT_MB < 64 )); then
  echo "--memory-limit-mb must be an integer >= 64" >&2
  exit 1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

RUNTIME_DIR_ABS="$(python3 -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "$RUNTIME_DIR")"
COMPILED_DATASET_DIR_ABS="$(python3 -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "$COMPILED_DATASET_DIR")"

if [[ -z "$MONITOR_CONFIG" ]]; then
  MONITOR_CONFIG="$RUNTIME_DIR_ABS/monitor_config.json"
fi
if [[ -z "$OUTPUT_CSV" ]]; then
  OUTPUT_CSV="$RUNTIME_DIR_ABS/benchmark_metrics.csv"
fi

SQLITE_DB="$COMPILED_DATASET_DIR_ABS/sqlite.db"
DEMO_MAIN="$REPO_ROOT/demo_query_printer/src/main.rs"
TESTS_RS="$REPO_ROOT/tests_gen/src/tests.rs"
TMP_DIR="$RUNTIME_DIR_ABS/.benchmark_tmp"
LOG_DIR="$RUNTIME_DIR_ABS/benchmark_logs"

command -v cargo >/dev/null 2>&1 || { echo "cargo not found" >&2; exit 1; }
command -v sqlite3 >/dev/null 2>&1 || { echo "sqlite3 not found" >&2; exit 1; }
[[ -f "$MONITOR_CONFIG" ]] || { echo "monitor config not found: $MONITOR_CONFIG" >&2; exit 1; }
[[ -f "$SQLITE_DB" ]] || { echo "sqlite db not found: $SQLITE_DB" >&2; exit 1; }
[[ -f "$DEMO_MAIN" ]] || { echo "demo_query_printer main not found: $DEMO_MAIN" >&2; exit 1; }
[[ -f "$TESTS_RS" ]] || { echo "tests file not found: $TESTS_RS" >&2; exit 1; }

mkdir -p "$TMP_DIR" "$LOG_DIR"

DEMO_MAIN_BACKUP="$TMP_DIR/demo_main.backup.$(date +%Y%m%d_%H%M%S).rs"
cp "$DEMO_MAIN" "$DEMO_MAIN_BACKUP"

restore_demo_main() {
  if [[ -f "$DEMO_MAIN_BACKUP" ]]; then
    cp "$DEMO_MAIN_BACKUP" "$DEMO_MAIN"
  fi
}
trap restore_demo_main EXIT

# Temporary wrapper that reuses demo_query_printer for Query->JSON printing,
# while sourcing benchmark query ASTs from tests_gen/src/tests.rs.
cat > "$DEMO_MAIN" <<'RS'
#[path = "../../tests_gen/src/tests.rs"]
#[allow(dead_code)]
mod bench_tests;

fn main() {
    let qid: usize = std::env::args()
        .nth(1)
        .expect("expected benchmark id in [1..10]")
        .parse()
        .expect("benchmark id must be integer");

    let (query, sql, _is_output_sorted) = match qid {
        1 => bench_tests::query_1(),
        2 => bench_tests::query_2(),
        3 => bench_tests::query_3(),
        4 => bench_tests::query_4(),
        5 => bench_tests::query_5(),
        6 => bench_tests::query_6(),
        7 => bench_tests::query_7(),
        8 => bench_tests::query_8(),
        9 => bench_tests::query_9(),
        10 => bench_tests::query_10(),
        _ => panic!("benchmark id out of range, expected [1..10]"),
    };

    println!("__SQL_BEGIN__");
    println!("{}", sql);
    println!("__SQL_END__");
    println!("__QUERY_BEGIN__");
    println!("{}", serde_json::to_string_pretty(&query).unwrap());
    println!("__QUERY_END__");
}
RS

# Warm-up compile once for faster subsequent runs.
cargo run -r --quiet --bin demo_query_printer -- 1 >/dev/null

# CSV header
cat > "$OUTPUT_CSV" <<'CSV'
query_id,execution_name,status,total_reads,total_writes,total_blocks_processed,total_cylinders_traveled,total_io_time_us,total_seek_time_us,total_rotational_latency_us,total_transfer_time_us,error,log_file
CSV

PASS_COUNT=0
FAIL_COUNT=0

for (( qid=START_IDX; qid<=END_IDX; qid++ )); do
  echo "Running benchmark query_${qid}..."

  WRAP_OUT="$TMP_DIR/query_${qid}_printer_output.txt"
  SQL_FILE="$TMP_DIR/query_${qid}.sql"
  QUERY_JSON_FILE="$TMP_DIR/query_${qid}.json"
  EXPECTED_FILE="$RUNTIME_DIR_ABS/expected_benchmark_${qid}.csv"
  RUN_MONITOR_CONFIG="$TMP_DIR/monitor_query_${qid}.json"
  LOG_FILE="$LOG_DIR/query_${qid}.log"

  cargo run -r --quiet --bin demo_query_printer -- "$qid" > "$WRAP_OUT"

  python3 - <<'PY' "$WRAP_OUT" "$SQL_FILE" "$QUERY_JSON_FILE"
import json
import re
import sys

src_path, sql_path, query_path = sys.argv[1:4]
text = open(src_path, "r", encoding="utf-8").read()

sql_match = re.search(r"__SQL_BEGIN__\n(.*?)\n__SQL_END__", text, re.S)
query_match = re.search(r"__QUERY_BEGIN__\n(.*?)\n__QUERY_END__", text, re.S)
if not sql_match or not query_match:
    raise SystemExit("Failed to parse demo_query_printer wrapper output")

sql = sql_match.group(1).strip() + "\n"
query_raw = query_match.group(1).strip()
query_obj = json.loads(query_raw)

with open(sql_path, "w", encoding="utf-8") as f:
    f.write(sql)

with open(query_path, "w", encoding="utf-8") as f:
    json.dump(query_obj, f, indent=2)
    f.write("\n")
PY

  sqlite3 "$SQLITE_DB" < "$SQL_FILE" > "$EXPECTED_FILE"

  # Ensure monitor-required trailing '|'
  TMP_EXPECTED="$TMP_DIR/query_${qid}_expected_tmp.csv"
  awk '
    {
      if (length($0) == 0) {
        print $0;
      } else if (substr($0, length($0), 1) == "|") {
        print $0;
      } else {
        print $0 "|";
      }
    }
  ' "$EXPECTED_FILE" > "$TMP_EXPECTED"
  mv "$TMP_EXPECTED" "$EXPECTED_FILE"

  python3 - <<'PY' "$MONITOR_CONFIG" "$RUN_MONITOR_CONFIG" "$QUERY_JSON_FILE" "$EXPECTED_FILE" "$qid" "$MEMORY_LIMIT_MB"
import json
import os
import sys

base_cfg_path, out_cfg_path, query_json_path, expected_file, qid, mem_mb = sys.argv[1:7]

with open(base_cfg_path, "r", encoding="utf-8") as f:
    base = json.load(f)
with open(query_json_path, "r", encoding="utf-8") as f:
    query = json.load(f)

out = {
    "disk_config": base["disk_config"],
    "database_config": base["database_config"],
    "query_configs": [
        {
            "execution_name": f"query_{qid}",
            "disabled": False,
            "query": query,
            "expected_output_file": os.path.abspath(expected_file),
            "memory_limit_mb": int(mem_mb),
        }
    ],
}

with open(out_cfg_path, "w", encoding="utf-8") as f:
    json.dump(out, f, indent=2)
    f.write("\n")
PY

  set +e
  cargo run -r --bin monitor -- --config "$RUN_MONITOR_CONFIG" > "$LOG_FILE" 2>&1
  rc=$?
  set -e

  status_line="$(python3 - <<'PY' "$OUTPUT_CSV" "$qid" "$LOG_FILE" "$rc"
import csv
import re
import sys

csv_path, qid, log_path, rc = sys.argv[1:5]
rc = int(rc)
text = open(log_path, "r", encoding="utf-8", errors="replace").read()

metrics = {
    "total_reads": "",
    "total_writes": "",
    "total_blocks_processed": "",
    "total_cylinders_traveled": "",
    "total_io_time_us": "",
    "total_seek_time_us": "",
    "total_rotational_latency_us": "",
    "total_transfer_time_us": "",
}

for key in list(metrics.keys()):
    m = re.search(rf"{key}:\s*(\d+)", text)
    if m:
        metrics[key] = m.group(1)

if rc == 0:
    status = "PASS"
    err = ""
else:
    if "Validation failed" in text or "Expected line output" in text:
        status = "FAIL_OUTPUT"
    else:
        status = "FAIL_RUNTIME"

    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    err = ""
    for ln in lines:
        if (
            "Expected line output" in ln
            or "database returned" in ln
            or ln.startswith("Error:")
            or "memory allocation" in ln
            or "panicked" in ln
            or "Caused by:" in ln
        ):
            err = ln
            break
    if not err and lines:
        err = lines[-1]

row = [
    f"query_{qid}",
    f"query_{qid}",
    status,
    metrics["total_reads"],
    metrics["total_writes"],
    metrics["total_blocks_processed"],
    metrics["total_cylinders_traveled"],
    metrics["total_io_time_us"],
    metrics["total_seek_time_us"],
    metrics["total_rotational_latency_us"],
    metrics["total_transfer_time_us"],
    err,
    log_path,
]

with open(csv_path, "a", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(row)

print(status)
PY
)"

  if [[ "$status_line" == "PASS" ]]; then
    PASS_COUNT=$((PASS_COUNT + 1))
  else
    FAIL_COUNT=$((FAIL_COUNT + 1))
  fi

done

echo
echo "Benchmark run complete"
echo "  CSV report : $OUTPUT_CSV"
echo "  Logs dir   : $LOG_DIR"
echo "  Passed     : $PASS_COUNT"
echo "  Failed     : $FAIL_COUNT"
