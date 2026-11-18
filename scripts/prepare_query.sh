#!/usr/bin/env bash
set -euo pipefail

# Automates query setup using existing workflow:
# 1) Query JSON comes from demo_query_printer (builder API in Rust).
# 2) SQL file is used only to generate expected output via sqlite3.
# 3) monitor_config.json is updated with query + expected output path.
#
# Default target runtime is mydataset.

usage() {
  cat <<'USAGE'
Usage:
  scripts/prepare_query.sh --sql <query.sql> [options]

Required:
  --sql <path>                 SQL file used to generate expected output.

Options:
  --scan-table <table>         auto-write demo_query_printer/main.rs with QueryOp::scan(table)
  --query-json-file <path>     auto-write demo_query_printer/main.rs from a full query JSON file
  --query-json '<json>'        auto-write demo_query_printer/main.rs from inline query JSON
  --monitor-config <path>      monitor_config.json path
                               (default: scratch/runtimes/mydataset/monitor_config.json)
  --query-index <n>            query_configs index to overwrite (default: 0)
  --execution-name <name>      execution_name value
                               (default: SQL filename without extension)
  --expected-file <path>       expected csv path (default: runtime/expected_<index+1>.csv)
  --sqlite-db <path>           sqlite.db path override
                               (default inferred from monitor-config runtime dir)
  --disable-others <true|false>
                               disable non-target queries in monitor_config
                               (default: true)
  --cargo-profile <flag>       cargo profile flag for demo_query_printer
                               (default: -r)

Example:
  scripts/prepare_query.sh \
    --sql scratch/runtimes/tpch/scan.sql \
    --scan-table customer \
    --monitor-config scratch/runtimes/tpch/monitor_config.json \
    --query-index 0 \
    --execution-name tpch_scan_customer
USAGE
}

MONITOR_CONFIG="scratch/runtimes/mydataset/monitor_config.json"
QUERY_INDEX=0
EXEC_NAME=""
EXPECTED_FILE=""
SQLITE_DB=""
DISABLE_OTHERS="true"
CARGO_PROFILE_FLAG="-r"
SQL_FILE=""
SCAN_TABLE=""
QUERY_JSON_FILE=""
QUERY_JSON_INLINE=""
DEMO_MAIN="demo_query_printer/src/main.rs"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --sql)
      SQL_FILE="$2"; shift 2 ;;
    --monitor-config)
      MONITOR_CONFIG="$2"; shift 2 ;;
    --scan-table)
      SCAN_TABLE="$2"; shift 2 ;;
    --query-json-file)
      QUERY_JSON_FILE="$2"; shift 2 ;;
    --query-json)
      QUERY_JSON_INLINE="$2"; shift 2 ;;
    --query-index)
      QUERY_INDEX="$2"; shift 2 ;;
    --execution-name)
      EXEC_NAME="$2"; shift 2 ;;
    --expected-file)
      EXPECTED_FILE="$2"; shift 2 ;;
    --sqlite-db)
      SQLITE_DB="$2"; shift 2 ;;
    --disable-others)
      DISABLE_OTHERS="$2"; shift 2 ;;
    --cargo-profile)
      CARGO_PROFILE_FLAG="$2"; shift 2 ;;
    -h|--help)
      usage; exit 0 ;;
    *)
      echo "Unknown arg: $1" >&2
      usage
      exit 1 ;;
  esac
done

if [[ -z "$SQL_FILE" ]]; then
  echo "--sql is required" >&2
  usage
  exit 1
fi

QUERY_SOURCE_COUNT=0
[[ -n "$SCAN_TABLE" ]] && QUERY_SOURCE_COUNT=$((QUERY_SOURCE_COUNT + 1))
[[ -n "$QUERY_JSON_FILE" ]] && QUERY_SOURCE_COUNT=$((QUERY_SOURCE_COUNT + 1))
[[ -n "$QUERY_JSON_INLINE" ]] && QUERY_SOURCE_COUNT=$((QUERY_SOURCE_COUNT + 1))
if [[ "$QUERY_SOURCE_COUNT" -gt 1 ]]; then
  echo "Use only one of: --scan-table, --query-json-file, --query-json" >&2
  exit 1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ ! -f "$SQL_FILE" ]]; then
  echo "SQL file not found: $SQL_FILE" >&2
  exit 1
fi
if [[ ! -f "$MONITOR_CONFIG" ]]; then
  echo "monitor_config not found: $MONITOR_CONFIG" >&2
  exit 1
fi
if [[ ! -f "$DEMO_MAIN" ]]; then
  echo "demo_query_printer main.rs not found: $DEMO_MAIN" >&2
  exit 1
fi
if ! [[ "$QUERY_INDEX" =~ ^[0-9]+$ ]]; then
  echo "--query-index must be a non-negative integer" >&2
  exit 1
fi
if [[ "$DISABLE_OTHERS" != "true" && "$DISABLE_OTHERS" != "false" ]]; then
  echo "--disable-others must be true or false" >&2
  exit 1
fi

if [[ -z "$EXEC_NAME" ]]; then
  EXEC_NAME="$(basename "$SQL_FILE")"
  EXEC_NAME="${EXEC_NAME%.*}"
fi

RUNTIME_DIR="$(cd "$(dirname "$MONITOR_CONFIG")" && pwd)"
DATASET_NAME="$(basename "$RUNTIME_DIR")"

if [[ -z "$EXPECTED_FILE" ]]; then
  EXPECTED_FILE="$RUNTIME_DIR/expected_$((QUERY_INDEX + 1)).csv"
fi
EXPECTED_FILE_ABS="$(python3 -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "$EXPECTED_FILE")"

if [[ -z "$SQLITE_DB" ]]; then
  SQLITE_DB="$REPO_ROOT/scratch/compiled_datasets/$DATASET_NAME/sqlite.db"
fi
if [[ ! -f "$SQLITE_DB" ]]; then
  echo "sqlite.db not found: $SQLITE_DB" >&2
  echo "Provide --sqlite-db explicitly if runtime->dataset inference is wrong." >&2
  exit 1
fi

# Optional: auto-generate demo_query_printer/src/main.rs so you do not write AST manually.
if [[ -n "$SCAN_TABLE" ]]; then
  echo "[0/4] Auto-updating demo_query_printer for Scan($SCAN_TABLE)..."
  python3 - <<'PY' "$DEMO_MAIN" "$SCAN_TABLE"
import sys
path = sys.argv[1]
table = sys.argv[2]
src = f'''use common::query::QueryOp;

fn main() {{
    let query = QueryOp::scan("{table}").build();
    let query_json = serde_json::to_string_pretty(&query).unwrap();
    println!("{{}}", query_json);
}}
'''
with open(path, "w", encoding="utf-8") as f:
    f.write(src)
PY
elif [[ -n "$QUERY_JSON_FILE" ]]; then
  if [[ ! -f "$QUERY_JSON_FILE" ]]; then
    echo "query json file not found: $QUERY_JSON_FILE" >&2
    exit 1
  fi
  echo "[0/4] Auto-updating demo_query_printer from JSON file..."
  python3 - <<'PY' "$DEMO_MAIN" "$QUERY_JSON_FILE"
import json
import sys
path = sys.argv[1]
json_file = sys.argv[2]
with open(json_file, "r", encoding="utf-8") as f:
    obj = json.load(f)
raw = json.dumps(obj, indent=2)
src = f'''use common::query::Query;

fn main() {{
    let raw = r###"{raw}"###;
    let query: Query = serde_json::from_str(raw).expect("Invalid query JSON");
    let query_json = serde_json::to_string_pretty(&query).unwrap();
    println!("{{}}", query_json);
}}
'''
with open(path, "w", encoding="utf-8") as f:
    f.write(src)
PY
elif [[ -n "$QUERY_JSON_INLINE" ]]; then
  echo "[0/4] Auto-updating demo_query_printer from inline JSON..."
  python3 - <<'PY' "$DEMO_MAIN" "$QUERY_JSON_INLINE"
import json
import sys
path = sys.argv[1]
obj = json.loads(sys.argv[2])
raw = json.dumps(obj, indent=2)
src = f'''use common::query::Query;

fn main() {{
    let raw = r###"{raw}"###;
    let query: Query = serde_json::from_str(raw).expect("Invalid query JSON");
    let query_json = serde_json::to_string_pretty(&query).unwrap();
    println!("{{}}", query_json);
}}
'''
with open(path, "w", encoding="utf-8") as f:
    f.write(src)
PY
fi

# 1) Generate query JSON using existing demo_query_printer binary.
echo "[1/4] Generating query JSON from demo_query_printer..."
QUERY_JSON_RAW="$(cargo run ${CARGO_PROFILE_FLAG} --quiet --bin demo_query_printer)"

# Validate JSON early.
python3 - <<'PY' "$QUERY_JSON_RAW"
import json, sys
json.loads(sys.argv[1])
PY

# 2) Generate expected output via sqlite3 from SQL file.
echo "[2/4] Generating expected output CSV from sqlite3..."
mkdir -p "$(dirname "$EXPECTED_FILE_ABS")"
TMP_OUT="$(mktemp)"
sqlite3 "$SQLITE_DB" < "$SQL_FILE" > "$TMP_OUT"

# Ensure every non-empty row ends with trailing '|', matching monitor format.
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
' "$TMP_OUT" > "$EXPECTED_FILE_ABS"
rm -f "$TMP_OUT"

# 3) Update monitor_config.json.
echo "[3/4] Updating monitor_config.json..."
python3 - <<'PY' "$MONITOR_CONFIG" "$QUERY_INDEX" "$EXEC_NAME" "$EXPECTED_FILE_ABS" "$DISABLE_OTHERS" "$QUERY_JSON_RAW"
import json
import os
import sys
import shutil
from datetime import datetime

monitor_path = sys.argv[1]
idx = int(sys.argv[2])
exec_name = sys.argv[3]
expected_file = os.path.abspath(sys.argv[4])
disable_others = sys.argv[5].lower() == "true"
query_obj = json.loads(sys.argv[6])

with open(monitor_path, "r", encoding="utf-8") as f:
    cfg = json.load(f)

qcfgs = cfg.setdefault("query_configs", [])
if not qcfgs:
    qcfgs.append({
        "execution_name": "auto_query",
        "disabled": True,
        "memory_limit_mb": 64,
        "query": {"root": {"Scan": {"table_id": "emp"}}},
        "expected_output_file": expected_file,
    })

# Extend array if needed using a copy of last item as template.
while len(qcfgs) <= idx:
    qcfgs.append(dict(qcfgs[-1]))

target = qcfgs[idx]
old_target = json.loads(json.dumps(target))
target["execution_name"] = exec_name
target["disabled"] = False
target["query"] = query_obj
target["expected_output_file"] = expected_file

if disable_others:
    for i, q in enumerate(qcfgs):
        if i != idx:
            q["disabled"] = True

# Write a backup before updating the file.
ts = datetime.now().strftime("%Y%m%d_%H%M%S")
backup_path = f"{monitor_path}.bak.{ts}"
shutil.copy2(monitor_path, backup_path)

with open(monitor_path, "w", encoding="utf-8") as f:
    json.dump(cfg, f, indent=2)
    f.write("\n")

changed = old_target != target
print(f"monitor_config backup: {backup_path}")
print(f"target query index   : {idx}")
print(f"target changed       : {'yes' if changed else 'no (already same values)'}")
print(f"execution_name now   : {target.get('execution_name')}")
print(f"expected_output now  : {target.get('expected_output_file')}")
PY

# 4) Print run command.
echo "[4/4] Done."
echo

echo "Updated monitor config : $MONITOR_CONFIG"
echo "Updated query index    : $QUERY_INDEX"
echo "Execution name         : $EXEC_NAME"
echo "Expected output file   : $EXPECTED_FILE_ABS"
echo "SQLite DB used         : $SQLITE_DB"
echo

echo "Next commands:"
echo "  cargo build -r --bin database"
echo "  cargo run -r --bin monitor -- --config $MONITOR_CONFIG"
