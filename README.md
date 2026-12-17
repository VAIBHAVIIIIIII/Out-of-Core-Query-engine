<a href="https://github.com/VAIBHAVIIIIIII"><img src="sketch.svg" width="100%" alt="Query Engine — what fits in 64 MB? Back to Vaibhavi’s sketchbook"/></a>

## Query Engine

A query execution engine in **Rust** that runs relational queries over tables far larger than the RAM it is allowed to use. Every byte of data has to come through a simulated block disk. The engine is graded on two things: the output must be **exactly correct** (checked row by row against SQLite), and it must use as **little disk I/O** as possible under a fixed memory budget (64 MB by default).

> Built for COL362 (Database Management Systems), IIT Delhi, under Prof. Kaustubh Beedkar.
> **Team project, built with Yuvraj.** The course provided the test harness: the monitor, disk simulator, data generator, query format and CLI/FD setup. The engine in `database/src/` is our work. See [Repository layout](#repository-layout).

**Start here:** [Architecture](#how-it-fits-together) · [Engine internals](#what-we-built) · [Build & benchmark](#build-and-run) · [Attribution and layout](#repository-layout)

| Constraint | Approach | Verification |
| --- | --- | --- |
| Fixed memory budget | External merge sort, partitioned hash joins, bounded buffers | Monitor checks query outputs against SQLite |
| Disk I/O cost | Predicate pushdown, block pruning, buffer pooling | Benchmark script reports correctness and I/O metrics |

---

## How it fits together

```
 ┌──────────────────────────────────────────────────────┐
 │                       Monitor                        │
 │   sends query JSON · validates output · scores I/O   │
 └──────────────┬───────────────────────▲───────────────┘
                │ query in              │ result rows out
                ▼                       │
 ┌──────────────────────────────────────┴───────────────┐
 │                 Database engine (this)               │
 │                                                      │
 │   QueryOp AST ─► Optimizer ─► PlanOp tree            │
 │                                   │                  │
 │                                   ▼                  │
 │          pull-based, batched operator pipeline       │
 │      Scan · Filter · Project · Sort · Join · Cross   │
 │                                   │                  │
 │                                   ▼                  │
 │        Buffer pool (Clock replacement, pinning)      │
 └──────────────┬───────────────────────▲───────────────┘
                │ block requests        │ block data
                ▼                       │
 ┌──────────────────────────────────────┴───────────────┐
 │                    Disk simulator                    │
 │      block storage + anonymous scratch blocks        │
 └──────────────────────────────────────────────────────┘
```

## What we built

### 1. Optimizer (`database/src/optimizer.rs`)
A rule-based optimizer that rewrites the query AST into a physical plan in one bottom-up pass:

- **Filter merging**: `Filter(Filter(X))` becomes a single filter.
- **Predicate pushdown** through Sort, Project (rewriting through the alias map) and Cross (each predicate goes to the side that owns its columns).
- **Join recognition**: `Cross` plus an equality or range predicate becomes an `EqJoin` / `RangeJoin`, so no Cartesian product is ever built.
- **Size-aware join ordering**: multi-way joins are ordered left-deep using base-table block counts, so the smallest inputs are joined first.
- **Projection pushdown**, so only the needed columns flow up the tree.
- **Pattern hints** that route specific query shapes to specialised operators (dynamic filters, self-join expansion).

### 2. Operators (`database/src/operators/`)
Every operator implements one **pull-based, vectorised** interface: `schema()`, `next_batch()`, `reset()`.

| Operator | How it stays inside the memory budget |
|---|---|
| **Scan** | Holds one parsed block at a time. Uses column statistics to **skip blocks**: a disjoint range check can prune a whole table, and binary search on physically ordered columns narrows the block window. Prefetches contiguous blocks in one disk command. |
| **Filter / Project** | Predicates and column indices are compiled once at construction, so the hot path never does string lookups. Filters short-circuit. |
| **Sort** | PostgreSQL-style **external merge sort**: spills sorted runs to scratch blocks, then runs multi-pass k-way merges. Writes are batched (16 blocks per disk call) to cut I/O round trips. |
| **EqJoin** | Tries a **one-pass in-memory hash join** first. If the build side overflows the budget, it falls back to a **partitioned (Grace-style) hash join** through scratch blocks. |
| **Cross** | Block nested-loop join. A small right side is kept in memory; a large one is materialised to scratch once and re-scanned per left chunk. |
| **Dynamic filter / Count-expand self-join** | Specialised operators for patterns the optimizer detects, which avoid materialising large intermediate results. |

### 3. Storage layer
- **`buffer_pool.rs`**: fixed-size frame pool with **Clock (second-chance) replacement**, pin counts, dirty-page write-back and scratch-block allocation. Every read and write goes through it, so repeated accesses (for example re-scanning a join input) don't hit the disk again.
- **`block_parser.rs`**: zero-copy decoding of packed row blocks, and encoding of rows into blocks.
- **`disk_client.rs` / `monitor_client.rs`**: typed Rust APIs over the raw file-descriptor protocols, with cached metadata so the engine never asks the disk the same question twice.

The full design write-up we worked from is in [`docs/design-plan.md`](docs/design-plan.md).

---

## Build and run

Requirements: a recent stable Rust toolchain and `sqlite3`, which is used to generate the expected outputs.

```bash
# build all binaries (engine, monitor, disk simulator, generator)
cargo build --release

# generate a TPC-H style dataset, compiled disk images and runtime config
cargo run -r --bin generator -- all \
    -d scratch/datasets/tpch \
    -c scratch/compiled_datasets/tpch \
    -r scratch/runtimes/tpch \
    -b target/release \
    -s 4096

# run the enabled queries through the monitor (validates output + reports I/O)
cargo run -r --bin monitor -- --config scratch/runtimes/tpch/monitor_config.json

# run the benchmark suite and write correctness + disk-I/O metrics to CSV
scripts/run_benchmark_queries.sh --memory-limit-mb 64
```

`scripts/prepare_query.sh` sets up a custom SQL query: it builds the query JSON, generates the expected output with SQLite and registers the query with the monitor.

Unit tests for the operators live next to the code. Run them with `cargo test -p database`.

---

## Repository layout

```
database/src/            ← the engine (our work)
  optimizer.rs             rule-based optimizer + join ordering
  executor.rs              Operator trait + plan → operator tree
  buffer_pool.rs           Clock buffer pool
  block_parser.rs          block encode/decode
  disk_client.rs           disk protocol client
  monitor_client.rs        monitor protocol client
  operators/               scan, filter, project, sort, eq_join, cross, …
  cli.rs, io_setup.rs      (course starter code)
scripts/                 benchmark + query-setup scripts
docs/design-plan.md      design notes

common/  configs/  disk/  fd_wrapper/  generator/  monitor/  tests_gen/  demo_query_printer/
                         ← course-provided harness (query types, simulator, monitor, data generator)
```
