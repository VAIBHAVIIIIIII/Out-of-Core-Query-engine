# Implementation Plan: Out-of-Core Query Execution Engine

All implementation goes in `database/src/`. The starter code already provides CLI parsing,
FD setup (`io_setup.rs`), query JSON deserialization, and `DbContext` loading. We build on top.

---

## Phase 1: Disk I/O Layer

**Goal:** Provide a clean Rust API over the raw FD 3/4 text protocol so that all higher layers
never construct protocol strings themselves.

### File: `database/src/disk_client.rs`

A struct `DiskClient` that owns `BufReader<impl Read>` (FD 3) and `BufWriter<impl Write>` (FD 4).

Methods:
```
DiskClient::new(disk_in, disk_out) -> Self
  Wraps the raw FD read/write handles in buffered wrappers.

fn get_block_size(&mut self) -> u64
  Sends "get block-size\n", reads one line, parses u64.

fn get_file_start_block(&mut self, file_id: &str) -> u64
  Sends "get file start-block <file_id>\n", reads one line.

fn get_file_num_blocks(&mut self, file_id: &str) -> u64
  Sends "get file num-blocks <file_id>\n", reads one line.

fn get_anon_start_block(&mut self) -> u64
  Sends "get anon-start-block\n", reads one line.

fn read_blocks(&mut self, start_block: u64, num_blocks: u64, buf: &mut [u8])
  Sends "get block <start> <num>\n", then read_exact(buf) for num*block_size bytes.
  buf must be exactly num_blocks * block_size bytes.

fn write_blocks(&mut self, start_block: u64, num_blocks: u64, data: &[u8])
  Sends "put block <start> <num>\n", then write_all(data), then flush.
```

Always flush after writing commands

**Key decision:** `DiskClient` caches `block_size`, `anon_start_block`, and per-file
`start_block`/`num_blocks` after first query so we never ask twice.

---

## Phase 2: Buffer Pool with Clock Replacement

**Goal:** Interpose a buffer pool between operators and the raw `DiskClient`. All block reads
and writes go through the buffer pool. This avoids redundant disk I/O when the same block
is accessed multiple times (e.g. re-scanning the right child of a cross join, or re-reading
scratch blocks during merge sort). The pool uses the **Clock (second-chance) replacement**
algorithm, which approximates LRU with lower overhead.

### File: `database/src/buffer_pool.rs`

**Data structures:**

```rust
struct Frame {
    data: Vec<u8>,       // block_size bytes
    block_id: Option<u64>,  // None if frame is free
    dirty: bool,         // true if written but not yet flushed to disk
    reference_bit: bool, // for Clock algorithm
    pin_count: u32,      // > 0 means frame is in active use, cannot be evicted
}

pub struct BufferPool {
    frames: Vec<Frame>,
    page_table: HashMap<u64, usize>,  // block_id -> frame index
    clock_hand: usize,                // current position of the clock hand
    disk: DiskClient,                 // owns the underlying disk client
    block_size: usize,
    anon_start_block: u64,
    next_anon_block: u64,             // monotonic counter for scratch allocation
}
```

**Pool size:** Determined at startup from `memory_limit_mb`. Reserve ~4 MB for stack +
operator overhead, use the rest for frames. With block_size=4096 and 60 MB for the pool,
that is ~15,000 frames.

**Clock replacement algorithm:**

```
fn find_victim(&mut self) -> usize:
  loop:
    let frame = &mut self.frames[self.clock_hand]
    if frame.pin_count > 0:
      advance clock_hand
      continue
    if frame.reference_bit:
      frame.reference_bit = false
      advance clock_hand
      continue
    // Found victim
    if frame.dirty:
      flush frame to disk via self.disk.write_blocks(...)
    remove old block_id from page_table
    return self.clock_hand
```

**Public API:**

```
BufferPool::new(disk_in, disk_out, pool_size_frames: usize) -> Self
  Creates all frames, queries disk for block_size and anon_start_block.

fn fetch_block(&mut self, block_id: u64) -> &[u8]
  If block_id is in page_table → set reference_bit=true, return frame data.
  Else → find victim frame via Clock, read block from disk into it,
  insert into page_table, set reference_bit=true, return data.

fn fetch_block_mut(&mut self, block_id: u64) -> &mut [u8]
  Same as fetch_block, but also sets dirty=true. Used for anonymous writes.

fn pin(&mut self, block_id: u64)
  Increment pin_count. Pinned frames are never evicted.

fn unpin(&mut self, block_id: u64)
  Decrement pin_count.

fn alloc_anon_block(&mut self) -> u64
  Returns next_anon_block, increments counter. Does NOT read from disk (caller
  will write via fetch_block_mut).

fn free_anon_block(&mut self, block_id: u64)
  If in pool and dirty, flush first. Remove from page_table. Add block_id to
  a free-list for future reuse by alloc_anon_block (avoids unbounded growth of
  the disk simulator's HashMap).

fn flush_block(&mut self, block_id: u64)
  If block is dirty and in the pool, write it to disk, clear dirty flag.

fn flush_all(&mut self)
  Flush all dirty frames.

fn get_block_size(&self) -> usize
fn get_anon_start_block(&self) -> u64
fn get_file_start_block(&mut self, file_id: &str) -> u64
fn get_file_num_blocks(&mut self, file_id: &str) -> u64
  Delegate metadata queries to the underlying DiskClient (cached).
```

**Why Clock over LRU:** True LRU requires maintaining a doubly-linked list and moving nodes
on every access — overhead that matters at 15,000 frames with a 64 MB budget. Clock uses a
single integer (the hand) and a boolean per frame. Same eviction quality in practice.

**How operators interact with the pool:** All operators receive `Rc<RefCell<BufferPool>>`
instead of touching `DiskClient` directly. Scan reads via `fetch_block`, Sort's external
merge writes/reads scratch blocks via `fetch_block_mut` / `fetch_block`, Cross re-scans
via the pool (benefiting from cached pages).

---

## Phase 3: Monitor I/O Layer

**Goal:** Clean API over the FD 5/6 protocol.

### File: `database/src/monitor_client.rs`

A struct `MonitorClient` owning `BufReader<impl Read>` (FD 5) and `BufWriter<impl Write>` (FD 6).

Methods:
```
fn read_query(&mut self) -> Query
  read_line from FD 5, serde_json::from_str.

fn get_memory_limit(&mut self) -> u64
  Writes "get_memory_limit\n" to FD 6, reads one line from FD 5, parses u64.

fn send_validate(&mut self)
  Writes "validate\n", flushes.

fn send_row(&mut self, row: &[Data], schema: &[(String, DataType)])
  Formats each Data value as text (matching SQLite output), writes "col1|col2|...|colN|\n".

fn send_end(&mut self)
  Writes "!\n", flushes.
```

**Formatting rules:**
- `Int32` / `Int64` → decimal string (e.g. `42`)
- `Float32` / `Float64` → match SQLite output (details TBA; initially use Rust default `{}`)
- `String` → as-is (no quoting)

---

## Phase 4: Block Parser (Row Decoder)

**Goal:** Given raw bytes of one block + a column schema, extract all rows.

### File: `database/src/block_parser.rs`

```
fn parse_block(block_bytes: &[u8], block_size: usize, schema: &[ColumnSpec]) -> Vec<Row>
```

Where `Row = Vec<Data>`.

Algorithm:
1. Read `row_count` from last 2 bytes: `u16::from_le_bytes(block[block_size-2..])`.
2. Starting at offset 0, for each of `row_count` rows:
   - For each column in `schema` order:
     - `Int32` → read 4 bytes LE → `Data::Int32(i32::from_le_bytes(...))`
     - `Int64` → read 8 bytes LE → `Data::Int64(...)`
     - `Float32` → read 4 bytes LE → `Data::Float32(f32::from_le_bytes(...))`
     - `Float64` → read 8 bytes LE → `Data::Float64(...)`
     - `String` → scan forward until `0x00`, collect bytes, `String::from_utf8(...)`, advance past the null
   - Collect the column values into a `Row`, push to result vec.

### Block Encoder (inverse — for writing scratch blocks)

```
fn encode_rows_to_block(rows: &[Row], schema: &[ColumnSpec], block_size: usize) -> Vec<u8>
```

Packs as many rows as fit into `block_size - 2` bytes, writes `row_count` in the last 2 bytes.
Returns one block's worth of bytes. Used by Sort (external merge) and Cross (spilling).

---

## Phase 5: Row Representation and Schema Tracking

**Goal:** Define the in-memory row type and a lightweight schema that operators pass to each other.

### File: `database/src/types.rs`

```rust
/// A single row: one Data value per column, in schema order.
pub type Row = Vec<Data>;

/// Runtime schema: column names + types, in output order.
/// Passed from child operator to parent so parent knows column layout.
pub struct Schema {
    pub columns: Vec<(String, DataType)>,
}

impl Schema {
    pub fn column_index(&self, name: &str) -> usize  // panics if not found
    pub fn has_column(&self, name: &str) -> bool
    pub fn data_type(&self, name: &str) -> &DataType
}
```

---

## Phase 6: Operator Executor (The Core)

**Goal:** Recursively evaluate the `QueryOp` tree and produce result rows.

### Architecture choice: **Iterator / pull-based model (Volcano)**

Each operator is a trait object that yields rows one at a time. This keeps memory usage
minimal — only one row per operator level lives in memory at once (except for blocking
operators like Sort).

### File: `database/src/executor.rs`

```rust
pub trait Operator {
    /// Returns the schema of rows this operator produces.
    fn schema(&self) -> &Schema;

    /// Returns the next row, or None when exhausted.
    fn next(&mut self) -> Option<Row>;

    /// Resets the operator to re-scan from the beginning (needed for Cross).
    fn reset(&mut self);
}
```

### File: `database/src/operators/mod.rs`

Sub-modules: `scan.rs`, `filter.rs`, `project.rs`, `sort.rs`, `cross.rs`.

#### Build function

```rust
/// Recursively builds the operator tree from the QueryOp AST.
pub fn build_operator(
    query_op: &QueryOp,
    ctx: &DbContext,
    pool: Rc<RefCell<BufferPool>>,
) -> Box<dyn Operator>
```

This match-dispatches on `QueryOp` variants and constructs the appropriate operator,
passing the child operator(s) recursively.

---

## Phase 7: Scan Operator

### File: `database/src/operators/scan.rs`

**Input:** `ScanData { table_id }`, `DbContext` (for schema), `BufferPool` (for I/O).

**Behavior:** Reads blocks sequentially from disk via the buffer pool, parses each block,
yields rows one by one.

```rust
pub struct ScanOperator {
    schema: Schema,
    pool: Rc<RefCell<BufferPool>>,
    file_start_block: u64,
    file_num_blocks: u64,

    // Iteration state
    current_block_idx: u64,    // which block we're on (0-based offset within file)
    rows_in_block: Vec<Row>,   // parsed rows from current block
    row_idx: usize,            // index into rows_in_block
}
```

**`next()` logic:**
1. If `row_idx < rows_in_block.len()` → return `rows_in_block[row_idx++]`.
2. Else if `current_block_idx < file_num_blocks`:
   - Fetch block via `pool.borrow_mut().fetch_block(file_start_block + current_block_idx)`.
   - Parse the block bytes into rows.
   - `row_idx = 0`, `current_block_idx += 1`.
   - Return `rows_in_block[row_idx++]`.
3. Else → `None` (exhausted).

**`reset()` logic:** Set `current_block_idx = 0`, `row_idx = 0`, clear `rows_in_block`.

---

## Phase 8: Filter Operator

### File: `database/src/operators/filter.rs`

**Input:** `FilterData { predicates, underlying }`.

**Behavior:** Pulls rows from child, evaluates all predicates, yields only matching rows.

```rust
pub struct FilterOperator {
    schema: Schema,         // same as child's schema (filter doesn't change columns)
    child: Box<dyn Operator>,
    predicates: Vec<Predicate>,
}
```

**`next()` logic:**
1. Loop: pull `child.next()`.
2. If `None` → return `None`.
3. Evaluate all predicates against the row.
4. If all pass → return `Some(row)`.
5. Else → continue loop.

**Predicate evaluation:**
- Look up `column_name` index in schema → get `Data` value from row.
- If `value` is `Column(name)` → look up that column index → get the other `Data` value.
- If `value` is a literal → convert `ComparisionValue` to `Data`.
- Use `PartialOrd` / `PartialEq` on `Data` (already implemented in `common/src/lib.rs`).
- Apply the `ComparisionOperator` (EQ→`==`, NE→`!=`, GT→`>`, GTE→`>=`, LT→`<`, LTE→`<=`).

---

## Phase 9: Project Operator

### File: `database/src/operators/project.rs`

**Input:** `ProjectData { column_name_map: Vec<(from, to)>, underlying }`.

**Behavior:** For each row from child, outputs a new row containing only the listed columns,
in the order specified, with names changed to the `to` names.

```rust
pub struct ProjectOperator {
    schema: Schema,            // derived from column_name_map
    child: Box<dyn Operator>,
    source_indices: Vec<usize>, // index into child schema for each output column
}
```

**Construction:**
- For each `(from, to)` in `column_name_map`:
  - Find `from` in child schema → record its index.
  - The output schema column is `(to, child_schema.data_type(from))`.

**`next()` logic:**
1. Pull `child.next()`.
2. If `None` → return `None`.
3. Build new row: for each `idx` in `source_indices`, take `row[idx].clone()`.
4. Return `Some(new_row)`.

---

## Phase 10: Sort Operator (In-Memory First)

### File: `database/src/operators/sort.rs`

**Input:** `SortData { sort_specs, underlying }`.

**Behavior:** This is a **blocking** operator — it must consume ALL child rows before producing
any output. Initially we implement a simple in-memory sort. External (disk-based) merge sort
is added in the optimization phase.

```rust
pub struct SortOperator {
    schema: Schema,
    sorted_rows: Vec<Row>,    // all rows, sorted
    current_idx: usize,
    sort_indices: Vec<(usize, bool)>,  // (column_index, ascending) for comparator
}
```

**Construction:**
1. Drain all rows from child into `sorted_rows`.
2. Resolve each `SortSpec.column_name` to a column index.
3. Sort `sorted_rows` using a comparator that iterates `sort_indices`:
   - For each `(col_idx, ascending)`:
     - Compare `row_a[col_idx]` vs `row_b[col_idx]` using `partial_cmp`.
     - If not `Equal`, return the ordering (reversed if `!ascending`).
   - If all equal, return `Equal` (stable sort preserves insertion order).

**`next()` logic:** Return `sorted_rows[current_idx++]` or `None`.

---

## Phase 11: Cross (Cartesian Product) Operator

### File: `database/src/operators/cross.rs`

**Input:** `CrossData { left, right }`.

**Behavior:** For each row in `left`, iterate all rows in `right`, concatenate them.

**Strategy: Materialize right in memory (correct first, optimize later)**

```rust
pub struct CrossOperator {
    schema: Schema,            // left_schema ++ right_schema
    left: Box<dyn Operator>,
    right_rows: Vec<Row>,      // materialized
    current_left: Option<Row>,
    right_idx: usize,
}
```

**`next()` logic:**
1. If `current_left` is `None`:
   - Pull `left.next()`. If `None` → return `None`.
   - Set `current_left = Some(row)`, `right_idx = 0`.
2. If `right_idx < right_rows.len()`:
   - Concatenate `current_left` + `right_rows[right_idx]`.
   - `right_idx += 1`.
   - Return `Some(combined_row)`.
3. Else:
   - Set `current_left = None`.
   - Recurse / loop back to step 1.

**Schema:** Concatenation of left schema columns + right schema columns.
(No name collisions guaranteed by the spec.)

---

## Phase 12: Wire Everything Together in `main.rs`

Replace the starter demo code in `db_main()`:

```rust
fn db_main() -> Result<()> {
    let cli_options = CliOptions::parse();
    let ctx = DbContext::load_from_file(cli_options.get_config_path())?;

    let (disk_in, disk_out) = setup_disk_io();
    let (monitor_in, monitor_out) = setup_monitor_io();

    let mut monitor = MonitorClient::new(monitor_in, monitor_out);
    let query = monitor.read_query();
    let memory_limit = monitor.get_memory_limit();

    // Create buffer pool — reserve 4 MB for overhead, rest for frames
    let disk = DiskClient::new(disk_in, disk_out);
    let block_size = disk.get_block_size();  // queried before handing disk to pool
    let usable_bytes = (memory_limit as usize) * 1024 * 1024 - 4 * 1024 * 1024;
    let num_frames = usable_bytes / block_size;
    let pool = Rc::new(RefCell::new(BufferPool::new(disk, num_frames)));

    // Build operator tree
    let mut root = build_operator(&query.root, &ctx, pool.clone());

    // Execute and stream results
    let schema = root.schema().clone();
    monitor.send_validate();
    while let Some(row) = root.next() {
        monitor.send_row(&row, &schema);
    }
    monitor.send_end();

    Ok(())
}
```

---

## Phase 13: Testing with the `mydataset` Dataset

At this point the engine should handle:
- `Scan("emp")` → reads the emp.bin file → outputs `1|Alice|Engineer|` and `2|Bob|Manager|`.

Run:
```bash
cargo build -r --bin database
cargo run -r --bin monitor -- --config /home/yuvraj/Documents/COL362-Assignment_3/COL362-Assignment-3/scratch/runtimes/mydataset/monitor_config.json
```

If "Validation success!" prints, the basic pipeline works end-to-end.

---

## Phase 14: Optimizations (Post-Correctness)

These are ordered by expected impact on the I/O score.

### 14a. Batch Block Reads in Scan

Instead of reading 1 block at a time through the buffer pool, pre-fetch N contiguous blocks
in a single `get block` command for sequential scans. This dramatically reduces simulated
seek + rotational latency because the disk simulator charges seek/rotational cost per command,
not per block within a command.

### 14b. External Merge Sort

When sorted data doesn't fit in the memory budget:
1. **Run generation:** Read chunks of rows that fit in memory, sort each chunk, write
   to consecutive anonymous blocks (via buffer pool) as a "run".
2. **Merge phase:** Open one block buffer per run, merge using a min-heap,
   output rows in sorted order. Multi-pass if too many runs for available buffers.

Requires:
- The `encode_rows_to_block` function from `block_parser.rs` to serialize rows back into
  the block binary format for writing to anonymous blocks.
- Anonymous blocks are allocated via `BufferPool::alloc_anon_block()` and freed after merge.

### 14c. Block Nested Loop Join (Cross optimization)

Instead of materializing the entire right child in memory, read it in chunks:
- For each chunk of left rows that fits in memory:
  - For each block-group of right rows (buffered through the pool):
    - Join all pairs.
This reduces the number of times right is scanned by a factor of ~(memory/block_size).

### 14d. Predicate Push-Down into Scan

If a `Filter` sits directly above a `Scan`, evaluate predicates during block parsing
and discard non-matching rows immediately. Saves memory and avoids materializing rows
that will be thrown away.

### 14e. Statistics-Based Block Skipping

If a filter column has `IsPhysicallyOrdered` + `RangeStat`:
- Binary search for the first/last block containing rows in the filter range.
- Skip blocks entirely outside the range.

If `HistogramStat` is available for a cross-join column:
- Estimate selectivity to choose which relation to use as the outer vs inner.

---

## File Structure Summary

After all phases, `database/src/` will contain:

```
database/src/
  main.rs              — entry point (Phase 12)
  cli.rs               — CLI arg parsing (existing)
  io_setup.rs          — FD wiring (existing)
  disk_client.rs       — Disk protocol API (Phase 1)
  buffer_pool.rs       — Buffer pool with Clock replacement (Phase 2)
  monitor_client.rs    — Monitor protocol API (Phase 3)
  block_parser.rs      — Binary block ↔ Row codec (Phase 4)
  types.rs             — Row, Schema types (Phase 5)
  executor.rs          — Operator trait + build_operator (Phase 6)
  operators/
    mod.rs             — re-exports
    scan.rs            — Scan operator (Phase 7)
    filter.rs          — Filter operator (Phase 8)
    project.rs         — Project operator (Phase 9)
    sort.rs            — Sort operator (Phase 10)
    cross.rs           — Cross operator (Phase 11)
```

---

## Implementation Order (What to Ask For)

| Prompt | What to implement | Depends on |
|--------|-------------------|------------|
| 1 | `types.rs` — Row + Schema | nothing |
| 2 | `disk_client.rs` — Disk I/O wrapper | types |
| 3 | `buffer_pool.rs` — Buffer pool with Clock replacement | disk_client |
| 4 | `block_parser.rs` — block decoding + encoding | types |
| 5 | `monitor_client.rs` — Monitor I/O wrapper | types |
| 6 | `operators/scan.rs` + executor trait | buffer_pool, block_parser, types |
| 7 | `operators/filter.rs` | executor trait, types |
| 8 | `operators/project.rs` | executor trait, types |
| 9 | `operators/sort.rs` (in-memory) | executor trait, types |
| 10 | `operators/cross.rs` (materialize right) | executor trait, types |
| 11 | `executor.rs` — `build_operator` + `main.rs` wiring | all operators, both clients |
| 12 | End-to-end test with `mydataset` Scan | all above |
| 13+ | Optimizations (14a–14e) | working baseline |

---

## Critical Pitfalls to Watch

1. **BufReader on FD 3 will over-read.** When reading text responses (line-terminated),
   BufReader may buffer past the `\n` into the raw block bytes of the next response.
   Solution: use a single `BufReader` for FD 3 and share it across all disk operations.
   Never create a second reader on the same FD.

2. **Flush after every write to FD 4 and FD 6.** The `WriteFdWrapper::flush()` is currently
   a no-op. Wrap it in `BufWriter` and call `.flush()` explicitly, or skip BufWriter and
   use `write_all` directly on the raw FD (which is unbuffered and therefore auto-flushed).

3. **String encoding on disk is null-terminated, not length-prefixed.** Parse strings by
   scanning for `0x00`. This is the authoritative spec from `task.md`.

4. **Memory limit includes everything** — stack, code, heap, all of it. A 64 MB limit means
   your total Vec allocations + stack frames must stay well under 64 MB. Avoid cloning rows
   unnecessarily. The buffer pool's frame count must account for this.

5. **The `Data` enum is 40 bytes** on 64-bit (due to String). A row with 10 columns is 400
   bytes. 64 MB fits ~168,000 such rows. For large sorts or cross products, you WILL need
   external sort / block nested loop join.

6. **Cross children never share column names** (per spec), so schema concatenation has no
   name collisions.

7. **Buffer pool must be shared** across all operators. Use `Rc<RefCell<BufferPool>>` since
   execution is single-threaded. Every Scan, Sort (external), and Cross operator receives
   a clone of the `Rc`.

8. **Pin discipline:** Scan should NOT pin blocks (sequential, no revisit). Sort's merge
   phase should pin its input-run buffers. Cross should pin the current outer-loop chunk.
   Failure to unpin will cause the Clock algorithm to deadlock (no evictable frames).
