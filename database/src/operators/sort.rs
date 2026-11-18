//! Sort operator — PostgreSQL-style external merge sort.
//!
//! Phases:
//!   1. **Ingest** — drain child via `next_batch()`, accumulating rows in
//!      memory.  Whenever the memory budget is exceeded, sort the buffer and
//!      spill it to disk as a sorted *run* (a chain of anonymous scratch
//!      blocks serialised with `encode_rows_to_block`).
//!   2. **Finish** — if everything fit in memory, sort in-place and serve
//!      from the `Vec`.  Otherwise, flush the last partial buffer as a run,
//!      then perform multi-pass k-way merges until ≤ `MERGE_ORDER` runs
//!      remain.
//!   3. **Emit** — either slice from the in-memory sorted array, or stream
//!      from a final k-way merge over the remaining runs.

use std::cell::RefCell;
use std::rc::Rc;

use common::Data;
use common::query::SortSpec;
use db_config::table::ColumnSpec;

use crate::block_parser::{encode_rows_to_block, parse_block, row_byte_size};
use crate::buffer_pool::BufferPool;
use crate::executor::Operator;
use crate::types::{Row, Schema};

/// Maximum fan-in for a single merge pass.
const MERGE_ORDER: usize = 64;

/// Number of blocks accumulated before a single batched disk write is issued.
/// 16 × 4 KB = 64 KB per IPC call → ~16× fewer IPC round-trips vs. one-at-a-time.
pub(crate) const WRITE_BATCH_BLOCKS: usize = 16;

// =========================================================================
// State machine
// =========================================================================

enum SortState {
    /// All rows fit in memory — sorted in a `Vec`.
    SortedInMemory,
    /// Streaming the result from a k-way merge over on-disk runs.
    FinalMerge,
}

// =========================================================================
// Run — a sorted sequence of rows stored in scratch blocks
// =========================================================================

struct Run {
    /// Ordered list of anonymous block IDs that hold the serialised rows.
    block_ids: Vec<u64>,
}

// =========================================================================
// RunReader — sequential row reader over a Run
// =========================================================================

struct RunReader {
    pool: Rc<RefCell<BufferPool>>,
    column_specs: Vec<ColumnSpec>,
    block_ids: Vec<u64>,
    block_idx: usize,
    rows: Vec<Row>,
    row_idx: usize,
}

impl RunReader {
    fn new(
        pool: Rc<RefCell<BufferPool>>,
        column_specs: Vec<ColumnSpec>,
        block_ids: Vec<u64>,
    ) -> Self {
        let mut r = Self {
            pool,
            column_specs,
            block_ids,
            block_idx: 0,
            rows: Vec::new(),
            row_idx: 0,
        };
        // Pre-load the first block so the first `next_row()` is ready.
        r.load_current_block();
        r
    }

    /// Loads `self.block_ids[self.block_idx]` into `self.rows`.
    /// Returns `false` if there is no such block.
    fn load_current_block(&mut self) -> bool {
        if self.block_idx >= self.block_ids.len() {
            return false;
        }
        let bid = self.block_ids[self.block_idx];
        self.rows = self
            .pool
            .borrow_mut()
            .with_block(bid, "anon", |data| parse_block(data, &self.column_specs))
            .expect("RunReader: read_block failed")
            .expect("RunReader: parse_block failed");
        self.row_idx = 0;
        true
    }

    /// Returns the next row, or `None` when the run is exhausted.
    fn next_row(&mut self) -> Option<Row> {
        loop {
            if self.row_idx < self.rows.len() {
                let row = std::mem::take(&mut self.rows[self.row_idx]);
                self.row_idx += 1;
                return Some(row);
            }
            self.block_idx += 1;
            if !self.load_current_block() {
                return None;
            }
        }
    }

    /// Rewinds to the beginning of the run.
    fn reset(&mut self) {
        self.block_idx = 0;
        self.rows.clear();
        self.row_idx = 0;
        self.load_current_block();
    }
}

// =========================================================================
// MergeState — k-way merge over multiple RunReaders
// =========================================================================

struct MergeState {
    readers: Vec<RunReader>,
    /// `fronts[i]` is the next row from reader `i`, or `None` if exhausted.
    fronts: Vec<Option<Row>>,
    indices_and_dirs: Vec<(usize, bool)>,
}

impl MergeState {
    fn new(mut readers: Vec<RunReader>, indices_and_dirs: Vec<(usize, bool)>) -> Self {
        let fronts: Vec<Option<Row>> = readers.iter_mut().map(|r| r.next_row()).collect();
        Self {
            readers,
            fronts,
            indices_and_dirs,
        }
    }

    /// Pops the minimum row across all readers (linear scan — fine for
    /// fan-in ≤ MERGE_ORDER).  Returns `None` when every reader is done.
    fn next_row(&mut self) -> Option<Row> {
        // Find the index of the reader whose front row is smallest.
        let mut min_i: Option<usize> = None;
        for i in 0..self.fronts.len() {
            if self.fronts[i].is_none() {
                continue;
            }
            match min_i {
                None => min_i = Some(i),
                Some(cur) => {
                    let ord = cmp_rows(
                        self.fronts[i].as_ref().unwrap(),
                        self.fronts[cur].as_ref().unwrap(),
                        &self.indices_and_dirs,
                    );
                    if ord == std::cmp::Ordering::Less {
                        min_i = Some(i);
                    }
                }
            }
        }
        let i = min_i?;
        let row = self.fronts[i].take().unwrap();
        self.fronts[i] = self.readers[i].next_row();
        Some(row)
    }
}

// =========================================================================
// SortOperator
// =========================================================================

pub struct SortOperator {
    schema: Schema,
    pool: Rc<RefCell<BufferPool>>,
    column_specs: Vec<ColumnSpec>,
    indices_and_dirs: Vec<(usize, bool)>,
    child_block_upper_bound: Option<u64>,
    batch_size: usize,
    state: SortState,

    // --- SortedInMemory ---
    sorted_rows: Vec<Row>,
    read_idx: usize,

    // --- FinalMerge ---
    merge_state: Option<MergeState>,
    /// Block IDs of each final-merge run, kept for `reset()`.
    final_run_block_ids: Vec<Vec<u64>>,
}

impl SortOperator {
    pub fn new(
        mut child: Box<dyn Operator>,
        sort_specs: &[SortSpec],
        batch_size: usize,
        pool: Rc<RefCell<BufferPool>>,
        memory_budget: usize,
    ) -> Self {
        let schema = child.schema().clone();
        let child_block_upper_bound = child.block_upper_bound();

        let column_specs = clone_column_specs_from_schema(&schema);

        let indices_and_dirs: Vec<(usize, bool)> = sort_specs
            .iter()
            .map(|s| (schema.column_index(&s.column_name), s.ascending))
            .collect();

        // ---- Phase A+B: ingest all child rows ----
        let mut rows: Vec<Row> = Vec::new();
        let mut mem_used: usize = 0;
        let mut runs: Vec<Run> = Vec::new();

        loop {
            let batch = child.next_batch();
            if batch.is_empty() {
                break;
            }
            for row in batch {
                mem_used += estimate_row_memory(&row);
                rows.push(row);

                if mem_used >= memory_budget {
                    // Sort and spill to disk as a new run.
                    sort_rows(&mut rows, &indices_and_dirs);
                    runs.push(write_run(&rows, &pool));
                    rows.clear();
                    mem_used = 0;
                }
            }
        }

        // ---- Phase E: finish ----

        if runs.is_empty() {
            // Everything fit in memory.
            sort_rows(&mut rows, &indices_and_dirs);
            return Self {
                schema,
                pool,
                column_specs,
                indices_and_dirs,
                child_block_upper_bound,
                batch_size,
                state: SortState::SortedInMemory,
                sorted_rows: rows,
                read_idx: 0,
                merge_state: None,
                final_run_block_ids: Vec::new(),
            };
        }

        // Flush leftover rows as the last run.
        if !rows.is_empty() {
            sort_rows(&mut rows, &indices_and_dirs);
            runs.push(write_run(&rows, &pool));
        }
        drop(rows); // free heap early

        // ---- Multi-pass merge until ≤ MERGE_ORDER runs remain ----
        while runs.len() > MERGE_ORDER {
            let mut new_runs = Vec::new();
            let old_runs = std::mem::take(&mut runs);
            let mut rest: Vec<Run> = old_runs.into_iter().collect();
            while !rest.is_empty() {
                let take = MERGE_ORDER.min(rest.len());
                let chunk: Vec<Run> = rest.drain(..take).collect();
                new_runs.push(merge_runs_to_run(
                    chunk,
                    &pool,
                    &column_specs,
                    &indices_and_dirs,
                ));
            }
            runs = new_runs;
        }

        // ---- Set up final streaming merge ----
        let final_run_block_ids: Vec<Vec<u64>> = runs.iter().map(|r| r.block_ids.clone()).collect();

        let readers: Vec<RunReader> = runs
            .into_iter()
            .map(|r| {
                RunReader::new(
                    Rc::clone(&pool),
                    clone_column_specs(&column_specs),
                    r.block_ids,
                )
            })
            .collect();

        let merge_state = MergeState::new(readers, indices_and_dirs.clone());

        Self {
            schema,
            pool,
            column_specs,
            indices_and_dirs,
            child_block_upper_bound,
            batch_size,
            state: SortState::FinalMerge,
            sorted_rows: Vec::new(),
            read_idx: 0,
            merge_state: Some(merge_state),
            final_run_block_ids,
        }
    }
}

impl Operator for SortOperator {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn next_batch(&mut self) -> Vec<Row> {
        match self.state {
            SortState::SortedInMemory => {
                let end = (self.read_idx + self.batch_size).min(self.sorted_rows.len());
                let batch: Vec<Row> = self.sorted_rows[self.read_idx..end]
                    .iter()
                    .cloned()
                    .collect();
                self.read_idx = end;
                batch
            }
            SortState::FinalMerge => {
                let merge = self.merge_state.as_mut().unwrap();
                let mut batch = Vec::with_capacity(self.batch_size);
                while batch.len() < self.batch_size {
                    match merge.next_row() {
                        Some(row) => batch.push(row),
                        None => break,
                    }
                }
                batch
            }
        }
    }

    fn reset(&mut self) {
        match self.state {
            SortState::SortedInMemory => {
                self.read_idx = 0;
            }
            SortState::FinalMerge => {
                // Recreate readers and merge state from the stored block IDs.
                let readers: Vec<RunReader> = self
                    .final_run_block_ids
                    .iter()
                    .map(|bids| {
                        RunReader::new(
                            Rc::clone(&self.pool),
                            clone_column_specs(&self.column_specs),
                            bids.clone(),
                        )
                    })
                    .collect();
                self.merge_state = Some(MergeState::new(readers, self.indices_and_dirs.clone()));
            }
        }
    }

    fn block_upper_bound(&self) -> Option<u64> {
        self.child_block_upper_bound
    }
}

// =========================================================================
// Free functions
// =========================================================================

/// Multi-key row comparator used by both in-memory sort and k-way merge.
fn cmp_rows(a: &Row, b: &Row, indices_and_dirs: &[(usize, bool)]) -> std::cmp::Ordering {
    for &(idx, asc) in indices_and_dirs {
        let ord = a[idx]
            .partial_cmp(&b[idx])
            .unwrap_or(std::cmp::Ordering::Equal);
        if ord != std::cmp::Ordering::Equal {
            return if asc { ord } else { ord.reverse() };
        }
    }
    std::cmp::Ordering::Equal
}

/// In-place sort of a row buffer.
fn sort_rows(rows: &mut [Row], indices_and_dirs: &[(usize, bool)]) {
    rows.sort_unstable_by(|a, b| cmp_rows(a, b, indices_and_dirs));
}

/// Rough estimate of in-memory size of one row (Vec overhead + enum
/// discriminant per element + heap-allocated string bytes).
pub(crate) fn estimate_row_memory(row: &[Data]) -> usize {
    // Vec<Data> header: ptr + len + cap = 24 bytes
    // Each Data enum slot: size_of::<Data>() (dominated by String variant)
    // Plus actual heap bytes for any String values.
    let base = 24 + row.len() * std::mem::size_of::<Data>();
    let heap: usize = row
        .iter()
        .map(|d| match d {
            Data::String(s) => s.len(),
            _ => 0,
        })
        .sum();
    base + heap
}

// =========================================================================
// BatchRunWriter — batches encoded blocks and flushes to disk N-at-a-time.
// =========================================================================

/// Accumulates encoded 4 KB blocks and issues a single `write_anon_run` IPC
/// call per batch, reducing disk IPC round-trips by WRITE_BATCH_BLOCKS×.
pub(crate) struct BatchRunWriter {
    pool: Rc<RefCell<BufferPool>>,
    block_size: usize,
    batch_buf: Vec<u8>,   // WRITE_BATCH_BLOCKS * block_size bytes
    n_in_batch: usize,
    pub block_ids: Vec<u64>,
}

impl BatchRunWriter {
    pub(crate) fn new(pool: Rc<RefCell<BufferPool>>) -> Self {
        let block_size = pool.borrow().get_block_size();
        Self {
            pool,
            block_size,
            batch_buf: vec![0u8; block_size * WRITE_BATCH_BLOCKS],
            n_in_batch: 0,
            block_ids: Vec::new(),
        }
    }

    /// Returns a mutable slice for the next available block slot in the batch.
    pub(crate) fn next_block_buf(&mut self) -> &mut [u8] {
        let start = self.n_in_batch * self.block_size;
        &mut self.batch_buf[start..start + self.block_size]
    }

    /// Commits the current block and flushes if the batch is full.
    pub(crate) fn commit_block(&mut self) {
        self.n_in_batch += 1;
        if self.n_in_batch == WRITE_BATCH_BLOCKS {
            self.flush_batch();
        }
    }

    /// Flushes any accumulated blocks to disk (including partial last batch).
    pub(crate) fn flush(&mut self) {
        self.flush_batch();
    }

    fn flush_batch(&mut self) {
        if self.n_in_batch == 0 {
            return;
        }
        let data = &self.batch_buf[..self.n_in_batch * self.block_size];
        let start_id = self.pool.borrow_mut()
            .write_anon_run(data)
            .expect("BatchRunWriter: write_anon_run failed");
        for i in 0..self.n_in_batch as u64 {
            self.block_ids.push(start_id + i);
        }
        self.n_in_batch = 0;
    }
}

/// Serialises sorted rows into a chain of anonymous scratch blocks,
/// using batched disk writes (WRITE_BATCH_BLOCKS blocks per IPC call).
fn write_run(rows: &[Row], pool: &Rc<RefCell<BufferPool>>) -> Run {
    let mut writer = BatchRunWriter::new(Rc::clone(pool));
    let mut offset = 0;

    while offset < rows.len() {
        let written = encode_rows_to_block(&rows[offset..], writer.next_block_buf());
        assert!(written > 0, "SortOperator: row too large for a single block");
        offset += written;
        writer.commit_block();
    }
    writer.flush();

    Run { block_ids: writer.block_ids }
}

/// Merges several runs into a single new run on disk, then frees the
/// input runs' scratch blocks.
fn merge_runs_to_run(
    input_runs: Vec<Run>,
    pool: &Rc<RefCell<BufferPool>>,
    column_specs: &[ColumnSpec],
    indices_and_dirs: &[(usize, bool)],
) -> Run {
    let readers: Vec<RunReader> = input_runs
        .iter()
        .map(|r| {
            RunReader::new(
                Rc::clone(pool),
                clone_column_specs(column_specs),
                r.block_ids.clone(),
            )
        })
        .collect();
    let mut merge = MergeState::new(readers, indices_and_dirs.to_vec());
    let block_size = pool.borrow().get_block_size();
    let max_data = block_size - 2;
    let mut writer = BatchRunWriter::new(Rc::clone(pool));
    let mut pending: Vec<Row> = Vec::new();
    let mut pending_bytes: usize = 0;

    while let Some(row) = merge.next_row() {
        pending_bytes += row_byte_size(&row);
        pending.push(row);

        if pending_bytes >= max_data {
            loop {
                let written = encode_rows_to_block(&pending, writer.next_block_buf());
                if written == 0 || written == pending.len() {
                    break;
                }
                pending_bytes -= pending[..written].iter().map(|r| row_byte_size(r)).sum::<usize>();
                pending.drain(..written);
                writer.commit_block();
            }
        }
    }

    // Flush remaining rows (last partial block).
    while !pending.is_empty() {
        let written = encode_rows_to_block(&pending, writer.next_block_buf());
        assert!(written > 0, "SortOperator: row too large for block");
        pending.drain(..written);
        writer.commit_block();
    }
    writer.flush();

    // Drop merge state so RunReaders release their Rc<pool> clones.
    drop(merge);

    // Recycle input runs' scratch blocks.
    for run in &input_runs {
        for &bid in &run.block_ids {
            let _ = pool.borrow_mut().free_anon_block(bid);
        }
    }

    Run { block_ids: writer.block_ids }
}

// =========================================================================
// ColumnSpec helpers (ColumnSpec doesn't derive Clone)
// =========================================================================

/// Builds `Vec<ColumnSpec>` from a `Schema`, stripping stats.
pub(crate) fn clone_column_specs_from_schema(schema: &Schema) -> Vec<ColumnSpec> {
    schema
        .columns
        .iter()
        .map(|(name, dtype)| ColumnSpec {
            column_name: name.clone(),
            data_type: dtype.clone(),
            stats: None,
        })
        .collect()
}

/// Deep-copies a `Vec<ColumnSpec>` (without stats).
pub(crate) fn clone_column_specs(specs: &[ColumnSpec]) -> Vec<ColumnSpec> {
    specs
        .iter()
        .map(|c| ColumnSpec {
            column_name: c.column_name.clone(),
            data_type: c.data_type.clone(),
            stats: None,
        })
        .collect()
}
