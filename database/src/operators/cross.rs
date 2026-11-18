//! Cross (Cartesian product) operator — predicate-free Block Nested Loop Join.
//!
//! The right relation is materialized once into anonymous scratch blocks via the
//! buffer pool.  The left relation is streamed in memory-bounded chunks.  For
//! each left chunk every right block is scanned and all (left_row, right_row)
//! pairs are emitted.
//!
//! Iteration order (outermost → innermost):
//!   left_chunk → right_block → left_row → right_row
//!
//! Memory footprint is bounded: one left chunk (≤ `memory_budget`) + one parsed
//! right block + the output batch.  Everything else lives in buffer-pool frames.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

use db_config::table::ColumnSpec;

use crate::block_parser::{encode_rows_to_block, parse_block};
use crate::buffer_pool::BufferPool;
use crate::executor::Operator;
use crate::operators::sort::{BatchRunWriter, clone_column_specs_from_schema, estimate_row_memory};
use crate::types::{Row, Schema};

// ---------------------------------------------------------------------------
// CrossOperator
// ---------------------------------------------------------------------------

/// Right relations up to this byte estimate are kept entirely in memory,
/// eliminating all scratch-block I/O for the right side.
const RIGHT_MEMORY_THRESHOLD: usize = 4 * 1024 * 1024; // 4 MB

pub struct CrossOperator {
    schema: Schema,
    left: Box<dyn Operator>,
    pool: Rc<RefCell<BufferPool>>,

    /// Scratch block IDs holding the materialized right relation (on-disk path).
    right_block_ids: Vec<u64>,
    /// Column specs needed by `parse_block` to decode right scratch blocks.
    right_column_specs: Vec<ColumnSpec>,

    /// All right rows held in memory (in-memory path, avoids scratch I/O).
    right_rows_all: Vec<Row>,
    /// `true` when the right relation fits in memory (`right_rows_all` is used).
    right_in_memory: bool,
    /// Current position in `right_rows_all` (in-memory iteration).
    right_mem_idx: usize,

    /// Current chunk of left rows (bounded by `memory_budget`).
    left_chunk: Vec<Row>,
    /// Rows left over from a partially consumed left-child batch.
    left_overflow: VecDeque<Row>,
    left_exhausted: bool,
    memory_budget: usize,

    /// Index of the current right scratch block (on-disk path).
    right_block_idx: usize,
    /// Parsed rows from the current right block (on-disk path).
    right_rows: Vec<Row>,

    /// Position within the (left_chunk × right_block) combination.
    left_idx: usize,
    right_row_idx: usize,

    batch_size: usize,
    done: bool,
}

impl CrossOperator {
    pub fn new(
        left: Box<dyn Operator>,
        mut right: Box<dyn Operator>,
        batch_size: usize,
        pool: Rc<RefCell<BufferPool>>,
        memory_budget: usize,
    ) -> Self {
        // Combined schema: left columns followed by right columns.
        let left_schema = left.schema().clone();
        let right_schema = right.schema().clone();
        let mut combined = left_schema.columns.clone();
        combined.extend(right_schema.columns.iter().cloned());
        let schema = Schema::new(combined);

        let right_column_specs = clone_column_specs_from_schema(&right_schema);

        // Try to hold the right relation in memory; fall back to scratch blocks
        // only if it exceeds RIGHT_MEMORY_THRESHOLD.
        let (right_rows_all, right_block_ids) =
            materialize_right(&mut *right, &pool, memory_budget);
        let right_in_memory = right_block_ids.is_empty();
        let done = right_rows_all.is_empty() && right_block_ids.is_empty();

        Self {
            schema,
            left,
            pool,
            right_block_ids,
            right_column_specs,
            right_rows_all,
            right_in_memory,
            right_mem_idx: 0,
            left_chunk: Vec::new(),
            left_overflow: VecDeque::new(),
            left_exhausted: false,
            memory_budget,
            right_block_idx: 0,
            right_rows: Vec::new(),
            left_idx: 0,
            right_row_idx: 0,
            batch_size,
            done,
        }
    }

    /// Pulls rows from the left child until the memory budget is reached
    /// or the child is exhausted.
    fn load_left_chunk(&mut self) {
        self.left_chunk.clear();
        let mut mem = 0usize;

        // Consume any overflow rows saved from the previous call first.
        while let Some(row) = self.left_overflow.pop_front() {
            mem += estimate_row_memory(&row);
            self.left_chunk.push(row);
            if mem >= self.memory_budget {
                return;
            }
        }

        while !self.left_exhausted {
            let batch = self.left.next_batch();
            if batch.is_empty() {
                self.left_exhausted = true;
                break;
            }
            let mut iter = batch.into_iter();
            while let Some(row) = iter.next() {
                mem += estimate_row_memory(&row);
                self.left_chunk.push(row);
                if mem >= self.memory_budget {
                    // Preserve unconsumed rows from this batch so they are
                    // processed in the next left chunk.
                    self.left_overflow.extend(iter);
                    return;
                }
            }
        }
    }

    /// Parses the right scratch block at `self.right_block_idx`.
    /// Returns `false` when there are no more right blocks.
    fn load_right_block(&mut self) -> bool {
        if self.right_block_idx >= self.right_block_ids.len() {
            return false;
        }
        let bid = self.right_block_ids[self.right_block_idx];
        let data = self
            .pool
            .borrow_mut()
            .read_block(bid, "anon")
            .expect("CrossOperator: read_block failed");
        self.right_rows = parse_block(&data, &self.right_column_specs)
            .expect("CrossOperator: parse_block failed");
        self.right_row_idx = 0;
        true
    }
}

impl CrossOperator {
    /// Fast path: iterates left_chunk × right_rows_all without any block I/O.
    fn next_batch_in_memory(&mut self) -> Vec<Row> {
        let mut batch = Vec::with_capacity(self.batch_size);

        while batch.len() < self.batch_size {
            if self.left_chunk.is_empty() {
                self.load_left_chunk();
                if self.left_chunk.is_empty() {
                    self.done = true;
                    break;
                }
                self.left_idx = 0;
                self.right_mem_idx = 0;
            }

            batch.push(combine_rows(
                &self.left_chunk[self.left_idx],
                &self.right_rows_all[self.right_mem_idx],
            ));

            self.right_mem_idx += 1;
            if self.right_mem_idx >= self.right_rows_all.len() {
                self.left_idx += 1;
                self.right_mem_idx = 0;
                if self.left_idx >= self.left_chunk.len() {
                    self.left_chunk.clear();
                }
            }
        }

        batch
    }
}

impl Operator for CrossOperator {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Returns the next batch of combined (left || right) rows.
    ///
    /// Uses the in-memory fast path when the right relation fits in memory,
    /// otherwise standard BNLJ over scratch blocks.
    fn next_batch(&mut self) -> Vec<Row> {
        if self.done {
            return Vec::new();
        }

        if self.right_in_memory {
            return self.next_batch_in_memory();
        }

        let mut batch = Vec::with_capacity(self.batch_size);

        while batch.len() < self.batch_size {
            // Ensure we have a non-empty left chunk with a loaded right block.
            if self.left_chunk.is_empty() {
                self.load_left_chunk();
                if self.left_chunk.is_empty() {
                    self.done = true;
                    break;
                }
                self.right_block_idx = 0;
                self.left_idx = 0;
                if !self.load_right_block() {
                    self.done = true;
                    break;
                }
            }

            // Emit one combined row.
            let combined = combine_rows(
                &self.left_chunk[self.left_idx],
                &self.right_rows[self.right_row_idx],
            );
            batch.push(combined);

            // Advance: right_row → left_row → right_block → left_chunk
            self.right_row_idx += 1;
            if self.right_row_idx >= self.right_rows.len() {
                self.left_idx += 1;
                self.right_row_idx = 0;

                if self.left_idx >= self.left_chunk.len() {
                    self.right_block_idx += 1;
                    self.left_idx = 0;

                    if self.right_block_idx >= self.right_block_ids.len() {
                        // All right blocks exhausted for this left chunk.
                        self.left_chunk.clear();
                    } else {
                        self.load_right_block();
                    }
                }
            }
        }

        batch
    }

    fn reset(&mut self) {
        self.left.reset();
        self.left_exhausted = false;
        self.left_chunk.clear();
        self.left_overflow.clear();
        self.right_block_idx = 0;
        self.right_rows.clear();
        self.right_row_idx = 0;
        self.left_idx = 0;
        self.right_mem_idx = 0;
        self.done = self.right_rows_all.is_empty() && self.right_block_ids.is_empty();
    }

    fn block_upper_bound(&self) -> Option<u64> {
        let l = self.left.block_upper_bound()?;
        let r = if self.right_in_memory {
            0
        } else {
            self.right_block_ids.len() as u64
        };
        Some(l.saturating_add(r))
    }
}

impl Drop for CrossOperator {
    fn drop(&mut self) {
        for &bid in &self.right_block_ids {
            let _ = self.pool.borrow_mut().free_anon_block(bid);
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Concatenates a left row and a right row into a single combined row.
fn combine_rows(left: &Row, right: &Row) -> Row {
    let mut out = Vec::with_capacity(left.len() + right.len());
    out.extend(left.iter().cloned());
    out.extend(right.iter().cloned());
    out
}

/// Drains the right child into memory if it fits within the threshold, or
/// into anonymous scratch blocks otherwise.
///
/// Returns `(in_memory_rows, scratch_block_ids)` where exactly one is
/// non-empty (both empty only when the right relation itself is empty).
fn materialize_right(
    child: &mut dyn Operator,
    pool: &Rc<RefCell<BufferPool>>,
    memory_budget: usize,
) -> (Vec<Row>, Vec<u64>) {
    let threshold = RIGHT_MEMORY_THRESHOLD.max(memory_budget / 2);
    let mut all_rows: Vec<Row> = Vec::new();
    let mut mem_used = 0usize;
    let mut child_done = false;

    // Accumulate rows in memory until threshold exceeded or child exhausted.
    loop {
        let batch = child.next_batch();
        if batch.is_empty() {
            child_done = true;
            break;
        }
        for row in &batch {
            mem_used += estimate_row_memory(row);
        }
        all_rows.extend(batch);
        if mem_used > threshold {
            break;
        }
    }

    if child_done {
        // Entire right relation fits in memory — no scratch I/O needed.
        return (all_rows, Vec::new());
    }

    // Threshold exceeded: spill everything (already accumulated + remaining).
    let mut writer = BatchRunWriter::new(Rc::clone(pool));
    let mut pending = all_rows;

    loop {
        // Flush full blocks out of pending using batched writes.
        loop {
            let written = encode_rows_to_block(&pending, writer.next_block_buf());
            if written == 0 || written == pending.len() {
                break;
            }
            pending.drain(..written);
            writer.commit_block();
        }

        let batch = child.next_batch();
        if batch.is_empty() {
            break;
        }
        pending.extend(batch);
    }

    // Flush remaining rows (last partial block).
    while !pending.is_empty() {
        let written = encode_rows_to_block(&pending, writer.next_block_buf());
        assert!(written > 0, "CrossOperator: row too large for a single block");
        pending.drain(..written);
        writer.commit_block();
    }
    writer.flush();

    (Vec::new(), writer.block_ids)
}
