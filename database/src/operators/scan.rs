//! Scan operator — reads all rows of one table from disk via the buffer pool.
//!
//! Rows are yielded in configurable batches.  Only one block's worth of parsed
//! rows lives in memory at any time (aside from the output batch), keeping the
//! memory footprint low regardless of table size.
//!
//! When constructed with `new_with_hints`, the scan uses per-column
//! statistics (`RangeStat`, `IsPhysicallyOrdered`) to narrow the block
//! window it iterates over:
//!   * Disjoint range check (`RangeStat` vs filter literal) → prunes the
//!     whole table to zero blocks.
//!   * Binary search on a physically-ordered column under a range filter →
//!     narrows `[start_block, end_block)` by reading O(log n) boundary
//!     blocks (which the buffer pool then caches for the actual scan).

use std::cell::RefCell;
use std::cmp::Ordering;
use std::rc::Rc;

use anyhow::Result;
use common::query::{ComparisionOperator, ComparisionValue, Predicate};
use common::{Data, DataType};
use db_config::statistics::ColumnStat;
use db_config::table::{ColumnSpec, TableSpec};

use crate::block_parser::parse_block;
use crate::buffer_pool::BufferPool;
use crate::executor::Operator;
use crate::types::{Row, Schema};

/// Number of contiguous blocks to prefetch in a single disk command.
const PREFETCH_WINDOW: u64 = 16;

// ---------------------------------------------------------------------------
// ScanOperator
// ---------------------------------------------------------------------------

pub struct ScanOperator {
    schema: Schema,
    pool: Rc<RefCell<BufferPool>>,
    column_specs: Vec<ColumnSpec>,
    file_id: String,
    file_start_block: u64,

    /// First block idx (inclusive) to scan; may be narrowed by stats.
    start_block_idx: u64,
    /// One-past-last block idx (exclusive) to scan.
    end_block_idx: u64,

    current_block_idx: u64,
    rows_in_block: Vec<Row>,
    row_idx: usize,
    batch_size: usize,
}

impl ScanOperator {
    /// Constructs a `ScanOperator` with no filter hints (scans the whole file).
    pub fn new(
        pool: Rc<RefCell<BufferPool>>,
        table: &TableSpec,
        batch_size: usize,
    ) -> Result<Self> {
        Self::new_with_hints(pool, table, batch_size, &[])
    }

    /// Constructs a `ScanOperator`, using `filter_hints` to narrow the block
    /// window via column stats.  Predicates that don't reduce the window are
    /// ignored (the caller still evaluates them via a `FilterOperator`).
    pub fn new_with_hints(
        pool: Rc<RefCell<BufferPool>>,
        table: &TableSpec,
        batch_size: usize,
        filter_hints: &[Predicate],
    ) -> Result<Self> {
        let file_start_block = pool.borrow_mut().get_file_start_block(&table.file_id)?;
        let file_num_blocks = pool.borrow_mut().get_file_num_blocks(&table.file_id)?;
        let schema = Schema::from_column_specs(&table.column_specs);

        // Stats-stripped column_specs: parse_block only needs name + type.
        let stripped_specs: Vec<ColumnSpec> = table
            .column_specs
            .iter()
            .map(|c| ColumnSpec {
                column_name: c.column_name.clone(),
                data_type: c.data_type.clone(),
                stats: None,
            })
            .collect();

        let (start_block_idx, end_block_idx) = narrow_block_window(
            &pool,
            &table.file_id,
            file_start_block,
            file_num_blocks,
            &table.column_specs,
            &stripped_specs,
            filter_hints,
        );

        Ok(Self {
            schema,
            pool,
            column_specs: stripped_specs,
            file_id: table.file_id.clone(),
            file_start_block,
            start_block_idx,
            end_block_idx,
            current_block_idx: start_block_idx,
            rows_in_block: Vec::new(),
            row_idx: 0,
            batch_size,
        })
    }

    /// Fetches and parses the next block, populating `rows_in_block`.
    /// Returns `false` if there are no more blocks in the narrowed window.
    fn load_next_block(&mut self) -> bool {
        if self.current_block_idx >= self.end_block_idx {
            return false;
        }

        // At the start of each PREFETCH_WINDOW, batch-read the next window of
        // blocks in a single disk command so subsequent reads are cache hits.
        if self.current_block_idx % PREFETCH_WINDOW == 0 {
            let prefetch_start = self.file_start_block + self.current_block_idx;
            let remaining = self.end_block_idx - self.current_block_idx;
            let count = PREFETCH_WINDOW.min(remaining) as usize;
            let _ = self
                .pool
                .borrow_mut()
                .prefetch_sequential_blocks(prefetch_start, count, &self.file_id);
        }

        let block_id = self.file_start_block + self.current_block_idx;
        self.current_block_idx += 1;

        self.rows_in_block = self
            .pool
            .borrow_mut()
            .with_block(block_id, &self.file_id, |data| {
                parse_block(data, &self.column_specs)
            })
            .expect("ScanOperator: failed to read block from disk")
            .expect("ScanOperator: failed to parse block");
        self.row_idx = 0;
        true
    }
}

impl Operator for ScanOperator {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn next_batch(&mut self) -> Vec<Row> {
        let mut batch = Vec::with_capacity(self.batch_size);
        while batch.len() < self.batch_size {
            if self.row_idx < self.rows_in_block.len() {
                batch.push(std::mem::take(&mut self.rows_in_block[self.row_idx]));
                self.row_idx += 1;
            } else if !self.load_next_block() {
                break;
            }
        }
        batch
    }

    fn reset(&mut self) {
        self.current_block_idx = self.start_block_idx;
        self.rows_in_block.clear();
        self.row_idx = 0;
    }

    fn block_upper_bound(&self) -> Option<u64> {
        Some(self.end_block_idx - self.start_block_idx)
    }
}

// ---------------------------------------------------------------------------
// Stats-based block window narrowing
// ---------------------------------------------------------------------------

/// Binary-search cost guard: below this many total blocks, we don't pay for
/// the log(N) boundary reads (but cheap disjoint-range checks still run).
const MIN_BLOCKS_FOR_BINARY_SEARCH: u64 = 4;

/// Returns `(start, end)` block indices (both relative to file_start_block)
/// that the scan should iterate.  If the filter proves the result is empty,
/// returns `(0, 0)`.
fn narrow_block_window(
    pool: &Rc<RefCell<BufferPool>>,
    file_id: &str,
    file_start_block: u64,
    file_num_blocks: u64,
    column_specs_with_stats: &[ColumnSpec],
    stripped_specs: &[ColumnSpec],
    filter_hints: &[Predicate],
) -> (u64, u64) {
    let mut start = 0u64;
    let mut end = file_num_blocks;
    let allow_binary_search = file_num_blocks >= MIN_BLOCKS_FOR_BINARY_SEARCH;

    for pred in filter_hints {
        let (col_idx, col_spec) = match column_specs_with_stats
            .iter()
            .enumerate()
            .find(|(_, c)| c.column_name == pred.column_name)
        {
            Some(x) => x,
            None => continue,
        };
        let stats = match &col_spec.stats {
            Some(s) => s.as_slice(),
            None => continue,
        };

        let literal = match comparison_value_to_data(&pred.value, &col_spec.data_type) {
            Some(d) => d,
            None => continue, // column-to-column ref or type mismatch
        };

        // 1) File-level disjoint range check (cheap, no I/O).
        for s in stats {
            if let ColumnStat::RangeStat(r) = s {
                if range_filter_is_disjoint(&pred.operator, &literal, &r.lower_bound, &r.upper_bound) {
                    return (0, 0);
                }
            }
        }

        // 2) Binary search for physically-ordered columns with a range op.
        let ordered = stats
            .iter()
            .any(|s| matches!(s, ColumnStat::IsPhysicallyOrdered));
        if ordered && allow_binary_search && is_supported_range_op(&pred.operator) {
            let (ns, ne) = binary_search_block_range(
                pool,
                file_id,
                file_start_block,
                start,
                end,
                col_idx,
                stripped_specs,
                &pred.operator,
                &literal,
            );
            if ns > start {
                start = ns;
            }
            if ne < end {
                end = ne;
            }
            if start >= end {
                return (start, start);
            }
        }
    }

    (start, end)
}

fn comparison_value_to_data(v: &ComparisionValue, dt: &DataType) -> Option<Data> {
    match (v, dt) {
        (ComparisionValue::I32(x), DataType::Int32) => Some(Data::Int32(*x)),
        (ComparisionValue::I64(x), DataType::Int64) => Some(Data::Int64(*x)),
        (ComparisionValue::F32(x), DataType::Float32) => Some(Data::Float32(*x)),
        (ComparisionValue::F64(x), DataType::Float64) => Some(Data::Float64(*x)),
        (ComparisionValue::String(x), DataType::String) => Some(Data::String(x.clone())),
        _ => None,
    }
}

fn is_supported_range_op(op: &ComparisionOperator) -> bool {
    matches!(
        op,
        ComparisionOperator::EQ
            | ComparisionOperator::GT
            | ComparisionOperator::GTE
            | ComparisionOperator::LT
            | ComparisionOperator::LTE
    )
}

/// Returns `true` iff the filter `col <op> lit` cannot be satisfied by any
/// value in `[lo, hi]` (i.e. the file-level RangeStat interval).
fn range_filter_is_disjoint(
    op: &ComparisionOperator,
    lit: &Data,
    lo: &Data,
    hi: &Data,
) -> bool {
    use ComparisionOperator::*;
    let cmp_lo = lit.partial_cmp(lo);
    let cmp_hi = lit.partial_cmp(hi);
    match op {
        EQ => matches!(cmp_lo, Some(Ordering::Less)) || matches!(cmp_hi, Some(Ordering::Greater)),
        GT => matches!(cmp_hi, Some(Ordering::Greater | Ordering::Equal)),
        GTE => matches!(cmp_hi, Some(Ordering::Greater)),
        LT => matches!(cmp_lo, Some(Ordering::Less | Ordering::Equal)),
        LTE => matches!(cmp_lo, Some(Ordering::Less)),
        NE => false, // single-value ranges would need exact-match check; skip
    }
}

/// Binary-searches boundary blocks to narrow `[lo, hi)` under a range
/// predicate on a physically-ordered column.
fn binary_search_block_range(
    pool: &Rc<RefCell<BufferPool>>,
    file_id: &str,
    file_start_block: u64,
    lo: u64,
    hi: u64,
    col_idx: usize,
    specs: &[ColumnSpec],
    op: &ComparisionOperator,
    lit: &Data,
) -> (u64, u64) {
    use ComparisionOperator::*;

    // Helpers: read first / last value of column `col_idx` in block idx `i`.
    // Return None if the block can't be read/parsed (defaults are chosen
    // below to avoid incorrect skipping).
    let read_first = |i: u64| -> Option<Data> {
        let block_id = file_start_block + i;
        let rows = pool.borrow_mut().with_block(block_id, file_id, |data| parse_block(data, specs)).ok()?.ok()?;
        rows.first().and_then(|r| r.get(col_idx).cloned())
    };
    let read_last = |i: u64| -> Option<Data> {
        let block_id = file_start_block + i;
        let rows = pool.borrow_mut().with_block(block_id, file_id, |data| parse_block(data, specs)).ok()?.ok()?;
        rows.last().and_then(|r| r.get(col_idx).cloned())
    };

    // Lower-boundary candidate: smallest i in [lo, hi) whose *last* row
    // satisfies the lower-side condition.  For EQ/GTE/GT: the block's max
    // must reach or exceed `lit`; earlier blocks are entirely below.
    let new_start = match op {
        EQ | GTE => partition_point(lo, hi, |i| {
            match read_last(i).and_then(|v| v.partial_cmp(lit)) {
                Some(Ordering::Less) => false, // last < lit → block entirely below; skip
                Some(_) | None => true,        // last >= lit or unknown → keep
            }
        }),
        GT => partition_point(lo, hi, |i| {
            match read_last(i).and_then(|v| v.partial_cmp(lit)) {
                Some(Ordering::Greater) => true, // last > lit → keep
                Some(_) | None => false,
            }
            // Note: Some(_) covers Less and Equal; we want strictly greater.
        }),
        _ => lo,
    };

    // Upper-boundary candidate: smallest i in [new_start, hi) whose *first*
    // row falls past the filter's upper bound.  For EQ/LTE: first > lit.
    // For LT: first >= lit.
    let new_end = match op {
        EQ | LTE => partition_point(new_start, hi, |i| {
            match read_first(i).and_then(|v| v.partial_cmp(lit)) {
                Some(Ordering::Greater) => true,
                Some(_) | None => false,
            }
        }),
        LT => partition_point(new_start, hi, |i| {
            match read_first(i).and_then(|v| v.partial_cmp(lit)) {
                Some(Ordering::Greater | Ordering::Equal) => true,
                Some(_) | None => false,
            }
        }),
        _ => hi,
    };

    (new_start, new_end)
}

/// Rust-std–style partition point: returns the smallest `i` in `[lo, hi)`
/// for which `pred(i)` is `true`, or `hi` if no such `i` exists.  Requires
/// the predicate to be monotonic: once true, stays true.
fn partition_point<F: FnMut(u64) -> bool>(mut lo: u64, mut hi: u64, mut pred: F) -> u64 {
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(mid) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}
