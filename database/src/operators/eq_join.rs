use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::rc::Rc;

use anyhow::{Result, bail};
use common::{Data, DataType};
use db_config::table::ColumnSpec;

use crate::block_parser::{encode_rows_to_block, parse_block, row_byte_size};
use crate::buffer_pool::BufferPool;
use crate::executor::Operator;
use crate::operators::sort::{
    clone_column_specs, clone_column_specs_from_schema, estimate_row_memory,
};
use crate::types::{Row, Schema};

#[derive(Default, Clone)]
struct PartitionMeta {
    block_ids: Vec<u64>,
    row_count: usize,
    approx_bytes: usize,
}

struct PartitionReader {
    pool: Rc<RefCell<BufferPool>>,
    column_specs: Vec<ColumnSpec>,
    block_ids: Vec<u64>,
    block_idx: usize,
    rows: Vec<Row>,
    row_idx: usize,
    stash: Option<Row>,
}

impl PartitionReader {
    fn new(
        pool: Rc<RefCell<BufferPool>>,
        column_specs: Vec<ColumnSpec>,
        block_ids: Vec<u64>,
    ) -> Self {
        Self {
            pool,
            column_specs,
            block_ids,
            block_idx: 0,
            rows: Vec::new(),
            row_idx: 0,
            stash: None,
        }
    }

    fn push_back(&mut self, row: Row) {
        self.stash = Some(row);
    }

    fn next_row(&mut self) -> Option<Row> {
        if let Some(row) = self.stash.take() {
            return Some(row);
        }

        loop {
            if self.row_idx < self.rows.len() {
                let row = std::mem::take(&mut self.rows[self.row_idx]);
                self.row_idx += 1;
                return Some(row);
            }

            if self.block_idx >= self.block_ids.len() {
                return None;
            }

            let block_id = self.block_ids[self.block_idx];
            self.block_idx += 1;
            let data = self
                .pool
                .borrow_mut()
                .read_block(block_id, "anon")
                .expect("EqJoin PartitionReader: read_block failed");
            self.rows = parse_block(&data, &self.column_specs)
                .expect("EqJoin PartitionReader: parse_block failed");
            self.row_idx = 0;
        }
    }
}

// ── One-pass in-memory hash join state ──────────────────────────────────────

struct OnePassState {
    build_is_left: bool,
    build_rows: Vec<Row>,
    hash_table: HashMap<Vec<u8>, Vec<usize>>,
    probe_key_indices: Vec<usize>,
    pending_probe_row: Option<Row>,
    pending_match_indices: Vec<usize>,
    pending_match_pos: usize,
    probe_batch: Vec<Row>,
    probe_idx: usize,
    probe_exhausted: bool,
}

impl OnePassState {
    fn next_joined_row(&mut self, probe_child: &mut dyn Operator) -> Option<Row> {
        loop {
            // Emit pending matches for current probe row.
            if let Some(ref probe_row) = self.pending_probe_row {
                if self.pending_match_pos < self.pending_match_indices.len() {
                    let idx = self.pending_match_indices[self.pending_match_pos];
                    self.pending_match_pos += 1;
                    let build_row = &self.build_rows[idx];
                    return Some(if self.build_is_left {
                        combine_rows(build_row, probe_row)
                    } else {
                        combine_rows(probe_row, build_row)
                    });
                }
                self.pending_probe_row = None;
                self.pending_match_indices.clear();
                self.pending_match_pos = 0;
            }

            // Advance through buffered probe rows.
            while self.probe_idx < self.probe_batch.len() {
                let row = std::mem::take(&mut self.probe_batch[self.probe_idx]);
                self.probe_idx += 1;

                let key = match encode_join_key(&row, &self.probe_key_indices) {
                    Some(k) => k,
                    None => continue,
                };

                if let Some(indices) = self.hash_table.get(&key) {
                    if !indices.is_empty() {
                        self.pending_probe_row = Some(row);
                        self.pending_match_indices = indices.clone();
                        self.pending_match_pos = 0;
                        break;
                    }
                }
            }

            if self.pending_probe_row.is_some() {
                continue;
            }

            // Pull next batch from probe child.
            if self.probe_exhausted {
                return None;
            }

            self.probe_batch = probe_child.next_batch();
            self.probe_idx = 0;

            if self.probe_batch.is_empty() {
                self.probe_exhausted = true;
                return None;
            }
        }
    }
}

// ── Grace hash-join probe cursor ────────────────────────────────────────────

struct ProbeCursor {
    pool: Rc<RefCell<BufferPool>>,
    build_is_left: bool,

    build_reader: PartitionReader,
    probe_specs: Vec<ColumnSpec>,
    probe_block_ids: Vec<u64>,

    build_key_indices: Vec<usize>,
    probe_key_indices: Vec<usize>,

    build_rows: Vec<Row>,
    hash_table: HashMap<Vec<u8>, Vec<usize>>,
    probe_reader: Option<PartitionReader>,

    pending_probe_row: Option<Row>,
    pending_match_indices: Vec<usize>,
    pending_match_pos: usize,

    soft_budget: usize,
    hard_budget: usize,
    trace: bool,
    partition_done: bool,
}

impl ProbeCursor {
    fn new(
        pool: Rc<RefCell<BufferPool>>,
        build_is_left: bool,
        build_meta: PartitionMeta,
        probe_meta: PartitionMeta,
        build_specs: Vec<ColumnSpec>,
        probe_specs: Vec<ColumnSpec>,
        build_key_indices: Vec<usize>,
        probe_key_indices: Vec<usize>,
        soft_budget: usize,
        hard_budget: usize,
        trace: bool,
    ) -> Self {
        Self {
            build_reader: PartitionReader::new(Rc::clone(&pool), build_specs, build_meta.block_ids),
            pool,
            build_is_left,
            probe_specs,
            probe_block_ids: probe_meta.block_ids,
            build_key_indices,
            probe_key_indices,
            build_rows: Vec::new(),
            hash_table: HashMap::new(),
            probe_reader: None,
            pending_probe_row: None,
            pending_match_indices: Vec::new(),
            pending_match_pos: 0,
            soft_budget,
            hard_budget,
            trace,
            partition_done: false,
        }
    }

    fn load_next_window(&mut self) -> bool {
        self.build_rows.clear();
        self.hash_table.clear();
        self.pending_probe_row = None;
        self.pending_match_indices.clear();
        self.pending_match_pos = 0;

        let mut mem_est: usize = 0;

        while let Some(row) = self.build_reader.next_row() {
            let key = match encode_join_key(&row, &self.build_key_indices) {
                Some(k) => k,
                None => continue,
            };

            let row_est = estimate_row_memory(&row)
                .saturating_add(key.len())
                .saturating_add(64);

            if !self.build_rows.is_empty() && mem_est.saturating_add(row_est) > self.hard_budget {
                self.build_reader.push_back(row);
                break;
            }

            let idx = self.build_rows.len();
            self.build_rows.push(row);
            self.hash_table.entry(key).or_default().push(idx);
            mem_est = mem_est.saturating_add(row_est);

            if mem_est >= self.soft_budget {
                break;
            }
        }

        if self.build_rows.is_empty() {
            return false;
        }

        if self.trace {
            eprintln!(
                "EqJoin: loaded build window rows={}, keys={}, mem_est={} bytes",
                self.build_rows.len(),
                self.hash_table.len(),
                mem_est
            );
        }

        self.probe_reader = Some(PartitionReader::new(
            Rc::clone(&self.pool),
            clone_column_specs(&self.probe_specs),
            self.probe_block_ids.clone(),
        ));

        true
    }

    fn next_joined_row(&mut self) -> Option<Row> {
        loop {
            if let Some(ref probe_row) = self.pending_probe_row {
                if self.pending_match_pos < self.pending_match_indices.len() {
                    let idx = self.pending_match_indices[self.pending_match_pos];
                    self.pending_match_pos += 1;
                    let build_row = &self.build_rows[idx];
                    return Some(if self.build_is_left {
                        combine_rows(build_row, probe_row)
                    } else {
                        combine_rows(probe_row, build_row)
                    });
                }

                self.pending_probe_row = None;
                self.pending_match_indices.clear();
                self.pending_match_pos = 0;
            }

            if self.probe_reader.is_none() && !self.load_next_window() {
                self.partition_done = true;
                return None;
            }

            let probe_row = match self.probe_reader.as_mut().unwrap().next_row() {
                Some(r) => r,
                None => {
                    self.probe_reader = None;
                    continue;
                }
            };

            let key = match encode_join_key(&probe_row, &self.probe_key_indices) {
                Some(k) => k,
                None => continue,
            };

            if let Some(indices) = self.hash_table.get(&key) {
                if indices.is_empty() {
                    continue;
                }
                self.pending_probe_row = Some(probe_row);
                self.pending_match_indices = indices.clone();
                self.pending_match_pos = 0;
            }
        }
    }
}

enum EqJoinState {
    Init,
    OnePassProbing,
    GraceProbing,
    Done,
}

pub struct EqJoinOperator {
    schema: Schema,
    left: Box<dyn Operator>,
    right: Box<dyn Operator>,
    pool: Rc<RefCell<BufferPool>>,

    left_specs: Vec<ColumnSpec>,
    right_specs: Vec<ColumnSpec>,

    left_key_indices: Vec<usize>,
    right_key_indices: Vec<usize>,

    left_partitions: Vec<PartitionMeta>,
    right_partitions: Vec<PartitionMeta>,
    current_partition: usize,
    current_cursor: Option<ProbeCursor>,

    batch_size: usize,
    soft_budget: usize,
    hard_budget: usize,
    fanout: usize,

    trace: bool,
    state: EqJoinState,
    onepass: Option<OnePassState>,
}

impl EqJoinOperator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left: Box<dyn Operator>,
        right: Box<dyn Operator>,
        eq_columns: &[(String, String)],
        batch_size: usize,
        pool: Rc<RefCell<BufferPool>>,
        soft_budget: usize,
        hard_budget: usize,
        fanout: usize,
    ) -> Result<Self> {
        if eq_columns.is_empty() {
            bail!("EqJoinOperator requires at least one equality key pair");
        }

        let left_schema = left.schema().clone();
        let right_schema = right.schema().clone();
        let schema = Schema::concat(&left_schema, &right_schema);

        let left_specs = clone_column_specs_from_schema(&left_schema);
        let right_specs = clone_column_specs_from_schema(&right_schema);

        let mut left_key_indices = Vec::with_capacity(eq_columns.len());
        let mut right_key_indices = Vec::with_capacity(eq_columns.len());

        for (lcol, rcol) in eq_columns {
            let li = left_schema.column_index(lcol);
            let ri = right_schema.column_index(rcol);
            left_key_indices.push(li);
            right_key_indices.push(ri);
        }

        let trace = std::env::var("DB_JOIN_TRACE")
            .map(|v| v != "0")
            .unwrap_or(false);

        let soft = soft_budget.max(256 * 1024);
        let hard = hard_budget.max(512 * 1024).max(soft + 64 * 1024);
        let block_size = pool.borrow().get_block_size();
        let mut f = fanout.clamp(8, 128);
        // Keep partition writer buffers (left+right) bounded within the soft budget
        // so nested joins don't overcommit memory.
        while f > 8 {
            let writer_bytes = 2usize.saturating_mul(f).saturating_mul(block_size);
            let reserve = 256 * 1024; // metadata + output headroom
            if writer_bytes.saturating_add(reserve) <= soft {
                break;
            }
            f /= 2;
        }

        Ok(Self {
            schema,
            left,
            right,
            pool,
            left_specs,
            right_specs,
            left_key_indices,
            right_key_indices,
            left_partitions: Vec::new(),
            right_partitions: Vec::new(),
            current_partition: 0,
            current_cursor: None,
            batch_size,
            soft_budget: soft,
            hard_budget: hard,
            fanout: f,
            trace,
            state: EqJoinState::Init,
            onepass: None,
        })
    }

    // ── Adaptive initialization: one-pass or Grace ────────────────────────

    fn ensure_ready(&mut self) -> Result<()> {
        if !matches!(self.state, EqJoinState::Init) {
            return Ok(());
        }

        // Conservative policy: choose exactly one candidate build side.
        // Primary key: smaller known block upper bound.
        // Tie-breaker / unknown fallback: narrower schema width.
        let left_width: usize = self
            .left_specs
            .iter()
            .map(|s| estimate_type_width(&s.data_type))
            .sum();
        let right_width: usize = self
            .right_specs
            .iter()
            .map(|s| estimate_type_width(&s.data_type))
            .sum();
        let left_blocks = self.left.block_upper_bound();
        let right_blocks = self.right.block_upper_bound();
        let block_size = self.pool.borrow().get_block_size() as u64;
        let build_is_left = pick_candidate_build_side(
            left_blocks,
            right_blocks,
            left_width,
            right_width,
            block_size,
            self.soft_budget,
        );

        // One-pass precheck: skip if known input bytes already exceed soft
        // budget for the selected build side.
        let selected_blocks = if build_is_left {
            left_blocks
        } else {
            right_blocks
        };
        if let Some(blocks) = selected_blocks {
            let input_upper_bytes = blocks.saturating_mul(block_size);
            if should_skip_onepass_precheck(blocks, block_size, self.hard_budget) {
                if self.trace {
                    let side = if build_is_left { "left" } else { "right" };
                    eprintln!(
                        "EqJoin adaptive precheck side={} result=skip_onepass upper_bytes={} hard={} multiplier={}",
                        side, input_upper_bytes, self.hard_budget, PRECHECK_SKIP_MULTIPLIER
                    );
                    eprintln!("EqJoin mode=grace reason=onepass_precheck");
                }
                self.left.reset();
                self.right.reset();
                self.do_grace_partition()?;
                return Ok(());
            }
        }

        // Attempt one-pass only once on the selected side.
        if let Some(state) = self.try_build_one_pass(build_is_left) {
            if self.trace {
                let side = if build_is_left { "left" } else { "right" };
                eprintln!("EqJoin mode=one_pass build_side={}", side);
            }
            self.onepass = Some(state);
            self.state = EqJoinState::OnePassProbing;
            return Ok(());
        }

        // Overflow on selected side — fall back directly to Grace.
        if self.trace {
            eprintln!("EqJoin mode=grace reason=onepass_overflow");
        }
        self.left.reset();
        self.right.reset();
        self.do_grace_partition()?;
        Ok(())
    }

    /// Try to load `build_side` entirely into an in-memory hash table.
    /// Returns `Some(OnePassState)` on success, `None` on overflow.
    fn try_build_one_pass(&mut self, build_is_left: bool) -> Option<OnePassState> {
        let onepass_budget = self.hard_budget;
        let trace = self.trace;

        let build_key_indices = if build_is_left {
            self.left_key_indices.clone()
        } else {
            self.right_key_indices.clone()
        };
        let probe_key_indices = if build_is_left {
            self.right_key_indices.clone()
        } else {
            self.left_key_indices.clone()
        };

        // Reset build child before draining.
        if build_is_left {
            self.left.reset();
        } else {
            self.right.reset();
        }

        let mut build_rows: Vec<Row> = Vec::new();
        let mut hash_table: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        let mut mem_est: usize = 0;
        let mut overflow = false;

        loop {
            let batch = if build_is_left {
                self.left.next_batch()
            } else {
                self.right.next_batch()
            };
            if batch.is_empty() {
                break;
            }

            for row in batch {
                let key = match encode_join_key(&row, &build_key_indices) {
                    Some(k) => k,
                    None => continue,
                };

                let row_est = estimate_row_memory(&row)
                    .saturating_add(key.len())
                    .saturating_add(64);

                // Allow at least the first row; abort if adding this row
                // would cross the one-pass budget (hard cap).
                if !build_rows.is_empty() && mem_est.saturating_add(row_est) > onepass_budget {
                    overflow = true;
                    break;
                }

                let idx = build_rows.len();
                build_rows.push(row);
                hash_table.entry(key).or_default().push(idx);
                mem_est = mem_est.saturating_add(row_est);
            }

            if overflow {
                break;
            }
        }

        if overflow {
            if trace {
                let side = if build_is_left { "left" } else { "right" };
                eprintln!(
                    "EqJoin adaptive attempt side={} result=overflow mem_est={}",
                    side, mem_est
                );
            }
            // Free memory before trying other side or Grace.
            drop(build_rows);
            drop(hash_table);

            // Reset build child for potential Grace fallback.
            if build_is_left {
                self.left.reset();
            } else {
                self.right.reset();
            }
            return None;
        }

        if trace {
            let side = if build_is_left { "left" } else { "right" };
            eprintln!(
                "EqJoin adaptive attempt side={} result=fit mem_est={}",
                side, mem_est
            );
        }

        // Reset probe child for streaming.
        if build_is_left {
            self.right.reset();
        } else {
            self.left.reset();
        }

        Some(OnePassState {
            build_is_left,
            build_rows,
            hash_table,
            probe_key_indices,
            pending_probe_row: None,
            pending_match_indices: Vec::new(),
            pending_match_pos: 0,
            probe_batch: Vec::new(),
            probe_idx: 0,
            probe_exhausted: false,
        })
    }

    /// Grace hash join partitioning (fallback when one-pass fails).
    fn do_grace_partition(&mut self) -> Result<()> {
        self.left_partitions = partition_side(
            &mut *self.left,
            Rc::clone(&self.pool),
            &self.left_key_indices,
            self.fanout,
            "left",
            self.trace,
        )?;

        self.right_partitions = partition_side(
            &mut *self.right,
            Rc::clone(&self.pool),
            &self.right_key_indices,
            self.fanout,
            "right",
            self.trace,
        )?;

        if self.trace {
            let left_rows: usize = self.left_partitions.iter().map(|p| p.row_count).sum();
            let right_rows: usize = self.right_partitions.iter().map(|p| p.row_count).sum();
            eprintln!(
                "EqJoin: partitioned fanout={} left_rows={} right_rows={} soft={} hard={}",
                self.fanout, left_rows, right_rows, self.soft_budget, self.hard_budget
            );
        }

        self.current_partition = 0;
        self.current_cursor = None;
        self.state = EqJoinState::GraceProbing;

        Ok(())
    }

    /// Emit one-pass joined rows, pulling probe batches as needed.
    fn next_batch_onepass(&mut self) -> Vec<Row> {
        let mut onepass = self.onepass.take().unwrap();
        let batch_size = self.batch_size;

        let probe_child: &mut dyn Operator = if onepass.build_is_left {
            &mut *self.right
        } else {
            &mut *self.left
        };

        let mut batch = Vec::with_capacity(batch_size);
        while batch.len() < batch_size {
            match onepass.next_joined_row(probe_child) {
                Some(row) => batch.push(row),
                None => {
                    self.state = EqJoinState::Done;
                    // onepass dropped here, freeing build-table memory.
                    return batch;
                }
            }
        }

        self.onepass = Some(onepass);
        batch
    }

    fn advance_cursor(&mut self) {
        self.current_cursor = None;
        while self.current_partition < self.fanout {
            let lmeta = self.left_partitions[self.current_partition].clone();
            let rmeta = self.right_partitions[self.current_partition].clone();

            if lmeta.row_count == 0 || rmeta.row_count == 0 {
                self.current_partition += 1;
                continue;
            }

            let build_is_left = lmeta.approx_bytes <= rmeta.approx_bytes;
            let (build_meta, probe_meta, build_specs, probe_specs, build_keys, probe_keys) =
                if build_is_left {
                    (
                        lmeta,
                        rmeta,
                        clone_column_specs(&self.left_specs),
                        clone_column_specs(&self.right_specs),
                        self.left_key_indices.clone(),
                        self.right_key_indices.clone(),
                    )
                } else {
                    (
                        rmeta,
                        lmeta,
                        clone_column_specs(&self.right_specs),
                        clone_column_specs(&self.left_specs),
                        self.right_key_indices.clone(),
                        self.left_key_indices.clone(),
                    )
                };

            self.current_cursor = Some(ProbeCursor::new(
                Rc::clone(&self.pool),
                build_is_left,
                build_meta,
                probe_meta,
                build_specs,
                probe_specs,
                build_keys,
                probe_keys,
                self.soft_budget,
                self.hard_budget,
                self.trace,
            ));
            break;
        }

        if self.current_cursor.is_none() {
            self.state = EqJoinState::Done;
            self.free_scratch();
        }
    }

    fn free_scratch(&mut self) {
        let mut bids = Vec::new();
        for p in &mut self.left_partitions {
            bids.append(&mut p.block_ids);
        }
        for p in &mut self.right_partitions {
            bids.append(&mut p.block_ids);
        }
        for bid in bids {
            let _ = self.pool.borrow_mut().free_anon_block(bid);
        }
        self.left_partitions.clear();
        self.right_partitions.clear();
    }
}

impl Operator for EqJoinOperator {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn next_batch(&mut self) -> Vec<Row> {
        if matches!(self.state, EqJoinState::Done) {
            return Vec::new();
        }

        if matches!(self.state, EqJoinState::Init) {
            self.ensure_ready()
                .expect("EqJoinOperator: init failed");
        }

        // One-pass path.
        if matches!(self.state, EqJoinState::OnePassProbing) {
            return self.next_batch_onepass();
        }

        // Grace probing path.
        let mut batch = Vec::with_capacity(self.batch_size);

        while batch.len() < self.batch_size {
            if self.current_cursor.is_none() {
                self.advance_cursor();
                if matches!(self.state, EqJoinState::Done) {
                    break;
                }
            }

            let cursor = self.current_cursor.as_mut().unwrap();
            match cursor.next_joined_row() {
                Some(row) => batch.push(row),
                None if cursor.partition_done => {
                    self.current_partition += 1;
                    self.current_cursor = None;
                }
                None => {}
            }
        }

        batch
    }

    fn reset(&mut self) {
        self.left.reset();
        self.right.reset();
        self.onepass = None;
        self.free_scratch();
        self.current_partition = 0;
        self.current_cursor = None;
        self.state = EqJoinState::Init;
    }

    fn block_upper_bound(&self) -> Option<u64> {
        let l = self.left.block_upper_bound()?;
        let r = self.right.block_upper_bound()?;
        Some(l.saturating_add(r))
    }
}

impl Drop for EqJoinOperator {
    fn drop(&mut self) {
        self.onepass = None;
        self.free_scratch();
    }
}

fn partition_side(
    child: &mut dyn Operator,
    pool: Rc<RefCell<BufferPool>>,
    key_indices: &[usize],
    fanout: usize,
    side_name: &str,
    trace: bool,
) -> Result<Vec<PartitionMeta>> {
    let block_size = pool.borrow().get_block_size();
    let mut buf = vec![0u8; block_size];

    let mut partitions = vec![PartitionMeta::default(); fanout];
    let mut pending: Vec<Vec<Row>> = (0..fanout).map(|_| Vec::new()).collect();

    loop {
        let batch = child.next_batch();
        if batch.is_empty() {
            break;
        }

        for row in batch {
            let key = match encode_join_key(&row, key_indices) {
                Some(k) => k,
                None => continue,
            };
            let pid = partition_id(&key, fanout);
            pending[pid].push(row);
            flush_partition(
                &mut pending[pid],
                &mut partitions[pid],
                &pool,
                &mut buf,
                false,
            )?;
        }
    }

    for pid in 0..fanout {
        flush_partition(
            &mut pending[pid],
            &mut partitions[pid],
            &pool,
            &mut buf,
            true,
        )?;
    }

    if trace {
        let rows: usize = partitions.iter().map(|p| p.row_count).sum();
        let non_empty = partitions.iter().filter(|p| p.row_count > 0).count();
        eprintln!(
            "EqJoin: partition side={} rows={} non_empty_partitions={}",
            side_name, rows, non_empty
        );
    }

    Ok(partitions)
}

fn flush_partition(
    pending: &mut Vec<Row>,
    meta: &mut PartitionMeta,
    pool: &Rc<RefCell<BufferPool>>,
    buf: &mut [u8],
    force_last: bool,
) -> Result<()> {
    loop {
        if pending.is_empty() {
            return Ok(());
        }

        let written = encode_rows_to_block(pending, buf);
        if written == 0 {
            bail!("EqJoin: row too large for single block");
        }

        if !force_last && written == pending.len() {
            return Ok(());
        }

        let bytes: usize = pending[..written].iter().map(|r| row_byte_size(r)).sum();
        pending.drain(..written);

        let mut p = pool.borrow_mut();
        let bid = p.alloc_anon_block();
        p.write_block(bid, buf)?;

        meta.block_ids.push(bid);
        meta.row_count += written;
        meta.approx_bytes += bytes;
    }
}

fn partition_id(key: &[u8], fanout: usize) -> usize {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    (hasher.finish() as usize) % fanout
}

fn encode_join_key(row: &Row, key_indices: &[usize]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(key_indices.len() * 16);
    for &idx in key_indices {
        encode_data_key(&row[idx], &mut out)?;
    }
    Some(out)
}

fn encode_data_key(d: &Data, out: &mut Vec<u8>) -> Option<()> {
    match d {
        Data::Int32(v) => {
            out.push(0);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Data::Int64(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Data::Float32(v) => {
            if v.is_nan() {
                return None;
            }
            out.push(2);
            let bits = if *v == 0.0 {
                0f32.to_bits()
            } else {
                v.to_bits()
            };
            out.extend_from_slice(&bits.to_le_bytes());
        }
        Data::Float64(v) => {
            if v.is_nan() {
                return None;
            }
            out.push(3);
            let bits = if *v == 0.0 {
                0f64.to_bits()
            } else {
                v.to_bits()
            };
            out.extend_from_slice(&bits.to_le_bytes());
        }
        Data::String(s) => {
            out.push(4);
            let len = s.len() as u32;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
    }
    Some(())
}

fn estimate_type_width(dt: &DataType) -> usize {
    match dt {
        DataType::Int32 | DataType::Float32 => 4,
        DataType::Int64 | DataType::Float64 => 8,
        DataType::String => 64, // heuristic average for variable-length strings
    }
}

fn pick_candidate_build_side(
    left_blocks: Option<u64>,
    right_blocks: Option<u64>,
    left_width: usize,
    right_width: usize,
    block_size: u64,
    soft_budget: usize,
) -> bool {
    match (left_blocks, right_blocks) {
        (Some(lb), Some(rb)) => {
            if lb != rb {
                lb < rb
            } else {
                left_width <= right_width
            }
        }
        (Some(lb), None) => {
            // If the known side is much larger than soft budget, prefer the
            // unknown side (often a filtered/joined subtree) instead of
            // blindly building on the huge base scan.
            prefer_known_side(lb, block_size, soft_budget)
        }
        (None, Some(rb)) => {
            // Mirror logic: return `false` only when right-known is preferable.
            !prefer_known_side(rb, block_size, soft_budget)
        }
        (None, None) => left_width <= right_width,
    }
}

const KNOWN_SIDE_PREFERENCE_MULTIPLIER: u64 = 8;

fn prefer_known_side(known_blocks: u64, block_size: u64, soft_budget: usize) -> bool {
    let known_bytes = known_blocks.saturating_mul(block_size);
    let threshold = (soft_budget as u64).saturating_mul(KNOWN_SIDE_PREFERENCE_MULTIPLIER);
    known_bytes <= threshold
}

const PRECHECK_SKIP_MULTIPLIER: u64 = 5;

fn should_skip_onepass_precheck(selected_blocks: u64, block_size: u64, soft_budget: usize) -> bool {
    let upper_bytes = selected_blocks.saturating_mul(block_size);
    let threshold = (soft_budget as u64).saturating_mul(PRECHECK_SKIP_MULTIPLIER);
    upper_bytes > threshold
}

fn combine_rows(left: &Row, right: &Row) -> Row {
    let mut out = Vec::with_capacity(left.len() + right.len());
    out.extend(left.iter().cloned());
    out.extend(right.iter().cloned());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_encoding_is_deterministic() {
        let r1 = vec![Data::Int32(7), Data::String("abc".to_string())];
        let r2 = vec![Data::Int32(7), Data::String("abc".to_string())];
        let k1 = encode_join_key(&r1, &[0, 1]).unwrap();
        let k2 = encode_join_key(&r2, &[0, 1]).unwrap();
        assert_eq!(k1, k2);
    }

    #[test]
    fn nan_key_is_filtered_out() {
        let r = vec![Data::Float64(f64::NAN)];
        assert!(encode_join_key(&r, &[0]).is_none());
    }

    #[test]
    fn zero_float_normalized() {
        let a = vec![Data::Float64(0.0)];
        let b = vec![Data::Float64(-0.0)];
        let ka = encode_join_key(&a, &[0]).unwrap();
        let kb = encode_join_key(&b, &[0]).unwrap();
        assert_eq!(ka, kb);
    }

    #[test]
    fn candidate_side_prefers_smaller_known_blocks() {
        let pick_left = pick_candidate_build_side(Some(10), Some(20), 128, 64, 4096, 200_000);
        assert!(pick_left);
        let pick_left = pick_candidate_build_side(Some(30), Some(5), 64, 128, 4096, 200_000);
        assert!(!pick_left);
    }

    #[test]
    fn candidate_side_uses_width_when_sizes_unknown_or_equal() {
        let pick_left = pick_candidate_build_side(None, None, 64, 128, 4096, 200_000);
        assert!(pick_left);
        let pick_left = pick_candidate_build_side(Some(10), Some(10), 256, 64, 4096, 200_000);
        assert!(!pick_left);
    }

    #[test]
    fn onepass_precheck_skips_when_upper_bytes_exceed_soft_budget() {
        assert!(should_skip_onepass_precheck(100_000_000, 4096, 200_000));
        assert!(!should_skip_onepass_precheck(100, 4096, 200_000));
    }

    #[test]
    fn candidate_side_prefers_unknown_when_known_side_is_huge() {
        // left known is very large; right unknown should be preferred.
        let pick_left = pick_candidate_build_side(Some(100_000), None, 64, 128, 4096, 2_500_000);
        assert!(!pick_left);
        // right known huge; left unknown should be preferred.
        let pick_left = pick_candidate_build_side(None, Some(100_000), 64, 128, 4096, 2_500_000);
        assert!(pick_left);
    }
}
