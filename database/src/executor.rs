//! Core executor: the `Operator` trait and the `build_operator` tree builder.
//!
//! Every query operator (Scan, Filter, Project, Sort, Cross) implements
//! `Operator`.  The `build_operator` function recursively walks the `QueryOp`
//! AST and constructs the corresponding operator tree.

use anyhow::Result;
use common::query::{ComparisionValue, Predicate, QueryOp};
use db_config::DbContext;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use crate::optimizer::{DynamicFilterSpec, PlanHints, PlanOp};

use crate::buffer_pool::BufferPool;

use crate::operators::{
    bucket_sort::BucketSortOperator, count_expand_self_join::CountExpandSelfJoinOperator,
    cross::CrossOperator, eq_join::EqJoinOperator, filter::FilterOperator,
    late_fetch::LateFetchOperator,
    project::ProjectOperator, scan::ScanOperator, sort::SortOperator,
    dynamic_filter::DynamicFilterOperator,
};
use crate::types::{Row, Schema};

// ---------------------------------------------------------------------------
// Operator trait
// ---------------------------------------------------------------------------

/// Pull-based vectorised (batch) operator interface.
///
/// Each operator implements three methods:
/// - `schema()`     — describes the columns this operator outputs.
/// - `next_batch()` — returns the next batch of rows (up to the operator's
///                    configured `batch_size`).  An empty `Vec` signals
///                    exhaustion.
/// - `reset()`      — rewinds to the beginning (needed by `CrossOperator` to
///                    re-scan the right child for each left row).
pub trait Operator {
    /// Returns the schema of rows this operator produces.
    fn schema(&self) -> &Schema;

    /// Returns the next batch of output rows.
    /// Returns an empty `Vec` when this operator is exhausted.
    fn next_batch(&mut self) -> Vec<Row>;

    /// Resets the operator so that subsequent `next_batch()` calls re-produce
    /// rows from the beginning.  Must be idempotent.
    fn reset(&mut self);

    /// Optional upper bound on this operator's input size in disk blocks.
    ///
    /// This is primarily used by adaptive `EqJoin` to decide whether trying
    /// one-pass in-memory build is likely to fit the soft memory budget.
    ///
    /// Return `Some(blocks)` when the bound is known cheaply (e.g. base scan
    /// or unary passthrough operators over a base scan). Return `None` for
    /// unknown / derived operators whose size cannot be bounded this way.
    fn block_upper_bound(&self) -> Option<u64> {
        None
    }
}

// ---------------------------------------------------------------------------
// BatchConfig — per-operator-type batch sizes
// ---------------------------------------------------------------------------

/// Controls how many rows each operator type returns per `next_batch()` call,
/// and the memory budget for the external merge sort.
pub struct BatchConfig {
    pub scan_batch_size: usize,
    pub filter_batch_size: usize,
    pub project_batch_size: usize,
    pub sort_batch_size: usize,
    pub cross_batch_size: usize,
    /// Maximum bytes the sort operator may accumulate in memory before
    /// spilling a sorted run to scratch blocks on disk.
    pub sort_memory_budget: usize,
    /// Maximum bytes the cross operator may hold for the left chunk
    /// in memory during the block nested loop join.
    pub cross_memory_budget: usize,
    /// Soft memory target for one EqJoin node while building a hash window.
    pub eq_join_soft_budget_bytes: usize,
    /// Hard memory cap for one EqJoin node while building a hash window.
    pub eq_join_hard_budget_bytes: usize,
    /// Number of hash partitions in Grace hash join.
    pub eq_join_partition_fanout: usize,
    /// Maximum rows emitted per batch by EqJoin.
    pub eq_join_output_batch_rows: usize,
    /// Hard memory cap for runtime dynamic-filter key set build.
    pub dynamic_filter_memory_budget: usize,
    /// Distinct-key threshold for low-cardinality prefix sort bucketing.
    pub bucket_sort_prefix_threshold: usize,
}

impl BatchConfig {
    /// Creates a config where every operator uses the same batch size.
    pub fn uniform(batch_size: usize) -> Self {
        Self {
            scan_batch_size: batch_size,
            filter_batch_size: batch_size,
            project_batch_size: batch_size,
            sort_batch_size: batch_size,
            cross_batch_size: batch_size,
            sort_memory_budget: 4 * 1024 * 1024, // 4 MB default
            cross_memory_budget: 1024 * 1024,    // 1 MB default
            eq_join_soft_budget_bytes: 3_000_000,
            eq_join_hard_budget_bytes: 4_000_000,
            eq_join_partition_fanout: 32,
            eq_join_output_batch_rows: batch_size,
            dynamic_filter_memory_budget: 256 * 1024,
            bucket_sort_prefix_threshold: 64,
        }
    }
}

impl Default for BatchConfig {
    fn default() -> Self {
        Self::uniform(4096)
    }
}

// ---------------------------------------------------------------------------
// Base-table size hints (for join ordering)
// ---------------------------------------------------------------------------

/// Collects block counts for every base table in the `DbContext`, keyed by
/// `table.name`.  Used by the optimizer as the only size proxy for left-deep
/// join ordering (no column stats).
pub fn collect_base_table_block_sizes(
    ctx: &DbContext,
    pool: Rc<RefCell<BufferPool>>,
) -> Result<HashMap<String, u64>> {
    let mut file_cache: HashMap<String, u64> = HashMap::new();
    let mut result: HashMap<String, u64> = HashMap::new();
    for table in ctx.get_table_specs() {
        let nb = if let Some(&cached) = file_cache.get(&table.file_id) {
            cached
        } else {
            let v = pool.borrow_mut().get_file_num_blocks(&table.file_id)?;
            file_cache.insert(table.file_id.clone(), v);
            v
        };
        result.insert(table.name.clone(), nb);
    }
    Ok(result)
}

// ---------------------------------------------------------------------------
// build_operator — recursive AST → operator tree constructor
// ---------------------------------------------------------------------------

/// Recursively converts a `QueryOp` AST node into a boxed `Operator`.
///
/// All operators share the same `BufferPool` via `Rc<RefCell<…>>` so that
/// every block read/write goes through the single pool regardless of which
/// operator triggers it.
pub fn build_operator(
    query_op: &QueryOp,
    ctx: &DbContext,
    pool: Rc<RefCell<BufferPool>>,
    batch_config: &BatchConfig,
) -> Result<Box<dyn Operator>> {
    match query_op {
        QueryOp::Scan(data) => {
            let table = ctx
                .get_table_specs()
                .iter()
                .find(|t| t.name == data.table_id)
                .ok_or_else(|| {
                    anyhow::anyhow!("Table '{}' not found in db_config.json", data.table_id)
                })?;
            Ok(Box::new(ScanOperator::new(
                pool,
                table,
                batch_config.scan_batch_size,
            )?))
        }

        QueryOp::Filter(data) => {
            let child = build_operator(&data.underlying, ctx, pool, batch_config)?;
            Ok(Box::new(FilterOperator::new(
                child,
                &data.predicates,
                batch_config.filter_batch_size,
            )))
        }

        QueryOp::Project(data) => {
            let child = build_operator(&data.underlying, ctx, pool, batch_config)?;
            Ok(Box::new(ProjectOperator::new(
                child,
                &data.column_name_map,
                batch_config.project_batch_size,
            )?))
        }

        QueryOp::Sort(data) => {
            let child = build_operator(&data.underlying, ctx, Rc::clone(&pool), batch_config)?;
            Ok(Box::new(SortOperator::new(
                child,
                &data.sort_specs,
                batch_config.sort_batch_size,
                pool,
                batch_config.sort_memory_budget,
            )))
        }

        QueryOp::Cross(data) => {
            let left = build_operator(&data.left, ctx, Rc::clone(&pool), batch_config)?;
            let right = build_operator(&data.right, ctx, Rc::clone(&pool), batch_config)?;
            Ok(Box::new(CrossOperator::new(
                left,
                right,
                batch_config.cross_batch_size,
                pool,
                batch_config.cross_memory_budget,
            )))
        }
    }
}

// ---------------------------------------------------------------------------
// build_plan_operator — PlanOp → operator tree constructor
// ---------------------------------------------------------------------------

/// Recursively converts an optimised `PlanOp` tree into a boxed `Operator`.
///
/// `RangeJoin` currently falls back to `Cross + Filter`.
pub fn build_plan_operator(
    plan: &PlanOp,
    ctx: &DbContext,
    pool: Rc<RefCell<BufferPool>>,
    batch_config: &BatchConfig,
) -> Result<Box<dyn Operator>> {
    match plan {
        PlanOp::Hinted { hints, child } => {
            build_hinted_operator(hints, child, ctx, pool, batch_config)
        }
        PlanOp::Scan { table_id } => {
            let table = ctx
                .get_table_specs()
                .iter()
                .find(|t| t.name == *table_id)
                .ok_or_else(|| {
                    anyhow::anyhow!("Table '{}' not found in db_config.json", table_id)
                })?;
            Ok(Box::new(ScanOperator::new(
                pool,
                table,
                batch_config.scan_batch_size,
            )?))
        }

        PlanOp::Filter { predicates, child } => {
            // Fast path: Filter directly over a Scan.  Pass the predicates
            // to the scan as hints so it can use column stats to narrow its
            // block window.  The FilterOperator still runs for correctness.
            let child_op: Box<dyn Operator> = match child.as_ref() {
                PlanOp::Scan { table_id } => {
                    let table = ctx
                        .get_table_specs()
                        .iter()
                        .find(|t| t.name == *table_id)
                        .ok_or_else(|| {
                            anyhow::anyhow!("Table '{}' not found in db_config.json", table_id)
                        })?;
                    Box::new(ScanOperator::new_with_hints(
                        Rc::clone(&pool),
                        table,
                        batch_config.scan_batch_size,
                        predicates,
                    )?)
                }
                _ => build_plan_operator(child, ctx, Rc::clone(&pool), batch_config)?,
            };
            Ok(Box::new(FilterOperator::new(
                child_op,
                predicates,
                batch_config.filter_batch_size,
            )))
        }

        PlanOp::Project {
            column_name_map,
            child,
        } => {
            let child_op = build_plan_operator(child, ctx, pool, batch_config)?;
            Ok(Box::new(ProjectOperator::new(
                child_op,
                column_name_map,
                batch_config.project_batch_size,
            )?))
        }

        PlanOp::Sort { sort_specs, child } => {
            let child_op = build_plan_operator(child, ctx, Rc::clone(&pool), batch_config)?;
            Ok(Box::new(SortOperator::new(
                child_op,
                sort_specs,
                batch_config.sort_batch_size,
                pool,
                batch_config.sort_memory_budget,
            )))
        }

        PlanOp::Cross { left, right } => {
            let left_op = build_plan_operator(left, ctx, Rc::clone(&pool), batch_config)?;
            let right_op = build_plan_operator(right, ctx, Rc::clone(&pool), batch_config)?;
            Ok(Box::new(CrossOperator::new(
                left_op,
                right_op,
                batch_config.cross_batch_size,
                pool,
                batch_config.cross_memory_budget,
            )))
        }

        PlanOp::EqJoin {
            eq_columns,
            left,
            right,
        } => {
            let left_op = build_plan_operator(left, ctx, Rc::clone(&pool), batch_config)?;
            let right_op = build_plan_operator(right, ctx, Rc::clone(&pool), batch_config)?;
            Ok(Box::new(EqJoinOperator::new(
                left_op,
                right_op,
                eq_columns,
                batch_config.eq_join_output_batch_rows,
                Rc::clone(&pool),
                batch_config.eq_join_soft_budget_bytes,
                batch_config.eq_join_hard_budget_bytes,
                batch_config.eq_join_partition_fanout,
            )?))
        }

        // Fallback: execute RangeJoin as Cross + range Filter.
        PlanOp::RangeJoin {
            conditions,
            left,
            right,
        } => {
            let left_op = build_plan_operator(left, ctx, Rc::clone(&pool), batch_config)?;
            let right_op = build_plan_operator(right, ctx, Rc::clone(&pool), batch_config)?;
            let cross = CrossOperator::new(
                left_op,
                right_op,
                batch_config.cross_batch_size,
                Rc::clone(&pool),
                batch_config.cross_memory_budget,
            );
            let predicates: Vec<Predicate> = conditions
                .iter()
                .map(|c| Predicate {
                    column_name: c.left_column.clone(),
                    operator: c.operator.clone(),
                    value: ComparisionValue::Column(c.right_column.clone()),
                })
                .collect();
            Ok(Box::new(FilterOperator::new(
                Box::new(cross),
                &predicates,
                batch_config.filter_batch_size,
            )))
        }
    }
}

fn build_hinted_operator(
    hints: &PlanHints,
    child: &PlanOp,
    ctx: &DbContext,
    pool: Rc<RefCell<BufferPool>>,
    batch_config: &BatchConfig,
) -> Result<Box<dyn Operator>> {
    if let Some(op) = try_build_hinted_count_expand(hints, child, ctx, Rc::clone(&pool), batch_config)? {
        return Ok(op);
    }
    if let Some(op) = try_build_hinted_eq_join(hints, child, ctx, Rc::clone(&pool), batch_config)? {
        return Ok(op);
    }
    if let Some(op) = try_build_hinted_sort(hints, child, ctx, Rc::clone(&pool), batch_config)? {
        return Ok(op);
    }

    let base = build_plan_operator(child, ctx, Rc::clone(&pool), batch_config)?;
    if hints.late_materialization {
        Ok(Box::new(LateFetchOperator::new(base)))
    } else {
        Ok(base)
    }
}

fn try_build_hinted_sort(
    hints: &PlanHints,
    child: &PlanOp,
    ctx: &DbContext,
    pool: Rc<RefCell<BufferPool>>,
    batch_config: &BatchConfig,
) -> Result<Option<Box<dyn Operator>>> {
    let prefix_len = match hints.bucket_sort_prefix_len {
        Some(v) if v > 0 => v,
        _ => return Ok(None),
    };
    let (sort_specs, sort_child) = match child {
        PlanOp::Sort { sort_specs, child } if !sort_specs.is_empty() => (sort_specs, child),
        _ => return Ok(None),
    };
    let child_op = build_plan_operator(sort_child, ctx, Rc::clone(&pool), batch_config)?;
    let op = BucketSortOperator::new(
        child_op,
        sort_specs,
        batch_config.sort_batch_size,
        pool,
        batch_config.sort_memory_budget,
        prefix_len,
        batch_config.bucket_sort_prefix_threshold,
    );
    Ok(Some(Box::new(op)))
}

fn try_build_hinted_eq_join(
    hints: &PlanHints,
    child: &PlanOp,
    ctx: &DbContext,
    pool: Rc<RefCell<BufferPool>>,
    batch_config: &BatchConfig,
) -> Result<Option<Box<dyn Operator>>> {
    let spec = match hints.dynamic_filters.first() {
        Some(s) => s,
        None => return Ok(None),
    };
    let (eq_columns, left, right) = match child {
        PlanOp::EqJoin {
            eq_columns,
            left,
            right,
        } if !eq_columns.is_empty() => (eq_columns, left, right),
        _ => return Ok(None),
    };

    let left_main = build_plan_operator(left, ctx, Rc::clone(&pool), batch_config)?;
    let right_main = build_plan_operator(right, ctx, Rc::clone(&pool), batch_config)?;

    let guarded = maybe_apply_dynamic_filter(
        spec,
        left,
        right,
        left_main,
        right_main,
        ctx,
        Rc::clone(&pool),
        batch_config,
    )?;

    let op = EqJoinOperator::new(
        guarded.left,
        guarded.right,
        eq_columns,
        batch_config.eq_join_output_batch_rows,
        Rc::clone(&pool),
        batch_config.eq_join_soft_budget_bytes,
        batch_config.eq_join_hard_budget_bytes,
        batch_config.eq_join_partition_fanout,
    )?;

    if hints.late_materialization {
        Ok(Some(Box::new(LateFetchOperator::new(Box::new(op)))))
    } else {
        Ok(Some(Box::new(op)))
    }
}

struct DynamicFilterApplied {
    left: Box<dyn Operator>,
    right: Box<dyn Operator>,
}

fn maybe_apply_dynamic_filter(
    spec: &DynamicFilterSpec,
    left_plan: &PlanOp,
    right_plan: &PlanOp,
    left_main: Box<dyn Operator>,
    right_main: Box<dyn Operator>,
    ctx: &DbContext,
    pool: Rc<RefCell<BufferPool>>,
    batch_config: &BatchConfig,
) -> Result<DynamicFilterApplied> {
    let block_guard = if spec.build_on_left {
        left_main.block_upper_bound().unwrap_or(u64::MAX)
    } else {
        right_main.block_upper_bound().unwrap_or(u64::MAX)
    };
    if block_guard > 4096 {
        return Ok(DynamicFilterApplied {
            left: left_main,
            right: right_main,
        });
    }

    if spec.build_on_left {
        let build_for_filter = build_plan_operator(left_plan, ctx, Rc::clone(&pool), batch_config)?;
        let filtered_probe = DynamicFilterOperator::new(
            build_for_filter,
            right_main,
            &spec.build_column,
            &spec.probe_column,
            batch_config.filter_batch_size,
            spec.max_keys,
            batch_config.dynamic_filter_memory_budget,
        )?;
        Ok(DynamicFilterApplied {
            left: left_main,
            right: Box::new(filtered_probe),
        })
    } else {
        let build_for_filter =
            build_plan_operator(right_plan, ctx, Rc::clone(&pool), batch_config)?;
        let filtered_probe = DynamicFilterOperator::new(
            build_for_filter,
            left_main,
            &spec.build_column,
            &spec.probe_column,
            batch_config.filter_batch_size,
            spec.max_keys,
            batch_config.dynamic_filter_memory_budget,
        )?;
        Ok(DynamicFilterApplied {
            left: Box::new(filtered_probe),
            right: right_main,
        })
    }
}

fn try_build_hinted_count_expand(
    hints: &PlanHints,
    child: &PlanOp,
    ctx: &DbContext,
    pool: Rc<RefCell<BufferPool>>,
    batch_config: &BatchConfig,
) -> Result<Option<Box<dyn Operator>>> {
    let spec = match &hints.self_join_count_expand {
        Some(s) => s,
        None => return Ok(None),
    };
    let (_predicates, _eq_columns, left, right) = match child {
        PlanOp::Filter { predicates, child } => match child.as_ref() {
            PlanOp::EqJoin {
                eq_columns,
                left,
                right,
            } if !eq_columns.is_empty() => (predicates, eq_columns, left, right),
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    let left_op = build_plan_operator(left, ctx, Rc::clone(&pool), batch_config)?;
    let right_op = build_plan_operator(right, ctx, Rc::clone(&pool), batch_config)?;
    // Guard: avoid this path when right side is large.
    if right_op.block_upper_bound().unwrap_or(u64::MAX) > 2048 {
        return Ok(None);
    }
    let op = CountExpandSelfJoinOperator::new(
        left_op,
        right_op,
        &spec.eq_left_column,
        &spec.eq_right_column,
        &spec.neq_left_column,
        &spec.neq_right_column,
        batch_config.filter_batch_size,
    )?;
    Ok(Some(Box::new(op)))
}
