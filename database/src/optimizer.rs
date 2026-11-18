//! Rule-based query optimizer.
//!
//! Transforms the input `QueryOp` AST into an `PlanOp` tree by applying a
//! catalogue of rewrite rules in a single bottom-up recursive pass:
//!
//!   1. Filter merging — `Filter(Filter(X))` → `Filter(X)` (concatenated preds)
//!   2. Filter push through Sort — `Filter(Sort(X))` → `Sort(Filter(X))`
//!   3. Filter push through Project — split by alias resolvability; resolvable
//!      predicates are rewritten through the inverse alias map and pushed below.
//!   4. Filter push through Cross — split by relation membership; single-side
//!      predicates are pushed into the corresponding child.
//!   5. Cross + equality/range predicate → EqJoin / RangeJoin recognition.

use std::collections::{HashMap, HashSet};

use common::query::{ComparisionOperator, ComparisionValue, Predicate, QueryOp, SortSpec};
use db_config::DbContext;

// ---------------------------------------------------------------------------
// PlanOp — the optimised logical plan
// ---------------------------------------------------------------------------

/// A range-join condition normalised so `left_column` comes from the left
/// child and `right_column` from the right child.
#[derive(Debug)]
pub struct RangeCondition {
    pub left_column: String,
    pub operator: ComparisionOperator,
    pub right_column: String,
}

#[derive(Debug, Clone, Default)]
pub struct PlanHints {
    pub dynamic_filters: Vec<DynamicFilterSpec>,
    pub late_materialization: bool,
    pub bucket_sort_prefix_len: Option<usize>,
    pub self_join_count_expand: Option<SelfJoinExpandSpec>,
}

#[derive(Debug, Clone)]
pub struct DynamicFilterSpec {
    pub build_on_left: bool,
    pub build_column: String,
    pub probe_column: String,
    pub max_keys: usize,
}

#[derive(Debug, Clone)]
pub struct SelfJoinExpandSpec {
    pub eq_left_column: String,
    pub eq_right_column: String,
    pub neq_left_column: String,
    pub neq_right_column: String,
}

/// Optimised logical-plan tree.  Structurally similar to `QueryOp` but with
/// two additional join variants that the physical executor can dispatch to
/// specialised operators.
#[derive(Debug)]
pub enum PlanOp {
    Scan {
        table_id: String,
    },
    Filter {
        predicates: Vec<Predicate>,
        child: Box<PlanOp>,
    },
    Project {
        column_name_map: Vec<(String, String)>,
        child: Box<PlanOp>,
    },
    Sort {
        sort_specs: Vec<SortSpec>,
        child: Box<PlanOp>,
    },
    Cross {
        left: Box<PlanOp>,
        right: Box<PlanOp>,
    },
    EqJoin {
        eq_columns: Vec<(String, String)>,
        left: Box<PlanOp>,
        right: Box<PlanOp>,
    },
    RangeJoin {
        conditions: Vec<RangeCondition>,
        left: Box<PlanOp>,
        right: Box<PlanOp>,
    },
    Hinted {
        hints: PlanHints,
        child: Box<PlanOp>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PatternRule {
    StarJoinWithSelectiveDims,
    LargeScanSortWithLowCardinalityPrefix,
    SelfJoinEqPlusIneqRightSideUnused,
    GenericEqJoinChainWithSelectiveLeaf,
}

#[derive(Debug, Clone, Default)]
struct PlanFeatures {
    base_tables: Vec<String>,
    has_self_join: bool,
    literal_predicates: usize,
    eq_predicates: usize,
    ne_predicates: usize,
    sort_keys: Vec<String>,
}

// ---------------------------------------------------------------------------
// Optimizer context (bundles DB catalog + base-table size hints)
// ---------------------------------------------------------------------------

/// Bundles catalog access (`DbContext`) and the per-table base-block size
/// map used by the join ordering heuristic.  Threaded through every rule
/// function so rules can deterministically order multi-way joins without
/// ad-hoc parameter sprawl.
pub struct OptCtx<'a> {
    pub db: &'a DbContext,
    pub base_blocks: &'a HashMap<String, u64>,
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

/// Optimises a `QueryOp` tree into a `PlanOp` tree (no size hints).
///
/// Pipeline: convert → filter-pushdown / join-recognition → projection pushdown.
pub fn optimize(query_op: QueryOp, ctx: &DbContext) -> PlanOp {
    let empty: HashMap<String, u64> = HashMap::new();
    optimize_with_base_blocks(query_op, ctx, &empty)
}

/// Optimises a `QueryOp` tree using base-table block counts as the sole size
/// proxy for left-deep join ordering.  Tables missing from `base_blocks` are
/// treated as `u64::MAX` (ordered last unless forced by connectivity).
pub fn optimize_with_base_blocks(
    query_op: QueryOp,
    ctx: &DbContext,
    base_blocks: &HashMap<String, u64>,
) -> PlanOp {
    let opt = OptCtx {
        db: ctx,
        base_blocks,
    };
    let plan = convert(query_op);
    let plan = optimize_node(plan, &opt);
    let plan = apply_projection_pushdown(plan, ctx);
    apply_pattern_hints(plan, &opt)
}

// ---------------------------------------------------------------------------
// 1-to-1 structural conversion  QueryOp → PlanOp (no rewriting)
// ---------------------------------------------------------------------------

fn convert(op: QueryOp) -> PlanOp {
    match op {
        QueryOp::Scan(d) => PlanOp::Scan {
            table_id: d.table_id,
        },
        QueryOp::Filter(d) => PlanOp::Filter {
            predicates: d.predicates,
            child: Box::new(convert(*d.underlying)),
        },
        QueryOp::Project(d) => PlanOp::Project {
            column_name_map: d.column_name_map,
            child: Box::new(convert(*d.underlying)),
        },
        QueryOp::Sort(d) => PlanOp::Sort {
            sort_specs: d.sort_specs,
            child: Box::new(convert(*d.underlying)),
        },
        QueryOp::Cross(d) => PlanOp::Cross {
            left: Box::new(convert(*d.left)),
            right: Box::new(convert(*d.right)),
        },
    }
}

// ---------------------------------------------------------------------------
// Recursive optimiser (bottom-up, single pass)
// ---------------------------------------------------------------------------

/// Optimise children first, then apply rules at the current node.
fn optimize_node(plan: PlanOp, ctx: &OptCtx) -> PlanOp {
    let plan = optimize_children(plan, ctx);
    apply_rules(plan, ctx)
}

/// Recurse into every child of `plan`.
fn optimize_children(plan: PlanOp, ctx: &OptCtx) -> PlanOp {
    match plan {
        PlanOp::Scan { .. } => plan,
        PlanOp::Filter { predicates, child } => PlanOp::Filter {
            predicates,
            child: Box::new(optimize_node(*child, ctx)),
        },
        PlanOp::Project {
            column_name_map,
            child,
        } => PlanOp::Project {
            column_name_map,
            child: Box::new(optimize_node(*child, ctx)),
        },
        PlanOp::Sort { sort_specs, child } => PlanOp::Sort {
            sort_specs,
            child: Box::new(optimize_node(*child, ctx)),
        },
        PlanOp::Cross { left, right } => PlanOp::Cross {
            left: Box::new(optimize_node(*left, ctx)),
            right: Box::new(optimize_node(*right, ctx)),
        },
        PlanOp::EqJoin {
            eq_columns,
            left,
            right,
        } => PlanOp::EqJoin {
            eq_columns,
            left: Box::new(optimize_node(*left, ctx)),
            right: Box::new(optimize_node(*right, ctx)),
        },
        PlanOp::RangeJoin {
            conditions,
            left,
            right,
        } => PlanOp::RangeJoin {
            conditions,
            left: Box::new(optimize_node(*left, ctx)),
            right: Box::new(optimize_node(*right, ctx)),
        },
        PlanOp::Hinted { hints, child } => PlanOp::Hinted {
            hints,
            child: Box::new(optimize_node(*child, ctx)),
        },
    }
}

// ---------------------------------------------------------------------------
// Rule dispatch
// ---------------------------------------------------------------------------

/// Applies the rule catalogue at a single node.  May call itself recursively
/// when a rewrite exposes a new rule application (e.g. pushed Filter now sits
/// above a Cross).
fn apply_rules(plan: PlanOp, ctx: &OptCtx) -> PlanOp {
    match plan {
        PlanOp::Filter { predicates, child } => apply_filter_rules(predicates, *child, ctx),
        PlanOp::Hinted { hints, child } => PlanOp::Hinted {
            hints,
            child: Box::new(apply_rules(*child, ctx)),
        },
        other => other,
    }
}

/// All Filter-centric rules in one place.
fn apply_filter_rules(predicates: Vec<Predicate>, child: PlanOp, ctx: &OptCtx) -> PlanOp {
    match child {
        // Rule 1: Filter(Filter(X)) → Filter(X) with merged predicates.
        PlanOp::Filter {
            predicates: inner_preds,
            child: inner_child,
        } => {
            let mut merged = predicates;
            merged.extend(inner_preds);
            apply_filter_rules(merged, *inner_child, ctx)
        }

        // Rule 2: Filter(Sort(X)) → Sort(Filter(X)).
        PlanOp::Sort {
            sort_specs,
            child: sort_child,
        } => PlanOp::Sort {
            sort_specs,
            child: Box::new(apply_filter_rules(predicates, *sort_child, ctx)),
        },

        // Rule 3: Filter(Project(X)) — split & rewrite through alias map.
        PlanOp::Project {
            column_name_map,
            child: proj_child,
        } => push_filter_through_project(predicates, column_name_map, *proj_child, ctx),

        // Rule 4 + 5: Filter(Cross(L, R)) — split by side, recognise joins.
        PlanOp::Cross { left, right } => push_filter_through_cross(predicates, left, right, ctx),

        // Rule (bonus): push single-side predicates into EqJoin / RangeJoin
        // children if they only reference one side.
        PlanOp::EqJoin {
            eq_columns,
            left,
            right,
        } => push_filter_into_join(predicates, eq_columns, Vec::new(), left, right, ctx),
        PlanOp::RangeJoin {
            conditions,
            left,
            right,
        } => push_filter_into_range_join(predicates, conditions, left, right, ctx),

        // No rule fires — keep Filter as-is.
        other => PlanOp::Filter {
            predicates,
            child: Box::new(other),
        },
    }
}

// ---------------------------------------------------------------------------
// Rule 3 — Filter pushdown through Project
// ---------------------------------------------------------------------------

fn push_filter_through_project(
    predicates: Vec<Predicate>,
    column_name_map: Vec<(String, String)>,
    child: PlanOp,
    ctx: &OptCtx,
) -> PlanOp {
    // Inverse map: output alias (to) → source column (from).
    let inverse: HashMap<&str, &str> = column_name_map
        .iter()
        .map(|(from, to)| (to.as_str(), from.as_str()))
        .collect();

    let mut pushable = Vec::new();
    let mut remaining = Vec::new();

    for pred in predicates {
        match rewrite_predicate(&pred, &inverse) {
            Some(rewritten) => pushable.push(rewritten),
            None => remaining.push(pred),
        }
    }

    // Pushed filters may trigger further rules below the Project.
    let mut result = child;
    if !pushable.is_empty() {
        result = apply_filter_rules(pushable, result, ctx);
    }
    result = PlanOp::Project {
        column_name_map,
        child: Box::new(result),
    };
    if !remaining.is_empty() {
        result = PlanOp::Filter {
            predicates: remaining,
            child: Box::new(result),
        };
    }
    result
}

/// Tries to rewrite a predicate through the inverse alias map.  Returns
/// `None` if any referenced column is not in the map.
fn rewrite_predicate(pred: &Predicate, inverse: &HashMap<&str, &str>) -> Option<Predicate> {
    let new_col = inverse.get(pred.column_name.as_str())?;
    let new_value = match &pred.value {
        ComparisionValue::Column(name) => {
            let resolved = inverse.get(name.as_str())?;
            ComparisionValue::Column(resolved.to_string())
        }
        other => other.clone(),
    };
    Some(Predicate {
        column_name: new_col.to_string(),
        operator: pred.operator.clone(),
        value: new_value,
    })
}

// ---------------------------------------------------------------------------
// Rule 4 + 5 — Filter pushdown through Cross, join recognition
// ---------------------------------------------------------------------------

fn push_filter_through_cross(
    predicates: Vec<Predicate>,
    mut left: Box<PlanOp>,
    mut right: Box<PlanOp>,
    ctx: &OptCtx,
) -> PlanOp {
    let left_cols = collect_columns(&left, ctx.db);
    let right_cols = collect_columns(&right, ctx.db);

    let mut left_preds = Vec::new();
    let mut right_preds = Vec::new();
    let mut cross_preds = Vec::new();

    for pred in predicates {
        match classify_predicate(&pred, &left_cols, &right_cols) {
            Side::Left => left_preds.push(pred),
            Side::Right => right_preds.push(pred),
            Side::Both | Side::Neither => cross_preds.push(pred),
        }
    }

    // Push single-side predicates into children (may trigger more rules).
    if !left_preds.is_empty() {
        left = Box::new(apply_filter_rules(left_preds, *left, ctx));
    }
    if !right_preds.is_empty() {
        right = Box::new(apply_filter_rules(right_preds, *right, ctx));
    }

    // --- Join recognition from the cross-predicates ---
    let mut eq_pairs: Vec<(String, String)> = Vec::new();
    let mut range_conds: Vec<RangeCondition> = Vec::new();
    let mut remaining = Vec::new();

    for pred in cross_preds {
        if let ComparisionValue::Column(ref rhs_col) = pred.value {
            let lhs_left = left_cols.contains(&pred.column_name);

            match &pred.operator {
                ComparisionOperator::EQ => {
                    // Normalise: (left_col, right_col).
                    if lhs_left {
                        eq_pairs.push((pred.column_name.clone(), rhs_col.clone()));
                    } else {
                        eq_pairs.push((rhs_col.clone(), pred.column_name.clone()));
                    }
                }
                ComparisionOperator::GT
                | ComparisionOperator::GTE
                | ComparisionOperator::LT
                | ComparisionOperator::LTE => {
                    if lhs_left {
                        range_conds.push(RangeCondition {
                            left_column: pred.column_name.clone(),
                            operator: pred.operator.clone(),
                            right_column: rhs_col.clone(),
                        });
                    } else {
                        range_conds.push(RangeCondition {
                            left_column: rhs_col.clone(),
                            operator: flip_op(&pred.operator),
                            right_column: pred.column_name.clone(),
                        });
                    }
                }
                // NE and others stay as residual filters.
                _ => remaining.push(pred),
            }
        } else {
            // Literal comparison that touches both sides — not possible for a
            // literal, so treat as residual.
            remaining.push(pred);
        }
    }

    // Build the physical join node (prefer EqJoin when possible).
    let mut result: PlanOp;
    if !eq_pairs.is_empty() {
        // Demote range conditions to residual filters above the EqJoin.
        for cond in range_conds {
            remaining.push(range_cond_to_predicate(cond));
        }
        // Build a left-deep multi-way join tree across the entire Cross
        // region, so predicates like:
        //   (A.x = C.x) AND (B.y = C.y)
        // do not force a base Cross(A, B) before joining with C.
        let mut leaves = Vec::new();
        flatten_cross(PlanOp::Cross { left, right }, &mut leaves);
        let (join_tree, unused_eq_pairs) = build_multiway_eq_join(leaves, eq_pairs, ctx);
        for (l, r) in unused_eq_pairs {
            remaining.push(Predicate {
                column_name: l,
                operator: ComparisionOperator::EQ,
                value: ComparisionValue::Column(r),
            });
        }
        result = join_tree;
    } else if !range_conds.is_empty() {
        result = PlanOp::RangeJoin {
            conditions: range_conds,
            left,
            right,
        };
    } else {
        result = PlanOp::Cross { left, right };
    }

    if !remaining.is_empty() {
        result = PlanOp::Filter {
            predicates: remaining,
            child: Box::new(result),
        };
    }
    result
}

/// Flattens a Cross-tree into a list of leaves (left-to-right order).
fn flatten_cross(plan: PlanOp, out: &mut Vec<PlanOp>) {
    match plan {
        PlanOp::Cross { left, right } => {
            flatten_cross(*left, out);
            flatten_cross(*right, out);
        }
        other => out.push(other),
    }
}

/// Walks unary wrappers (Filter/Project/Sort) down to the base `Scan` and
/// returns the table_id, or `None` if we hit an unexpected binary node.
fn extract_base_scan_table_id(plan: &PlanOp) -> Option<&str> {
    match plan {
        PlanOp::Scan { table_id } => Some(table_id.as_str()),
        PlanOp::Filter { child, .. }
        | PlanOp::Project { child, .. }
        | PlanOp::Sort { child, .. }
        | PlanOp::Hinted { child, .. } => extract_base_scan_table_id(child),
        // Binary nodes under a Cross-region leaf are unexpected — treat as unknown.
        _ => None,
    }
}

/// Builds a left-deep join tree over all leaves in a flattened Cross region.
///
/// Seed policy:
///   * Highest EQ degree (number of equality edges touching the leaf).
///   * Tie-breaker 1: smaller base-table block size.
///   * Tie-breaker 2: lower original leaf index.
///
/// Attachment policy:
///   * At each step, if any remaining leaf is EQ-connected to the joined
///     side, pick by:
///       1) most connecting EQ predicates,
///       2) higher overall EQ degree in the original join graph,
///       3) smaller base-table block size,
///       4) lower original leaf index.
///   * Otherwise attach the smallest remaining leaf via Cross.
///
/// Returns `(plan, unused_eq_pairs)`.
fn build_multiway_eq_join(
    leaves: Vec<PlanOp>,
    mut eq_pairs: Vec<(String, String)>,
    ctx: &OptCtx,
) -> (PlanOp, Vec<(String, String)>) {
    debug_assert!(!leaves.is_empty());
    if leaves.len() == 1 {
        return (leaves.into_iter().next().unwrap(), eq_pairs);
    }

    // Precompute per-leaf metadata.
    let leaf_cols: Vec<HashSet<String>> = leaves
        .iter()
        .map(|p| collect_columns(p, ctx.db))
        .collect();
    let leaf_sizes: Vec<u64> = leaves
        .iter()
        .map(|p| {
            extract_base_scan_table_id(p)
                .and_then(|tid| ctx.base_blocks.get(tid).copied())
                .unwrap_or(u64::MAX)
        })
        .collect();

    // Degree per leaf in the EQ join graph.
    let mut degree = vec![0usize; leaves.len()];
    for (a, b) in &eq_pairs {
        let ai = leaf_cols.iter().position(|s| s.contains(a));
        let bi = leaf_cols.iter().position(|s| s.contains(b));
        if let (Some(i), Some(j)) = (ai, bi) {
            if i != j {
                degree[i] += 1;
                degree[j] += 1;
            }
        }
    }

    // Seed: highest degree, then smaller leaf_size, then lower index.
    let mut seed = 0usize;
    for i in 1..leaves.len() {
        let take = degree[i] > degree[seed]
            || (degree[i] == degree[seed] && leaf_sizes[i] < leaf_sizes[seed])
            || (degree[i] == degree[seed] && leaf_sizes[i] == leaf_sizes[seed] && i < seed);
        if take {
            seed = i;
        }
    }

    let mut leaf_plans: Vec<Option<PlanOp>> = leaves.into_iter().map(Some).collect();
    let mut joined_plan = leaf_plans[seed].take().unwrap();
    let mut joined_cols = leaf_cols[seed].clone();

    let mut remaining: Vec<usize> = (0..leaf_plans.len()).filter(|&i| i != seed).collect();

    while !remaining.is_empty() {
        // Collect all leaves that connect to joined_cols via at least one EQ pair.
        // For each, record the oriented conds and which eq_pairs they consume.
        let mut connected: Vec<(usize, usize, Vec<(String, String)>, Vec<usize>)> = Vec::new();

        for (pos, &leaf_idx) in remaining.iter().enumerate() {
            let cols_i = &leaf_cols[leaf_idx];
            let mut conds = Vec::new();
            let mut used = Vec::new();

            for (pair_idx, (a, b)) in eq_pairs.iter().enumerate() {
                let a_in_i = cols_i.contains(a);
                let b_in_i = cols_i.contains(b);
                if a_in_i == b_in_i {
                    continue;
                }

                // Orient as: (left_col_from_joined_plan, right_col_from_leaf).
                let (col_i, col_joined) = if a_in_i { (a, b) } else { (b, a) };
                if joined_cols.contains(col_joined) {
                    conds.push((col_joined.clone(), col_i.clone()));
                    used.push(pair_idx);
                }
            }

            if !conds.is_empty() {
                connected.push((pos, leaf_idx, conds, used));
            }
        }

        if !connected.is_empty() {
            // Pick by:
            //   1) most connecting pairs into the current joined set
            //   2) higher original EQ degree (keep highly-connected hubs early)
            //   3) smaller base size
            //   4) lower original index
            let mut best = 0usize;
            for i in 1..connected.len() {
                let (_, li, ci, _) = &connected[i];
                let (_, lb, cb, _) = &connected[best];
                let si = leaf_sizes[*li];
                let sb = leaf_sizes[*lb];
                let di = degree[*li];
                let db = degree[*lb];
                let take = ci.len() > cb.len()
                    || (ci.len() == cb.len() && di > db)
                    || (ci.len() == cb.len() && di == db && si < sb)
                    || (ci.len() == cb.len() && di == db && si == sb && li < lb);
                if take {
                    best = i;
                }
            }
            let (pos, leaf_idx, conds, used_idx) = connected.swap_remove(best);
            // Drop the chosen entry's borrow by removing from `remaining`.
            remaining.remove(pos);
            for idx in used_idx.into_iter().rev() {
                eq_pairs.remove(idx);
            }

            let right_plan = leaf_plans[leaf_idx].take().unwrap();
            joined_plan = PlanOp::EqJoin {
                eq_columns: conds,
                left: Box::new(joined_plan),
                right: Box::new(right_plan),
            };
            joined_cols.extend(leaf_cols[leaf_idx].iter().cloned());
        } else {
            // No connected leaf — attach the globally smallest remaining via Cross.
            let mut best = 0usize;
            for i in 1..remaining.len() {
                let li = remaining[i];
                let lb = remaining[best];
                if leaf_sizes[li] < leaf_sizes[lb]
                    || (leaf_sizes[li] == leaf_sizes[lb] && li < lb)
                {
                    best = i;
                }
            }
            let leaf_idx = remaining.remove(best);
            let right_plan = leaf_plans[leaf_idx].take().unwrap();
            joined_plan = PlanOp::Cross {
                left: Box::new(joined_plan),
                right: Box::new(right_plan),
            };
            joined_cols.extend(leaf_cols[leaf_idx].iter().cloned());
        }
    }

    (joined_plan, eq_pairs)
}

// ---------------------------------------------------------------------------
// Bonus: push single-side predicates into existing join children
// ---------------------------------------------------------------------------

fn push_filter_into_join(
    predicates: Vec<Predicate>,
    eq_columns: Vec<(String, String)>,
    extra_range: Vec<RangeCondition>,
    mut left: Box<PlanOp>,
    mut right: Box<PlanOp>,
    ctx: &OptCtx,
) -> PlanOp {
    let left_cols = collect_columns(&left, ctx.db);
    let right_cols = collect_columns(&right, ctx.db);

    let mut remaining = Vec::new();
    let mut left_preds = Vec::new();
    let mut right_preds = Vec::new();

    for pred in predicates {
        match classify_predicate(&pred, &left_cols, &right_cols) {
            Side::Left => left_preds.push(pred),
            Side::Right => right_preds.push(pred),
            _ => remaining.push(pred),
        }
    }

    if !left_preds.is_empty() {
        left = Box::new(apply_filter_rules(left_preds, *left, ctx));
    }
    if !right_preds.is_empty() {
        right = Box::new(apply_filter_rules(right_preds, *right, ctx));
    }

    let mut result: PlanOp = if extra_range.is_empty() {
        PlanOp::EqJoin {
            eq_columns,
            left,
            right,
        }
    } else {
        // Shouldn't normally happen but handle defensively.
        for cond in extra_range {
            remaining.push(range_cond_to_predicate(cond));
        }
        PlanOp::EqJoin {
            eq_columns,
            left,
            right,
        }
    };

    if !remaining.is_empty() {
        result = PlanOp::Filter {
            predicates: remaining,
            child: Box::new(result),
        };
    }
    result
}

fn push_filter_into_range_join(
    predicates: Vec<Predicate>,
    conditions: Vec<RangeCondition>,
    mut left: Box<PlanOp>,
    mut right: Box<PlanOp>,
    ctx: &OptCtx,
) -> PlanOp {
    let left_cols = collect_columns(&left, ctx.db);
    let right_cols = collect_columns(&right, ctx.db);

    let mut remaining = Vec::new();
    let mut left_preds = Vec::new();
    let mut right_preds = Vec::new();

    for pred in predicates {
        match classify_predicate(&pred, &left_cols, &right_cols) {
            Side::Left => left_preds.push(pred),
            Side::Right => right_preds.push(pred),
            _ => remaining.push(pred),
        }
    }

    if !left_preds.is_empty() {
        left = Box::new(apply_filter_rules(left_preds, *left, ctx));
    }
    if !right_preds.is_empty() {
        right = Box::new(apply_filter_rules(right_preds, *right, ctx));
    }

    let mut result: PlanOp = PlanOp::RangeJoin {
        conditions,
        left,
        right,
    };
    if !remaining.is_empty() {
        result = PlanOp::Filter {
            predicates: remaining,
            child: Box::new(result),
        };
    }
    result
}

// ---------------------------------------------------------------------------
// Column set collection
// ---------------------------------------------------------------------------

/// Returns the set of column names that `plan` produces.
fn collect_columns(plan: &PlanOp, ctx: &DbContext) -> HashSet<String> {
    match plan {
        PlanOp::Scan { table_id } => ctx
            .get_table_specs()
            .iter()
            .find(|t| t.name == *table_id)
            .map(|t| {
                t.column_specs
                    .iter()
                    .map(|c| c.column_name.clone())
                    .collect()
            })
            .unwrap_or_default(),

        PlanOp::Filter { child, .. }
        | PlanOp::Sort { child, .. }
        | PlanOp::Hinted { child, .. } => collect_columns(child, ctx),

        PlanOp::Project {
            column_name_map, ..
        } => column_name_map.iter().map(|(_, to)| to.clone()).collect(),

        PlanOp::Cross { left, right }
        | PlanOp::EqJoin { left, right, .. }
        | PlanOp::RangeJoin { left, right, .. } => {
            let mut cols = collect_columns(left, ctx);
            cols.extend(collect_columns(right, ctx));
            cols
        }
    }
}

// ---------------------------------------------------------------------------
// Predicate classification
// ---------------------------------------------------------------------------

enum Side {
    Left,
    Right,
    Both,
    Neither,
}

/// Returns which side of a binary (Cross/Join) a predicate belongs to.
fn classify_predicate(
    pred: &Predicate,
    left_cols: &HashSet<String>,
    right_cols: &HashSet<String>,
) -> Side {
    let mut touches_left = false;
    let mut touches_right = false;

    let check = |col: &str, tl: &mut bool, tr: &mut bool| {
        if left_cols.contains(col) {
            *tl = true;
        }
        if right_cols.contains(col) {
            *tr = true;
        }
    };

    check(&pred.column_name, &mut touches_left, &mut touches_right);
    if let ComparisionValue::Column(ref rhs) = pred.value {
        check(rhs, &mut touches_left, &mut touches_right);
    }

    match (touches_left, touches_right) {
        (true, false) => Side::Left,
        (false, true) => Side::Right,
        (true, true) => Side::Both,
        (false, false) => Side::Neither,
    }
}

// ---------------------------------------------------------------------------
// Operator helpers
// ---------------------------------------------------------------------------

/// Flips a range comparison (used when the LHS of a predicate comes from the
/// right child and we need to normalise `left_col <op> right_col`).
fn flip_op(op: &ComparisionOperator) -> ComparisionOperator {
    match op {
        ComparisionOperator::GT => ComparisionOperator::LT,
        ComparisionOperator::GTE => ComparisionOperator::LTE,
        ComparisionOperator::LT => ComparisionOperator::GT,
        ComparisionOperator::LTE => ComparisionOperator::GTE,
        other => other.clone(),
    }
}

/// Converts a normalised `RangeCondition` back into a `Predicate` (for cases
/// where range conditions must be kept as residual filters).
fn range_cond_to_predicate(cond: RangeCondition) -> Predicate {
    Predicate {
        column_name: cond.left_column,
        operator: cond.operator,
        value: ComparisionValue::Column(cond.right_column),
    }
}

// ---------------------------------------------------------------------------
// Projection pushdown (column pruning)
// ---------------------------------------------------------------------------
//
// A top-down pass that pushes identity projections below EqJoin / Cross /
// RangeJoin nodes so that only the columns actually needed by the rest of
// the plan flow through the expensive join operators.

/// Returns the columns produced by `plan` in a stable order (schema order
/// for scans, map order for projects, left-then-right for joins / crosses).
fn collect_columns_ordered(plan: &PlanOp, ctx: &DbContext) -> Vec<String> {
    match plan {
        PlanOp::Scan { table_id } => ctx
            .get_table_specs()
            .iter()
            .find(|t| t.name == *table_id)
            .map(|t| {
                t.column_specs
                    .iter()
                    .map(|c| c.column_name.clone())
                    .collect()
            })
            .unwrap_or_default(),

        PlanOp::Filter { child, .. }
        | PlanOp::Sort { child, .. }
        | PlanOp::Hinted { child, .. } => {
            collect_columns_ordered(child, ctx)
        }

        PlanOp::Project {
            column_name_map, ..
        } => column_name_map.iter().map(|(_, to)| to.clone()).collect(),

        PlanOp::Cross { left, right }
        | PlanOp::EqJoin { left, right, .. }
        | PlanOp::RangeJoin { left, right, .. } => {
            let mut cols = collect_columns_ordered(left, ctx);
            cols.extend(collect_columns_ordered(right, ctx));
            cols
        }
    }
}

/// Extracts all column names referenced by a set of predicates.
fn predicate_columns(preds: &[Predicate]) -> HashSet<String> {
    let mut cols = HashSet::new();
    for p in preds {
        cols.insert(p.column_name.clone());
        if let ComparisionValue::Column(ref c) = p.value {
            cols.insert(c.clone());
        }
    }
    cols
}

/// Extracts column names from sort specifications.
fn sort_key_columns(specs: &[SortSpec]) -> HashSet<String> {
    specs.iter().map(|s| s.column_name.clone()).collect()
}

/// Extracts (left-side columns, right-side columns) from range conditions.
fn range_cond_columns(conds: &[RangeCondition]) -> (HashSet<String>, HashSet<String>) {
    let mut left = HashSet::new();
    let mut right = HashSet::new();
    for c in conds {
        left.insert(c.left_column.clone());
        right.insert(c.right_column.clone());
    }
    (left, right)
}

/// Wraps `child` in an identity `Project` that keeps only the columns in
/// `needed`, preserving the child's original column order.  Returns `child`
/// unchanged if no pruning is necessary.
fn insert_identity_project_if_needed(
    child: PlanOp,
    needed: &HashSet<String>,
    ctx: &DbContext,
) -> PlanOp {
    let child_cols = collect_columns_ordered(&child, ctx);
    // No pruning needed if child already produces exactly the required set.
    if child_cols.len() == needed.len() && child_cols.iter().all(|c| needed.contains(c)) {
        return child;
    }
    let mappings: Vec<(String, String)> = child_cols
        .into_iter()
        .filter(|c| needed.contains(c))
        .map(|c| (c.clone(), c))
        .collect();
    if mappings.is_empty() {
        return child; // safety: never produce a zero-column project
    }
    PlanOp::Project {
        column_name_map: mappings,
        child: Box::new(child),
    }
}

/// Entry point: computes root-required columns and starts the top-down prune.
fn apply_projection_pushdown(plan: PlanOp, ctx: &DbContext) -> PlanOp {
    let root_cols: HashSet<String> = collect_columns_ordered(&plan, ctx)
        .into_iter()
        .collect();
    prune_node(plan, root_cols, ctx)
}

/// Recursive top-down column pruning.
fn prune_node(plan: PlanOp, required: HashSet<String>, ctx: &DbContext) -> PlanOp {
    match plan {
        // Leaf — parent (EqJoin/Cross) wraps with identity project if needed.
        PlanOp::Scan { .. } => plan,

        PlanOp::Project {
            column_name_map,
            child,
        } => {
            // Keep only mappings whose output alias is in `required`.
            let kept: Vec<(String, String)> = column_name_map
                .into_iter()
                .filter(|(_, to)| required.contains(to))
                .collect();
            // Child must produce the source columns of the kept mappings.
            let child_required: HashSet<String> =
                kept.iter().map(|(from, _)| from.clone()).collect();
            let pruned_child = prune_node(*child, child_required, ctx);
            PlanOp::Project {
                column_name_map: kept,
                child: Box::new(pruned_child),
            }
        }

        PlanOp::Filter { predicates, child } => {
            let mut child_required = required;
            child_required.extend(predicate_columns(&predicates));
            let pruned_child = prune_node(*child, child_required, ctx);
            PlanOp::Filter {
                predicates,
                child: Box::new(pruned_child),
            }
        }

        PlanOp::Sort { sort_specs, child } => {
            let mut child_required = required;
            child_required.extend(sort_key_columns(&sort_specs));
            let pruned_child = prune_node(*child, child_required, ctx);
            PlanOp::Sort {
                sort_specs,
                child: Box::new(pruned_child),
            }
        }

        PlanOp::EqJoin {
            eq_columns,
            left,
            right,
        } => {
            let left_cols = collect_columns(&left, ctx);
            let right_cols = collect_columns(&right, ctx);

            let mut left_req: HashSet<String> = required
                .iter()
                .filter(|c| left_cols.contains(*c))
                .cloned()
                .collect();
            let mut right_req: HashSet<String> = required
                .iter()
                .filter(|c| right_cols.contains(*c))
                .cloned()
                .collect();

            // Join keys must survive pruning.
            for (l, r) in &eq_columns {
                left_req.insert(l.clone());
                right_req.insert(r.clone());
            }

            let pruned_left = prune_node(*left, left_req.clone(), ctx);
            let pruned_right = prune_node(*right, right_req.clone(), ctx);

            let wrapped_left =
                insert_identity_project_if_needed(pruned_left, &left_req, ctx);
            let wrapped_right =
                insert_identity_project_if_needed(pruned_right, &right_req, ctx);

            PlanOp::EqJoin {
                eq_columns,
                left: Box::new(wrapped_left),
                right: Box::new(wrapped_right),
            }
        }

        PlanOp::Cross { left, right } => {
            let left_cols = collect_columns(&left, ctx);
            let right_cols = collect_columns(&right, ctx);

            let left_req: HashSet<String> = required
                .iter()
                .filter(|c| left_cols.contains(*c))
                .cloned()
                .collect();
            let right_req: HashSet<String> = required
                .iter()
                .filter(|c| right_cols.contains(*c))
                .cloned()
                .collect();

            let pruned_left = prune_node(*left, left_req.clone(), ctx);
            let pruned_right = prune_node(*right, right_req.clone(), ctx);

            let wrapped_left =
                insert_identity_project_if_needed(pruned_left, &left_req, ctx);
            let wrapped_right =
                insert_identity_project_if_needed(pruned_right, &right_req, ctx);

            PlanOp::Cross {
                left: Box::new(wrapped_left),
                right: Box::new(wrapped_right),
            }
        }

        PlanOp::RangeJoin {
            conditions,
            left,
            right,
        } => {
            let left_cols = collect_columns(&left, ctx);
            let right_cols = collect_columns(&right, ctx);

            let mut left_req: HashSet<String> = required
                .iter()
                .filter(|c| left_cols.contains(*c))
                .cloned()
                .collect();
            let mut right_req: HashSet<String> = required
                .iter()
                .filter(|c| right_cols.contains(*c))
                .cloned()
                .collect();

            // Condition columns must survive pruning.
            let (cond_left, cond_right) = range_cond_columns(&conditions);
            left_req.extend(cond_left);
            right_req.extend(cond_right);

            let pruned_left = prune_node(*left, left_req.clone(), ctx);
            let pruned_right = prune_node(*right, right_req.clone(), ctx);

            let wrapped_left =
                insert_identity_project_if_needed(pruned_left, &left_req, ctx);
            let wrapped_right =
                insert_identity_project_if_needed(pruned_right, &right_req, ctx);

            PlanOp::RangeJoin {
                conditions,
                left: Box::new(wrapped_left),
                right: Box::new(wrapped_right),
            }
        }
        PlanOp::Hinted { hints, child } => PlanOp::Hinted {
            hints,
            child: Box::new(prune_node(*child, required, ctx)),
        },
    }
}

// ---------------------------------------------------------------------------
// Pattern-based hinting (query-shape based; no query-id assumptions)
// ---------------------------------------------------------------------------

fn apply_pattern_hints(plan: PlanOp, ctx: &OptCtx) -> PlanOp {
    annotate_patterns(plan, ctx)
}

fn annotate_patterns(plan: PlanOp, ctx: &OptCtx) -> PlanOp {
    let plan = match plan {
        PlanOp::Scan { .. } => plan,
        PlanOp::Filter { predicates, child } => PlanOp::Filter {
            predicates,
            child: Box::new(annotate_patterns(*child, ctx)),
        },
        PlanOp::Project {
            column_name_map,
            child,
        } => PlanOp::Project {
            column_name_map,
            child: Box::new(annotate_patterns(*child, ctx)),
        },
        PlanOp::Sort { sort_specs, child } => PlanOp::Sort {
            sort_specs,
            child: Box::new(annotate_patterns(*child, ctx)),
        },
        PlanOp::Cross { left, right } => PlanOp::Cross {
            left: Box::new(annotate_patterns(*left, ctx)),
            right: Box::new(annotate_patterns(*right, ctx)),
        },
        PlanOp::EqJoin {
            eq_columns,
            left,
            right,
        } => PlanOp::EqJoin {
            eq_columns,
            left: Box::new(annotate_patterns(*left, ctx)),
            right: Box::new(annotate_patterns(*right, ctx)),
        },
        PlanOp::RangeJoin {
            conditions,
            left,
            right,
        } => PlanOp::RangeJoin {
            conditions,
            left: Box::new(annotate_patterns(*left, ctx)),
            right: Box::new(annotate_patterns(*right, ctx)),
        },
        PlanOp::Hinted { hints, child } => {
            let child = annotate_patterns(*child, ctx);
            PlanOp::Hinted {
                hints,
                child: Box::new(child),
            }
        }
    };

    let feats = analyze_features(&plan);
    let mut hints = PlanHints::default();

    if let Some(prefix) = match_large_scan_sort_low_cardinality_prefix(&plan, &feats, ctx) {
        let _rule = PatternRule::LargeScanSortWithLowCardinalityPrefix;
        hints.bucket_sort_prefix_len = Some(prefix);
    }

    if let Some(df) = match_star_join_with_selective_dims(&plan, &feats, ctx) {
        let _rule = PatternRule::StarJoinWithSelectiveDims;
        hints.dynamic_filters.push(df);
        hints.late_materialization = true;
    } else if let Some(df) = match_generic_eq_chain_with_selective_leaf(&plan, &feats, ctx) {
        let _rule = PatternRule::GenericEqJoinChainWithSelectiveLeaf;
        hints.dynamic_filters.push(df);
    }

    if let Some(spec) = match_self_join_eq_plus_neq(&plan, &feats, ctx) {
        let _rule = PatternRule::SelfJoinEqPlusIneqRightSideUnused;
        hints.self_join_count_expand = Some(spec);
    }

    wrap_hints(plan, hints)
}

fn analyze_features(plan: &PlanOp) -> PlanFeatures {
    fn walk(plan: &PlanOp, out: &mut PlanFeatures) {
        match plan {
            PlanOp::Scan { table_id } => out.base_tables.push(table_id.clone()),
            PlanOp::Filter { predicates, child } => {
                for p in predicates {
                    if !matches!(p.value, ComparisionValue::Column(_)) {
                        out.literal_predicates += 1;
                    }
                    match p.operator {
                        ComparisionOperator::EQ => out.eq_predicates += 1,
                        ComparisionOperator::NE => out.ne_predicates += 1,
                        _ => {}
                    }
                }
                walk(child, out);
            }
            PlanOp::Project { child, .. } => walk(child, out),
            PlanOp::Sort { sort_specs, child } => {
                out.sort_keys = sort_specs.iter().map(|s| s.column_name.clone()).collect();
                walk(child, out);
            }
            PlanOp::Cross { left, right }
            | PlanOp::EqJoin { left, right, .. }
            | PlanOp::RangeJoin { left, right, .. } => {
                walk(left, out);
                walk(right, out);
            }
            PlanOp::Hinted { child, .. } => walk(child, out),
        }
    }

    let mut feats = PlanFeatures::default();
    walk(plan, &mut feats);
    let mut seen = HashSet::new();
    feats.has_self_join = false;
    for t in &feats.base_tables {
        if !seen.insert(t.clone()) {
            feats.has_self_join = true;
            break;
        }
    }
    feats
}

fn estimate_plan_blocks(plan: &PlanOp, ctx: &OptCtx) -> u64 {
    let mut sum = 0u64;
    for tid in collect_base_tables(plan) {
        sum = sum.saturating_add(ctx.base_blocks.get(&tid).copied().unwrap_or(u64::MAX / 8));
    }
    sum
}

fn collect_base_tables(plan: &PlanOp) -> Vec<String> {
    fn walk(plan: &PlanOp, out: &mut Vec<String>) {
        match plan {
            PlanOp::Scan { table_id } => out.push(table_id.clone()),
            PlanOp::Filter { child, .. }
            | PlanOp::Project { child, .. }
            | PlanOp::Sort { child, .. }
            | PlanOp::Hinted { child, .. } => walk(child, out),
            PlanOp::Cross { left, right }
            | PlanOp::EqJoin { left, right, .. }
            | PlanOp::RangeJoin { left, right, .. } => {
                walk(left, out);
                walk(right, out);
            }
        }
    }

    let mut v = Vec::new();
    walk(plan, &mut v);
    v
}

fn match_large_scan_sort_low_cardinality_prefix(
    plan: &PlanOp,
    _feats: &PlanFeatures,
    ctx: &OptCtx,
) -> Option<usize> {
    let (sort_specs, child) = match plan {
        PlanOp::Sort { sort_specs, child } => (sort_specs, child.as_ref()),
        _ => return None,
    };
    if sort_specs.is_empty() {
        return None;
    }
    // Require at least moderate input size before applying special sort path.
    if estimate_plan_blocks(child, ctx) < 4096 {
        return None;
    }
    let is_low_card_name = |c: &str| {
        c.contains("flag")
            || c.contains("status")
            || c.contains("segment")
            || c.contains("region")
            || c.contains("type")
    };

    if is_low_card_name(&sort_specs[0].column_name) {
        if sort_specs.len() > 1 && is_low_card_name(&sort_specs[1].column_name) {
            Some(2)
        } else {
            Some(1)
        }
    } else {
        None
    }
}

fn match_star_join_with_selective_dims(
    plan: &PlanOp,
    _feats: &PlanFeatures,
    ctx: &OptCtx,
) -> Option<DynamicFilterSpec> {
    let (eq_columns, left, right) = match plan {
        PlanOp::EqJoin {
            eq_columns,
            left,
            right,
        } if !eq_columns.is_empty() => (eq_columns, left.as_ref(), right.as_ref()),
        _ => return None,
    };

    let left_blocks = estimate_plan_blocks(left, ctx);
    let right_blocks = estimate_plan_blocks(right, ctx);
    let left_lits = analyze_features(left).literal_predicates;
    let right_lits = analyze_features(right).literal_predicates;

    let (build_on_left, selective_literals, smaller_ok) = if left_blocks <= right_blocks {
        (
            true,
            left_lits,
            left_blocks.saturating_mul(8) <= right_blocks && left_blocks < 2048,
        )
    } else {
        (
            false,
            right_lits,
            right_blocks.saturating_mul(8) <= left_blocks && right_blocks < 2048,
        )
    };

    if !smaller_ok || selective_literals == 0 {
        return None;
    }

    let (lcol, rcol) = &eq_columns[0];
    Some(DynamicFilterSpec {
        build_on_left,
        build_column: if build_on_left {
            lcol.clone()
        } else {
            rcol.clone()
        },
        probe_column: if build_on_left {
            rcol.clone()
        } else {
            lcol.clone()
        },
        max_keys: 64_000,
    })
}

fn match_generic_eq_chain_with_selective_leaf(
    plan: &PlanOp,
    feats: &PlanFeatures,
    ctx: &OptCtx,
) -> Option<DynamicFilterSpec> {
    if feats.literal_predicates == 0 || feats.eq_predicates < 2 {
        return None;
    }
    match_star_join_with_selective_dims(plan, feats, ctx)
}

fn match_self_join_eq_plus_neq(
    plan: &PlanOp,
    feats: &PlanFeatures,
    _ctx: &OptCtx,
) -> Option<SelfJoinExpandSpec> {
    if !feats.has_self_join || feats.ne_predicates == 0 {
        return None;
    }
    let (predicates, eq_columns) = match plan {
        PlanOp::Filter { predicates, child } => match child.as_ref() {
            PlanOp::EqJoin { eq_columns, .. } if !eq_columns.is_empty() => (predicates, eq_columns),
            _ => return None,
        },
        _ => return None,
    };

    let mut neq_pair: Option<(String, String)> = None;
    for p in predicates {
        if !matches!(p.operator, ComparisionOperator::NE) {
            continue;
        }
        if let ComparisionValue::Column(rhs) = &p.value {
            neq_pair = Some((p.column_name.clone(), rhs.clone()));
            break;
        }
    }
    let (neq_left, neq_right) = neq_pair?;
    let (eq_left, eq_right) = eq_columns[0].clone();

    Some(SelfJoinExpandSpec {
        eq_left_column: eq_left,
        eq_right_column: eq_right,
        neq_left_column: neq_left,
        neq_right_column: neq_right,
    })
}

fn wrap_hints(plan: PlanOp, hints: PlanHints) -> PlanOp {
    if hints.dynamic_filters.is_empty()
        && !hints.late_materialization
        && hints.bucket_sort_prefix_len.is_none()
        && hints.self_join_count_expand.is_none()
    {
        return plan;
    }
    match plan {
        PlanOp::Hinted {
            hints: prev,
            child,
        } => PlanOp::Hinted {
            hints: merge_hints(prev, hints),
            child,
        },
        other => PlanOp::Hinted {
            hints,
            child: Box::new(other),
        },
    }
}

fn merge_hints(mut a: PlanHints, b: PlanHints) -> PlanHints {
    a.dynamic_filters.extend(b.dynamic_filters);
    a.late_materialization = a.late_materialization || b.late_materialization;
    if a.bucket_sort_prefix_len.is_none() {
        a.bucket_sort_prefix_len = b.bucket_sort_prefix_len;
    }
    if a.self_join_count_expand.is_none() {
        a.self_join_count_expand = b.self_join_count_expand;
    }
    a
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::DataType;
    use db_config::table::{ColumnSpec, TableSpec};

    fn mk_ctx(table_names: &[&str]) -> DbContext {
        let tables: Vec<TableSpec> = table_names
            .iter()
            .map(|name| TableSpec {
                name: (*name).to_string(),
                file_id: (*name).to_string(),
                column_specs: vec![ColumnSpec {
                    column_name: format!("{}_k", name.to_lowercase()),
                    data_type: DataType::Int32,
                    stats: None,
                }],
            })
            .collect();
        DbContext::from(tables).expect("failed to build test db context")
    }

    fn base_blocks(pairs: &[(&str, u64)]) -> HashMap<String, u64> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), *v))
            .collect()
    }

    fn scan_leaf_name(plan: &PlanOp) -> Option<String> {
        match plan {
            PlanOp::Scan { table_id } => Some(table_id.clone()),
            PlanOp::Filter { child, .. }
            | PlanOp::Project { child, .. }
            | PlanOp::Sort { child, .. }
            | PlanOp::Hinted { child, .. } => scan_leaf_name(child),
            _ => None,
        }
    }

    fn collect_leaf_order(plan: &PlanOp, out: &mut Vec<String>) {
        match plan {
            PlanOp::Cross { left, right }
            | PlanOp::EqJoin { left, right, .. }
            | PlanOp::RangeJoin { left, right, .. } => {
                collect_leaf_order(left, out);
                collect_leaf_order(right, out);
            }
            PlanOp::Filter { child, .. }
            | PlanOp::Project { child, .. }
            | PlanOp::Sort { child, .. }
            | PlanOp::Hinted { child, .. } => collect_leaf_order(child, out),
            _ => {
                if let Some(name) = scan_leaf_name(plan) {
                    out.push(name);
                }
            }
        }
    }

    fn leaf_order(plan: &PlanOp) -> Vec<String> {
        let mut out = Vec::new();
        collect_leaf_order(plan, &mut out);
        out
    }

    fn scans(names: &[&str]) -> Vec<PlanOp> {
        names
            .iter()
            .map(|name| PlanOp::Scan {
                table_id: (*name).to_string(),
            })
            .collect()
    }

    fn unwrap_hints(plan: &PlanOp) -> Option<&PlanHints> {
        match plan {
            PlanOp::Hinted { hints, .. } => Some(hints),
            _ => None,
        }
    }

    #[test]
    fn seed_prefers_higher_eq_degree_over_smaller_table_size() {
        let ctx = mk_ctx(&["A", "B", "C"]);
        let blocks = base_blocks(&[("A", 1), ("B", 2), ("C", 100)]);
        let opt = OptCtx {
            db: &ctx,
            base_blocks: &blocks,
        };
        let leaves = scans(&["A", "B", "C"]);
        let eq_pairs = vec![
            ("a_k".to_string(), "c_k".to_string()),
            ("b_k".to_string(), "c_k".to_string()),
        ];
        let (plan, unused) = build_multiway_eq_join(leaves, eq_pairs, &opt);
        assert!(unused.is_empty());
        let order = leaf_order(&plan);
        assert_eq!(order[0], "C");
    }

    #[test]
    fn connected_step_prefers_more_join_connections_before_size() {
        let ctx = mk_ctx(&["A", "B", "C", "D"]);
        let blocks = base_blocks(&[("A", 1), ("B", 2), ("C", 50), ("D", 100)]);
        let opt = OptCtx {
            db: &ctx,
            base_blocks: &blocks,
        };
        let leaves = scans(&["A", "B", "C", "D"]);
        let eq_pairs = vec![
            ("a_k".to_string(), "c_k".to_string()),
            ("b_k".to_string(), "c_k".to_string()),
            ("d_k".to_string(), "c_k".to_string()),
            ("a_k".to_string(), "d_k".to_string()),
        ];
        let (plan, unused) = build_multiway_eq_join(leaves, eq_pairs, &opt);
        assert!(unused.is_empty());
        let order = leaf_order(&plan);
        assert_eq!(order[0], "C");
        assert_eq!(order[1], "A");
        assert_eq!(order[2], "D");
    }

    #[test]
    fn connected_step_tie_prefers_higher_eq_degree_before_size() {
        let ctx = mk_ctx(&["A", "B", "C", "D"]);
        // B is smaller than D, but D has higher graph degree.
        let blocks = base_blocks(&[("A", 10), ("B", 1), ("C", 20), ("D", 100)]);
        let opt = OptCtx {
            db: &ctx,
            base_blocks: &blocks,
        };
        let leaves = scans(&["A", "B", "C", "D"]);
        let eq_pairs = vec![
            ("a_k".to_string(), "c_k".to_string()),
            ("b_k".to_string(), "c_k".to_string()),
            ("d_k".to_string(), "c_k".to_string()),
            ("a_k".to_string(), "d_k".to_string()),
        ];
        let (plan, unused) = build_multiway_eq_join(leaves, eq_pairs, &opt);
        assert!(unused.is_empty());
        let order = leaf_order(&plan);
        assert_eq!(order[0], "C");
        assert_eq!(order[1], "A");
        assert_eq!(order[2], "D");
        assert_eq!(order[3], "B");
    }

    #[test]
    fn seed_tie_breaks_by_original_position_when_degree_and_size_equal() {
        let ctx = mk_ctx(&["A", "B"]);
        let blocks = base_blocks(&[("A", 10), ("B", 10)]);
        let opt = OptCtx {
            db: &ctx,
            base_blocks: &blocks,
        };
        let leaves = scans(&["A", "B"]);
        let eq_pairs = vec![("a_k".to_string(), "b_k".to_string())];
        let (plan, unused) = build_multiway_eq_join(leaves, eq_pairs, &opt);
        assert!(unused.is_empty());
        let order = leaf_order(&plan);
        assert_eq!(order, vec!["A".to_string(), "B".to_string()]);
    }

    #[test]
    fn pattern_adds_bucket_sort_hint_for_low_cardinality_prefix_names() {
        let ctx = mk_ctx(&["lineitem"]);
        let blocks = base_blocks(&[("lineitem", 50_000)]);
        let opt = OptCtx {
            db: &ctx,
            base_blocks: &blocks,
        };
        let plan = PlanOp::Sort {
            sort_specs: vec![
                SortSpec {
                    column_name: "l_returnflag".to_string(),
                    ascending: true,
                },
                SortSpec {
                    column_name: "l_linestatus".to_string(),
                    ascending: true,
                },
            ],
            child: Box::new(PlanOp::Scan {
                table_id: "lineitem".to_string(),
            }),
        };
        let out = apply_pattern_hints(plan, &opt);
        let hints = unwrap_hints(&out).expect("expected hinted sort");
        assert_eq!(hints.bucket_sort_prefix_len, Some(2));
    }

    #[test]
    fn pattern_adds_dynamic_filter_hint_for_selective_small_side_eq_join() {
        let ctx = mk_ctx(&["small", "big"]);
        let blocks = base_blocks(&[("small", 128), ("big", 20_000)]);
        let opt = OptCtx {
            db: &ctx,
            base_blocks: &blocks,
        };
        let left = PlanOp::Filter {
            predicates: vec![Predicate {
                column_name: "small_k".to_string(),
                operator: ComparisionOperator::EQ,
                value: ComparisionValue::I32(7),
            }],
            child: Box::new(PlanOp::Scan {
                table_id: "small".to_string(),
            }),
        };
        let plan = PlanOp::EqJoin {
            eq_columns: vec![("small_k".to_string(), "big_k".to_string())],
            left: Box::new(left),
            right: Box::new(PlanOp::Scan {
                table_id: "big".to_string(),
            }),
        };
        let out = apply_pattern_hints(plan, &opt);
        let hints = unwrap_hints(&out).expect("expected hinted eq-join");
        assert!(!hints.dynamic_filters.is_empty());
        assert!(hints.dynamic_filters[0].build_on_left);
    }
}
