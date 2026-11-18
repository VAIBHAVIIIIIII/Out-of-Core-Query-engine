//! Filter operator — passes only rows that satisfy all predicates.
//!
//! Predicates are AND-ed together (a row must pass every one).
//! Evaluation short-circuits at the first failing predicate.
//!
//! Column indices are resolved once at construction so the hot path never
//! performs string-based schema lookups.

use common::{
    Data,
    query::{ComparisionOperator, ComparisionValue, Predicate},
};

use crate::executor::Operator;
use crate::types::{Row, Schema};

// ---------------------------------------------------------------------------
// Compiled predicate — resolved at construction, used in hot path
// ---------------------------------------------------------------------------

enum CompiledRhs {
    ColIdx(usize),
    Literal(Data),
}

struct CompiledPred {
    lhs_idx: usize,
    rhs: CompiledRhs,
    op: ComparisionOperator,
}

// ---------------------------------------------------------------------------
// FilterOperator
// ---------------------------------------------------------------------------

pub struct FilterOperator {
    /// Schema passthrough — Filter never adds, removes, or renames columns.
    schema: Schema,
    /// Child operator that supplies rows.
    child: Box<dyn Operator>,
    /// Predicates compiled to index-based form for fast evaluation.
    compiled: Vec<CompiledPred>,
    /// Maximum number of rows returned per `next_batch()` call.
    batch_size: usize,
    /// Overflow buffer: rows that passed the filter but didn't fit in the
    /// previous batch (because `batch_size` was reached).
    buffer: Vec<Row>,
}

impl FilterOperator {
    /// Constructs a `FilterOperator`.
    /// Column indices are resolved once here so `next_batch` needs no lookups.
    pub fn new(child: Box<dyn Operator>, predicates: &[Predicate], batch_size: usize) -> Self {
        let schema = child.schema().clone();
        let compiled = predicates
            .iter()
            .map(|pred| {
                let lhs_idx = schema.column_index(&pred.column_name);
                let rhs = match &pred.value {
                    ComparisionValue::Column(name) => {
                        CompiledRhs::ColIdx(schema.column_index(name))
                    }
                    ComparisionValue::I32(v) => CompiledRhs::Literal(Data::Int32(*v)),
                    ComparisionValue::I64(v) => CompiledRhs::Literal(Data::Int64(*v)),
                    ComparisionValue::F32(v) => CompiledRhs::Literal(Data::Float32(*v)),
                    ComparisionValue::F64(v) => CompiledRhs::Literal(Data::Float64(*v)),
                    ComparisionValue::String(s) => {
                        CompiledRhs::Literal(Data::String(s.clone()))
                    }
                };
                CompiledPred {
                    lhs_idx,
                    rhs,
                    op: pred.operator.clone(),
                }
            })
            .collect();
        Self {
            schema,
            child,
            compiled,
            batch_size,
            buffer: Vec::new(),
        }
    }

    /// Returns `true` iff every compiled predicate accepts `row`.
    fn passes_all(&self, row: &[Data]) -> bool {
        self.compiled.iter().all(|cp| {
            let lhs = &row[cp.lhs_idx];
            let rhs: &Data = match &cp.rhs {
                CompiledRhs::ColIdx(idx) => &row[*idx],
                CompiledRhs::Literal(d) => d,
            };
            match cp.op {
                ComparisionOperator::EQ => lhs == rhs,
                ComparisionOperator::NE => lhs != rhs,
                ComparisionOperator::GT => {
                    matches!(lhs.partial_cmp(rhs), Some(std::cmp::Ordering::Greater))
                }
                ComparisionOperator::GTE => matches!(
                    lhs.partial_cmp(rhs),
                    Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                ),
                ComparisionOperator::LT => {
                    matches!(lhs.partial_cmp(rhs), Some(std::cmp::Ordering::Less))
                }
                ComparisionOperator::LTE => matches!(
                    lhs.partial_cmp(rhs),
                    Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                ),
            }
        })
    }
}

impl Operator for FilterOperator {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Pulls batches from the child, filters them, and returns up to
    /// `batch_size` passing rows.  Excess passing rows are kept in an
    /// internal buffer for the next call.
    fn next_batch(&mut self) -> Vec<Row> {
        let mut batch = Vec::with_capacity(self.batch_size);

        // Drain overflow buffer first.
        let take = self.batch_size.min(self.buffer.len());
        if take > 0 {
            batch.extend(self.buffer.drain(..take));
        }

        // Pull from child until we have enough or child is exhausted.
        while batch.len() < self.batch_size {
            let child_batch = self.child.next_batch();
            if child_batch.is_empty() {
                break; // child exhausted
            }
            for row in child_batch {
                if self.passes_all(&row) {
                    if batch.len() < self.batch_size {
                        batch.push(row);
                    } else {
                        self.buffer.push(row);
                    }
                }
            }
        }
        batch
    }

    fn reset(&mut self) {
        self.child.reset();
        self.buffer.clear();
    }

    fn block_upper_bound(&self) -> Option<u64> {
        self.child.block_upper_bound()
    }
}
