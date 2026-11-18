use crate::executor::Operator;
use crate::types::{Row, Schema};

/// Placeholder late-materialization wrapper.
///
/// The optimizer can annotate a subtree with `late_materialization=true`.
/// This operator keeps semantics identical while preserving a dedicated
/// lowering hook for future row-id based late fetch.
pub struct LateFetchOperator {
    child: Box<dyn Operator>,
}

impl LateFetchOperator {
    pub fn new(child: Box<dyn Operator>) -> Self {
        Self { child }
    }
}

impl Operator for LateFetchOperator {
    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn next_batch(&mut self) -> Vec<Row> {
        self.child.next_batch()
    }

    fn reset(&mut self) {
        self.child.reset();
    }

    fn block_upper_bound(&self) -> Option<u64> {
        self.child.block_upper_bound()
    }
}
