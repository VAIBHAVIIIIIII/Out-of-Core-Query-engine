//! Project operator — selects a subset of columns and optionally renames them.
//!
//! `ProjectData::column_name_map` is a `Vec<(from_name, to_name)>`.
//! For each row from the child, the output row contains `row[index_of(from)]`
//! for each pair, in that order, labeled with `to_name` in the output schema.
//! Row order from the child is preserved.

use anyhow::{Result, anyhow};

use crate::executor::Operator;
use crate::types::{Row, Schema};

// ---------------------------------------------------------------------------
// ProjectOperator
// ---------------------------------------------------------------------------

pub struct ProjectOperator {
    /// Output schema: `(to_name, data_type)` pairs in output-column order.
    schema: Schema,
    /// Child operator that supplies rows.
    child: Box<dyn Operator>,
    /// For each output column: its index in the child's row.
    /// Pre-computed at construction so `next_batch()` is just index lookups.
    source_indices: Vec<usize>,
    /// Maximum number of rows returned per `next_batch()` call.
    batch_size: usize,
    /// Overflow buffer for when child returns more rows than our batch_size.
    buffer: Vec<Row>,
}

impl ProjectOperator {
    /// Constructs a `ProjectOperator`.
    ///
    /// `column_name_map` — slice of `(from_name, to_name)` pairs from
    /// `ProjectData`.  Returns an error if any `from_name` is not found in
    /// the child's schema (should never happen for a valid query).
    pub fn new(
        child: Box<dyn Operator>,
        column_name_map: &[(String, String)],
        batch_size: usize,
    ) -> Result<Self> {
        let in_schema = child.schema();
        let mut out_columns = Vec::with_capacity(column_name_map.len());
        let mut source_indices = Vec::with_capacity(column_name_map.len());

        for (from, to) in column_name_map {
            let idx = in_schema
                .columns
                .iter()
                .position(|(name, _)| name == from)
                .ok_or_else(|| {
                    anyhow!(
                        "ProjectOperator: column '{}' not found in child schema {:?}",
                        from,
                        in_schema.columns.iter().map(|(n, _)| n).collect::<Vec<_>>()
                    )
                })?;

            let dtype = in_schema.columns[idx].1.clone();
            out_columns.push((to.clone(), dtype));
            source_indices.push(idx);
        }

        Ok(Self {
            schema: Schema::new(out_columns),
            child,
            source_indices,
            batch_size,
            buffer: Vec::new(),
        })
    }
}

impl Operator for ProjectOperator {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Returns the next batch of projected rows, up to `batch_size`.
    fn next_batch(&mut self) -> Vec<Row> {
        let mut batch = Vec::with_capacity(self.batch_size);

        // Drain overflow buffer first.
        let take = self.batch_size.min(self.buffer.len());
        if take > 0 {
            batch.extend(self.buffer.drain(..take));
        }

        while batch.len() < self.batch_size {
            let child_batch = self.child.next_batch();
            if child_batch.is_empty() {
                break;
            }
            for row in child_batch {
                let projected: Row = self
                    .source_indices
                    .iter()
                    .map(|&i| row[i].clone())
                    .collect();
                if batch.len() < self.batch_size {
                    batch.push(projected);
                } else {
                    self.buffer.push(projected);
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
