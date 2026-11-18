use std::collections::HashMap;

use anyhow::Result;
use common::Data;

use crate::executor::Operator;
use crate::types::{Row, Schema};

pub struct CountExpandSelfJoinOperator {
    schema: Schema,
    left: Box<dyn Operator>,
    right: Box<dyn Operator>,
    left_eq_idx: usize,
    right_eq_idx: usize,
    left_neq_idx: usize,
    right_neq_idx: usize,
    batch_size: usize,
    prepared: bool,
    // eq_key -> total right rows count
    right_total: HashMap<Vec<u8>, usize>,
    // (eq_key, neq_value) -> count
    right_same_neq: HashMap<(Vec<u8>, Vec<u8>), usize>,
    buffer: Vec<Row>,
}

impl CountExpandSelfJoinOperator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left: Box<dyn Operator>,
        right: Box<dyn Operator>,
        eq_left_column: &str,
        eq_right_column: &str,
        neq_left_column: &str,
        neq_right_column: &str,
        batch_size: usize,
    ) -> Result<Self> {
        let schema = left.schema().clone();
        let left_eq_idx = left.schema().column_index(eq_left_column);
        let left_neq_idx = left.schema().column_index(neq_left_column);
        let right_eq_idx = right.schema().column_index(eq_right_column);
        let right_neq_idx = right.schema().column_index(neq_right_column);
        Ok(Self {
            schema,
            left,
            right,
            left_eq_idx,
            right_eq_idx,
            left_neq_idx,
            right_neq_idx,
            batch_size,
            prepared: false,
            right_total: HashMap::new(),
            right_same_neq: HashMap::new(),
            buffer: Vec::new(),
        })
    }

    fn ensure_prepared(&mut self) {
        if self.prepared {
            return;
        }
        self.prepared = true;
        self.right_total.clear();
        self.right_same_neq.clear();

        loop {
            let batch = self.right.next_batch();
            if batch.is_empty() {
                break;
            }
            for row in batch {
                let Some(eqk) = encode_key(&row[self.right_eq_idx]) else {
                    continue;
                };
                let Some(neqk) = encode_key(&row[self.right_neq_idx]) else {
                    continue;
                };
                *self.right_total.entry(eqk.clone()).or_insert(0) += 1;
                *self.right_same_neq.entry((eqk, neqk)).or_insert(0) += 1;
            }
        }
        self.right.reset();
    }
}

impl Operator for CountExpandSelfJoinOperator {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn next_batch(&mut self) -> Vec<Row> {
        self.ensure_prepared();
        let mut out = Vec::with_capacity(self.batch_size);

        let take = self.batch_size.min(self.buffer.len());
        if take > 0 {
            out.extend(self.buffer.drain(..take));
        }

        while out.len() < self.batch_size {
            let batch = self.left.next_batch();
            if batch.is_empty() {
                break;
            }
            for row in batch {
                let Some(eqk) = encode_key(&row[self.left_eq_idx]) else {
                    continue;
                };
                let Some(neqk) = encode_key(&row[self.left_neq_idx]) else {
                    continue;
                };
                let total = self.right_total.get(&eqk).copied().unwrap_or(0);
                if total == 0 {
                    continue;
                }
                let same = self
                    .right_same_neq
                    .get(&(eqk.clone(), neqk))
                    .copied()
                    .unwrap_or(0);
                let mult = total.saturating_sub(same);
                for _ in 0..mult {
                    if out.len() < self.batch_size {
                        out.push(row.clone());
                    } else {
                        self.buffer.push(row.clone());
                    }
                }
            }
        }

        out
    }

    fn reset(&mut self) {
        self.left.reset();
        self.right.reset();
        self.prepared = false;
        self.right_total.clear();
        self.right_same_neq.clear();
        self.buffer.clear();
    }

    fn block_upper_bound(&self) -> Option<u64> {
        self.left.block_upper_bound()
    }
}

fn encode_key(d: &Data) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(24);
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
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        Data::Float64(v) => {
            if v.is_nan() {
                return None;
            }
            out.push(3);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        Data::String(s) => {
            out.push(4);
            out.extend_from_slice(&(s.len() as u32).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::DataType;

    struct MockOp {
        schema: Schema,
        rows: Vec<Row>,
        idx: usize,
    }

    impl MockOp {
        fn new(schema: Schema, rows: Vec<Row>) -> Self {
            Self {
                schema,
                rows,
                idx: 0,
            }
        }
    }

    impl Operator for MockOp {
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn next_batch(&mut self) -> Vec<Row> {
            if self.idx >= self.rows.len() {
                return Vec::new();
            }
            let out = vec![self.rows[self.idx].clone()];
            self.idx += 1;
            out
        }
        fn reset(&mut self) {
            self.idx = 0;
        }
    }

    #[test]
    fn count_expand_matches_total_minus_same_neq() {
        let lschema = Schema::new(vec![
            ("eq_l".to_string(), DataType::Int32),
            ("neq_l".to_string(), DataType::Int32),
        ]);
        let rschema = Schema::new(vec![
            ("eq_r".to_string(), DataType::Int32),
            ("neq_r".to_string(), DataType::Int32),
        ]);
        let left_rows = vec![vec![Data::Int32(1), Data::Int32(10)]];
        let right_rows = vec![
            vec![Data::Int32(1), Data::Int32(10)],
            vec![Data::Int32(1), Data::Int32(11)],
            vec![Data::Int32(1), Data::Int32(12)],
        ];
        let mut op = CountExpandSelfJoinOperator::new(
            Box::new(MockOp::new(lschema, left_rows)),
            Box::new(MockOp::new(rschema, right_rows)),
            "eq_l",
            "eq_r",
            "neq_l",
            "neq_r",
            16,
        )
        .unwrap();
        let out = op.next_batch();
        // total=3, same_neq=1 => multiplicity 2
        assert_eq!(out.len(), 2);
    }
}
