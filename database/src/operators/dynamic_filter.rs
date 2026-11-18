use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};

use anyhow::{Result, bail};
use common::Data;

use crate::executor::Operator;
use crate::types::{Row, Schema};

pub struct DynamicFilterOperator {
    schema: Schema,
    build: Box<dyn Operator>,
    probe: Box<dyn Operator>,
    build_key_idx: usize,
    probe_key_idx: usize,
    batch_size: usize,
    max_keys: usize,
    key_memory_budget: usize,
    prepared: bool,
    disabled: bool,
    allowed_keys: HashSet<Vec<u8>>,
    buffer: Vec<Row>,
}

impl DynamicFilterOperator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        build: Box<dyn Operator>,
        probe: Box<dyn Operator>,
        build_column: &str,
        probe_column: &str,
        batch_size: usize,
        max_keys: usize,
        key_memory_budget: usize,
    ) -> Result<Self> {
        if max_keys == 0 {
            bail!("DynamicFilterOperator: max_keys must be > 0");
        }
        let build_key_idx = build.schema().column_index(build_column);
        let probe_key_idx = probe.schema().column_index(probe_column);
        let schema = probe.schema().clone();
        Ok(Self {
            schema,
            build,
            probe,
            build_key_idx,
            probe_key_idx,
            batch_size,
            max_keys,
            key_memory_budget,
            prepared: false,
            disabled: false,
            allowed_keys: HashSet::new(),
            buffer: Vec::new(),
        })
    }

    fn ensure_prepared(&mut self) {
        if self.prepared {
            return;
        }
        self.prepared = true;

        let mut estimated_mem: usize = 0;
        loop {
            let batch = self.build.next_batch();
            if batch.is_empty() {
                break;
            }
            for row in batch {
                if self.allowed_keys.len() >= self.max_keys {
                    self.disabled = true;
                    self.allowed_keys.clear();
                    self.build.reset();
                    return;
                }
                let Some(key) = encode_key(&row[self.build_key_idx]) else {
                    continue;
                };
                if self.allowed_keys.insert(key.clone()) {
                    estimated_mem = estimated_mem.saturating_add(key.len() + 40);
                    if estimated_mem > self.key_memory_budget {
                        self.disabled = true;
                        self.allowed_keys.clear();
                        self.build.reset();
                        return;
                    }
                }
            }
        }
        self.build.reset();
    }
}

impl Operator for DynamicFilterOperator {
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
            let batch = self.probe.next_batch();
            if batch.is_empty() {
                break;
            }
            for row in batch {
                let pass = if self.disabled {
                    true
                } else {
                    match encode_key(&row[self.probe_key_idx]) {
                        Some(k) => self.allowed_keys.contains(&k),
                        None => false,
                    }
                };
                if pass {
                    if out.len() < self.batch_size {
                        out.push(row);
                    } else {
                        self.buffer.push(row);
                    }
                }
            }
        }
        out
    }

    fn reset(&mut self) {
        self.build.reset();
        self.probe.reset();
        self.prepared = false;
        self.disabled = false;
        self.allowed_keys.clear();
        self.buffer.clear();
    }

    fn block_upper_bound(&self) -> Option<u64> {
        self.probe.block_upper_bound()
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
            out.extend_from_slice(&(s.len() as u32).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
    }
    Some(out)
}

#[allow(dead_code)]
fn key_hash(key: &[u8]) -> u64 {
    let mut h = DefaultHasher::new();
    key.hash(&mut h);
    h.finish()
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
    fn dynamic_filter_keeps_only_membership_matches() {
        let build_schema = Schema::new(vec![("k".to_string(), DataType::Int32)]);
        let probe_schema = Schema::new(vec![("k2".to_string(), DataType::Int32)]);
        let build_rows = vec![vec![Data::Int32(1)], vec![Data::Int32(3)]];
        let probe_rows = vec![
            vec![Data::Int32(1)],
            vec![Data::Int32(2)],
            vec![Data::Int32(3)],
        ];
        let mut op = DynamicFilterOperator::new(
            Box::new(MockOp::new(build_schema, build_rows)),
            Box::new(MockOp::new(probe_schema, probe_rows)),
            "k",
            "k2",
            10,
            100,
            1024 * 1024,
        )
        .unwrap();
        let out = op.next_batch();
        assert_eq!(out.len(), 2);
    }
}
