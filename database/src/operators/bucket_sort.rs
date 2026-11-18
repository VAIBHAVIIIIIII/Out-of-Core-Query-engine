use std::collections::HashSet;

use common::Data;
use common::query::SortSpec;

use crate::buffer_pool::BufferPool;
use crate::executor::Operator;
use crate::operators::sort::SortOperator;
use crate::types::{Row, Schema};
use std::cell::RefCell;
use std::rc::Rc;

/// Bucket-sort wrapper with runtime low-cardinality guard.
///
/// Current v1 implementation uses the same external sort executor for both
/// guarded paths, but keeps a dedicated runtime guard and operator hook.
pub struct BucketSortOperator {
    schema: Schema,
    child: Option<Box<dyn Operator>>,
    sort_specs: Vec<SortSpec>,
    batch_size: usize,
    pool: Rc<RefCell<BufferPool>>,
    memory_budget: usize,
    prefix_len: usize,
    prefix_threshold: usize,
    inner: Option<SortOperator>,
}

impl BucketSortOperator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        child: Box<dyn Operator>,
        sort_specs: &[SortSpec],
        batch_size: usize,
        pool: Rc<RefCell<BufferPool>>,
        memory_budget: usize,
        prefix_len: usize,
        prefix_threshold: usize,
    ) -> Self {
        let schema = child.schema().clone();
        Self {
            schema,
            child: Some(child),
            sort_specs: sort_specs.to_vec(),
            batch_size,
            pool,
            memory_budget,
            prefix_len: prefix_len.max(1),
            prefix_threshold: prefix_threshold.max(2),
            inner: None,
        }
    }

    fn ensure_inner(&mut self) {
        if self.inner.is_some() {
            return;
        }
        let mut child = self.child.take().expect("BucketSortOperator child missing");
        let mut sample_rows: Vec<Row> = Vec::new();
        let mut seen: HashSet<Vec<u8>> = HashSet::new();
        let sample_target = 2048usize;

        while sample_rows.len() < sample_target {
            let batch = child.next_batch();
            if batch.is_empty() {
                break;
            }
            for row in batch {
                if sample_rows.len() >= sample_target {
                    sample_rows.push(row);
                    continue;
                }
                let key = encode_prefix_key(&row, &self.schema, &self.sort_specs, self.prefix_len);
                seen.insert(key);
                sample_rows.push(row);
            }
        }

        let _low_cardinality = seen.len() <= self.prefix_threshold;
        let replay = ReplayRowsOperator::new(sample_rows, child, self.schema.clone());
        let sorted = SortOperator::new(
            Box::new(replay),
            &self.sort_specs,
            self.batch_size,
            Rc::clone(&self.pool),
            self.memory_budget,
        );
        self.inner = Some(sorted);
    }
}

impl Operator for BucketSortOperator {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn next_batch(&mut self) -> Vec<Row> {
        self.ensure_inner();
        self.inner.as_mut().unwrap().next_batch()
    }

    fn reset(&mut self) {
        if let Some(inner) = self.inner.as_mut() {
            inner.reset();
        }
    }

    fn block_upper_bound(&self) -> Option<u64> {
        self.inner.as_ref().and_then(|s| s.block_upper_bound())
    }
}

struct ReplayRowsOperator {
    schema: Schema,
    prefix_rows: Vec<Row>,
    idx: usize,
    child: Box<dyn Operator>,
}

impl ReplayRowsOperator {
    fn new(prefix_rows: Vec<Row>, child: Box<dyn Operator>, schema: Schema) -> Self {
        Self {
            schema,
            prefix_rows,
            idx: 0,
            child,
        }
    }
}

impl Operator for ReplayRowsOperator {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn next_batch(&mut self) -> Vec<Row> {
        if self.idx < self.prefix_rows.len() {
            let mut out = Vec::with_capacity(1024);
            while self.idx < self.prefix_rows.len() && out.len() < 1024 {
                out.push(self.prefix_rows[self.idx].clone());
                self.idx += 1;
            }
            return out;
        }
        self.child.next_batch()
    }

    fn reset(&mut self) {
        self.idx = 0;
        self.child.reset();
    }

    fn block_upper_bound(&self) -> Option<u64> {
        self.child.block_upper_bound()
    }
}

fn encode_prefix_key(
    row: &Row,
    schema: &Schema,
    sort_specs: &[SortSpec],
    prefix_len: usize,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(prefix_len * 16);
    for spec in sort_specs.iter().take(prefix_len) {
        let idx = schema.column_index(&spec.column_name);
        encode_data(&row[idx], &mut out);
    }
    out
}

fn encode_data(d: &Data, out: &mut Vec<u8>) {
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
            out.push(2);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        Data::Float64(v) => {
            out.push(3);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        Data::String(s) => {
            out.push(4);
            out.extend_from_slice(&(s.len() as u32).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
    }
}
