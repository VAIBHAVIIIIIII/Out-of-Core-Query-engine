//! Shared row and schema types used by every operator in the pipeline.

use common::{Data, DataType};

// ---------------------------------------------------------------------------
// Row
// ---------------------------------------------------------------------------

/// A single row: one `Data` value per column, in schema order.
pub type Row = Vec<Data>;

// ---------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------

/// Runtime schema: column names + types in output-column order.
///
/// Passed from child operator to parent so each operator knows the layout
/// of the rows it receives without re-reading the original `TableSpec`.
#[derive(Debug, Clone)]
pub struct Schema {
    pub columns: Vec<(String, DataType)>,
}

impl Schema {
    /// Constructs a `Schema` from a vec of `(name, type)` pairs.
    pub fn new(columns: Vec<(String, DataType)>) -> Self {
        Self { columns }
    }

    /// Constructs a `Schema` from a slice of `ColumnSpec` (strips stats).
    pub fn from_column_specs(specs: &[db_config::table::ColumnSpec]) -> Self {
        Self {
            columns: specs
                .iter()
                .map(|c| (c.column_name.clone(), c.data_type.clone()))
                .collect(),
        }
    }

    /// Returns the 0-based index of `name` in this schema.
    ///
    /// # Panics
    /// Panics if `name` is not found.  The assignment guarantees all column
    /// references in a query are valid, so a panic here indicates a bug in
    /// the query or the operator that built the schema.
    pub fn column_index(&self, name: &str) -> usize {
        self.columns
            .iter()
            .position(|(n, _)| n == name)
            .unwrap_or_else(|| {
                let names: Vec<&str> = self.columns.iter().map(|(n, _)| n.as_str()).collect();
                panic!(
                    "Schema::column_index: column '{}' not found in {:?}",
                    name, names
                )
            })
    }

    /// Returns `true` if a column with this name exists in the schema.
    pub fn has_column(&self, name: &str) -> bool {
        self.columns.iter().any(|(n, _)| n == name)
    }

    /// Returns the `DataType` of the named column.
    ///
    /// # Panics
    /// Panics if `name` is not found.
    pub fn data_type(&self, name: &str) -> &DataType {
        let idx = self.column_index(name);
        &self.columns[idx].1
    }

    /// Returns the number of columns.
    pub fn len(&self) -> usize {
        self.columns.len()
    }

    /// Concatenates two schemas (used by Cross to merge left + right).
    pub fn concat(left: &Schema, right: &Schema) -> Schema {
        let mut columns = left.columns.clone();
        columns.extend(right.columns.iter().cloned());
        Schema { columns }
    }
}
