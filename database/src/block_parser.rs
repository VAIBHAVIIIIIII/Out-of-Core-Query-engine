use anyhow::{Context, Result, ensure};
use common::{Data, DataType};
use db_config::table::ColumnSpec;

/// A row is a vector of column values in schema order.
pub type Row = Vec<Data>;

// ---------------------------------------------------------------------------
// Decoding  (disk block → rows)
// ---------------------------------------------------------------------------

/// Parses all rows out of a single disk block.
///
/// Reads directly from the borrowed `block` slice — no copy of the raw
/// bytes is made.  The only heap allocations are for the returned `Row`
/// vectors and for `Data::String` values (unavoidable since `Data` owns
/// its strings).
///
/// # Layout reminder
/// ```text
/// byte 0                                    byte block_size-1
/// ┌─── row data (packed, no padding) ───┬── row_count (u16 LE) ──┐
/// │ R0 | R1 | … | R(N-1) | (padding)   │          2 bytes       │
/// └─────────────────────────────────────┴────────────────────────┘
/// ```
pub fn parse_block(block: &[u8], schema: &[ColumnSpec]) -> Result<Vec<Row>> {
    let block_size = block.len();
    let row_count = u16::from_le_bytes([block[block_size - 2], block[block_size - 1]]) as usize;
    let data_end = block_size - 2; // usable data area

    let mut rows = Vec::with_capacity(row_count);
    let mut offset = 0usize;

    for row_idx in 0..row_count {
        let mut row = Vec::with_capacity(schema.len());
        for col in schema {
            ensure!(
                offset < data_end,
                "Block overrun at row {} col '{}' (offset {} >= data_end {})",
                row_idx,
                col.column_name,
                offset,
                data_end,
            );
            match col.data_type {
                DataType::Int32 => {
                    let bytes: [u8; 4] =
                        block[offset..offset + 4].try_into().context("Int32 read")?;
                    row.push(Data::Int32(i32::from_le_bytes(bytes)));
                    offset += 4;
                }
                DataType::Int64 => {
                    let bytes: [u8; 8] =
                        block[offset..offset + 8].try_into().context("Int64 read")?;
                    row.push(Data::Int64(i64::from_le_bytes(bytes)));
                    offset += 8;
                }
                DataType::Float32 => {
                    let bytes: [u8; 4] = block[offset..offset + 4]
                        .try_into()
                        .context("Float32 read")?;
                    row.push(Data::Float32(f32::from_le_bytes(bytes)));
                    offset += 4;
                }
                DataType::Float64 => {
                    let bytes: [u8; 8] = block[offset..offset + 8]
                        .try_into()
                        .context("Float64 read")?;
                    row.push(Data::Float64(f64::from_le_bytes(bytes)));
                    offset += 8;
                }
                DataType::String => {
                    let start = offset;
                    while offset < data_end && block[offset] != 0x00 {
                        offset += 1;
                    }
                    // Build an owned String from the borrowed slice — one allocation.
                    let s = std::str::from_utf8(&block[start..offset])
                        .with_context(|| {
                            format!("Invalid UTF-8 in col '{}' row {}", col.column_name, row_idx)
                        })?
                        .to_owned();
                    row.push(Data::String(s));
                    offset += 1; // skip past the null terminator
                }
            }
        }
        rows.push(row);
    }

    Ok(rows)
}

// ---------------------------------------------------------------------------
// Encoding  (rows → disk block)
// ---------------------------------------------------------------------------

/// Packs as many rows as will fit into `buf` (which must be `block_size` bytes).
///
/// Writes directly into the caller-provided buffer — **zero heap allocation**.
/// Returns the number of rows successfully written.
///
/// The caller is responsible for supplying a buffer (e.g. reuse a `Vec<u8>`
/// between calls so it is allocated only once).
pub fn encode_rows_to_block(rows: &[Row], buf: &mut [u8]) -> usize {
    let block_size = buf.len();
    let data_end = block_size - 2;
    let mut offset = 0usize;
    let mut count = 0usize;

    for row in rows {
        let needed = row_byte_size(row);
        if offset + needed > data_end {
            break; // this row won't fit
        }
        for val in row {
            match val {
                Data::Int32(v) => {
                    buf[offset..offset + 4].copy_from_slice(&v.to_le_bytes());
                    offset += 4;
                }
                Data::Int64(v) => {
                    buf[offset..offset + 8].copy_from_slice(&v.to_le_bytes());
                    offset += 8;
                }
                Data::Float32(v) => {
                    buf[offset..offset + 4].copy_from_slice(&v.to_le_bytes());
                    offset += 4;
                }
                Data::Float64(v) => {
                    buf[offset..offset + 8].copy_from_slice(&v.to_le_bytes());
                    offset += 8;
                }
                Data::String(s) => {
                    let bytes = s.as_bytes();
                    buf[offset..offset + bytes.len()].copy_from_slice(bytes);
                    offset += bytes.len();
                    buf[offset] = 0x00; // null terminator
                    offset += 1;
                }
            }
        }
        count += 1;
    }

    // Zero the padding between last row and the row_count footer
    buf[offset..data_end].fill(0);

    // Write row count in the last 2 bytes (u16 LE)
    buf[block_size - 2..].copy_from_slice(&(count as u16).to_le_bytes());

    count
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Byte size of a single `Data` value when serialised on disk.
pub fn data_byte_size(val: &Data) -> usize {
    match val {
        Data::Int32(_) => 4,
        Data::Int64(_) => 8,
        Data::Float32(_) => 4,
        Data::Float64(_) => 8,
        Data::String(s) => s.len() + 1, // UTF-8 bytes + null terminator
    }
}

/// Total byte size of a row when serialised on disk.
pub fn row_byte_size(row: &[Data]) -> usize {
    row.iter().map(data_byte_size).sum()
}

/// The fixed byte size of one value of the given `DataType` — only valid for
/// fixed-width types.  Returns `None` for `String` (variable length).
pub fn fixed_type_size(dt: &DataType) -> Option<usize> {
    match dt {
        DataType::Int32 => Some(4),
        DataType::Int64 => Some(8),
        DataType::Float32 => Some(4),
        DataType::Float64 => Some(8),
        DataType::String => None,
    }
}

// ===========================================================================
// Tests
// ===========================================================================
#[cfg(test)]
mod tests {
    use super::*;

    /// Helper: build a ColumnSpec without stats (sufficient for parsing).
    fn col(name: &str, dt: DataType) -> ColumnSpec {
        ColumnSpec {
            column_name: name.to_string(),
            data_type: dt,
            stats: None,
        }
    }

    /// Helper: build a block of `block_size` bytes from raw row data and a row count.
    /// Copies `raw` into the front, zeros the padding, writes row_count at the end.
    fn make_block(raw: &[u8], row_count: u16, block_size: usize) -> Vec<u8> {
        let mut block = vec![0u8; block_size];
        block[..raw.len()].copy_from_slice(raw);
        block[block_size - 2..].copy_from_slice(&row_count.to_le_bytes());
        block
    }

    // -----------------------------------------------------------------------
    // 1. task.md reference example
    //    Schema: (id: Int32, name: String)
    //    Rows:   (0xDEADBEEF, "hi"), (0x1BADB002, "DBMS")
    //    Hex:    EF BE AD DE  68 69 00  02 B0 AD 1B  44 42 4D 53 00
    // -----------------------------------------------------------------------
    #[test]
    fn test_taskmd_example() {
        let schema = vec![col("id", DataType::Int32), col("name", DataType::String)];
        let raw: Vec<u8> = vec![
            0xEF, 0xBE, 0xAD, 0xDE, // id = 0xDEADBEEF (i32 LE = -559038737)
            0x68, 0x69, 0x00, // "hi\0"
            0x02, 0xB0, 0xAD, 0x1B, // id = 0x1BADB002 (i32 LE = 464367618)
            0x44, 0x42, 0x4D, 0x53, 0x00, // "DBMS\0"
        ];
        let block = make_block(&raw, 2, 32);
        let rows = parse_block(&block, &schema).unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Data::Int32(0xDEADBEEFu32 as i32));
        assert_eq!(rows[0][1], Data::String("hi".into()));
        assert_eq!(rows[1][0], Data::Int32(0x1BADB002u32 as i32));
        assert_eq!(rows[1][1], Data::String("DBMS".into()));
    }

    // -----------------------------------------------------------------------
    // 2. Real emp.bin block — matches the hex dump of the test dataset:
    //      (1, "Alice", "Engineer"), (2, "Bob", "Manager")
    //    block_size = 4096, row_count = 2
    // -----------------------------------------------------------------------
    #[test]
    fn test_emp_bin_block() {
        let schema = vec![
            col("id", DataType::Int32),
            col("name", DataType::String),
            col("job", DataType::String),
        ];
        // Exact bytes from xxd of emp.bin:
        let raw: Vec<u8> = vec![
            // Row 1: id=1, name="Alice", job="Engineer"
            0x01, 0x00, 0x00, 0x00, // 1 as i32 LE
            0x41, 0x6C, 0x69, 0x63, 0x65, 0x00, // "Alice\0"
            0x45, 0x6E, 0x67, 0x69, 0x6E, 0x65, 0x65, 0x72, 0x00, // "Engineer\0"
            // Row 2: id=2, name="Bob", job="Manager"
            0x02, 0x00, 0x00, 0x00, // 2 as i32 LE
            0x42, 0x6F, 0x62, 0x00, // "Bob\0"
            0x4D, 0x61, 0x6E, 0x61, 0x67, 0x65, 0x72, 0x00, // "Manager\0"
        ];
        let block = make_block(&raw, 2, 4096);
        let rows = parse_block(&block, &schema).unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Data::Int32(1));
        assert_eq!(rows[0][1], Data::String("Alice".into()));
        assert_eq!(rows[0][2], Data::String("Engineer".into()));
        assert_eq!(rows[1][0], Data::Int32(2));
        assert_eq!(rows[1][1], Data::String("Bob".into()));
        assert_eq!(rows[1][2], Data::String("Manager".into()));
    }

    // -----------------------------------------------------------------------
    // 3. All five data types in a single row
    // -----------------------------------------------------------------------
    #[test]
    fn test_all_types() {
        let schema = vec![
            col("a", DataType::Int32),
            col("b", DataType::Int64),
            col("c", DataType::Float32),
            col("d", DataType::Float64),
            col("e", DataType::String),
        ];
        let i32_val: i32 = -42;
        let i64_val: i64 = 1_000_000_000_000;
        let f32_val: f32 = 3.14;
        let f64_val: f64 = 2.718281828;
        let str_val = "hello";

        let mut raw = Vec::new();
        raw.extend_from_slice(&i32_val.to_le_bytes());
        raw.extend_from_slice(&i64_val.to_le_bytes());
        raw.extend_from_slice(&f32_val.to_le_bytes());
        raw.extend_from_slice(&f64_val.to_le_bytes());
        raw.extend_from_slice(str_val.as_bytes());
        raw.push(0x00);

        let block = make_block(&raw, 1, 64);
        let rows = parse_block(&block, &schema).unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Data::Int32(-42));
        assert_eq!(rows[0][1], Data::Int64(1_000_000_000_000));
        assert_eq!(rows[0][2], Data::Float32(3.14));
        assert_eq!(rows[0][3], Data::Float64(2.718281828));
        assert_eq!(rows[0][4], Data::String("hello".into()));
    }

    // -----------------------------------------------------------------------
    // 4. Empty block (0 rows)
    // -----------------------------------------------------------------------
    #[test]
    fn test_empty_block() {
        let schema = vec![col("x", DataType::Int32)];
        let block = make_block(&[], 0, 64);
        let rows = parse_block(&block, &schema).unwrap();
        assert!(rows.is_empty());
    }

    // -----------------------------------------------------------------------
    // 5. Empty strings
    // -----------------------------------------------------------------------
    #[test]
    fn test_empty_strings() {
        let schema = vec![col("s1", DataType::String), col("s2", DataType::String)];
        // Two empty strings: just two null terminators
        let raw: Vec<u8> = vec![0x00, 0x00];
        let block = make_block(&raw, 1, 32);
        let rows = parse_block(&block, &schema).unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Data::String("".into()));
        assert_eq!(rows[0][1], Data::String("".into()));
    }

    // -----------------------------------------------------------------------
    // 6. Round-trip: encode → decode → compare
    // -----------------------------------------------------------------------
    #[test]
    fn test_roundtrip_encode_decode() {
        let schema = vec![
            col("id", DataType::Int32),
            col("name", DataType::String),
            col("score", DataType::Float64),
        ];
        let rows_in: Vec<Row> = vec![
            vec![
                Data::Int32(100),
                Data::String("Alice".into()),
                Data::Float64(95.5),
            ],
            vec![
                Data::Int32(200),
                Data::String("Bob".into()),
                Data::Float64(87.3),
            ],
            vec![
                Data::Int32(300),
                Data::String("".into()), // empty string edge case
                Data::Float64(-1.0),
            ],
        ];

        let block_size = 256;
        let mut buf = vec![0u8; block_size];
        let written = encode_rows_to_block(&rows_in, &mut buf);
        assert_eq!(written, 3);

        let rows_out = parse_block(&buf, &schema).unwrap();
        assert_eq!(rows_out.len(), 3);
        for (a, b) in rows_in.iter().zip(rows_out.iter()) {
            assert_eq!(a, b);
        }
    }

    // -----------------------------------------------------------------------
    // 7. Encode stops when block is full
    // -----------------------------------------------------------------------
    #[test]
    fn test_encode_capacity_limit() {
        // Each row: Int32(4) + "ab\0"(3) = 7 bytes
        // block_size 20 → usable = 18 bytes → fits 2 rows (14), not 3 (21)
        let rows: Vec<Row> = (0..5)
            .map(|i| vec![Data::Int32(i), Data::String("ab".into())])
            .collect();

        let mut buf = vec![0u8; 20];
        let written = encode_rows_to_block(&rows, &mut buf);
        assert_eq!(written, 2);

        // Verify the row_count footer
        assert_eq!(u16::from_le_bytes([buf[18], buf[19]]), 2);
    }

    // -----------------------------------------------------------------------
    // 8. row_byte_size helper
    // -----------------------------------------------------------------------
    #[test]
    fn test_row_byte_size() {
        let row = vec![
            Data::Int32(1),            // 4
            Data::Int64(2),            // 8
            Data::Float32(3.0),        // 4
            Data::Float64(4.0),        // 8
            Data::String("hi".into()), // 2 + 1 = 3
        ];
        assert_eq!(row_byte_size(&row), 4 + 8 + 4 + 8 + 3);
    }

    // -----------------------------------------------------------------------
    // 9. Multiple rows with varying string lengths
    // -----------------------------------------------------------------------
    #[test]
    fn test_variable_length_strings() {
        let schema = vec![col("tag", DataType::String), col("val", DataType::Int32)];
        let rows_in: Vec<Row> = vec![
            vec![Data::String("a".into()), Data::Int32(1)],
            vec![Data::String("medium_str".into()), Data::Int32(2)],
            vec![Data::String("a longer string value".into()), Data::Int32(3)],
        ];

        let mut buf = vec![0u8; 256];
        let written = encode_rows_to_block(&rows_in, &mut buf);
        assert_eq!(written, 3);

        let rows_out = parse_block(&buf, &schema).unwrap();
        assert_eq!(rows_out.len(), 3);
        for (a, b) in rows_in.iter().zip(rows_out.iter()) {
            assert_eq!(a, b);
        }
    }

    // -----------------------------------------------------------------------
    // 10. Negative integers and special floats
    // -----------------------------------------------------------------------
    #[test]
    fn test_negative_and_special_values() {
        let schema = vec![
            col("a", DataType::Int32),
            col("b", DataType::Int64),
            col("c", DataType::Float32),
            col("d", DataType::Float64),
        ];
        let rows_in: Vec<Row> = vec![
            vec![
                Data::Int32(i32::MIN),
                Data::Int64(i64::MIN),
                Data::Float32(f32::INFINITY),
                Data::Float64(f64::NEG_INFINITY),
            ],
            vec![
                Data::Int32(i32::MAX),
                Data::Int64(i64::MAX),
                Data::Float32(0.0),
                Data::Float64(-0.0),
            ],
        ];

        let mut buf = vec![0u8; 128];
        let written = encode_rows_to_block(&rows_in, &mut buf);
        assert_eq!(written, 2);

        let rows_out = parse_block(&buf, &schema).unwrap();
        assert_eq!(rows_out[0][0], Data::Int32(i32::MIN));
        assert_eq!(rows_out[0][1], Data::Int64(i64::MIN));
        assert_eq!(rows_out[0][2], Data::Float32(f32::INFINITY));
        assert_eq!(rows_out[0][3], Data::Float64(f64::NEG_INFINITY));
        assert_eq!(rows_out[1][0], Data::Int32(i32::MAX));
        assert_eq!(rows_out[1][1], Data::Int64(i64::MAX));
    }
}
