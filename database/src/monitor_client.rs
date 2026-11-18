use anyhow::{Context, Result};
use common::Data;
use common::query::Query;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};

pub struct MonitorClient {
    reader: BufReader<Box<dyn Read>>,
    writer: BufWriter<Box<dyn Write>>,
}

impl MonitorClient {
    pub fn new(monitor_in: impl Read + 'static, monitor_out: impl Write + 'static) -> Self {
        Self {
            reader: BufReader::new(Box::new(monitor_in)),
            writer: BufWriter::new(Box::new(monitor_out)),
        }
    }

    /// Reads one line from FD 5 and parses it as a JSON-encoded Query.
    pub fn read_query(&mut self) -> Result<Query> {
        let mut line = String::new();
        self.reader.read_line(&mut line)?;
        serde_json::from_str(line.trim()).context("Failed to parse query JSON from monitor")
    }

    /// Asks the monitor for the memory limit in MB.
    /// Writes `get_memory_limit\n` to FD 6, reads one line from FD 5.
    pub fn get_memory_limit(&mut self) -> Result<u64> {
        write!(self.writer, "get_memory_limit\n")?;
        self.writer.flush()?;
        let mut line = String::new();
        self.reader.read_line(&mut line)?;
        line.trim()
            .parse::<u64>()
            .context("Failed to parse memory limit from monitor")
    }

    /// Signals the start of result output (`validate\n`).
    pub fn send_validate(&mut self) -> Result<()> {
        write!(self.writer, "validate\n")?;
        self.writer.flush()?;
        Ok(())
    }

    /// Sends one result row as `col1|col2|...|colN|\n`.
    ///
    /// Formatting rules (monitor compares with `.trim()`):
    /// - Int32 / Int64 → decimal  (e.g. `42`)
    /// - Float32 / Float64 → Rust default `{}` (SQLite matching TBA)
    /// - String → as-is, no quoting
    ///
    /// Does **not** flush — rows are buffered until [`send_end`].
    pub fn send_row(&mut self, row: &[Data]) -> Result<()> {
        for val in row {
            match val {
                Data::Int32(v) => write!(self.writer, "{}|", v)?,
                Data::Int64(v) => write!(self.writer, "{}|", v)?,

                Data::Float32(v) => {
                    if v.fract() == 0.0 {
                        write!(self.writer, "{:.1}|", v)?;
                    } else {
                        write!(self.writer, "{}|", v)?;
                    }
                }

                Data::Float64(v) => {
                    if v.fract() == 0.0 {
                        write!(self.writer, "{:.1}|", v)?;
                    } else {
                        write!(self.writer, "{}|", v)?;
                    }
                }

                Data::String(s) => write!(self.writer, "{}|", s)?,
            }
        }
        write!(self.writer, "\n")?;
        Ok(())
    }

    /// Signals end of rows (`!\n`) and flushes all buffered output.
    pub fn send_end(&mut self) -> Result<()> {
        write!(self.writer, "!\n")?;
        self.writer.flush()?;
        Ok(())
    }

    pub fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        self.writer.write_all(buf)?;
        self.writer.flush()?;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.writer.flush()?;
        Ok(())
    }
}

// ===========================================================================
// Tests
// ===========================================================================
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::sync::{Arc, Mutex};

    // A tiny Write impl backed by a shared Vec so we can inspect output
    // after MonitorClient takes ownership.
    #[derive(Clone)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl SharedBuf {
        fn new() -> Self {
            Self(Arc::new(Mutex::new(Vec::new())))
        }
        fn to_string(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Helper: build a MonitorClient with canned input bytes and a
    /// shared output buffer we can read back.
    fn mock_client(input: &[u8]) -> (MonitorClient, SharedBuf) {
        let out = SharedBuf::new();
        let client = MonitorClient::new(Cursor::new(input.to_vec()), out.clone());
        (client, out)
    }

    // -----------------------------------------------------------------------
    // 1. read_query — parse a Scan query
    // -----------------------------------------------------------------------
    #[test]
    fn test_read_query() {
        let json = r#"{"root":{"Scan":{"table_id":"emp"}}}"#;
        let input = format!("{}\n", json);
        let (mut client, _out) = mock_client(input.as_bytes());

        let query = client.read_query().unwrap();
        match &query.root {
            common::query::QueryOp::Scan(s) => assert_eq!(s.table_id, "emp"),
            other => panic!("Expected Scan, got {:?}", other),
        }
    }

    // -----------------------------------------------------------------------
    // 2. get_memory_limit — writes command, reads response
    // -----------------------------------------------------------------------
    #[test]
    fn test_get_memory_limit() {
        // The monitor would send "64\n" as the response on FD 5.
        let (mut client, out) = mock_client(b"64\n");

        let limit = client.get_memory_limit().unwrap();
        assert_eq!(limit, 64);
        assert_eq!(out.to_string(), "get_memory_limit\n");
    }

    // -----------------------------------------------------------------------
    // 3. Full validation flow: validate → rows → end
    // -----------------------------------------------------------------------
    #[test]
    fn test_full_validation_flow() {
        let (mut client, out) = mock_client(b"");

        client.send_validate().unwrap();
        client
            .send_row(&[
                Data::Int32(1),
                Data::String("Alice".into()),
                Data::String("Engineer".into()),
            ])
            .unwrap();
        client
            .send_row(&[
                Data::Int32(2),
                Data::String("Bob".into()),
                Data::String("Manager".into()),
            ])
            .unwrap();
        client.send_end().unwrap();

        let output = out.to_string();
        assert_eq!(output, "validate\n1|Alice|Engineer|\n2|Bob|Manager|\n!\n");
    }

    // -----------------------------------------------------------------------
    // 4. send_row with all data types
    // -----------------------------------------------------------------------
    #[test]
    fn test_send_row_all_types() {
        let (mut client, out) = mock_client(b"");

        client
            .send_row(&[
                Data::Int32(-42),
                Data::Int64(1000000000000),
                Data::Float32(3.14),
                Data::Float64(2.718),
                Data::String("hello".into()),
            ])
            .unwrap();
        client.send_end().unwrap();

        let output = out.to_string();
        // Each value followed by |, row ends with \n, then !\n
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 2); // row + "!"

        let cols: Vec<&str> = lines[0].split('|').collect();
        // 5 values + trailing empty from trailing |
        assert_eq!(cols[0], "-42");
        assert_eq!(cols[1], "1000000000000");
        assert_eq!(cols[4], "hello");
        assert_eq!(lines[1], "!");
    }

    // -----------------------------------------------------------------------
    // 5. Empty result set (validate → immediate end)
    // -----------------------------------------------------------------------
    #[test]
    fn test_empty_result() {
        let (mut client, out) = mock_client(b"");

        client.send_validate().unwrap();
        client.send_end().unwrap();

        assert_eq!(out.to_string(), "validate\n!\n");
    }

    // -----------------------------------------------------------------------
    // 6. Interleaved: read_query → get_memory_limit → validate flow
    //    (mimics the real startup sequence)
    // -----------------------------------------------------------------------
    #[test]
    fn test_startup_sequence() {
        let json = r#"{"root":{"Scan":{"table_id":"t1"}}}"#;
        let input = format!("{}\n128\n", json); // query line, then memory limit
        let (mut client, out) = mock_client(input.as_bytes());

        let query = client.read_query().unwrap();
        match &query.root {
            common::query::QueryOp::Scan(s) => assert_eq!(s.table_id, "t1"),
            other => panic!("Expected Scan, got {:?}", other),
        }

        let limit = client.get_memory_limit().unwrap();
        assert_eq!(limit, 128);

        client.send_validate().unwrap();
        client
            .send_row(&[Data::Int32(99), Data::String("x".into())])
            .unwrap();
        client.send_end().unwrap();

        let written = out.to_string();
        assert_eq!(written, "get_memory_limit\nvalidate\n99|x|\n!\n");
    }
}
