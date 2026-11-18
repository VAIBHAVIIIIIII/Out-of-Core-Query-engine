use std::collections::HashMap;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};

use anyhow::{Context, Result};

/// Provides a clean Rust API over the raw FD 3/4 disk simulator protocol.
/// All higher layers use this instead of constructing protocol strings.
///
/// A single BufReader is used for FD 3 to avoid over-reading issues when
/// mixing line-terminated text responses with raw block byte responses.
pub struct DiskClient {
    reader: BufReader<Box<dyn Read>>,
    writer: BufWriter<Box<dyn Write>>,
    block_size: Option<usize>,
    anon_start_block: Option<u64>,
    file_start_blocks: HashMap<String, u64>,
    file_num_blocks: HashMap<String, u64>,
}

impl DiskClient {
    pub fn new(disk_in: impl Read + 'static, disk_out: impl Write + 'static) -> Self {
        Self {
            reader: BufReader::new(Box::new(disk_in)),
            writer: BufWriter::new(Box::new(disk_out)),
            block_size: None,
            anon_start_block: None,
            file_start_blocks: HashMap::new(),
            file_num_blocks: HashMap::new(),
        }
    }

    /// Sends a newline-terminated command to the disk simulator and flushes.
    fn send_command(&mut self, cmd: &str) -> Result<()> {
        write!(self.writer, "{}\n", cmd)?;
        self.writer.flush()?;
        Ok(())
    }

    /// Reads one line from the disk simulator, trims whitespace, returns it.
    fn read_line_response(&mut self) -> Result<String> {
        let mut line = String::new();
        self.reader.read_line(&mut line)?;
        Ok(line.trim().to_string())
    }

    /// Reads one line and parses it as u64.
    fn read_u64_response(&mut self) -> Result<u64> {
        let line = self.read_line_response()?;
        line.parse::<u64>()
            .with_context(|| format!("Failed to parse disk response as u64: '{}'", line))
    }

    /// Returns the block size in bytes. Cached after the first call.
    pub fn get_block_size(&mut self) -> Result<usize> {
        if let Some(bs) = self.block_size {
            return Ok(bs);
        }
        self.send_command("get block-size")?;
        let bs = self.read_u64_response()? as usize;
        self.block_size = Some(bs);
        Ok(bs)
    }

    /// Returns the starting block ID of the given file. Cached per file_id.
    pub fn get_file_start_block(&mut self, file_id: &str) -> Result<u64> {
        if let Some(&sb) = self.file_start_blocks.get(file_id) {
            return Ok(sb);
        }
        self.send_command(&format!("get file start-block {}", file_id))?;
        let sb = self.read_u64_response()?;
        self.file_start_blocks.insert(file_id.to_string(), sb);
        Ok(sb)
    }

    /// Returns the number of blocks the given file spans. Cached per file_id.
    pub fn get_file_num_blocks(&mut self, file_id: &str) -> Result<u64> {
        if let Some(&nb) = self.file_num_blocks.get(file_id) {
            return Ok(nb);
        }
        self.send_command(&format!("get file num-blocks {}", file_id))?;
        let nb = self.read_u64_response()?;
        self.file_num_blocks.insert(file_id.to_string(), nb);
        Ok(nb)
    }

    /// Returns the block ID where the anonymous (writable) region starts. Cached.
    pub fn get_anon_start_block(&mut self) -> Result<u64> {
        if let Some(asb) = self.anon_start_block {
            return Ok(asb);
        }
        self.send_command("get anon-start-block")?;
        let asb = self.read_u64_response()?;
        self.anon_start_block = Some(asb);
        Ok(asb)
    }

    /// Reads `num_blocks` contiguous blocks starting at `start_block` into `buf`.
    /// `buf` must be exactly `num_blocks * block_size` bytes.
    /// The response is raw bytes (no trailing newline).
    pub fn read_blocks(&mut self, start_block: u64, num_blocks: u64, buf: &mut [u8]) -> Result<()> {
        let block_size = self.get_block_size()?;
        let expected = (num_blocks as usize) * block_size;
        assert_eq!(
            buf.len(),
            expected,
            "read_blocks: buf.len()={} but expected num_blocks({}) * block_size({}) = {}",
            buf.len(),
            num_blocks,
            block_size,
            expected,
        );
        self.send_command(&format!("get block {} {}", start_block, num_blocks))?;
        self.reader
            .read_exact(buf)
            .context("Failed to read block data from disk")?;
        Ok(())
    }

    /// Writes `num_blocks` contiguous blocks starting at `start_block`.
    /// `data` must be exactly `num_blocks * block_size` bytes.
    /// All blocks must be in the anonymous region (>= anon-start-block).
    /// No response is sent by the disk simulator.
    pub fn write_blocks(&mut self, start_block: u64, num_blocks: u64, data: &[u8]) -> Result<()> {
        let block_size = self.get_block_size()?;
        let expected = (num_blocks as usize) * block_size;
        assert_eq!(
            data.len(),
            expected,
            "write_blocks: data.len()={} but expected num_blocks({}) * block_size({}) = {}",
            data.len(),
            num_blocks,
            block_size,
            expected,
        );
        // Write command header and raw data together, then flush once.
        write!(self.writer, "put block {} {}\n", start_block, num_blocks)?;
        self.writer.write_all(data)?;
        self.writer.flush()?;
        Ok(())
    }
}
