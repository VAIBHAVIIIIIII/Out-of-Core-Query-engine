use anyhow::{Result, bail};
use std::collections::HashMap;
use std::fmt;
use std::io::{Read, Write};

use crate::disk_client::DiskClient;

// ---------------------------------------------------------------------------
// Memory budget
// ---------------------------------------------------------------------------
//
// The monitor sets RLIMIT_AS = memory_limit_mb (e.g. 64 MB).  That cap
// covers *everything*: stack, code, heap, allocator metadata, etc.
//
//   Component                      Approximate cost
//   ─────────────────────────────  ────────────────
//   Stack (RLIMIT_STACK)           ~2 MB
//   Binary code + read-only data   ~2 MB
//   Rust allocator bookkeeping     ~1 MB
//   Operator workspace             ~3 MB  (rows in flight during
//        (Scan parse buf, Filter      filter/project/cross/sort,
//         eval, Project remap,        HashMap internals, Vec headers,
//         Sort staging, Cross buf)    String heap allocs, etc.)
//   Safety margin                  ~2 MB
//   ─────────────────────────────  ────────────────
//   Total reserved                 20 MB
//
// Everything else goes to buffer-pool frames.
//
// Example with memory_limit_mb = 64, block_size = 4096:
//   pool budget  = (64 − 20) MB = 44 MB
//   bytes/frame  = 4096 (data) + ~104 (Frame struct + HashMap entry) ≈ 4200
//   num_frames   = 44 × 1024 × 1024 / 4200 ≈ 10 786 frames ≈ 42.1 MB of cached blocks
//
// This leaves a comfortable 20 MB for the operator pipeline, which can
// hold tens of thousands of in-flight Row objects (each ~40-400 bytes
// depending on column count and string lengths).
// ---------------------------------------------------------------------------
const RESERVED_OVERHEAD_BYTES: usize = 20 * 1024 * 1024; // 20 MB

// Estimated per-frame bookkeeping: Frame struct fields (Vec header 24B +
// Option<(String,u64)> ~40B + 3 bools + u32 ≈ 72 bytes on x86-64) plus
// one HashMap<u64,usize> entry (~32 bytes: key + value + hash + pointer).
const PER_FRAME_OVERHEAD: usize = 104;

// ---------------------------------------------------------------------------
// Frame
// ---------------------------------------------------------------------------

/// A single slot in the buffer pool holding one disk block.
#[derive(Debug)]
pub struct Frame {
    /// Raw block data, always exactly `block_size` bytes.
    pub data: Vec<u8>,
    /// `true` when in-memory data differs from disk — needs writeback before eviction.
    pub dirty: bool,
    /// While > 0 the frame is in active use by an operator and must not be evicted.
    pub pin_count: u32,
    /// Clock second-chance bit — set on every access, cleared by the sweep.
    pub reference_bit: bool,
    /// `Some((file_id, block_id))` when loaded, `None` when the frame is free.
    /// For anonymous scratch blocks the file_id is `"anon"`.
    pub block_id: Option<(String, u64)>,
}

impl Frame {
    fn new(block_size: usize) -> Self {
        Self {
            data: vec![0u8; block_size],
            dirty: false,
            pin_count: 0,
            reference_bit: false,
            block_id: None,
        }
    }

    fn is_free(&self) -> bool {
        self.block_id.is_none()
    }

    /// Returns the numeric block ID, or `None` if the frame is free.
    fn disk_block_id(&self) -> Option<u64> {
        self.block_id.as_ref().map(|(_, bid)| *bid)
    }
}

impl fmt::Display for Frame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.block_id {
            Some((file_id, block_id)) => write!(
                f,
                "Frame{{file_id={}, block_id={}, dirty={}, pin_count={}, reference_bit={}, data_len={}}}",
                file_id,
                block_id,
                self.dirty,
                self.pin_count,
                self.reference_bit,
                self.data.len()
            ),
            None => write!(
                f,
                "Frame{{FREE, dirty={}, pin_count={}, reference_bit={}, data_len={}}}",
                self.dirty,
                self.pin_count,
                self.reference_bit,
                self.data.len()
            ),
        }
    }
}

// ---------------------------------------------------------------------------
// BufferPool
// ---------------------------------------------------------------------------

/// Fixed-size pool of in-memory block frames with Clock (second-chance)
/// replacement.  All disk reads and writes from the operator pipeline go
/// through the pool so that repeated accesses to the same block avoid
/// redundant I/O.
pub struct BufferPool {
    pub frames: Vec<Frame>,
    /// Maps a disk block_id → frame index for O(1) cache lookups.
    pub page_table: HashMap<u64, usize>,
    /// Current position of the Clock sweep hand.
    pub clock_hand: usize,
    /// Underlying disk I/O (owns the BufReader/BufWriter on FD 3/4).
    pub disk: DiskClient,
    pub block_size: usize,
    pub anon_start_block: u64,
    /// Monotonic counter — the next fresh anonymous block ID.
    pub next_anon_block: u64,
    /// Recycled anonymous block IDs (from `free_anon_block`).
    pub free_anon_blocks: Vec<u64>,
    /// Fast-path index: all frames below this have been used at least once,
    /// so frames *at* this index and above are guaranteed free during initial fill.
    pub next_free_frame: usize,
}

impl BufferPool {
    /// Creates a buffer pool sized to fit within `memory_limit_mb`.
    ///
    /// Queries the disk simulator for `block_size` and `anon_start_block`,
    /// then allocates as many frames as the budget allows after reserving
    /// 10 MB for stack, code, and operator workspace (see module-level docs).
    pub fn new(
        disk_in: impl Read + 'static,
        disk_out: impl Write + 'static,
        memory_limit_mb: u64,
    ) -> Result<Self> {
        let mut disk = DiskClient::new(disk_in, disk_out);
        let block_size = disk.get_block_size()?;
        let anon_start_block = disk.get_anon_start_block()?;

        // --- Compute frame count from memory budget ---
        let total_bytes = (memory_limit_mb as usize) * 1024 * 1024;
        let pool_bytes = total_bytes.saturating_sub(RESERVED_OVERHEAD_BYTES);
        let bytes_per_frame = block_size + PER_FRAME_OVERHEAD;
        let num_frames = pool_bytes / bytes_per_frame;

        // assert!(
        //     num_frames >= 16,
        //     "BufferPool: memory limit {} MB too small — only {} frames with block_size {}",
        //     memory_limit_mb,
        //     num_frames,
        //     block_size,
        // );

        let frames: Vec<Frame> = (0..num_frames).map(|_| Frame::new(block_size)).collect();

        // eprintln!(
        //     "BufferPool: {} frames × {} B = {:.1} MB  (limit {} MB, reserved {} MB)",
        //     num_frames,
        //     block_size,
        //     (num_frames * block_size) as f64 / (1024.0 * 1024.0),
        //     memory_limit_mb,
        //     RESERVED_OVERHEAD_BYTES / (1024 * 1024),
        // );

        Ok(Self {
            frames,
            page_table: HashMap::with_capacity(num_frames),
            clock_hand: 0,
            disk,
            block_size,
            anon_start_block,
            next_anon_block: anon_start_block,
            free_anon_blocks: Vec::new(),
            next_free_frame: 0,
        })
    }

    // -----------------------------------------------------------------------
    // Clock replacement  (two-pass, non-blocking)
    // -----------------------------------------------------------------------
    //
    // The algorithm guarantees forward progress as long as at least one
    // frame is unpinned.  It **prefers evicting clean pages** to avoid a
    // disk write:
    //
    //   Pass 1 – sweep the full ring once:
    //     • pinned  (pin_count > 0) → skip
    //     • reference_bit = 1       → clear it, skip  (second chance)
    //     • clean   (dirty = false) → FOUND – evict with zero I/O
    //     • dirty   (dirty = true)  → skip  (defer to pass 2)
    //
    //   Pass 2 – sweep again (ref bits were cleared in pass 1):
    //     • pinned                  → skip
    //     • reference_bit = 1       → clear, skip  (set between passes –
    //                                  impossible single-threaded but safe)
    //     • ref_bit = 0             → FOUND – flush if dirty, then evict
    //
    //   Both passes done without victim → every frame is pinned → bail!
    // -----------------------------------------------------------------------

    /// Pass 1: look for a clean, unpinned, unreferenced victim.
    fn clock_pass_clean(&mut self) -> Option<usize> {
        let n = self.frames.len();
        for _ in 0..n {
            let idx = self.clock_hand;
            self.clock_hand = (self.clock_hand + 1) % n;

            if self.frames[idx].pin_count > 0 {
                continue;
            }
            if self.frames[idx].reference_bit {
                self.frames[idx].reference_bit = false;
                continue;
            }
            // ref_bit=0, unpinned
            if !self.frames[idx].dirty {
                return Some(idx);
            }
            // dirty, ref_bit=0 — defer to pass 2
        }
        None
    }

    /// Pass 2: accept any unpinned, unreferenced frame (flush if dirty).
    fn clock_pass_any(&mut self) -> Result<Option<usize>> {
        let n = self.frames.len();
        for _ in 0..n {
            let idx = self.clock_hand;
            self.clock_hand = (self.clock_hand + 1) % n;

            if self.frames[idx].pin_count > 0 {
                continue;
            }
            if self.frames[idx].reference_bit {
                self.frames[idx].reference_bit = false;
                continue;
            }
            // Flush dirty data before evicting
            if self.frames[idx].dirty {
                self.flush_frame(idx)?;
            }
            return Ok(Some(idx));
        }
        Ok(None)
    }

    /// Returns the index of a frame that is safe to overwrite.
    fn find_victim(&mut self) -> Result<usize> {
        if let Some(idx) = self.clock_pass_clean() {
            return Ok(idx);
        }
        if let Some(idx) = self.clock_pass_any()? {
            return Ok(idx);
        }
        bail!(
            "BufferPool: all {} frames are pinned — cannot find a victim to evict",
            self.frames.len(),
        );
    }

    /// Returns a frame index that is free and ready to be loaded.
    fn acquire_frame(&mut self) -> Result<usize> {
        // Fast path: initial fill — all frames after next_free_frame are unused
        if self.next_free_frame < self.frames.len() {
            let idx = self.next_free_frame;
            self.next_free_frame += 1;
            return Ok(idx);
        }
        // Steady state — evict via two-pass Clock
        let victim = self.find_victim()?;
        self.evict_frame(victim)?;
        Ok(victim)
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    /// Writes a dirty frame back to disk.  Does nothing if clean.
    /// The frame is NOT evicted — it stays in the pool with dirty=false.
    fn flush_frame(&mut self, frame_idx: usize) -> Result<()> {
        if !self.frames[frame_idx].dirty {
            return Ok(());
        }
        if let Some(block_id) = self.frames[frame_idx].disk_block_id() {
            // Temporarily move the data Vec out so we can hand an immutable
            // slice to DiskClient while holding &mut self.disk.
            let mut data = std::mem::take(&mut self.frames[frame_idx].data);
            let result = self.disk.write_blocks(block_id, 1, &data);
            // Always restore the data, even if the write failed.
            std::mem::swap(&mut self.frames[frame_idx].data, &mut data);
            result?;
            self.frames[frame_idx].dirty = false;
        }
        Ok(())
    }

    /// Removes a frame from the page table and resets all metadata.
    /// Caller must have already flushed dirty data if needed.
    /// The underlying `data` Vec keeps its heap allocation for reuse.
    fn evict_frame(&mut self, frame_idx: usize) -> Result<()> {
        if let Some(block_id) = self.frames[frame_idx].disk_block_id() {
            self.page_table.remove(&block_id);
        }
        let frame = &mut self.frames[frame_idx];
        frame.block_id = None;
        frame.dirty = false;
        frame.reference_bit = false;
        frame.pin_count = 0;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Public — Block I/O
    // -----------------------------------------------------------------------

    /// Loads `block_id` into the pool (or finds it cached) and calls `f`
    /// with a borrowed slice of the frame data.  Returns `f`'s result.
    ///
    /// This is the zero-copy alternative to `read_block`: no heap allocation
    /// or `clone()` is needed — the closure operates directly on the frame.
    ///
    /// `file_id` — the logical file this block belongs to (e.g. `"emp"`).
    /// Use `"anon"` when reading a scratch block.
    pub fn with_block<F, T>(&mut self, block_id: u64, file_id: &str, f: F) -> Result<T>
    where
        F: FnOnce(&[u8]) -> T,
    {
        // --- Cache hit ---
        if let Some(&frame_idx) = self.page_table.get(&block_id) {
            self.frames[frame_idx].reference_bit = true;
            return Ok(f(&self.frames[frame_idx].data));
        }

        // --- Cache miss — bring into pool ---
        let frame_idx = self.acquire_frame()?;

        self.disk
            .read_blocks(block_id, 1, &mut self.frames[frame_idx].data)?;

        self.frames[frame_idx].block_id = Some((file_id.to_string(), block_id));
        self.frames[frame_idx].dirty = false;
        self.frames[frame_idx].reference_bit = true;
        self.frames[frame_idx].pin_count = 0;
        self.page_table.insert(block_id, frame_idx);

        Ok(f(&self.frames[frame_idx].data))
    }

    /// Fetches a block and returns a **copy** of the block data.
    ///
    /// Prefer `with_block` when the data is consumed immediately, to avoid
    /// the 4 KB clone.  `read_block` is kept for callers that need ownership.
    pub fn read_block(&mut self, block_id: u64, file_id: &str) -> Result<Vec<u8>> {
        self.with_block(block_id, file_id, |data| data.to_vec())
    }

    /// Writes `data` into a pool frame and marks it **dirty**.
    ///
    /// The actual disk write is deferred — it happens only when the frame is
    /// evicted by the Clock, explicitly flushed, or freed.
    ///
    /// * `data.len()` must equal `block_size`.
    /// * `block_id` must be ≥ `anon_start_block` (anonymous region).
    pub fn write_block(&mut self, block_id: u64, data: &[u8]) -> Result<()> {
        assert_eq!(data.len(), self.block_size);
        assert!(
            block_id >= self.anon_start_block,
            "write_block: block {} is in the read-only region (anon starts at {})",
            block_id,
            self.anon_start_block,
        );

        let frame_idx = if let Some(&idx) = self.page_table.get(&block_id) {
            idx
        } else {
            let idx = self.acquire_frame()?;
            self.frames[idx].block_id = Some(("anon".to_string(), block_id));
            self.frames[idx].pin_count = 0;
            self.page_table.insert(block_id, idx);
            idx
        };

        self.frames[frame_idx].data.copy_from_slice(data);
        self.frames[frame_idx].dirty = true;
        self.frames[frame_idx].reference_bit = true;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Public — Pin / Unpin
    // -----------------------------------------------------------------------

    /// Pins a block so it cannot be evicted.  Calls stack: each `pin` must
    /// be balanced by a matching `unpin`.  No-op if the block is not in pool.
    pub fn pin(&mut self, block_id: u64) {
        if let Some(&frame_idx) = self.page_table.get(&block_id) {
            self.frames[frame_idx].pin_count += 1;
        }
    }

    /// Releases one pin level.  The frame becomes evictable once
    /// `pin_count` drops to 0.  No-op if not in pool or already at 0.
    pub fn unpin(&mut self, block_id: u64) {
        if let Some(&frame_idx) = self.page_table.get(&block_id) {
            let pc = &mut self.frames[frame_idx].pin_count;
            if *pc > 0 {
                *pc -= 1;
            }
        }
    }

    // -----------------------------------------------------------------------
    // Public — Anonymous (scratch) block management
    // -----------------------------------------------------------------------

    /// Allocates a fresh anonymous block ID.
    ///
    /// Prefers recycled IDs (from `free_anon_block`) to keep the disk
    /// simulator's in-memory HashMap small.  Otherwise increments a
    /// monotonic counter.
    ///
    /// The caller should foasllow with `write_block` to populate the block.
    pub fn alloc_anon_block(&mut self) -> u64 {
        self.free_anon_blocks.pop().unwrap_or_else(|| {
            let id = self.next_anon_block;
            self.next_anon_block += 1;
            id
        })
    }

    /// Returns an anonymous block ID to the free-list for reuse.
    ///
    /// If the block is still cached it is flushed (if dirty) and evicted.
    pub fn free_anon_block(&mut self, block_id: u64) -> Result<()> {
        if let Some(&frame_idx) = self.page_table.get(&block_id) {
            self.frames[frame_idx].pin_count = 0; // force-unpin
            self.flush_frame(frame_idx)?;
            self.evict_frame(frame_idx)?;
        }
        self.free_anon_blocks.push(block_id);
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Public — Flushing
    // -----------------------------------------------------------------------

    /// Writes one dirty block back to disk (no-op if clean or not in pool).
    pub fn flush_block(&mut self, block_id: u64) -> Result<()> {
        if let Some(&frame_idx) = self.page_table.get(&block_id) {
            self.flush_frame(frame_idx)?;
        }
        Ok(())
    }

    /// Writes every dirty frame back to disk.
    pub fn flush_all(&mut self) -> Result<()> {
        for i in 0..self.frames.len() {
            self.flush_frame(i)?;
        }
        Ok(())
    }

    /// Allocates `data.len() / block_size` consecutive anonymous block IDs and
    /// writes them all to disk in a single IPC call, bypassing pool frames.
    ///
    /// Use this for write-once scratch blocks (sort runs, cross spill) to
    /// replace N separate `alloc_anon_block` + `write_block` calls with a
    /// single batched disk write, reducing IPC round-trips by up to 16×.
    ///
    /// Returns the starting block ID; IDs are `start..start + n`.
    /// `data.len()` must be a non-zero multiple of `block_size`.
    pub fn write_anon_run(&mut self, data: &[u8]) -> Result<u64> {
        let n = data.len() / self.block_size;
        assert!(n > 0 && data.len() == n * self.block_size,
            "write_anon_run: data length {} is not a positive multiple of block_size {}",
            data.len(), self.block_size);
        let start_id = self.next_anon_block;
        self.next_anon_block += n as u64;
        self.disk.write_blocks(start_id, n as u64, data)
            .map_err(|e| anyhow::anyhow!("BufferPool::write_anon_run: {}", e))?;
        Ok(start_id)
    }

    /// Prefetches `count` contiguous blocks starting at `start_id` into the
    /// pool using one batched disk read per contiguous cache-miss range.
    /// Blocks already cached have their reference bit refreshed; no re-read.
    pub fn prefetch_sequential_blocks(
        &mut self,
        start_id: u64,
        count: usize,
        file_id: &str,
    ) -> Result<()> {
        if count == 0 {
            return Ok(());
        }

        // Walk the block range; collect contiguous miss runs and touch cache hits.
        let mut runs: Vec<(u64, usize)> = Vec::new();
        let mut miss_start: Option<u64> = None;
        let mut miss_len = 0usize;

        for i in 0..count as u64 {
            let bid = start_id + i;
            if let Some(&fidx) = self.page_table.get(&bid) {
                self.frames[fidx].reference_bit = true;
                if let Some(ms) = miss_start.take() {
                    runs.push((ms, miss_len));
                    miss_len = 0;
                }
            } else {
                if miss_start.is_none() {
                    miss_start = Some(bid);
                }
                miss_len += 1;
            }
        }
        if let Some(ms) = miss_start {
            runs.push((ms, miss_len));
        }

        // One disk read per contiguous miss run; distribute slices into frames.
        for (run_start, run_len) in runs {
            let mut temp = vec![0u8; run_len * self.block_size];
            self.disk.read_blocks(run_start, run_len as u64, &mut temp)?;
            for j in 0..run_len {
                let bid = run_start + j as u64;
                let frame_idx = self.acquire_frame()?;
                let slice = &temp[j * self.block_size..(j + 1) * self.block_size];
                self.frames[frame_idx].data.copy_from_slice(slice);
                self.frames[frame_idx].block_id = Some((file_id.to_string(), bid));
                self.frames[frame_idx].dirty = false;
                self.frames[frame_idx].reference_bit = true;
                self.frames[frame_idx].pin_count = 0;
                self.page_table.insert(bid, frame_idx);
            }
        }

        Ok(())
    }

    // -----------------------------------------------------------------------
    // Public — Debug helpers
    // -----------------------------------------------------------------------

    /// Prints a snapshot of buffer-pool state.
    ///
    /// `only_occupied = true` prints only frames currently mapped to a block.
    /// `only_occupied = false` prints all frames.
    ///
    /// This intentionally skips the raw `data` bytes and prints only metadata.
    pub fn print_state(&self, only_occupied: bool) {
        let used_frames = self.frames.iter().filter(|f| !f.is_free()).count();
        let dirty_frames = self.frames.iter().filter(|f| f.dirty).count();
        let pinned_frames = self.frames.iter().filter(|f| f.pin_count > 0).count();

        const W_KEY: usize = 22;
        const W_VAL: usize = 18;
        const W_FRAME: usize = 8;
        const W_STATUS: usize = 10;
        const W_FILE: usize = 16;
        const W_BLOCK: usize = 12;
        const W_DIRTY: usize = 7;
        const W_PIN: usize = 9;
        const W_REF: usize = 9;

        let sep_summary = format!("+{}+{}+", "-".repeat(W_KEY + 2), "-".repeat(W_VAL + 2));
        let sep_table = format!(
            "+{}+{}+{}+{}+{}+{}+{}+",
            "-".repeat(W_FRAME + 2),
            "-".repeat(W_STATUS + 2),
            "-".repeat(W_FILE + 2),
            "-".repeat(W_BLOCK + 2),
            "-".repeat(W_DIRTY + 2),
            "-".repeat(W_PIN + 2),
            "-".repeat(W_REF + 2)
        );

        let summary_row = |k: &str, v: String| {
            eprintln!(
                "| {:<key_w$} | {:>val_w$} |",
                k,
                v,
                key_w = W_KEY,
                val_w = W_VAL
            );
        };

        let clip = |s: &str, w: usize| -> String {
            if s.len() <= w {
                s.to_string()
            } else if w >= 3 {
                format!("{}...", &s[..w - 3])
            } else {
                s[..w].to_string()
            }
        };

        eprintln!("{sep_summary}");
        summary_row("BufferPool Metric", "Value".to_string());
        eprintln!("{sep_summary}");
        summary_row("total_frames", self.frames.len().to_string());
        summary_row("used_frames", used_frames.to_string());
        summary_row("free_frames", (self.frames.len() - used_frames).to_string());
        summary_row("dirty_frames", dirty_frames.to_string());
        summary_row("pinned_frames", pinned_frames.to_string());
        summary_row("page_table_entries", self.page_table.len().to_string());
        summary_row("clock_hand", self.clock_hand.to_string());
        summary_row("block_size", self.block_size.to_string());
        summary_row("anon_start_block", self.anon_start_block.to_string());
        summary_row("next_anon_block", self.next_anon_block.to_string());
        summary_row("recycled_anon_ids", self.free_anon_blocks.len().to_string());
        eprintln!("{sep_summary}");

        eprintln!("{sep_table}");
        eprintln!(
            "| {:<frame_w$} | {:<status_w$} | {:<file_w$} | {:<block_w$} | {:<dirty_w$} | {:<pin_w$} | {:<ref_w$} |",
            "frame_id",
            "status",
            "file_id",
            "block_id",
            "dirty",
            "pin_count",
            "ref_bit",
            frame_w = W_FRAME,
            status_w = W_STATUS,
            file_w = W_FILE,
            block_w = W_BLOCK,
            dirty_w = W_DIRTY,
            pin_w = W_PIN,
            ref_w = W_REF
        );
        eprintln!("{sep_table}");

        for (frame_id, frame) in self.frames.iter().enumerate() {
            if only_occupied && frame.is_free() {
                continue;
            }

            let (status, file_id, block_id) = match &frame.block_id {
                Some((fid, bid)) => ("OCCUPIED", clip(fid, W_FILE), bid.to_string()),
                None => ("FREE", "-".to_string(), "-".to_string()),
            };

            eprintln!(
                "| {:<frame_w$} | {:<status_w$} | {:<file_w$} | {:<block_w$} | {:<dirty_w$} | {:<pin_w$} | {:<ref_w$} |",
                frame_id,
                status,
                file_id,
                block_id,
                frame.dirty,
                frame.pin_count,
                frame.reference_bit,
                frame_w = W_FRAME,
                status_w = W_STATUS,
                file_w = W_FILE,
                block_w = W_BLOCK,
                dirty_w = W_DIRTY,
                pin_w = W_PIN,
                ref_w = W_REF
            );
        }
        eprintln!("{sep_table}");
    }

    // -----------------------------------------------------------------------
    // Public — Metadata (delegated to DiskClient, responses are cached)
    // -----------------------------------------------------------------------

    pub fn get_block_size(&self) -> usize {
        self.block_size
    }

    pub fn get_anon_start_block(&self) -> u64 {
        self.anon_start_block
    }

    pub fn get_file_start_block(&mut self, file_id: &str) -> Result<u64> {
        self.disk.get_file_start_block(file_id)
    }

    pub fn get_file_num_blocks(&mut self, file_id: &str) -> Result<u64> {
        self.disk.get_file_num_blocks(file_id)
    }
}
