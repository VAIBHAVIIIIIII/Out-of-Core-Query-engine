use std::cell::RefCell;
use std::rc::Rc;

use anyhow::{Context, Result};
use clap::Parser;

use crate::{
    buffer_pool::BufferPool,
    cli::CliOptions,
    executor::{BatchConfig, build_plan_operator, collect_base_table_block_sizes},
    io_setup::{setup_disk_io, setup_monitor_io},
    monitor_client::MonitorClient,
};

mod block_parser;
mod buffer_pool;
mod cli;
mod disk_client;
mod executor;
mod io_setup;
mod monitor_client;
mod operators;
mod optimizer;
mod types;

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

fn db_main() -> Result<()> {
    let cli_options = CliOptions::parse();

    // Load table/column metadata from db_config.json.
    let ctx = db_config::DbContext::load_from_file(cli_options.get_config_path())?;

    // Wire up the IPC file descriptors (already open at startup).
    let (disk_in, disk_out) = setup_disk_io();
    let (monitor_in, monitor_out) = setup_monitor_io();
    let mut monitor = MonitorClient::new(monitor_in, monitor_out);

    // 1. Receive the query JSON from the monitor.
    let query = monitor.read_query()?;

    // 2. Ask the monitor for our memory budget.
    let memory_limit_mb = monitor.get_memory_limit()?;

    // 3. Initialise the buffer pool, wrapped in Rc<RefCell<…>> so all
    //    operators share it without lifetime entanglement.
    let pool: Rc<RefCell<BufferPool>> = Rc::new(RefCell::new(BufferPool::new(
        disk_in,
        disk_out,
        memory_limit_mb,
    )?));

    // 4. Optimise the query AST and build the operator tree.
    // Scale memory budgets to the available memory limit (64 MB in practice).
    // Buffer pool consumes ~44 MB leaving ~20 MB for operator workspace.
    let mem_bytes = (memory_limit_mb as usize) * 1024 * 1024;
    let batch_config = BatchConfig {
        sort_memory_budget: (mem_bytes / 10).max(4 * 1024 * 1024),      // ~6.4 MB at 64 MB
        cross_memory_budget: (mem_bytes / 32).max(1024 * 1024),         // ~2 MB at 64 MB
        eq_join_soft_budget_bytes: (mem_bytes / 16).max(3_000_000),     // ~4 MB at 64 MB
        eq_join_hard_budget_bytes: (mem_bytes / 10).max(4_000_000),     // ~6.4 MB at 64 MB
        ..BatchConfig::default()
    };
    let base_blocks = collect_base_table_block_sizes(&ctx, Rc::clone(&pool))
        .context("Failed to collect base table block sizes")?;
    let plan = optimizer::optimize_with_base_blocks(query.root, &ctx, &base_blocks);
    // if std::env::var("DB_OPT_TRACE")
    //     .map(|v| v != "0")
    //     .unwrap_or(false)
    // {
    //     eprintln!("Optimized plan: {:#?}", plan);
    // }
    let mut root_op = build_plan_operator(&plan, &ctx, Rc::clone(&pool), &batch_config)
        .context("Failed to build operator tree")?;

    // 5. Stream results to the monitor in batches.
    monitor.send_validate()?;
    loop {
        let batch = root_op.next_batch();
        if batch.is_empty() {
            break;
        }
        for row in &batch {
            monitor.send_row(row)?;
        }
    }
    monitor.send_end()?;

    Ok(())
}

fn main() -> Result<()> {
    db_main().with_context(|| "Fatal error in database process")
}

// -----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
// commenting out so that we can go back if we want
// ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

// use anyhow::{Context, Result, bail};
// use clap::Parser;
// use common::query::{Query, QueryOp};
// use db_config::{DbContext, table::TableSpec};
// use std::{io::{BufRead, BufReader, Write}, vec};

// use crate::{
//     buffer_pool::BufferPool,
//     cli::CliOptions,
//     io_setup::{setup_disk_io, setup_monitor_io},
// };

// mod block_parser;
// mod buffer_pool;
// mod cli;
// mod disk_client;
// mod io_setup;
// mod monitor_client;

// fn row_count_from_block(block: &[u8]) -> u64 {
//     let n = block.len();
//     u16::from_le_bytes([block[n - 2], block[n - 1]]) as u64
// }

// fn first_scan_table_id(query_op: &QueryOp) -> Option<&str> {
//     match query_op {
//         QueryOp::Scan(scan) => Some(scan.table_id.as_str()),
//         QueryOp::Filter(data) => first_scan_table_id(&data.underlying),
//         QueryOp::Project(data) => first_scan_table_id(&data.underlying),
//         QueryOp::Sort(data) => first_scan_table_id(&data.underlying),
//         QueryOp::Cross(data) => {
//             first_scan_table_id(&data.left).or_else(|| first_scan_table_id(&data.right))
//         }
//     }
// }

// fn pick_table_for_test<'a>(ctx: &'a DbContext, query: &Query) -> Result<&'a TableSpec> {
//     if let Some(table_id) = first_scan_table_id(&query.root) {
//         if let Some(table_spec) = ctx.get_table_specs().iter().find(|t| t.name == table_id) {
//             return Ok(table_spec);
//         }
//         bail!("Table '{table_id}' referenced by query not found in db_config.json");
//     }

//     ctx.get_table_specs()
//         .first()
//         .ok_or_else(|| anyhow::anyhow!("db_config.json has no tables"))
// }

// fn db_main() -> Result<()> {
//     let cli_options = CliOptions::parse();

//     // Load table metadata
//     let ctx = DbContext::load_from_file(cli_options.get_config_path())?;

//     // Setup IPC channels
//     let (disk_in, disk_out) = setup_disk_io();
//     let (monitor_in, mut monitor_out) = setup_monitor_io();
//     let mut monitor_buf_reader = BufReader::new(monitor_in);

//     // Read query sent by monitor
//     let mut input_line = String::new();
//     monitor_buf_reader.read_line(&mut input_line)?;
//     let query: Query = serde_json::from_str(&input_line).context("Failed to parse query JSON")?;

//     // Ask monitor for memory limit
//     input_line.clear();
//     monitor_out.write_all("get_memory_limit\n".as_bytes())?;
//     monitor_out.flush()?;
//     monitor_buf_reader.read_line(&mut input_line)?;
//     let memory_limit_mb: u64 = input_line
//         .trim()
//         .parse()
//         .context("Failed to parse memory limit")?;

//     let mut monitor_client = monitor_client::MonitorClient::new(monitor_buf_reader, monitor_out);
//     monitor_client.send_validate()?;
//     let row1 = vec![common::Data::Int32(1), common::Data::String("Alice".into()), common::Data::String("Engineer".into())];
//     let row2 = vec![common::Data::Int32(2), common::Data::String("Bob".into()), common::Data::String("Manager".into())];
//     monitor_client.send_row(&row1)?;
//     monitor_client.send_row(&row2)?;
//     monitor_client.send_end()?;

//     let mut pool = BufferPool::new(disk_in, disk_out, memory_limit_mb)?;
//     let table_spec = pick_table_for_test(&ctx, &query)?;
//     let file_start_block = pool.get_file_start_block(&table_spec.file_id)?;
//     let file_num_blocks = pool.get_file_num_blocks(&table_spec.file_id)?;

//     // Read entire table file block-by-block via BufferPool and count rows.
//     let mut total_rows = 0u64;
//     for block_offset in 0..file_num_blocks {
//         let block_id = file_start_block + block_offset;
//         let block = pool.read_block(block_id, &table_spec.file_id)?;
//         pool.print_state(true);
//         total_rows += row_count_from_block(&block);
//     }

//     // Write deterministic data to scratch (anonymous region), read it back, verify.
//     let mut scratch_block_id = pool.alloc_anon_block();
//     let mut scratch_payload = vec![0u8; pool.get_block_size()];
//     let marker = b"buffer-pool-scratch-ok";
//     scratch_payload[..marker.len()].copy_from_slice(marker);
//     scratch_payload[pool.get_block_size() - 2..].copy_from_slice(&1u16.to_le_bytes());
//     pool.write_block(scratch_block_id, &scratch_payload)?;
//     pool.print_state(true);
//     scratch_block_id = pool.alloc_anon_block();
//     pool.write_block(scratch_block_id, &scratch_payload)?;
//     pool.print_state(true);
//     scratch_block_id = pool.alloc_anon_block();
//     pool.write_block(scratch_block_id, &scratch_payload)?;
//     pool.print_state(true);
//     let scratch_readback = pool.read_block(scratch_block_id, "anon")?;
//     let scratch_ok = scratch_readback == scratch_payload;
//     // pool.free_anon_block(scratch_block_id)?;
//     pool.flush_all()?;
//     pool.print_state(true);

//     eprintln!(
//         "BufferPool test summary: table={} blocks={} rows={} scratch_ok={}",
//         table_spec.name, file_num_blocks, total_rows, scratch_ok
//     );

//     // Send one deterministic validation row so monitor can validate this smoke test.
//     monitor_client.send_validate()?;
//     monitor_client.write_all(
//         format!(
//             "{}|{}|{}|{}|\n",
//             table_spec.name,
//             file_num_blocks,
//             total_rows,
//             if scratch_ok { "scratch_ok" } else { "scratch_mismatch" }
//         )
//         .as_bytes(),
//     )?;
//     monitor_client.write_all("!\n".as_bytes())?;
//     monitor_client.flush()?;

//     Ok(())
// }

// fn main() -> Result<()> {
//     db_main().with_context(|| "From Database")
// }
