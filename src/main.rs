mod checkpoint;
mod coordinator;
mod fixture;
mod ledger;
mod pool;
mod protocol;
mod query;
mod trace;
mod worker;

use std::io::{self, BufWriter};
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::PathBuf;

use anyhow::Result;
use clap::{Args, Parser, Subcommand};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Write a seeded synthetic shipment dataset.
    Generate {
        output: PathBuf,
        #[arg(long, default_value_t = 1_000_000)]
        rows: u64,
        #[arg(long, default_value = "262144")]
        row_group_size: NonZeroUsize,
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
    /// Compute GROUP BY, COUNT(*) and SUM across local worker processes.
    Query(Query),
    #[command(name = "__worker", hide = true)]
    Worker { input: PathBuf },
}

#[derive(Args)]
pub struct Query {
    input: PathBuf,
    #[arg(long, default_value = "region_id")]
    group_by: String,
    #[arg(long, default_value = "amount_cents")]
    sum: String,
    #[arg(long, default_value = "3")]
    workers: NonZeroUsize,
    /// Reproduce a real worker kill at a seeded row group and batch.
    #[arg(long)]
    fail_seed: Option<u64>,
    /// Have workers deliver each successful result twice.
    #[arg(long)]
    duplicate_results: bool,
    /// Maximum attempts for any one row group.
    #[arg(long, default_value = "3")]
    max_attempts: NonZeroU32,
    /// Stream worker PIDs, assignments, commits and failures to stderr.
    #[arg(long)]
    timeline: bool,
    /// Write a live JSON Lines trace to a new file.
    #[arg(long)]
    trace: Option<PathBuf>,
    /// Save committed row groups and resume them after a coordinator restart.
    #[arg(long)]
    checkpoint: Option<PathBuf>,
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Commands::Generate {
            output,
            rows,
            row_group_size,
            seed,
        } => {
            fixture::generate(&output, rows, row_group_size.get(), seed)?;
            eprintln!("Wrote {rows} shipment events to {}", output.display());
        }
        Commands::Query(args) => {
            let mut trace = trace::Trace::new(args.trace.as_deref(), args.timeline)?;
            let report = coordinator::query(&args, &mut trace).inspect_err(|e| {
                let _ = trace.event("query_failed", None, None, None, &format!("{e:#}"));
            })?;
            protocol::send(&mut BufWriter::new(io::stdout().lock()), &report)?;
        }
        Commands::Worker { input } => worker::run(&input)?,
    }
    Ok(())
}
