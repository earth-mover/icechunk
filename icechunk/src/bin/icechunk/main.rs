//! Icechunk CLI binary entry point.

use anyhow::Result;
use clap::Parser as _;
use icechunk::cli::interface::{IcechunkCLI, run_cli};

#[tokio::main]
async fn main() -> Result<()> {
    let cli = IcechunkCLI::parse();
    #[cfg(feature = "logs")]
    if cli.logs_through_icechunk() {
        icechunk::initialize_tracing(None);
    }
    run_cli(cli).await
}
