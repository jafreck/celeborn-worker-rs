#![forbid(unsafe_code)]

use std::path::PathBuf;

use clap::{ArgAction, Parser};

/// Apache Celeborn 0.7.0 compatible Rust Worker CLI arguments.
#[derive(Debug, Parser)]
#[command(
    name = "celeborn-worker",
    version,
    about = "Apache Celeborn 0.7.0 compatible Rust Worker",
    disable_help_flag = true
)]
struct WorkerArgs {
    /// Hostname or IP address to bind.
    #[arg(short = 'h', long = "host")]
    host: Option<String>,

    /// RPC port to bind.
    #[arg(short = 'p', long = "port")]
    port: Option<u16>,

    /// Internal RPC port to bind when internal port is enabled.
    #[arg(long = "internal-port")]
    internal_port: Option<u16>,

    /// Path to a Celeborn properties file.
    #[arg(long = "properties-file")]
    properties_file: Option<PathBuf>,

    /// Print help information.
    #[arg(long = "help", action = ArgAction::Help)]
    help: Option<bool>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = WorkerArgs::parse();
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    tracing::info!(
        host = ?args.host,
        port = ?args.port,
        internal_port = ?args.internal_port,
        properties_file = ?args.properties_file,
        "celeborn-worker scaffold initialized"
    );
    Ok(())
}
