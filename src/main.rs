#![forbid(unsafe_code)]

//! Binary entrypoint for the Apache Celeborn 0.7.0 compatible Rust Worker (`celeborn-worker`).
//!
//! Mirrors `org.apache.celeborn.service.deploy.worker.Worker.main`.

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    celeborn_worker_rs::run_cli().await
}
