#![forbid(unsafe_code)]

//! Binary entrypoint for the Apache Celeborn 0.7.0 compatible Rust Worker (`celeborn-worker`).
//!
//! Mirrors `org.apache.celeborn.service.deploy.worker.Worker.main`.

use std::process::ExitCode;

fn main() -> ExitCode {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if let Ok(raw) = std::env::var("TOKIO_WORKER_THREADS") {
        if let Ok(threads) = raw.trim().parse::<usize>() {
            if threads > 0 {
                builder.worker_threads(threads);
            }
        }
    }
    match builder.build() {
        Ok(rt) => rt.block_on(celeborn_worker_rs::run_cli()),
        Err(err) => {
            eprintln!("Failed to initialize Tokio runtime: {err}");
            ExitCode::FAILURE
        }
    }
}
