#![forbid(unsafe_code)]

//! Binary entrypoint for the Apache Celeborn 0.7.0 compatible Rust Worker (`celeborn-worker`).
//!
//! Mirrors `org.apache.celeborn.service.deploy.worker.Worker.main`.

use std::process::ExitCode;

use celeborn_common::conf::CelebornConf;
use celeborn_common::utils::{LoggerRegistry, SignalUtils};
use celeborn_worker::{Worker, WorkerArguments, WorkerArgumentsOutcome, WORKER_USAGE};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

fn init_logging() {
    let default_directive = LoggerRegistry::global().current_filter_directive();
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_directive));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .try_init();
}

#[tokio::main]
async fn main() -> ExitCode {
    init_logging();
    SignalUtils::register_logger();

    let conf = CelebornConf::new();
    let worker_args = match WorkerArguments::parse(std::env::args().skip(1), &conf) {
        Ok(WorkerArgumentsOutcome::Parsed(args)) => args,
        Ok(WorkerArgumentsOutcome::Help(usage)) => {
            eprintln!("{usage}");
            return ExitCode::SUCCESS;
        }
        Err(err) => {
            eprintln!("Error: {err}\n\n{WORKER_USAGE}");
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = worker_args.apply_master_override(&conf) {
        error!(error = %err, "Invalid master URL argument");
        eprintln!("Error: {err}\n\n{WORKER_USAGE}");
        return ExitCode::FAILURE;
    }

    let worker = match Worker::new(conf, worker_args).await {
        Ok(worker) => worker,
        Err(err) => {
            error!(error = %err, "Initialize worker failed.");
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = worker.start().await {
        error!(error = %err, "Start worker failed.");
        worker
            .stop(celeborn_proto::domain::CelebornExitKind::EXIT_IMMEDIATELY)
            .await;
        return ExitCode::FAILURE;
    }

    let exit_event = tokio::select! {
        ev = worker.wait_for_exit_trigger() => {
            info!(event = ?ev, "Worker exit triggered via status manager.");
            ev
        }
        sig = SignalUtils::wait_for_shutdown_signal() => {
            match sig {
                Ok(signal) => info!(signal = ?signal, "Shutdown signal received."),
                Err(err) => error!(error = %err, "Shutdown signal listener failed; initiating shutdown."),
            }
            worker.status_manager().exit_event_type()
        }
    };

    worker.execute_exit_sequence(exit_event).await;

    if let Some(fatal) = worker.fatal_error() {
        error!(error = %fatal, "Worker exiting with failure after fatal error.");
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

#[cfg(test)]
mod tests {
    use celeborn_common::conf::CelebornConf;
    use celeborn_worker::{WorkerArguments, WorkerArgumentsOutcome};

    #[test]
    fn cli_help_and_standard_flags_parse_cleanly() {
        let conf = CelebornConf::new();
        assert!(matches!(
            WorkerArguments::parse(["--help"], &conf).unwrap(),
            WorkerArgumentsOutcome::Help(_)
        ));

        let parsed = WorkerArguments::parse(
            [
                "-h",
                "127.0.0.1",
                "-p",
                "19091",
                "--internal-port",
                "19095",
                "celeborn://127.0.0.1:9097",
            ],
            &conf,
        )
        .unwrap();
        let WorkerArgumentsOutcome::Parsed(args) = parsed else {
            panic!("expected Parsed");
        };
        assert_eq!(args.host(), "127.0.0.1");
        assert_eq!(args.port(), 19091);
        assert_eq!(args.internal_port(), 19095);
        assert_eq!(args.master(), Some("celeborn://127.0.0.1:9097"));
    }
}
