#![forbid(unsafe_code)]

//! 100% safe-Rust drop-in replacement for the Apache Celeborn 0.7.0 Worker.
//!
//! Most users run the `celeborn-worker` binary directly. This library target exposes a minimal,
//! self-contained lifecycle facade ([`WorkerServer`], [`WorkerError`], [`run_cli`]) for running
//! or embedding the worker programmatically while keeping all internal subsystems encapsulated.

#[allow(dead_code)]
pub(crate) mod common;
#[allow(dead_code)]
pub(crate) mod fetch;
#[allow(dead_code)]
pub(crate) mod http;
#[allow(dead_code)]
pub(crate) mod metrics;
#[allow(dead_code)]
pub(crate) mod proto;
#[allow(dead_code)]
pub(crate) mod rpc;
#[allow(dead_code)]
pub(crate) mod storage;
#[allow(dead_code)]
pub(crate) mod transport;
#[allow(dead_code)]
pub(crate) mod worker;

use std::fmt;
use std::process::ExitCode;
use std::sync::Arc;

use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use crate::common::conf::CelebornConf;
use crate::proto::domain::CelebornExitKind;
use crate::worker::{Worker, WorkerArguments, WorkerArgumentsOutcome};

/// Upstream Apache Celeborn protocol version tracked by this release.
pub use crate::worker::UPSTREAM_CELEBORN_VERSION;
/// CLI usage text for the `celeborn-worker` binary.
pub use crate::worker::WORKER_USAGE;
/// Formatted version string printed for `--version` / `-V`.
pub use crate::worker::WORKER_VERSION;

/// Error returned while configuring, binding, or starting a [`WorkerServer`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerError {
    message: String,
}

impl WorkerError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// Returns the human-readable error message.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for WorkerError {}

/// Outcome of constructing a [`WorkerServer`] from CLI arguments.
#[derive(Debug)]
pub enum StartArgsOutcome {
    /// Parsed arguments and initialized a ready-to-start worker.
    Ready(WorkerServer),
    /// `--help` was requested; contains the formatted usage string.
    Help(String),
    /// `--version` / `-V` was requested; contains the formatted version string.
    Version(String),
}

/// Embeddable Apache Celeborn 0.7.0 compatible Rust Worker server.
pub struct WorkerServer {
    inner: Arc<Worker>,
}

impl fmt::Debug for WorkerServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerServer")
            .field("host", &self.host())
            .field("rpc_port", &self.rpc_port())
            .field("push_port", &self.push_port())
            .field("fetch_port", &self.fetch_port())
            .field("replicate_port", &self.replicate_port())
            .field("internal_port", &self.internal_port())
            .field("is_registered", &self.is_registered())
            .finish()
    }
}

impl WorkerServer {
    /// Parses CLI arguments (excluding `argv[0]`), loads configuration, and binds all worker
    /// listeners without starting background loops yet.
    pub async fn from_cli_args<I, S>(args: I) -> std::result::Result<StartArgsOutcome, WorkerError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let conf = CelebornConf::new();
        let parsed =
            WorkerArguments::parse(args, &conf).map_err(|err| WorkerError::new(err.to_string()))?;
        let worker_args = match parsed {
            WorkerArgumentsOutcome::Parsed(args) => args,
            WorkerArgumentsOutcome::Help(usage) => {
                return Ok(StartArgsOutcome::Help(usage.to_string()));
            }
            WorkerArgumentsOutcome::Version(version) => {
                return Ok(StartArgsOutcome::Version(version.to_string()));
            }
        };
        worker_args
            .apply_master_override(&conf)
            .map_err(|err| WorkerError::new(err.to_string()))?;
        let inner = Worker::new(conf, worker_args)
            .await
            .map_err(|err| WorkerError::new(err.to_string()))?;
        Ok(StartArgsOutcome::Ready(Self { inner }))
    }

    /// Creates and binds a worker from key-value `celeborn.*` properties.
    pub async fn from_properties<I, K, V>(properties: I) -> std::result::Result<Self, WorkerError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let conf = CelebornConf::new();
        for (k, v) in properties {
            conf.set(k.into(), v.into())
                .map_err(|err| WorkerError::new(err.to_string()))?;
        }
        let worker_args =
            WorkerArguments::from_conf(&conf).map_err(|err| WorkerError::new(err.to_string()))?;
        let inner = Worker::new(conf, worker_args)
            .await
            .map_err(|err| WorkerError::new(err.to_string()))?;
        Ok(Self { inner })
    }

    /// Starts the worker HTTP server, registers with the Master, and launches background tasks.
    pub async fn start(&self) -> std::result::Result<(), WorkerError> {
        self.inner
            .start()
            .await
            .map_err(|err| WorkerError::new(err.to_string()))
    }

    /// Returns the bound hostname.
    pub fn host(&self) -> &str {
        self.inner.host()
    }

    /// Returns the bound RPC port.
    pub fn rpc_port(&self) -> i32 {
        self.inner.rpc_port()
    }

    /// Returns the bound internal RPC port.
    pub fn internal_port(&self) -> i32 {
        self.inner.internal_port()
    }

    /// Returns the bound push transport port.
    pub fn push_port(&self) -> i32 {
        self.inner.push_port()
    }

    /// Returns the bound fetch transport port.
    pub fn fetch_port(&self) -> i32 {
        self.inner.fetch_port()
    }

    /// Returns the bound replication transport port.
    pub fn replicate_port(&self) -> i32 {
        self.inner.replicate_port()
    }

    /// Returns `true` if the worker has registered with the Master.
    pub fn is_registered(&self) -> bool {
        self.inner.is_registered()
    }

    /// Returns `true` if shutdown has started.
    pub fn is_shutdown(&self) -> bool {
        self.inner.is_shutdown()
    }

    /// Returns `true` if the worker is decommissioning.
    pub fn is_decommissioning(&self) -> bool {
        self.inner.is_decommissioning()
    }

    /// Returns `true` if the worker has fully stopped.
    pub fn is_stopped(&self) -> bool {
        self.inner.is_stopped()
    }

    /// Returns the fatal error message if the worker terminated abnormally.
    pub fn fatal_error(&self) -> Option<String> {
        self.inner.fatal_error()
    }

    /// Returns `true` if the worker is currently reporting high workload / congestion.
    pub fn high_workload(&self) -> bool {
        self.inner.high_workload()
    }

    /// Initiates a graceful drain and shutdown sequence.
    pub async fn shutdown_gracefully(&self) {
        self.inner.shutdown_gracefully().await;
    }

    /// Initiates a worker decommission sequence.
    pub async fn decommission(&self) {
        self.inner.decommission_worker().await;
    }

    /// Stops the worker immediately without waiting for active shuffles to drain.
    pub async fn stop_immediately(&self) {
        self.inner.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
    }
}

fn init_logging() {
    let default_directive = common::utils::LoggerRegistry::global().current_filter_directive();
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_directive));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .try_init();
}

/// Runs the `celeborn-worker` CLI using the current process arguments and environment.
pub async fn run_cli() -> ExitCode {
    let conf = CelebornConf::new();
    let worker_args = match WorkerArguments::parse(std::env::args().skip(1), &conf) {
        Ok(WorkerArgumentsOutcome::Parsed(args)) => args,
        Ok(WorkerArgumentsOutcome::Help(usage)) => {
            eprintln!("{usage}");
            return ExitCode::SUCCESS;
        }
        Ok(WorkerArgumentsOutcome::Version(version)) => {
            println!("{version}");
            return ExitCode::SUCCESS;
        }
        Err(err) => {
            eprintln!("Error: {err}\n\n{WORKER_USAGE}");
            return ExitCode::FAILURE;
        }
    };

    init_logging();
    common::utils::SignalUtils::register_logger();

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
        worker.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
        return ExitCode::FAILURE;
    }

    let exit_event = tokio::select! {
        ev = worker.wait_for_exit_trigger() => {
            info!(event = ?ev, "Worker exit triggered via status manager.");
            ev
        }
        sig = common::utils::SignalUtils::wait_for_shutdown_signal() => {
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
    use super::*;

    #[tokio::test]
    async fn cli_help_returns_usage_string() {
        let outcome = WorkerServer::from_cli_args(["--help"]).await.unwrap();
        assert!(
            matches!(outcome, StartArgsOutcome::Help(usage) if usage.contains("Usage: Worker"))
        );
    }

    #[tokio::test]
    async fn cli_version_returns_crate_and_celeborn_version() {
        for flag in ["--version", "-V"] {
            let outcome = WorkerServer::from_cli_args([flag]).await.unwrap();
            assert!(matches!(
                outcome,
                StartArgsOutcome::Version(ref version)
                    if version.contains(env!("CARGO_PKG_VERSION"))
                        && version.contains(UPSTREAM_CELEBORN_VERSION)
            ));
        }
    }

    #[test]
    fn cli_standard_flags_parse_cleanly() {
        let conf = CelebornConf::new();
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
