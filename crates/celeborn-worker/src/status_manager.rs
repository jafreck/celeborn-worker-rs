//! `WorkerStatusManager` handling worker lifecycle states and Master events.
//!
//! Mirrors Apache Celeborn 0.7.0
//! `org.apache.celeborn.service.deploy.worker.WorkerStatusManager`.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use celeborn_common::conf::CelebornConf;
use celeborn_proto::domain::{WorkerInfo, WorkerStatus};
use celeborn_proto::pb::pb_worker_status::State;
use celeborn_proto::pb::WorkerEventType;
use parking_lot::{Mutex, RwLock};
use tokio::sync::watch;
use tracing::{debug, info, warn};

/// Brief deferral applied before executing worker shutdown when exit is triggered via HTTP
/// (`/exit` or `/api/v1/workers/exit`) so the HTTP server reliably flushes the `200 OK`
/// response to the caller before tearing down connections (mirroring Scala's deferred exit
/// thread in `WorkerStatusManager.exit`).
pub const DEFAULT_HTTP_EXIT_DELAY: Duration = Duration::from_millis(200);

/// Allowed target states from [`State::Normal`].
const NORMAL_ALLOWED: &[State] = &[
    State::InGraceFul,
    State::InExit,
    State::InDecommission,
    State::InDecommissionThenIdle,
];

/// Allowed target states from [`State::InDecommissionThenIdle`].
const IN_DECOMMISSION_THEN_IDLE_ALLOWED: &[State] = &[
    State::Normal,
    State::Idle,
    State::InGraceFul,
    State::InExit,
    State::InDecommission,
];

/// Allowed target states from [`State::Idle`].
const IDLE_ALLOWED: &[State] = &[
    State::Normal,
    State::InGraceFul,
    State::InExit,
    State::InDecommission,
];

/// Allowed target states from [`State::InGraceFul`], [`State::InDecommission`], and [`State::InExit`].
const EXITING_ALLOWED: &[State] = &[State::Exit];

/// Returns the static slice of states directly reachable from `from` in the
/// Celeborn worker lifecycle state machine.
pub const fn allowed_transitions(from: State) -> &'static [State] {
    match from {
        State::Normal => NORMAL_ALLOWED,
        State::InDecommissionThenIdle => IN_DECOMMISSION_THEN_IDLE_ALLOWED,
        State::Idle => IDLE_ALLOWED,
        State::InGraceFul | State::InDecommission | State::InExit => EXITING_ALLOWED,
        State::Exit => &[],
    }
}

/// Returns `true` iff transitioning from `from` to `to` is permitted by the
/// worker lifecycle state machine (`WorkerStatusManager.transitionStateMap`).
pub const fn is_transition_allowed(from: State, to: State) -> bool {
    match from {
        State::Normal => matches!(
            to,
            State::InGraceFul
                | State::InExit
                | State::InDecommission
                | State::InDecommissionThenIdle
        ),
        State::InDecommissionThenIdle => matches!(
            to,
            State::Normal | State::Idle | State::InGraceFul | State::InExit | State::InDecommission
        ),
        State::Idle => matches!(
            to,
            State::Normal | State::InGraceFul | State::InExit | State::InDecommission
        ),
        State::InGraceFul | State::InDecommission | State::InExit => matches!(to, State::Exit),
        State::Exit => false,
    }
}

/// Returns `true` iff `state` is a terminal or exiting state in which incoming
/// `WorkerEventType` transitions are ignored (`WorkerStatusManager.exitStatus`).
pub const fn is_exit_state(state: State) -> bool {
    matches!(
        state,
        State::InExit | State::Exit | State::InDecommission | State::InGraceFul
    )
}

#[inline]
fn current_time_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

/// Runtime hooks invoked by [`WorkerStatusManager`] when lifecycle events interact
/// with storage, Master RPCs, or process shutdown.
pub trait WorkerStatusHooks: Send + Sync {
    /// Returns `true` when the worker has no active shuffle keys in storage
    /// (`storageManager.shuffleKeySet().isEmpty`).
    fn is_shuffle_key_set_empty(&self) -> bool {
        true
    }

    /// Reports worker decommission to Master (`worker.sendWorkerDecommissionToMaster()`).
    fn send_worker_decommission_to_master(&self) {}

    /// Invoked after an exit event (`Immediately`, `Graceful`, or `Decommission`)
    /// transitions the worker into an exit state.
    fn on_exit_triggered(&self, _event_type: WorkerEventType) {}
}

/// Default no-op [`WorkerStatusHooks`] implementation used before worker subsystems attach.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopWorkerStatusHooks;

impl WorkerStatusHooks for NoopWorkerStatusHooks {}

type EmptyCheckFn = Arc<dyn Fn() -> bool + Send + Sync>;
type DecommissionFn = Arc<dyn Fn() + Send + Sync>;
type ExitTriggeredFn = Arc<dyn Fn(WorkerEventType) + Send + Sync>;

/// Closure-backed [`WorkerStatusHooks`] for wiring worker runtimes and unit tests.
#[derive(Clone, Default)]
pub struct CallbackWorkerStatusHooks {
    is_empty: Option<EmptyCheckFn>,
    send_decommission: Option<DecommissionFn>,
    on_exit: Option<ExitTriggeredFn>,
}

impl fmt::Debug for CallbackWorkerStatusHooks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallbackWorkerStatusHooks")
            .field("has_is_empty", &self.is_empty.is_some())
            .field("has_send_decommission", &self.send_decommission.is_some())
            .field("has_on_exit", &self.on_exit.is_some())
            .finish()
    }
}

impl CallbackWorkerStatusHooks {
    /// Creates an empty callback hook set with default no-op behavior.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the callback checking whether `storageManager.shuffleKeySet()` is empty.
    pub fn with_shuffle_empty_check<F>(mut self, f: F) -> Self
    where
        F: Fn() -> bool + Send + Sync + 'static,
    {
        self.is_empty = Some(Arc::new(f));
        self
    }

    /// Sets the callback invoked to notify Master of worker decommission.
    pub fn with_send_decommission<F>(mut self, f: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.send_decommission = Some(Arc::new(f));
        self
    }

    /// Sets the callback invoked when an exit event triggers shutdown.
    pub fn with_on_exit<F>(mut self, f: F) -> Self
    where
        F: Fn(WorkerEventType) + Send + Sync + 'static,
    {
        self.on_exit = Some(Arc::new(f));
        self
    }
}

impl WorkerStatusHooks for CallbackWorkerStatusHooks {
    fn is_shuffle_key_set_empty(&self) -> bool {
        self.is_empty.as_ref().is_none_or(|f| f())
    }

    fn send_worker_decommission_to_master(&self) {
        if let Some(ref f) = self.send_decommission {
            f();
        }
    }

    fn on_exit_triggered(&self, event_type: WorkerEventType) {
        if let Some(ref f) = self.on_exit {
            f(event_type);
        }
    }
}

struct StatusInner {
    current_worker_status: WorkerStatus,
    exit_event_type: WorkerEventType,
    graceful_shutdown: bool,
    shutdown: Arc<AtomicBool>,
    worker_info: Option<Arc<RwLock<WorkerInfo>>>,
    hooks: Arc<dyn WorkerStatusHooks>,
    http_exit_triggered: bool,
    exit_defer_until: Option<Instant>,
}

/// Manages worker lifecycle state transitions and Master [`WorkerEventType`] commands.
///
/// Mirrors Apache Celeborn 0.7.0 `WorkerStatusManager`:
/// - Initializes in [`State::Normal`] with `exit_event_type` set to
///   [`WorkerEventType::Graceful`] when `celeborn.worker.graceful.shutdown.enabled=true`
///   or [`WorkerEventType::Immediately`] otherwise.
/// - Enforces the exact allowed-transition graph across all seven states
///   (`Normal`, `Idle`, `Exit`, `InDecommissionThenIdle`, `InDecommission`,
///   `InGraceFul`, `InExit`).
/// - Synchronizes every accepted state transition into `WorkerInfo.worker_status`.
/// - Broadcasts triggered exit events via a Tokio [`watch`] channel and runtime hooks
///   without calling `std::process::exit` directly.
pub struct WorkerStatusManager {
    inner: Mutex<StatusInner>,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    exit_tx: watch::Sender<Option<WorkerEventType>>,
}

impl fmt::Debug for WorkerStatusManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.lock();
        f.debug_struct("WorkerStatusManager")
            .field("current_worker_status", &inner.current_worker_status)
            .field("exit_event_type", &inner.exit_event_type)
            .field("graceful_shutdown", &inner.graceful_shutdown)
            .field("shutdown", &inner.shutdown.load(Ordering::Acquire))
            .field("has_worker_info", &inner.worker_info.is_some())
            .finish()
    }
}

impl WorkerStatusManager {
    /// Creates a new [`WorkerStatusManager`] configured from `conf`.
    pub fn new(conf: &CelebornConf) -> Self {
        Self::with_clock(conf, Arc::new(current_time_millis))
    }

    /// Creates a new [`WorkerStatusManager`] with an explicit epoch-millis clock function.
    pub fn with_clock(conf: &CelebornConf, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        let graceful_shutdown = conf.worker_graceful_shutdown().unwrap_or(false);
        let exit_event_type = if graceful_shutdown {
            WorkerEventType::Graceful
        } else {
            WorkerEventType::Immediately
        };
        let initial_status = WorkerStatus::from_state(State::Normal, clock());
        let (exit_tx, _rx) = watch::channel(None);

        Self {
            inner: Mutex::new(StatusInner {
                current_worker_status: initial_status,
                exit_event_type,
                graceful_shutdown,
                shutdown: Arc::new(AtomicBool::new(false)),
                worker_info: None,
                hooks: Arc::new(NoopWorkerStatusHooks),
                http_exit_triggered: false,
                exit_defer_until: None,
            }),
            clock,
            exit_tx,
        }
    }

    /// Binds this manager to the worker's shared `shutdown` flag, `worker_info`, and runtime
    /// `hooks` (mirroring `WorkerStatusManager.init(worker)`).
    pub fn init(
        &self,
        shutdown: Arc<AtomicBool>,
        worker_info: Arc<RwLock<WorkerInfo>>,
        hooks: Arc<dyn WorkerStatusHooks>,
    ) {
        let mut inner = self.inner.lock();
        inner.shutdown = shutdown;
        worker_info.write().worker_status = inner.current_worker_status;
        inner.worker_info = Some(worker_info);
        inner.hooks = hooks;
    }

    /// Binds this manager to the worker's shared `shutdown` flag and `worker_info` while
    /// preserving the currently installed hooks.
    pub fn bind_worker_state(
        &self,
        shutdown: Arc<AtomicBool>,
        worker_info: Arc<RwLock<WorkerInfo>>,
    ) {
        let mut inner = self.inner.lock();
        inner.shutdown = shutdown;
        worker_info.write().worker_status = inner.current_worker_status;
        inner.worker_info = Some(worker_info);
    }

    /// Replaces the runtime [`WorkerStatusHooks`] without altering current state or bindings.
    pub fn set_hooks(&self, hooks: Arc<dyn WorkerStatusHooks>) {
        let mut inner = self.inner.lock();
        inner.hooks = hooks;
    }

    /// Subscribes to exit events triggered by [`Self::do_transition`] or [`Self::exit_by_name`].
    pub fn subscribe_exit(&self) -> watch::Receiver<Option<WorkerEventType>> {
        self.exit_tx.subscribe()
    }

    /// Returns the exit event that has been triggered, if any.
    pub fn triggered_exit_event(&self) -> Option<WorkerEventType> {
        *self.exit_tx.borrow()
    }

    /// Returns `true` if the active exit transition was initiated through the HTTP admin API
    /// (`/exit` or `/api/v1/workers/exit`).
    pub fn is_http_exit_triggered(&self) -> bool {
        self.inner.lock().http_exit_triggered
    }

    /// Returns any remaining deferral duration before shutdown execution should begin so an
    /// in-flight HTTP exit response can finish flushing to the caller.
    pub fn remaining_exit_delay(&self) -> Option<Duration> {
        let deadline = self.inner.lock().exit_defer_until?;
        deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
    }

    /// Returns the current [`WorkerStatus`] (state discriminant and transition timestamp).
    pub fn current_worker_status(&self) -> WorkerStatus {
        self.inner.lock().current_worker_status
    }

    /// Returns the current typed [`State`], mirroring `WorkerStatusManager.getWorkerState()`.
    pub fn get_worker_state(&self) -> State {
        self.inner
            .lock()
            .current_worker_status
            .state()
            .unwrap_or(State::Normal)
    }

    /// Returns the active [`WorkerEventType`] governing shutdown behavior.
    pub fn exit_event_type(&self) -> WorkerEventType {
        self.inner.lock().exit_event_type
    }

    /// Returns whether `celeborn.worker.graceful.shutdown.enabled` was enabled at startup.
    pub fn is_graceful_shutdown(&self) -> bool {
        self.inner.lock().graceful_shutdown
    }

    /// Returns `true` if the worker is in an exit state (`InExit`, `Exit`, `InDecommission`,
    /// or `InGraceFul`).
    pub fn is_in_exit_status(&self) -> bool {
        is_exit_state(self.get_worker_state())
    }

    /// Returns `true` if the worker is actively decommissioning (`shutdown` flag is set and
    /// state is `InDecommission` or `InDecommissionThenIdle`).
    pub fn is_decommissioning(&self) -> bool {
        let inner = self.inner.lock();
        let state = inner.current_worker_status.state().unwrap_or(State::Normal);
        inner.shutdown.load(Ordering::Acquire)
            && matches!(state, State::InDecommission | State::InDecommissionThenIdle)
    }

    /// Returns the current value of the bound `shutdown` flag.
    pub fn is_shutdown(&self) -> bool {
        self.inner.lock().shutdown.load(Ordering::Acquire)
    }

    /// Returns `true` when decommission-then-idle has completed:
    /// `shutdown && (shuffleKeySet.isEmpty || state == Idle)`.
    pub fn is_decommission_then_idle_finished(&self) -> bool {
        let (state, shutdown_flag, hooks) = {
            let inner = self.inner.lock();
            (
                inner.current_worker_status.state().unwrap_or(State::Normal),
                Arc::clone(&inner.shutdown),
                Arc::clone(&inner.hooks),
            )
        };
        if !shutdown_flag.load(Ordering::Acquire) {
            return false;
        }
        state == State::Idle || hooks.is_shuffle_key_set_empty()
    }

    /// Processes a Master or administrative [`WorkerEventType`] command, mirroring
    /// `WorkerStatusManager.doTransition(eventType)`.
    pub fn do_transition(&self, event_type: WorkerEventType) {
        self.do_transition_internal(event_type, None);
    }

    /// Processes an exit [`WorkerEventType`] triggered from an HTTP endpoint (`/exit` or
    /// `/api/v1/workers/exit`), recording a brief deferral window ([`DEFAULT_HTTP_EXIT_DELAY`])
    /// and marking the exit as HTTP-initiated so the HTTP server delivers the `200 OK` response
    /// before shutdown aborts active connections.
    pub fn do_transition_from_http(&self, event_type: WorkerEventType) {
        self.do_transition_from_http_with_delay(event_type, DEFAULT_HTTP_EXIT_DELAY);
    }

    /// Processes an HTTP-triggered [`WorkerEventType`] with an explicit deferral duration.
    pub fn do_transition_from_http_with_delay(&self, event_type: WorkerEventType, delay: Duration) {
        self.do_transition_internal(event_type, Some(delay));
    }

    fn do_transition_internal(
        &self,
        event_type: WorkerEventType,
        http_exit_delay: Option<Duration>,
    ) {
        {
            let inner = self.inner.lock();
            let state = inner.current_worker_status.state().unwrap_or(State::Normal);
            if is_exit_state(state) {
                debug!(
                    event = ?event_type,
                    state = ?state,
                    "Worker receive event: {event_type:?}, but in exit State: {state:?}"
                );
                return;
            }
            debug!(
                event = ?event_type,
                state = ?state,
                "Worker receive event: {event_type:?}, currentState: {state:?}"
            );
        }

        self.check_if_need_transition_status();

        enum PostAction {
            None,
            DecommissionThenIdle {
                hooks: Arc<dyn WorkerStatusHooks>,
            },
            Exit {
                hooks: Arc<dyn WorkerStatusHooks>,
                event_type: WorkerEventType,
            },
        }

        let action = {
            let mut inner = self.inner.lock();
            let current_state = inner.current_worker_status.state().unwrap_or(State::Normal);
            if is_exit_state(current_state) {
                debug!(
                    event = ?event_type,
                    state = ?current_state,
                    "Worker receive event: {event_type:?}, but in exit State: {current_state:?}"
                );
                PostAction::None
            } else {
                match event_type {
                    WorkerEventType::DecommissionThenIdle if current_state == State::Normal => {
                        inner.shutdown.store(true, Ordering::SeqCst);
                        self.transition_state_locked(&mut inner, State::InDecommissionThenIdle);
                        PostAction::DecommissionThenIdle {
                            hooks: Arc::clone(&inner.hooks),
                        }
                    }
                    WorkerEventType::Recommission
                        if matches!(current_state, State::InDecommissionThenIdle | State::Idle) =>
                    {
                        inner.shutdown.store(false, Ordering::SeqCst);
                        self.transition_state_locked(&mut inner, State::Normal);
                        PostAction::None
                    }
                    WorkerEventType::Graceful
                    | WorkerEventType::Immediately
                    | WorkerEventType::Decommission => {
                        inner.exit_event_type = event_type;
                        if let Some(delay) = http_exit_delay {
                            inner.http_exit_triggered = true;
                            inner.exit_defer_until = if delay.is_zero() {
                                None
                            } else {
                                Some(Instant::now() + delay)
                            };
                        }
                        match event_type {
                            WorkerEventType::Immediately => {
                                self.transition_state_locked(&mut inner, State::InExit);
                            }
                            WorkerEventType::Graceful => {
                                self.transition_state_locked(&mut inner, State::InGraceFul);
                            }
                            WorkerEventType::Decommission => {
                                self.transition_state_locked(&mut inner, State::InDecommission);
                            }
                            _ => {}
                        }
                        PostAction::Exit {
                            hooks: Arc::clone(&inner.hooks),
                            event_type,
                        }
                    }
                    _ => {
                        debug!(
                            event = ?event_type,
                            state = ?current_state,
                            "Worker receive event: {event_type:?}, and has nothing to do"
                        );
                        PostAction::None
                    }
                }
            }
        };

        match action {
            PostAction::None => {}
            PostAction::DecommissionThenIdle { hooks } => {
                hooks.send_worker_decommission_to_master();
                self.check_if_need_transition_status();
            }
            PostAction::Exit { hooks, event_type } => {
                self.exit_tx.send_replace(Some(event_type));
                hooks.on_exit_triggered(event_type);
            }
        }
    }

    /// Triggers an exit transition from an HTTP/CLI exit-type string (`"DECOMMISSION"`,
    /// `"GRACEFUL"`, `"IMMEDIATELY"`, or fallback to the configured [`Self::exit_event_type`]),
    /// mirroring `Worker.exit(exitType)`.
    ///
    /// Returns the resolved [`WorkerEventType`] that was dispatched to [`Self::do_transition`].
    pub fn exit_by_name(&self, exit_type: &str) -> WorkerEventType {
        let resolved = match exit_type.trim().to_ascii_uppercase().as_str() {
            "DECOMMISSION" => WorkerEventType::Decommission,
            "GRACEFUL" => WorkerEventType::Graceful,
            "IMMEDIATELY" => WorkerEventType::Immediately,
            _ => self.exit_event_type(),
        };
        self.do_transition(resolved);
        resolved
    }

    /// Checks whether the worker can advance from [`State::InDecommissionThenIdle`] to
    /// [`State::Idle`] once all active shuffles have drained.
    ///
    /// Returns `true` if a transition to [`State::Idle`] occurred.
    pub fn check_if_need_transition_status(&self) -> bool {
        let (shutdown_flag, hooks) = {
            let inner = self.inner.lock();
            if inner.current_worker_status.state() != Some(State::InDecommissionThenIdle) {
                return false;
            }
            (Arc::clone(&inner.shutdown), Arc::clone(&inner.hooks))
        };

        if !shutdown_flag.load(Ordering::Acquire) {
            return false;
        }
        if !hooks.is_shuffle_key_set_empty() {
            return false;
        }

        let mut inner = self.inner.lock();
        if inner.current_worker_status.state() == Some(State::InDecommissionThenIdle)
            && inner.shutdown.load(Ordering::Acquire)
        {
            self.transition_state_locked(&mut inner, State::Idle)
        } else {
            false
        }
    }

    /// Attempts to transition the worker directly to `target`, mirroring
    /// `WorkerStatusManager.transitionState(state)`.
    ///
    /// Returns `true` if the transition was allowed and applied, or `false` if rejected.
    pub fn transition_state(&self, target: State) -> bool {
        let mut inner = self.inner.lock();
        self.transition_state_locked(&mut inner, target)
    }

    fn transition_state_locked(&self, inner: &mut StatusInner, target: State) -> bool {
        let current = inner.current_worker_status.state().unwrap_or(State::Normal);
        if is_transition_allowed(current, target) {
            info!(
                from = ?current,
                to = ?target,
                "Worker transition status from {current:?} to {target:?}."
            );
            let new_status = WorkerStatus::from_state(target, (self.clock)());
            inner.current_worker_status = new_status;
            if let Some(ref worker_info) = inner.worker_info {
                worker_info.write().worker_status = new_status;
            }
            true
        } else {
            warn!(
                from = ?current,
                to = ?target,
                "Worker transition status from {current:?} to {target:?} is not allowed."
            );
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, AtomicUsize};
    use std::thread;

    use super::*;

    const ALL_STATES: [State; 7] = [
        State::Normal,
        State::Idle,
        State::Exit,
        State::InDecommissionThenIdle,
        State::InDecommission,
        State::InGraceFul,
        State::InExit,
    ];

    fn make_conf(graceful_shutdown: bool) -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.graceful.shutdown.enabled",
            if graceful_shutdown { "true" } else { "false" },
        )
        .expect("valid graceful shutdown config");
        conf
    }

    fn make_worker_info() -> Arc<RwLock<WorkerInfo>> {
        Arc::new(RwLock::new(WorkerInfo::new(
            "127.0.0.1",
            9091,
            9092,
            9093,
            9094,
        )))
    }

    #[test]
    fn initial_state_and_default_exit_event_type() {
        let clock_val = Arc::new(AtomicI64::new(1_000));
        let clock_ref = Arc::clone(&clock_val);
        let mgr_default = WorkerStatusManager::with_clock(
            &make_conf(false),
            Arc::new(move || clock_ref.load(Ordering::SeqCst)),
        );
        assert_eq!(mgr_default.get_worker_state(), State::Normal);
        assert_eq!(
            mgr_default.current_worker_status().state_start_time(),
            1_000
        );
        assert_eq!(mgr_default.exit_event_type(), WorkerEventType::Immediately);
        assert!(!mgr_default.is_graceful_shutdown());
        assert!(!mgr_default.is_in_exit_status());
        assert!(!mgr_default.is_decommissioning());
        assert!(!mgr_default.is_shutdown());
        assert_eq!(mgr_default.triggered_exit_event(), None);

        let mgr_graceful = WorkerStatusManager::new(&make_conf(true));
        assert_eq!(mgr_graceful.get_worker_state(), State::Normal);
        assert_eq!(mgr_graceful.exit_event_type(), WorkerEventType::Graceful);
        assert!(mgr_graceful.is_graceful_shutdown());
    }

    #[test]
    fn exhaustive_state_transition_matrix() {
        for from in ALL_STATES {
            let allowed = allowed_transitions(from);
            for to in ALL_STATES {
                let expected = allowed.contains(&to);
                assert_eq!(
                    is_transition_allowed(from, to),
                    expected,
                    "mismatch for {from:?} -> {to:?}"
                );
            }
        }

        // Verify exact Scala transitionStateMap entries.
        assert_eq!(
            allowed_transitions(State::Normal),
            &[
                State::InGraceFul,
                State::InExit,
                State::InDecommission,
                State::InDecommissionThenIdle
            ]
        );
        assert_eq!(
            allowed_transitions(State::InDecommissionThenIdle),
            &[
                State::Normal,
                State::Idle,
                State::InGraceFul,
                State::InExit,
                State::InDecommission
            ]
        );
        assert_eq!(
            allowed_transitions(State::Idle),
            &[
                State::Normal,
                State::InGraceFul,
                State::InExit,
                State::InDecommission
            ]
        );
        assert_eq!(allowed_transitions(State::InGraceFul), &[State::Exit]);
        assert_eq!(allowed_transitions(State::InDecommission), &[State::Exit]);
        assert_eq!(allowed_transitions(State::InExit), &[State::Exit]);
        assert!(allowed_transitions(State::Exit).is_empty());

        // Verify exact Scala exitStatus set.
        assert!(!is_exit_state(State::Normal));
        assert!(!is_exit_state(State::Idle));
        assert!(!is_exit_state(State::InDecommissionThenIdle));
        assert!(is_exit_state(State::InExit));
        assert!(is_exit_state(State::Exit));
        assert!(is_exit_state(State::InDecommission));
        assert!(is_exit_state(State::InGraceFul));
    }

    #[test]
    fn direct_transition_state_updates_worker_info_and_rejects_disallowed() {
        let now = Arc::new(AtomicI64::new(10_000));
        let clock = Arc::clone(&now);
        let mgr = WorkerStatusManager::with_clock(
            &make_conf(false),
            Arc::new(move || clock.load(Ordering::SeqCst)),
        );
        let shutdown = Arc::new(AtomicBool::new(false));
        let worker_info = make_worker_info();
        mgr.init(
            shutdown,
            Arc::clone(&worker_info),
            Arc::new(NoopWorkerStatusHooks),
        );

        assert_eq!(
            worker_info.read().worker_status.state(),
            Some(State::Normal)
        );
        assert_eq!(worker_info.read().worker_status.state_start_time(), 10_000);

        // Disallowed: Normal -> Idle, Normal -> Exit, Normal -> Normal
        now.store(20_000, Ordering::SeqCst);
        assert!(!mgr.transition_state(State::Idle));
        assert!(!mgr.transition_state(State::Exit));
        assert!(!mgr.transition_state(State::Normal));
        assert_eq!(mgr.get_worker_state(), State::Normal);
        assert_eq!(mgr.current_worker_status().state_start_time(), 10_000);

        // Allowed: Normal -> InGraceFul -> Exit
        assert!(mgr.transition_state(State::InGraceFul));
        assert_eq!(mgr.get_worker_state(), State::InGraceFul);
        assert_eq!(mgr.current_worker_status().state_start_time(), 20_000);
        assert_eq!(
            worker_info.read().worker_status,
            WorkerStatus::from_state(State::InGraceFul, 20_000)
        );

        // Self-transition InGraceFul -> InGraceFul is disallowed (matches Scala).
        now.store(30_000, Ordering::SeqCst);
        assert!(!mgr.transition_state(State::InGraceFul));
        assert_eq!(mgr.current_worker_status().state_start_time(), 20_000);

        // Allowed: InGraceFul -> Exit
        assert!(mgr.transition_state(State::Exit));
        assert_eq!(mgr.get_worker_state(), State::Exit);
        assert_eq!(
            worker_info.read().worker_status,
            WorkerStatus::from_state(State::Exit, 30_000)
        );

        // Exit is terminal: no further transitions allowed.
        for next in ALL_STATES {
            assert!(!mgr.transition_state(next));
        }
        assert_eq!(mgr.get_worker_state(), State::Exit);
    }

    #[test]
    fn decommission_then_idle_drain_and_recommission_lifecycle() {
        let mgr = WorkerStatusManager::new(&make_conf(false));
        let shutdown = Arc::new(AtomicBool::new(false));
        let worker_info = make_worker_info();
        let shuffles_empty = Arc::new(AtomicBool::new(false));
        let decommission_calls = Arc::new(AtomicUsize::new(0));

        let empty_flag = Arc::clone(&shuffles_empty);
        let calls_flag = Arc::clone(&decommission_calls);
        let hooks = Arc::new(
            CallbackWorkerStatusHooks::new()
                .with_shuffle_empty_check(move || empty_flag.load(Ordering::SeqCst))
                .with_send_decommission(move || {
                    calls_flag.fetch_add(1, Ordering::SeqCst);
                }),
        );
        mgr.init(Arc::clone(&shutdown), Arc::clone(&worker_info), hooks);

        // Recommission while Normal is a no-op.
        mgr.do_transition(WorkerEventType::Recommission);
        assert_eq!(mgr.get_worker_state(), State::Normal);
        assert!(!shutdown.load(Ordering::SeqCst));

        // DecommissionThenIdle while shuffles are still active -> stays InDecommissionThenIdle.
        mgr.do_transition(WorkerEventType::DecommissionThenIdle);
        assert_eq!(mgr.get_worker_state(), State::InDecommissionThenIdle);
        assert!(shutdown.load(Ordering::SeqCst));
        assert!(mgr.is_decommissioning());
        assert!(!mgr.is_in_exit_status());
        assert!(!mgr.is_decommission_then_idle_finished());
        assert_eq!(decommission_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            worker_info.read().worker_status.state(),
            Some(State::InDecommissionThenIdle)
        );

        // Repeated DecommissionThenIdle while already InDecommissionThenIdle does not re-notify.
        mgr.do_transition(WorkerEventType::DecommissionThenIdle);
        assert_eq!(mgr.get_worker_state(), State::InDecommissionThenIdle);
        assert_eq!(decommission_calls.load(Ordering::SeqCst), 1);

        // Recommission directly from InDecommissionThenIdle restores Normal and clears shutdown.
        mgr.do_transition(WorkerEventType::Recommission);
        assert_eq!(mgr.get_worker_state(), State::Normal);
        assert!(!shutdown.load(Ordering::SeqCst));
        assert!(!mgr.is_decommissioning());

        // Enter DecommissionThenIdle again, then drain all shuffles -> check transitions to Idle.
        mgr.do_transition(WorkerEventType::DecommissionThenIdle);
        assert_eq!(mgr.get_worker_state(), State::InDecommissionThenIdle);
        assert_eq!(decommission_calls.load(Ordering::SeqCst), 2);
        assert!(!mgr.check_if_need_transition_status());

        shuffles_empty.store(true, Ordering::SeqCst);
        assert!(mgr.is_decommission_then_idle_finished());
        assert!(mgr.check_if_need_transition_status());
        assert_eq!(mgr.get_worker_state(), State::Idle);
        assert!(shutdown.load(Ordering::SeqCst));
        assert!(!mgr.is_decommissioning());
        assert_eq!(worker_info.read().worker_status.state(), Some(State::Idle));

        // Recommission from Idle restores Normal and clears shutdown.
        mgr.do_transition(WorkerEventType::Recommission);
        assert_eq!(mgr.get_worker_state(), State::Normal);
        assert!(!shutdown.load(Ordering::SeqCst));

        // DecommissionThenIdle when shuffles are already empty advances immediately to Idle.
        mgr.do_transition(WorkerEventType::DecommissionThenIdle);
        assert_eq!(mgr.get_worker_state(), State::Idle);
        assert!(shutdown.load(Ordering::SeqCst));
        assert_eq!(decommission_calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn exit_events_from_normal_decommission_then_idle_and_idle_block_further_events() {
        for (event, expected_state) in [
            (WorkerEventType::Immediately, State::InExit),
            (WorkerEventType::Graceful, State::InGraceFul),
            (WorkerEventType::Decommission, State::InDecommission),
        ] {
            for start_mode in [0_u8, 1, 2] {
                let mgr = WorkerStatusManager::new(&make_conf(false));
                let shutdown = Arc::new(AtomicBool::new(false));
                let worker_info = make_worker_info();
                let shuffles_empty = Arc::new(AtomicBool::new(start_mode == 2));
                let exit_count = Arc::new(AtomicUsize::new(0));
                let last_exit = Arc::new(Mutex::new(None));

                let empty_ref = Arc::clone(&shuffles_empty);
                let count_ref = Arc::clone(&exit_count);
                let last_ref = Arc::clone(&last_exit);
                let hooks = Arc::new(
                    CallbackWorkerStatusHooks::new()
                        .with_shuffle_empty_check(move || empty_ref.load(Ordering::SeqCst))
                        .with_on_exit(move |ev| {
                            count_ref.fetch_add(1, Ordering::SeqCst);
                            *last_ref.lock() = Some(ev);
                        }),
                );
                mgr.init(Arc::clone(&shutdown), Arc::clone(&worker_info), hooks);
                let exit_rx = mgr.subscribe_exit();

                if start_mode == 1 {
                    mgr.do_transition(WorkerEventType::DecommissionThenIdle);
                    assert_eq!(mgr.get_worker_state(), State::InDecommissionThenIdle);
                } else if start_mode == 2 {
                    mgr.do_transition(WorkerEventType::DecommissionThenIdle);
                    assert_eq!(mgr.get_worker_state(), State::Idle);
                }

                mgr.do_transition(event);
                assert_eq!(mgr.get_worker_state(), expected_state);
                assert_eq!(mgr.exit_event_type(), event);
                assert!(mgr.is_in_exit_status());
                assert_eq!(exit_count.load(Ordering::SeqCst), 1);
                assert_eq!(*last_exit.lock(), Some(event));
                assert_eq!(*exit_rx.borrow(), Some(event));
                assert_eq!(mgr.triggered_exit_event(), Some(event));

                // Subsequent events must all be ignored once in exit status.
                for ignored in [
                    WorkerEventType::None,
                    WorkerEventType::Recommission,
                    WorkerEventType::DecommissionThenIdle,
                    WorkerEventType::Immediately,
                    WorkerEventType::Graceful,
                    WorkerEventType::Decommission,
                ] {
                    mgr.do_transition(ignored);
                }
                assert_eq!(mgr.get_worker_state(), expected_state);
                assert_eq!(mgr.exit_event_type(), event);
                assert_eq!(exit_count.load(Ordering::SeqCst), 1);

                // Final transition to Exit succeeds.
                assert!(mgr.transition_state(State::Exit));
                assert_eq!(mgr.get_worker_state(), State::Exit);
                assert!(mgr.is_in_exit_status());
            }
        }
    }

    #[test]
    fn exit_by_name_resolves_explicit_and_fallback_exit_types() {
        let mgr_default = WorkerStatusManager::new(&make_conf(false));
        assert_eq!(
            mgr_default.exit_by_name("NONE"),
            WorkerEventType::Immediately
        );
        assert_eq!(mgr_default.get_worker_state(), State::InExit);

        let mgr_graceful_fallback = WorkerStatusManager::new(&make_conf(true));
        assert_eq!(
            mgr_graceful_fallback.exit_by_name("unknown"),
            WorkerEventType::Graceful
        );
        assert_eq!(mgr_graceful_fallback.get_worker_state(), State::InGraceFul);

        let mgr_decommission = WorkerStatusManager::new(&make_conf(false));
        assert_eq!(
            mgr_decommission.exit_by_name("decommission"),
            WorkerEventType::Decommission
        );
        assert_eq!(mgr_decommission.get_worker_state(), State::InDecommission);

        let mgr_graceful = WorkerStatusManager::new(&make_conf(false));
        assert_eq!(
            mgr_graceful.exit_by_name("GRACEFUL"),
            WorkerEventType::Graceful
        );
        assert_eq!(mgr_graceful.get_worker_state(), State::InGraceFul);
    }

    #[test]
    fn none_event_still_runs_idle_transition_check() {
        let mgr = WorkerStatusManager::new(&make_conf(false));
        let shutdown = Arc::new(AtomicBool::new(false));
        let worker_info = make_worker_info();
        let shuffles_empty = Arc::new(AtomicBool::new(false));
        let empty_ref = Arc::clone(&shuffles_empty);
        mgr.init(
            shutdown,
            worker_info,
            Arc::new(
                CallbackWorkerStatusHooks::new()
                    .with_shuffle_empty_check(move || empty_ref.load(Ordering::SeqCst)),
            ),
        );

        mgr.do_transition(WorkerEventType::DecommissionThenIdle);
        assert_eq!(mgr.get_worker_state(), State::InDecommissionThenIdle);

        shuffles_empty.store(true, Ordering::SeqCst);
        mgr.do_transition(WorkerEventType::None);
        assert_eq!(mgr.get_worker_state(), State::Idle);
    }

    #[test]
    fn concurrent_transitions_do_not_deadlock_and_preserve_invariants() {
        let mgr = Arc::new(WorkerStatusManager::new(&make_conf(true)));
        let shutdown = Arc::new(AtomicBool::new(false));
        let worker_info = make_worker_info();
        let mgr_weak = Arc::downgrade(&mgr);
        let hooks = Arc::new(
            CallbackWorkerStatusHooks::new()
                .with_shuffle_empty_check(move || {
                    // Exercise querying manager state from inside hook without deadlock.
                    mgr_weak.upgrade().map(|m| m.is_shutdown()).unwrap_or(true)
                })
                .with_send_decommission(|| {})
                .with_on_exit(|_| {}),
        );
        mgr.init(shutdown, worker_info, hooks);

        let mut handles = Vec::new();
        for idx in 0..8 {
            let mgr_clone = Arc::clone(&mgr);
            handles.push(thread::spawn(move || {
                for step in 0..50 {
                    match (idx + step) % 5 {
                        0 => mgr_clone.do_transition(WorkerEventType::DecommissionThenIdle),
                        1 => mgr_clone.do_transition(WorkerEventType::Recommission),
                        2 => {
                            let _ = mgr_clone.check_if_need_transition_status();
                        }
                        3 => mgr_clone.do_transition(WorkerEventType::None),
                        _ => {
                            if step == 49 {
                                mgr_clone.do_transition(WorkerEventType::Graceful);
                            }
                        }
                    }
                }
            }));
        }
        for h in handles {
            h.join().expect("worker transition thread should not panic");
        }

        assert_eq!(mgr.get_worker_state(), State::InGraceFul);
        assert!(mgr.is_in_exit_status());
    }

    #[test]
    fn http_exit_transition_sets_http_flag_and_deferral_without_delaying_state_update() {
        let mgr = WorkerStatusManager::new(&make_conf(false));
        assert!(!mgr.is_http_exit_triggered());
        assert!(mgr.remaining_exit_delay().is_none());

        mgr.do_transition_from_http_with_delay(
            WorkerEventType::Immediately,
            Duration::from_millis(80),
        );

        assert_eq!(mgr.get_worker_state(), State::InExit);
        assert_eq!(
            mgr.triggered_exit_event(),
            Some(WorkerEventType::Immediately)
        );
        assert!(mgr.is_http_exit_triggered());
        assert!(mgr.remaining_exit_delay().is_some());

        // Non-HTTP transition leaves http_exit_triggered false and deferral empty.
        let non_http = WorkerStatusManager::new(&make_conf(false));
        non_http.do_transition(WorkerEventType::Immediately);
        assert!(!non_http.is_http_exit_triggered());
        assert!(non_http.remaining_exit_delay().is_none());
    }
}
