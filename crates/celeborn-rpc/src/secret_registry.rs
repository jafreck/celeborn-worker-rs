//! `WorkerSecretRegistryImpl` for SASL application credentials.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.service.deploy.worker.WorkerSecretRegistryImpl`:
//! - Bounded O(1) LRU `appId -> secret` cache (`celeborn.worker.applicationRegistry.cache.size`,
//!   default `10_000`)
//! - Two-phase construction (`new` before `RpcEnv` creation, `initialize(master_client)` once
//!   `MasterClient` is constructed on the worker's internal `RpcEnv`)
//! - Proactive registration from `WorkerInternalEndpoint` (`PbApplicationMeta`)
//! - Lazy pull on cache miss from Master's internal endpoint (`PbApplicationMetaRequest` ->
//!   `PbApplicationMeta`) with per-`appId` single-flight coalescing so concurrent SASL handshakes
//!   for the same application share a single Master RPC
//! - Unregistration on expired shuffle cleanup (also invalidating any in-flight Master fetch so
//!   expired secrets are never resurrected)

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use celeborn_common::conf::CelebornConf;
use celeborn_common::error::{CelebornError, Result};
use celeborn_proto::domain::ApplicationMeta;
use celeborn_proto::pb::{MessageType, PbApplicationMeta, PbApplicationMetaRequest};
use celeborn_transport::sasl::{SaslError, SecretRegistry};
use parking_lot::{Mutex, RwLock};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::watch;
use tracing::{debug, error, warn};

use crate::master_client::MasterClient;

/// Default maximum number of cached `appId -> secret` entries
/// (`celeborn.worker.applicationRegistry.cache.size`).
pub const DEFAULT_MAX_CACHE_SIZE: usize = 10_000;

/// Defensive upper bound on concurrent single-flight `ApplicationMetaRequest` RPCs.
pub const MAX_CONCURRENT_IN_FLIGHT_LOADS: usize = 16_384;

// ============================================================================
// Bounded O(1) Safe LRU Cache
// ============================================================================

struct LruNode {
    key: String,
    value: String,
    prev: Option<usize>,
    next: Option<usize>,
}

enum LruSlot {
    Occupied(LruNode),
    Vacant { next_free: Option<usize> },
}

/// Safe, strictly bounded O(1) LRU cache backed by a slot slab and intrusive index links.
struct BoundedLruCache {
    max_size: usize,
    index: HashMap<String, usize>,
    slots: Vec<LruSlot>,
    head: Option<usize>,
    tail: Option<usize>,
    free_head: Option<usize>,
}

impl BoundedLruCache {
    fn new(max_size: usize) -> Self {
        Self {
            max_size,
            index: HashMap::new(),
            slots: Vec::new(),
            head: None,
            tail: None,
            free_head: None,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.index.len()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    #[inline]
    fn contains_key(&self, key: &str) -> bool {
        self.index.contains_key(key)
    }

    fn peek(&self, key: &str) -> Option<&str> {
        let &idx = self.index.get(key)?;
        match self.slots.get(idx)? {
            LruSlot::Occupied(node) => Some(node.value.as_str()),
            LruSlot::Vacant { .. } => None,
        }
    }

    fn get(&mut self, key: &str) -> Option<String> {
        let &idx = self.index.get(key)?;
        self.move_to_front(idx);
        match self.slots.get(idx)? {
            LruSlot::Occupied(node) => Some(node.value.clone()),
            LruSlot::Vacant { .. } => None,
        }
    }

    fn insert(&mut self, key: String, value: String) -> bool {
        if self.max_size == 0 {
            return false;
        }

        if let Some(&idx) = self.index.get(&key) {
            if let Some(LruSlot::Occupied(node)) = self.slots.get_mut(idx) {
                node.value = value;
            }
            self.move_to_front(idx);
            return true;
        }

        while self.index.len() >= self.max_size {
            self.evict_lru();
        }

        let node = LruNode {
            key: key.clone(),
            value,
            prev: None,
            next: None,
        };
        let idx = self.alloc_slot(node);
        self.push_front(idx);
        self.index.insert(key, idx);
        true
    }

    fn remove(&mut self, key: &str) -> Option<String> {
        let idx = self.index.remove(key)?;
        self.unlink(idx);
        let old = std::mem::replace(
            &mut self.slots[idx],
            LruSlot::Vacant {
                next_free: self.free_head,
            },
        );
        self.free_head = Some(idx);
        match old {
            LruSlot::Occupied(node) => Some(node.value),
            LruSlot::Vacant { .. } => None,
        }
    }

    fn clear(&mut self) {
        self.index.clear();
        self.slots.clear();
        self.head = None;
        self.tail = None;
        self.free_head = None;
    }

    fn alloc_slot(&mut self, node: LruNode) -> usize {
        if let Some(idx) = self.free_head {
            let next_free = match self.slots[idx] {
                LruSlot::Vacant { next_free } => next_free,
                LruSlot::Occupied(_) => None,
            };
            self.free_head = next_free;
            self.slots[idx] = LruSlot::Occupied(node);
            idx
        } else {
            let idx = self.slots.len();
            self.slots.push(LruSlot::Occupied(node));
            idx
        }
    }

    fn evict_lru(&mut self) {
        let Some(tail_idx) = self.tail else {
            return;
        };
        self.unlink(tail_idx);
        let old = std::mem::replace(
            &mut self.slots[tail_idx],
            LruSlot::Vacant {
                next_free: self.free_head,
            },
        );
        self.free_head = Some(tail_idx);
        if let LruSlot::Occupied(node) = old {
            self.index.remove(&node.key);
        }
    }

    fn move_to_front(&mut self, idx: usize) {
        if self.head == Some(idx) {
            return;
        }
        self.unlink(idx);
        self.push_front(idx);
    }

    fn unlink(&mut self, idx: usize) {
        let (prev, next) = match &mut self.slots[idx] {
            LruSlot::Occupied(node) => {
                let prev = node.prev.take();
                let next = node.next.take();
                (prev, next)
            }
            LruSlot::Vacant { .. } => return,
        };

        match prev {
            Some(p) => {
                if let LruSlot::Occupied(p_node) = &mut self.slots[p] {
                    p_node.next = next;
                }
            }
            None => self.head = next,
        }

        match next {
            Some(n) => {
                if let LruSlot::Occupied(n_node) = &mut self.slots[n] {
                    n_node.prev = prev;
                }
            }
            None => self.tail = prev,
        }
    }

    fn push_front(&mut self, idx: usize) {
        let old_head = self.head;
        if let LruSlot::Occupied(node) = &mut self.slots[idx] {
            node.prev = None;
            node.next = old_head;
        }
        match old_head {
            Some(h) => {
                if let LruSlot::Occupied(h_node) = &mut self.slots[h] {
                    h_node.prev = Some(idx);
                }
            }
            None => self.tail = Some(idx),
        }
        self.head = Some(idx);
    }
}

// ============================================================================
// WorkerSecretRegistryImpl
// ============================================================================

#[derive(Clone)]
struct MasterClientBinding {
    client: Arc<MasterClient>,
    runtime_handle: Option<Handle>,
}

struct InFlightLoad {
    invalidated: AtomicBool,
    tx: watch::Sender<Option<Option<String>>>,
}

/// Shared state protected by strict lock ordering: `cache` -> `in_flight`.
struct RegistryState {
    cache: Mutex<BoundedLruCache>,
    in_flight: Mutex<HashMap<String, Arc<InFlightLoad>>>,
}

fn remove_matching_in_flight(
    in_flight: &mut HashMap<String, Arc<InFlightLoad>>,
    app_id: &str,
    entry: &Arc<InFlightLoad>,
) {
    if let Some(current) = in_flight.get(app_id) {
        if Arc::ptr_eq(current, entry) {
            in_flight.remove(app_id);
        }
    }
}

/// Ensures an in-flight single-flight entry is cleaned up and waiters are unblocked even if the
/// leading future is cancelled or dropped before completion.
struct InFlightGuard {
    state: Arc<RegistryState>,
    app_id: String,
    entry: Arc<InFlightLoad>,
    completed: bool,
}

impl InFlightGuard {
    fn remove_in_flight(&self) {
        let mut in_flight = self.state.in_flight.lock();
        remove_matching_in_flight(&mut in_flight, &self.app_id, &self.entry);
    }

    fn complete(mut self, result: Option<String>) {
        self.completed = true;
        let _ = self.entry.tx.send(Some(result));
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.remove_in_flight();
            let _ = self.entry.tx.send(Some(None));
        }
    }
}

/// Worker-side [`SecretRegistry`] backed by a bounded LRU cache that lazily fetches missing
/// application secrets from Master's internal RPC endpoint (`PbApplicationMetaRequest` ->
/// `PbApplicationMeta`).
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.WorkerSecretRegistryImpl`.
pub struct WorkerSecretRegistryImpl {
    max_cache_size: usize,
    master_client: RwLock<Option<MasterClientBinding>>,
    state: Arc<RegistryState>,
}

impl fmt::Debug for WorkerSecretRegistryImpl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cached_entries = self.state.cache.lock().len();
        let in_flight_loads = self.state.in_flight.lock().len();
        let initialized = self.master_client.read().is_some();
        f.debug_struct("WorkerSecretRegistryImpl")
            .field("max_cache_size", &self.max_cache_size)
            .field("cached_entries", &cached_entries)
            .field("in_flight_loads", &in_flight_loads)
            .field("initialized", &initialized)
            .finish()
    }
}

impl Default for WorkerSecretRegistryImpl {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_CACHE_SIZE)
    }
}

impl WorkerSecretRegistryImpl {
    /// Creates a new [`WorkerSecretRegistryImpl`] with the specified bounded cache capacity.
    ///
    /// Matches `new WorkerSecretRegistryImpl(int maxCacheSize)` so the registry can be attached
    /// to `RpcEnv` / `SaslServerBootstrap` before [`MasterClient`] is constructed, and then wired
    /// via [`Self::initialize`].
    pub fn new(max_cache_size: usize) -> Self {
        Self {
            max_cache_size,
            master_client: RwLock::new(None),
            state: Arc::new(RegistryState {
                cache: Mutex::new(BoundedLruCache::new(max_cache_size)),
                in_flight: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Creates a new [`WorkerSecretRegistryImpl`] configured from
    /// `celeborn.worker.applicationRegistry.cache.size`.
    pub fn from_conf(conf: &CelebornConf) -> Result<Self> {
        let configured = conf.worker_application_registry_cache_size()?;
        if configured < 0 {
            return Err(CelebornError::invalid_config(format!(
                "celeborn.worker.applicationRegistry.cache.size must not be negative, got {configured}"
            )));
        }
        Ok(Self::new(configured as usize))
    }

    /// Attaches the [`MasterClient`] used to lazily pull missing application secrets on cache
    /// misses, capturing the current Tokio runtime [`Handle`] if called inside a runtime.
    ///
    /// Mirrors `WorkerSecretRegistryImpl.initialize(MasterClient)`.
    pub fn initialize(&self, master_client: Arc<MasterClient>) {
        let runtime_handle = Handle::try_current().ok();
        *self.master_client.write() = Some(MasterClientBinding {
            client: master_client,
            runtime_handle,
        });
    }

    /// Attaches the [`MasterClient`] along with an explicit Tokio runtime [`Handle`] for driving
    /// synchronous [`SecretRegistry::get_secret_key`] cache-miss lookups.
    pub fn initialize_with_handle(&self, master_client: Arc<MasterClient>, runtime_handle: Handle) {
        *self.master_client.write() = Some(MasterClientBinding {
            client: master_client,
            runtime_handle: Some(runtime_handle),
        });
    }

    /// Returns `true` once [`Self::initialize`] (or [`Self::initialize_with_handle`]) has been
    /// called.
    #[inline]
    pub fn is_initialized(&self) -> bool {
        self.master_client.read().is_some()
    }

    /// Returns the configured maximum cache size.
    #[inline]
    pub const fn max_cache_size(&self) -> usize {
        self.max_cache_size
    }

    /// Returns the number of application secrets currently cached.
    pub fn len(&self) -> usize {
        self.state.cache.lock().len()
    }

    /// Returns `true` if the secret cache is currently empty.
    pub fn is_empty(&self) -> bool {
        self.state.cache.lock().is_empty()
    }

    /// Looks up a cached secret without contacting Master on a miss.
    ///
    /// Mirrors Guava `secretCache.getIfPresent(appId)`.
    pub fn get_if_present(&self, app_id: &str) -> Option<String> {
        self.state.cache.lock().get(app_id)
    }

    /// Proactively registers an application secret pushed from Master via `PbApplicationMeta`
    /// (typically invoked by `WorkerInternalEndpoint`).
    ///
    /// Returns:
    /// - `Ok(true)` if the secret was newly inserted into the cache
    /// - `Ok(false)` if `app_id` was already registered with the identical secret (or `max_cache_size == 0`)
    /// - `Err(SaslError::AppAlreadyRegistered)` if `app_id` is already registered with a different secret
    pub fn register_application_meta(
        &self,
        meta: &PbApplicationMeta,
    ) -> std::result::Result<bool, SaslError> {
        self.register_if_absent(&meta.app_id, &meta.secret)
    }

    /// Proactively registers a domain [`ApplicationMeta`] pushed from Master.
    pub fn register_meta(&self, meta: &ApplicationMeta) -> std::result::Result<bool, SaslError> {
        self.register_if_absent(&meta.app_id, &meta.secret)
    }

    fn register_if_absent(
        &self,
        app_id: &str,
        secret: &str,
    ) -> std::result::Result<bool, SaslError> {
        let mut cache = self.state.cache.lock();
        if let Some(existing) = cache.peek(app_id) {
            if existing != secret {
                return Err(SaslError::AppAlreadyRegistered(app_id.to_string()));
            }
            return Ok(false);
        }
        debug!(
            app_id = %app_id,
            "Registering application secret in WorkerSecretRegistryImpl"
        );
        Ok(cache.insert(app_id.to_string(), secret.to_string()))
    }

    /// Unregisters a batch of expired application IDs during shuffle cleanup.
    pub fn unregister_all<'a, I>(&self, app_ids: I)
    where
        I: IntoIterator<Item = &'a str>,
    {
        let mut cache = self.state.cache.lock();
        let in_flight = self.state.in_flight.lock();
        for app_id in app_ids {
            cache.remove(app_id);
            if let Some(load) = in_flight.get(app_id) {
                load.invalidated.store(true, Ordering::Release);
            }
        }
    }

    /// Clears all cached secrets and invalidates any in-flight Master lookups.
    pub fn clear(&self) {
        let mut cache = self.state.cache.lock();
        cache.clear();
        let in_flight = self.state.in_flight.lock();
        for load in in_flight.values() {
            load.invalidated.store(true, Ordering::Release);
        }
    }

    /// Async lookup that returns a cached secret immediately or lazily pulls `PbApplicationMeta`
    /// from Master's internal endpoint via `PbApplicationMetaRequest`, coalescing concurrent
    /// lookups for the same `app_id`.
    pub async fn get_secret_key_async(&self, app_id: &str) -> Option<String> {
        if let Some(secret) = self.state.cache.lock().get(app_id) {
            return Some(secret);
        }

        let binding = self.master_client.read().clone();
        let Some(binding) = binding else {
            error!(
                app_id = %app_id,
                "Failed to retrieve the application meta info for {}: MasterClient is not initialized",
                app_id
            );
            return None;
        };

        load_from_master_coalesced(Arc::clone(&self.state), binding.client, app_id.to_string())
            .await
    }
}

impl SecretRegistry for WorkerSecretRegistryImpl {
    /// Gets the SASL secret key for `app_id`, fetching from Master on a cache miss.
    fn get_secret_key(&self, app_id: &str) -> Option<String> {
        // Fast path: cache hit requires no runtime interaction or network I/O.
        if let Some(secret) = self.state.cache.lock().get(app_id) {
            return Some(secret);
        }

        let binding = self.master_client.read().clone();
        let Some(binding) = binding else {
            error!(
                app_id = %app_id,
                "Failed to retrieve the application meta info for {}: MasterClient is not initialized",
                app_id
            );
            return None;
        };

        let state = Arc::clone(&self.state);
        let client = binding.client;
        let app_id_owned = app_id.to_string();

        match Handle::try_current() {
            Ok(current_handle) => match current_handle.runtime_flavor() {
                RuntimeFlavor::MultiThread => tokio::task::block_in_place(|| {
                    current_handle.block_on(load_from_master_coalesced(state, client, app_id_owned))
                }),
                RuntimeFlavor::CurrentThread => {
                    // `block_in_place` panics on a current-thread runtime. If `initialize`
                    // captured a multi-thread runtime handle, drive the future on that handle
                    // from a helper thread; otherwise use a temporary runtime on a helper thread.
                    if let Some(bound_handle) = binding.runtime_handle {
                        if bound_handle.runtime_flavor() == RuntimeFlavor::MultiThread {
                            return std::thread::spawn(move || {
                                bound_handle.block_on(load_from_master_coalesced(
                                    state,
                                    client,
                                    app_id_owned,
                                ))
                            })
                            .join()
                            .ok()
                            .flatten();
                        }
                    }

                    warn!(
                        app_id = %app_id_owned,
                        "Synchronous SecretRegistry::get_secret_key cache miss invoked on a current-thread Tokio runtime; using fallback thread"
                    );
                    std::thread::spawn(move || {
                        let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                        else {
                            error!(
                                app_id = %app_id_owned,
                                "Failed to construct fallback Tokio runtime for application meta fetch"
                            );
                            return None;
                        };
                        rt.block_on(load_from_master_coalesced(state, client, app_id_owned))
                    })
                    .join()
                    .ok()
                    .flatten()
                }
                _ => {
                    // Defensive fallback for any future Tokio runtime flavor.
                    std::thread::spawn(move || {
                        let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                        else {
                            return None;
                        };
                        rt.block_on(load_from_master_coalesced(state, client, app_id_owned))
                    })
                    .join()
                    .ok()
                    .flatten()
                }
            },
            Err(_) => {
                // Caller is on a regular OS thread outside any Tokio runtime.
                if let Some(bound_handle) = binding.runtime_handle {
                    bound_handle.block_on(load_from_master_coalesced(state, client, app_id_owned))
                } else {
                    let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    else {
                        error!(
                            app_id = %app_id_owned,
                            "Failed to construct Tokio runtime for application meta fetch"
                        );
                        return None;
                    };
                    rt.block_on(load_from_master_coalesced(state, client, app_id_owned))
                }
            }
        }
    }

    /// Returns `true` if `app_id` is currently present in the local secret cache.
    fn is_registered(&self, app_id: &str) -> bool {
        self.state.cache.lock().contains_key(app_id)
    }

    /// Registers a secret for `app_id`.
    ///
    /// Matches Java `WorkerSecretRegistryImpl.register`:
    /// - If `app_id` is already cached with a different secret, returns
    ///   [`SaslError::AppAlreadyRegistered`].
    /// - If `app_id` is already cached with the exact same secret, succeeds as a no-op.
    /// - Otherwise inserts `(app_id, secret)` into the bounded LRU cache.
    fn register(&self, app_id: &str, secret: &str) -> std::result::Result<(), SaslError> {
        self.register_if_absent(app_id, secret).map(|_| ())
    }

    /// Removes `app_id` from the secret cache and invalidates any in-flight Master lookup for it.
    fn unregister(&self, app_id: &str) {
        let mut cache = self.state.cache.lock();
        cache.remove(app_id);
        let in_flight = self.state.in_flight.lock();
        if let Some(load) = in_flight.get(app_id) {
            load.invalidated.store(true, Ordering::Release);
        }
    }
}

async fn load_from_master_coalesced(
    state: Arc<RegistryState>,
    master_client: Arc<MasterClient>,
    app_id: String,
) -> Option<String> {
    enum LoadRole {
        Hit(String),
        Waiter(watch::Receiver<Option<Option<String>>>),
        Leader(Arc<InFlightLoad>),
        Overloaded,
    }

    let role = {
        let mut cache = state.cache.lock();
        if let Some(secret) = cache.get(&app_id) {
            LoadRole::Hit(secret)
        } else {
            let mut in_flight = state.in_flight.lock();
            if let Some(existing) = in_flight.get(&app_id) {
                LoadRole::Waiter(existing.tx.subscribe())
            } else if in_flight.len() >= MAX_CONCURRENT_IN_FLIGHT_LOADS {
                LoadRole::Overloaded
            } else {
                let (tx, _rx) = watch::channel(None);
                let entry = Arc::new(InFlightLoad {
                    invalidated: AtomicBool::new(false),
                    tx,
                });
                in_flight.insert(app_id.clone(), Arc::clone(&entry));
                LoadRole::Leader(entry)
            }
        }
    };

    match role {
        LoadRole::Hit(secret) => Some(secret),
        LoadRole::Overloaded => {
            warn!(
                app_id = %app_id,
                limit = MAX_CONCURRENT_IN_FLIGHT_LOADS,
                "Too many concurrent in-flight application meta requests; rejecting lookup"
            );
            None
        }
        LoadRole::Waiter(mut rx) => {
            let _ = rx.wait_for(|v| v.is_some()).await;
            rx.borrow().clone().flatten()
        }
        LoadRole::Leader(entry) => {
            let guard = InFlightGuard {
                state: Arc::clone(&state),
                app_id: app_id.clone(),
                entry: Arc::clone(&entry),
                completed: false,
            };

            debug!(
                app_id = %app_id,
                "Missing the secret for {}; fetching it from the master",
                app_id
            );

            let request = PbApplicationMetaRequest {
                app_id: app_id.clone(),
            };
            let fetch_result: Result<PbApplicationMeta> = master_client
                .ask_proto(
                    MessageType::ApplicationMetaRequest,
                    &request,
                    MessageType::ApplicationMeta,
                )
                .await;

            let final_value = match fetch_result {
                Ok(meta) => {
                    if !meta.app_id.is_empty() && meta.app_id != app_id {
                        error!(
                            requested_app_id = %app_id,
                            returned_app_id = %meta.app_id,
                            "Master returned ApplicationMeta for mismatched appId"
                        );
                        guard.remove_in_flight();
                        None
                    } else {
                        debug!(
                            app_id = %app_id,
                            "Successfully fetched the application meta info for {} from the master",
                            app_id
                        );
                        let secret = meta.secret;
                        let mut cache = state.cache.lock();
                        let mut in_flight = state.in_flight.lock();
                        remove_matching_in_flight(&mut in_flight, &app_id, &entry);
                        if entry.invalidated.load(Ordering::Acquire) {
                            debug!(
                                app_id = %app_id,
                                "Discarding fetched application meta because app was unregistered during load"
                            );
                            None
                        } else if let Some(existing) = cache.peek(&app_id) {
                            Some(existing.to_string())
                        } else {
                            cache.insert(app_id.clone(), secret.clone());
                            Some(secret)
                        }
                    }
                }
                Err(err) => {
                    error!(
                        app_id = %app_id,
                        error = %err,
                        "Failed to fetch the application meta info for {} from the master",
                        app_id
                    );
                    guard.remove_in_flight();
                    None
                }
            };

            guard.complete(final_value.clone());
            final_value
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use celeborn_common::conf::CelebornConf;
    use celeborn_common::error::{CelebornError, Result, RpcTimeout};
    use celeborn_metrics::sources::RpcSource;
    use celeborn_proto::control_messages::ControlMessage;
    use celeborn_proto::domain::{ApplicationMeta, RpcNameConstants, TransportModuleConstants};
    use celeborn_proto::pb::{MessageType, PbApplicationMeta, PbApplicationMetaRequest};
    use celeborn_proto::TransportMessage;
    use celeborn_transport::sasl::{SaslError, SecretRegistry};
    use parking_lot::Mutex;
    use tokio::sync::Notify;

    use super::*;
    use crate::java_serde::RpcWireMessage;
    use crate::netty_rpc_env::NettyRpcEnv;
    use crate::rpc_core::{
        BoxFuture, ClientSaslContext, RpcAddress, RpcCallContext, RpcEndpoint, RpcEndpointAddress,
        RpcEndpointRef, RpcEnv, RpcEnvConfig, RpcSecurityContext, ServerSaslContext,
    };

    // ------------------------------------------------------------------------
    // Mock RpcEnv / Master endpoint for deterministic unit tests
    // ------------------------------------------------------------------------

    type AsyncAskHandler = Arc<
        dyn Fn(RpcWireMessage) -> BoxFuture<'static, Result<RpcWireMessage>>
            + Send
            + Sync
            + 'static,
    >;

    struct MockRpcEndpointRef {
        address: RpcAddress,
        name: String,
        ask_handler: AsyncAskHandler,
        default_timeout: RpcTimeout,
    }

    impl fmt::Debug for MockRpcEndpointRef {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("MockRpcEndpointRef")
                .field("address", &self.address)
                .field("name", &self.name)
                .finish()
        }
    }

    impl RpcEndpointRef for MockRpcEndpointRef {
        fn address(&self) -> Option<RpcAddress> {
            Some(self.address.clone())
        }

        fn name(&self) -> &str {
            &self.name
        }

        fn default_ask_timeout(&self) -> RpcTimeout {
            self.default_timeout.clone()
        }

        fn default_retry_wait_ms(&self) -> u64 {
            10
        }

        fn send(&self, _message: RpcWireMessage) -> Result<()> {
            Ok(())
        }

        fn ask_with_timeout(
            &self,
            message: RpcWireMessage,
            _timeout: RpcTimeout,
        ) -> BoxFuture<'_, Result<RpcWireMessage>> {
            (self.ask_handler)(message)
        }
    }

    struct MockRpcEnv {
        ask_handler: AsyncAskHandler,
        rpc_source: Arc<RpcSource>,
    }

    impl fmt::Debug for MockRpcEnv {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("MockRpcEnv").finish()
        }
    }

    impl RpcEnv for MockRpcEnv {
        fn address(&self) -> Option<RpcAddress> {
            Some(RpcAddress::new("127.0.0.1", 0))
        }

        fn default_lookup_timeout(&self) -> RpcTimeout {
            RpcTimeout::from_secs(5, "celeborn.rpc.lookupTimeout")
        }

        fn default_retry_wait_ms(&self) -> u64 {
            10
        }

        fn endpoint_ref(&self, _name: &str) -> Option<Arc<dyn RpcEndpointRef>> {
            None
        }

        fn setup_endpoint(
            &self,
            _name: &str,
            _endpoint: Arc<dyn RpcEndpoint>,
        ) -> Result<Arc<dyn RpcEndpointRef>> {
            Err(CelebornError::runtime("not supported in MockRpcEnv"))
        }

        fn async_setup_endpoint_ref_by_addr(
            &self,
            addr: RpcEndpointAddress,
        ) -> BoxFuture<'_, Result<Arc<dyn RpcEndpointRef>>> {
            let ask_handler = Arc::clone(&self.ask_handler);
            Box::pin(async move {
                let address = addr
                    .rpc_address
                    .ok_or_else(|| CelebornError::runtime("missing rpc address"))?;
                Ok(Arc::new(MockRpcEndpointRef {
                    address,
                    name: addr.name,
                    ask_handler,
                    default_timeout: RpcTimeout::from_secs(5, "celeborn.rpc.askTimeout"),
                }) as Arc<dyn RpcEndpointRef>)
            })
        }

        fn stop(&self, _endpoint: &dyn RpcEndpointRef) {}

        fn shutdown(&self) {}

        fn await_termination(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }

        fn rpc_source(&self) -> Arc<RpcSource> {
            Arc::clone(&self.rpc_source)
        }
    }

    fn worker_conf_with_internal_master(endpoint: &str) -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set("celeborn.internal.port.enabled", "true").unwrap();
        conf.set("celeborn.master.internal.endpoints", endpoint)
            .unwrap();
        conf.set("celeborn.masterClient.maxRetries", "1").unwrap();
        conf.set("celeborn.rpc.askTimeout", "5s").unwrap();
        conf
    }

    fn build_mock_master_client(ask_handler: AsyncAskHandler) -> Arc<MasterClient> {
        let conf = worker_conf_with_internal_master("127.0.0.1:8097");
        let env: Arc<dyn RpcEnv> = Arc::new(MockRpcEnv {
            ask_handler,
            rpc_source: Arc::new(RpcSource::new(&conf, "worker")),
        });
        Arc::new(
            MasterClient::new(env, conf, true)
                .expect("build MasterClient")
                .with_retry_backoff(1, 5),
        )
    }

    fn loopback_config(
        conf: CelebornConf,
        name: &str,
        role: &str,
        security: Option<RpcSecurityContext>,
    ) -> RpcEnvConfig {
        RpcEnvConfig::new(
            conf,
            name,
            TransportModuleConstants::RPC_SERVICE_MODULE,
            Some("127.0.0.1".to_string()),
            "127.0.0.1",
            0,
            2,
            role,
            security,
            None,
        )
        .unwrap()
    }

    async fn try_create_tcp_env(config: RpcEnvConfig) -> Option<Arc<NettyRpcEnv>> {
        match NettyRpcEnv::create(config).await {
            Ok(env) => Some(env),
            Err(CelebornError::Io(ref io_err))
                if io_err.kind() == io::ErrorKind::PermissionDenied =>
            {
                None
            }
            Err(err) if err.to_string().contains("Operation not permitted") => None,
            Err(err) => panic!("Unexpected NettyRpcEnv::create failure: {err}"),
        }
    }

    // ------------------------------------------------------------------------
    // Unit Tests
    // ------------------------------------------------------------------------

    #[test]
    fn bounded_lru_eviction_recency_refresh_and_edge_capacities() {
        let registry = WorkerSecretRegistryImpl::new(2);
        assert_eq!(registry.max_cache_size(), 2);
        assert!(registry.is_empty());

        registry.register("app-1", "secret-1").unwrap();
        registry.register("app-2", "secret-2").unwrap();
        assert_eq!(registry.len(), 2);

        // Refresh app-1 so app-2 becomes least-recently-used.
        assert_eq!(
            registry.get_secret_key("app-1").as_deref(),
            Some("secret-1")
        );

        // Inserting app-3 must evict app-2 (LRU) and keep app-1 and app-3.
        registry.register("app-3", "secret-3").unwrap();
        assert_eq!(registry.len(), 2);
        assert!(registry.is_registered("app-1"));
        assert!(!registry.is_registered("app-2"));
        assert!(registry.is_registered("app-3"));

        // Capacity = 1 edge case.
        let single = WorkerSecretRegistryImpl::new(1);
        single.register("a", "sa").unwrap();
        assert_eq!(single.len(), 1);
        single.register("b", "sb").unwrap();
        assert_eq!(single.len(), 1);
        assert!(!single.is_registered("a"));
        assert_eq!(single.get_if_present("b").as_deref(), Some("sb"));
        single.unregister("b");
        assert!(single.is_empty());

        // Capacity = 0 edge case: retains nothing and never panics.
        let zero = WorkerSecretRegistryImpl::new(0);
        zero.register("a", "sa").unwrap();
        assert!(zero.is_empty());
        assert!(!zero.is_registered("a"));
    }

    #[test]
    fn from_conf_validates_cache_size_and_defaults() {
        let default_conf = CelebornConf::new();
        let default_reg = WorkerSecretRegistryImpl::from_conf(&default_conf).unwrap();
        assert_eq!(default_reg.max_cache_size(), DEFAULT_MAX_CACHE_SIZE);

        let custom_conf = CelebornConf::new();
        custom_conf
            .set("celeborn.worker.applicationRegistry.cache.size", "256")
            .unwrap();
        let custom_reg = WorkerSecretRegistryImpl::from_conf(&custom_conf).unwrap();
        assert_eq!(custom_reg.max_cache_size(), 256);

        let bad_conf = CelebornConf::new();
        bad_conf
            .set("celeborn.worker.applicationRegistry.cache.size", "-5")
            .unwrap();
        let err = WorkerSecretRegistryImpl::from_conf(&bad_conf).unwrap_err();
        assert!(matches!(err, CelebornError::InvalidConfig(_)));
    }

    #[test]
    fn proactive_register_idempotency_conflict_and_redacted_debug() {
        let registry = WorkerSecretRegistryImpl::new(16);
        assert!(registry.registration_enabled());
        assert!(!registry.is_initialized());

        let pb_meta = PbApplicationMeta {
            app_id: "app-proactive".to_string(),
            secret: "super-sensitive-secret-value".to_string(),
        };
        assert!(registry.register_application_meta(&pb_meta).unwrap());
        // Identical re-registration is idempotent (mirrors WorkerSecretRegistryImpl.java).
        assert!(!registry.register_application_meta(&pb_meta).unwrap());
        registry
            .register("app-proactive", "super-sensitive-secret-value")
            .unwrap();

        // Conflicting secret for an already-registered app must fail and preserve original.
        let conflict = registry.register("app-proactive", "different-secret");
        assert!(matches!(
            conflict,
            Err(SaslError::AppAlreadyRegistered(ref app)) if app == "app-proactive"
        ));
        assert_eq!(
            registry.get_if_present("app-proactive").as_deref(),
            Some("super-sensitive-secret-value")
        );

        // Domain ApplicationMeta helper works identically.
        let domain_meta = ApplicationMeta::new("app-domain", "domain-secret");
        assert!(registry.register_meta(&domain_meta).unwrap());
        assert!(!registry.register_meta(&domain_meta).unwrap());

        // Debug formatting must never expose secret material.
        let debug_str = format!("{registry:?}");
        assert!(!debug_str.contains("super-sensitive-secret-value"));
        assert!(!debug_str.contains("domain-secret"));
        assert!(debug_str.contains("cached_entries: 2"));
    }

    #[test]
    fn uninitialized_cache_hit_succeeds_and_miss_returns_none() {
        let registry = WorkerSecretRegistryImpl::new(8);
        registry.register("app-cached", "secret-cached").unwrap();
        assert_eq!(
            registry.get_secret_key("app-cached").as_deref(),
            Some("secret-cached")
        );
        assert_eq!(registry.get_secret_key("app-missing"), None);
    }

    #[tokio::test]
    async fn lazy_fetch_from_master_caches_handles_errors_eviction_and_unregister() {
        let master_secrets = Arc::new(Mutex::new(HashMap::<String, String>::from([
            ("app-1".to_string(), "secret-1".to_string()),
            ("app-2".to_string(), "secret-2".to_string()),
            ("app-3".to_string(), "secret-3".to_string()),
            ("app-mismatch".to_string(), "secret-bad".to_string()),
        ])));
        let fetch_count = Arc::new(AtomicUsize::new(0));

        let secrets_ref = Arc::clone(&master_secrets);
        let count_ref = Arc::clone(&fetch_count);
        let master_client = build_mock_master_client(Arc::new(move |wire| {
            let secrets_ref = Arc::clone(&secrets_ref);
            let count_ref = Arc::clone(&count_ref);
            Box::pin(async move {
                let RpcWireMessage::TransportMessage(tm) = wire else {
                    return Err(CelebornError::runtime("expected TransportMessage"));
                };
                assert_eq!(tm.message_type(), Some(MessageType::ApplicationMetaRequest));
                let req = tm.parse_payload::<PbApplicationMetaRequest>()?;
                count_ref.fetch_add(1, Ordering::SeqCst);

                if req.app_id == "app-mismatch" {
                    let meta = PbApplicationMeta {
                        app_id: "some-other-app".to_string(),
                        secret: "wrong-secret".to_string(),
                    };
                    return Ok(RpcWireMessage::TransportMessage(
                        TransportMessage::from_proto(MessageType::ApplicationMeta, &meta),
                    ));
                }

                let maybe_secret = secrets_ref.lock().get(&req.app_id).cloned();
                match maybe_secret {
                    Some(secret) => {
                        let meta = PbApplicationMeta {
                            app_id: req.app_id,
                            secret,
                        };
                        Ok(RpcWireMessage::TransportMessage(
                            TransportMessage::from_proto(MessageType::ApplicationMeta, &meta),
                        ))
                    }
                    None => Err(CelebornError::runtime(format!(
                        "Application {} not found on Master",
                        req.app_id
                    ))),
                }
            })
        }));

        let registry = WorkerSecretRegistryImpl::new(2);
        registry.initialize(master_client);
        assert!(registry.is_initialized());

        // 1. Lazy pull on cache miss.
        assert_eq!(
            registry.get_secret_key_async("app-1").await.as_deref(),
            Some("secret-1")
        );
        assert_eq!(fetch_count.load(Ordering::SeqCst), 1);
        assert!(registry.is_registered("app-1"));

        // 2. Cache hit does NOT contact Master.
        assert_eq!(
            registry.get_secret_key_async("app-1").await.as_deref(),
            Some("secret-1")
        );
        assert_eq!(fetch_count.load(Ordering::SeqCst), 1);

        // 3. Unknown app returns None and is NOT negatively cached.
        assert_eq!(registry.get_secret_key_async("app-late").await, None);
        assert!(!registry.is_registered("app-late"));
        let count_after_miss = fetch_count.load(Ordering::SeqCst);
        master_secrets
            .lock()
            .insert("app-late".to_string(), "secret-late".to_string());
        assert_eq!(
            registry.get_secret_key_async("app-late").await.as_deref(),
            Some("secret-late")
        );
        assert_eq!(fetch_count.load(Ordering::SeqCst), count_after_miss + 1);

        // 4. Mismatched appId in response is rejected and not cached.
        assert_eq!(registry.get_secret_key_async("app-mismatch").await, None);
        assert!(!registry.is_registered("app-mismatch"));

        // 5. LRU eviction: cache holds [app-late (MRU), app-1 (LRU)]. Fetching app-2 evicts app-1.
        assert_eq!(
            registry.get_secret_key_async("app-2").await.as_deref(),
            Some("secret-2")
        );
        assert!(!registry.is_registered("app-1"));
        assert!(registry.is_registered("app-late"));
        assert!(registry.is_registered("app-2"));

        // Evicted app-1 is re-fetched lazily on demand.
        let before_refetch = fetch_count.load(Ordering::SeqCst);
        assert_eq!(
            registry.get_secret_key_async("app-1").await.as_deref(),
            Some("secret-1")
        );
        assert_eq!(fetch_count.load(Ordering::SeqCst), before_refetch + 1);

        // 6. Unregister removes from cache; next lookup re-fetches from Master.
        registry.unregister("app-1");
        assert!(!registry.is_registered("app-1"));
        let before_post_unreg = fetch_count.load(Ordering::SeqCst);
        assert_eq!(
            registry.get_secret_key_async("app-1").await.as_deref(),
            Some("secret-1")
        );
        assert_eq!(fetch_count.load(Ordering::SeqCst), before_post_unreg + 1);
    }

    #[tokio::test]
    async fn concurrent_cache_miss_coalescing_single_flight() {
        let fetch_count = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let count_ref = Arc::clone(&fetch_count);
        let entered_ref = Arc::clone(&entered);
        let release_ref = Arc::clone(&release);
        let master_client = build_mock_master_client(Arc::new(move |wire| {
            let count_ref = Arc::clone(&count_ref);
            let entered_ref = Arc::clone(&entered_ref);
            let release_ref = Arc::clone(&release_ref);
            Box::pin(async move {
                let RpcWireMessage::TransportMessage(tm) = wire else {
                    return Err(CelebornError::runtime("expected TransportMessage"));
                };
                let req = tm.parse_payload::<PbApplicationMetaRequest>()?;
                count_ref.fetch_add(1, Ordering::SeqCst);
                entered_ref.notify_one();
                release_ref.notified().await;
                let meta = PbApplicationMeta {
                    app_id: req.app_id,
                    secret: "coalesced-secret".to_string(),
                };
                Ok(RpcWireMessage::TransportMessage(
                    TransportMessage::from_proto(MessageType::ApplicationMeta, &meta),
                ))
            })
        }));

        let registry = Arc::new(WorkerSecretRegistryImpl::new(32));
        registry.initialize(master_client);
        registry.register("app-hot", "hot-secret").unwrap();

        let mut tasks = Vec::new();
        for _ in 0..16 {
            let reg = Arc::clone(&registry);
            tasks.push(tokio::spawn(async move {
                reg.get_secret_key_async("app-coalesced").await
            }));
        }

        // Wait until the single leader RPC reaches Master.
        entered.notified().await;
        tokio::task::yield_now().await;

        // Cached lookup for another app must not block while app-coalesced is in-flight.
        assert_eq!(
            registry.get_secret_key_async("app-hot").await.as_deref(),
            Some("hot-secret")
        );

        // Release the single Master RPC.
        release.notify_one();

        for task in tasks {
            assert_eq!(task.await.unwrap().as_deref(), Some("coalesced-secret"));
        }
        assert_eq!(fetch_count.load(Ordering::SeqCst), 1);
        assert!(registry.is_registered("app-coalesced"));
    }

    #[tokio::test]
    async fn unregister_during_in_flight_fetch_prevents_stale_resurrection() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let entered_ref = Arc::clone(&entered);
        let release_ref = Arc::clone(&release);
        let master_client = build_mock_master_client(Arc::new(move |wire| {
            let entered_ref = Arc::clone(&entered_ref);
            let release_ref = Arc::clone(&release_ref);
            Box::pin(async move {
                let RpcWireMessage::TransportMessage(tm) = wire else {
                    return Err(CelebornError::runtime("expected TransportMessage"));
                };
                let req = tm.parse_payload::<PbApplicationMetaRequest>()?;
                entered_ref.notify_one();
                release_ref.notified().await;
                let meta = PbApplicationMeta {
                    app_id: req.app_id,
                    secret: "stale-secret".to_string(),
                };
                Ok(RpcWireMessage::TransportMessage(
                    TransportMessage::from_proto(MessageType::ApplicationMeta, &meta),
                ))
            })
        }));

        let registry = Arc::new(WorkerSecretRegistryImpl::new(16));
        registry.initialize(master_client);

        let reg_clone = Arc::clone(&registry);
        let fetch_task =
            tokio::spawn(async move { reg_clone.get_secret_key_async("app-expiring").await });

        entered.notified().await;
        // Simulate expired shuffle cleanup while Master RPC is in flight.
        registry.unregister("app-expiring");
        release.notify_one();

        assert_eq!(fetch_task.await.unwrap(), None);
        assert!(!registry.is_registered("app-expiring"));
        assert_eq!(registry.get_if_present("app-expiring"), None);
    }

    #[tokio::test]
    async fn proactive_register_during_in_flight_fetch_preserves_registered_secret() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let entered_ref = Arc::clone(&entered);
        let release_ref = Arc::clone(&release);
        let master_client = build_mock_master_client(Arc::new(move |wire| {
            let entered_ref = Arc::clone(&entered_ref);
            let release_ref = Arc::clone(&release_ref);
            Box::pin(async move {
                let RpcWireMessage::TransportMessage(tm) = wire else {
                    return Err(CelebornError::runtime("expected TransportMessage"));
                };
                let req = tm.parse_payload::<PbApplicationMetaRequest>()?;
                entered_ref.notify_one();
                release_ref.notified().await;
                let meta = PbApplicationMeta {
                    app_id: req.app_id,
                    secret: "fetched-secret".to_string(),
                };
                Ok(RpcWireMessage::TransportMessage(
                    TransportMessage::from_proto(MessageType::ApplicationMeta, &meta),
                ))
            })
        }));

        let registry = Arc::new(WorkerSecretRegistryImpl::new(16));
        registry.initialize(master_client);

        let reg_clone = Arc::clone(&registry);
        let fetch_task =
            tokio::spawn(async move { reg_clone.get_secret_key_async("app-race").await });

        entered.notified().await;
        // Proactive PbApplicationMeta arrives from WorkerInternalEndpoint while pull is in flight.
        registry
            .register("app-race", "proactive-secret")
            .expect("proactive register");
        release.notify_one();

        assert_eq!(
            fetch_task.await.unwrap().as_deref(),
            Some("proactive-secret")
        );
        assert_eq!(
            registry.get_if_present("app-race").as_deref(),
            Some("proactive-secret")
        );
    }

    #[tokio::test]
    async fn cancelled_leader_unblocks_waiters_and_allows_retry() {
        let attempt = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let release_never = Arc::new(Notify::new());

        let attempt_ref = Arc::clone(&attempt);
        let entered_ref = Arc::clone(&entered);
        let release_ref = Arc::clone(&release_never);
        let master_client = build_mock_master_client(Arc::new(move |wire| {
            let attempt_ref = Arc::clone(&attempt_ref);
            let entered_ref = Arc::clone(&entered_ref);
            let release_ref = Arc::clone(&release_ref);
            Box::pin(async move {
                let RpcWireMessage::TransportMessage(tm) = wire else {
                    return Err(CelebornError::runtime("expected TransportMessage"));
                };
                let req = tm.parse_payload::<PbApplicationMetaRequest>()?;
                let n = attempt_ref.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    entered_ref.notify_one();
                    release_ref.notified().await;
                }
                let meta = PbApplicationMeta {
                    app_id: req.app_id,
                    secret: "recovered-secret".to_string(),
                };
                Ok(RpcWireMessage::TransportMessage(
                    TransportMessage::from_proto(MessageType::ApplicationMeta, &meta),
                ))
            })
        }));

        let registry = Arc::new(WorkerSecretRegistryImpl::new(16));
        registry.initialize(master_client);

        let reg1 = Arc::clone(&registry);
        let leader = tokio::spawn(async move { reg1.get_secret_key_async("app-cancel").await });
        entered.notified().await;

        let reg2 = Arc::clone(&registry);
        let waiter = tokio::spawn(async move { reg2.get_secret_key_async("app-cancel").await });
        // Yield so waiter subscribes to the leader's watch channel.
        tokio::time::sleep(Duration::from_millis(15)).await;

        leader.abort();
        let _ = leader.await;

        // Waiter must wake up promptly with None rather than hanging.
        let waiter_res = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("waiter must not hang when leader is cancelled")
            .unwrap();
        assert_eq!(waiter_res, None);

        // Subsequent lookup starts a fresh leader and succeeds.
        assert_eq!(
            registry.get_secret_key_async("app-cancel").await.as_deref(),
            Some("recovered-secret")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sync_secret_registry_works_from_multi_thread_and_external_os_thread() {
        let master_client = build_mock_master_client(Arc::new(move |wire| {
            Box::pin(async move {
                let RpcWireMessage::TransportMessage(tm) = wire else {
                    return Err(CelebornError::runtime("expected TransportMessage"));
                };
                let req = tm.parse_payload::<PbApplicationMetaRequest>()?;
                let meta = PbApplicationMeta {
                    app_id: req.app_id.clone(),
                    secret: format!("secret-for-{}", req.app_id),
                };
                Ok(RpcWireMessage::TransportMessage(
                    TransportMessage::from_proto(MessageType::ApplicationMeta, &meta),
                ))
            })
        }));

        let registry = Arc::new(WorkerSecretRegistryImpl::new(16));
        registry.initialize(master_client);

        // 1. Synchronous SecretRegistry::get_secret_key called inside MultiThread Tokio runtime.
        assert_eq!(
            registry.get_secret_key("app-mt").as_deref(),
            Some("secret-for-app-mt")
        );

        // 2. Synchronous SecretRegistry::get_secret_key called from an external non-Tokio OS thread.
        let reg_clone = Arc::clone(&registry);
        let os_res = std::thread::spawn(move || reg_clone.get_secret_key("app-os"))
            .join()
            .unwrap();
        assert_eq!(os_res.as_deref(), Some("secret-for-app-os"));

        // 3. Batch unregistration on expired shuffle cleanup.
        registry.unregister_all(["app-mt", "app-os"]);
        assert!(registry.is_empty());
    }

    #[tokio::test]
    async fn sync_secret_registry_works_on_current_thread_runtime_fallback() {
        let master_client = build_mock_master_client(Arc::new(move |wire| {
            Box::pin(async move {
                let RpcWireMessage::TransportMessage(tm) = wire else {
                    return Err(CelebornError::runtime("expected TransportMessage"));
                };
                let req = tm.parse_payload::<PbApplicationMetaRequest>()?;
                let meta = PbApplicationMeta {
                    app_id: req.app_id.clone(),
                    secret: format!("ct-secret-{}", req.app_id),
                };
                Ok(RpcWireMessage::TransportMessage(
                    TransportMessage::from_proto(MessageType::ApplicationMeta, &meta),
                ))
            })
        }));

        let registry = WorkerSecretRegistryImpl::new(8);
        registry.initialize(master_client);

        // Must not panic on CurrentThread Tokio runtime.
        assert_eq!(
            registry.get_secret_key("app-ct").as_deref(),
            Some("ct-secret-app-ct")
        );
        assert!(registry.is_registered("app-ct"));
    }

    // ------------------------------------------------------------------------
    // Live End-to-End Integration Test:
    // NettyRpcEnv MasterInternalEndpoint <-> MasterClient <-> WorkerSecretRegistryImpl
    // <-> Worker NettyRpcEnv with SASL DIGEST-MD5 ServerSaslContext
    // ------------------------------------------------------------------------

    struct MockMasterInternalEndpoint {
        secrets: Arc<Mutex<HashMap<String, String>>>,
        meta_requests: Arc<AtomicUsize>,
    }

    impl RpcEndpoint for MockMasterInternalEndpoint {
        fn receive_and_reply(
            &self,
            message: RpcWireMessage,
            context: Arc<dyn RpcCallContext>,
        ) -> Result<()> {
            let RpcWireMessage::TransportMessage(tm) = message else {
                context.send_failure(CelebornError::runtime("unexpected wire message"));
                return Ok(());
            };
            if tm.message_type() == Some(MessageType::ApplicationMetaRequest) {
                let req = tm.parse_payload::<PbApplicationMetaRequest>()?;
                self.meta_requests.fetch_add(1, Ordering::SeqCst);
                let maybe_secret = self.secrets.lock().get(&req.app_id).cloned();
                match maybe_secret {
                    Some(secret) => {
                        let meta = ApplicationMeta::new(req.app_id, secret);
                        let resp = ControlMessage::ApplicationMeta(meta)
                            .to_transport_message()
                            .map_err(|e| CelebornError::celeborn_io(e.to_string()))?;
                        context.reply(RpcWireMessage::TransportMessage(resp));
                    }
                    None => {
                        context.send_failure(CelebornError::runtime(format!(
                            "Application {} not found",
                            req.app_id
                        )));
                    }
                }
            } else {
                context.send_failure(CelebornError::runtime("unsupported message type"));
            }
            Ok(())
        }
    }

    struct EchoWorkerEndpoint;

    impl RpcEndpoint for EchoWorkerEndpoint {
        fn receive_and_reply(
            &self,
            message: RpcWireMessage,
            context: Arc<dyn RpcCallContext>,
        ) -> Result<()> {
            context.reply(message);
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn end_to_end_live_sasl_digest_md5_proactive_lazy_pull_and_expired_cleanup() {
        // 1. Start live Master internal NettyRpcEnv hosting MasterInternalEndpoint.
        let master_secrets = Arc::new(Mutex::new(HashMap::from([
            ("app-proactive".to_string(), "proactive-pw-123".to_string()),
            ("app-lazy".to_string(), "lazy-pw-456".to_string()),
        ])));
        let meta_requests = Arc::new(AtomicUsize::new(0));

        let master_conf = CelebornConf::new();
        let Some(master_env) = try_create_tcp_env(loopback_config(
            master_conf,
            RpcNameConstants::MASTER_INTERNAL_SYS,
            "Master",
            None,
        ))
        .await
        else {
            return;
        };
        let master_addr = master_env.address().expect("master address");
        master_env
            .setup_endpoint(
                RpcNameConstants::MASTER_INTERNAL_EP,
                Arc::new(MockMasterInternalEndpoint {
                    secrets: Arc::clone(&master_secrets),
                    meta_requests: Arc::clone(&meta_requests),
                }),
            )
            .expect("register MasterInternalEndpoint");

        // 2. Construct WorkerSecretRegistryImpl BEFORE MasterClient (exact Worker startup order).
        let worker_registry = Arc::new(WorkerSecretRegistryImpl::new(100));

        let worker_conf = CelebornConf::new();
        worker_conf.set("celeborn.auth.enabled", "true").unwrap();
        worker_conf
            .set("celeborn.internal.port.enabled", "true")
            .unwrap();
        worker_conf
            .set(
                "celeborn.master.internal.endpoints",
                master_addr.host_port(),
            )
            .unwrap();
        worker_conf.set("celeborn.rpc.askTimeout", "5s").unwrap();
        worker_conf
            .set("celeborn.masterClient.maxRetries", "1")
            .unwrap();

        // 3. Start Worker external SASL-enforced NettyRpcEnv backed by WorkerSecretRegistryImpl.
        let server_security = RpcSecurityContext::from_server(
            ServerSaslContext::builder()
                .with_add_registration_bootstrap(false)
                .with_secret_registry(worker_registry.clone())
                .build()
                .expect("server sasl context"),
        );
        let Some(worker_external_env) = try_create_tcp_env(loopback_config(
            worker_conf.clone(),
            RpcNameConstants::WORKER_SYS,
            "Worker",
            Some(server_security),
        ))
        .await
        else {
            master_env.shutdown();
            master_env.await_termination().await;
            return;
        };
        let worker_addr = worker_external_env.address().expect("worker address");
        worker_external_env
            .setup_endpoint(RpcNameConstants::WORKER_EP, Arc::new(EchoWorkerEndpoint))
            .expect("register WorkerEndpoint");

        // 4. Start Worker internal RpcEnv, create MasterClient, and initialize secret registry.
        let worker_internal_env = NettyRpcEnv::new(loopback_config(
            worker_conf.clone(),
            RpcNameConstants::WORKER_INTERNAL_SYS,
            "Worker",
            None,
        ))
        .expect("create worker internal rpc env");
        let master_client = Arc::new(
            MasterClient::new(worker_internal_env.clone(), worker_conf.clone(), true)
                .expect("create MasterClient"),
        );
        worker_registry.initialize(Arc::clone(&master_client));

        // Helper to run an authenticated SASL DIGEST-MD5 RPC to WorkerEndpoint.
        async fn call_worker_as(
            worker_addr: RpcAddress,
            app_id: &str,
            secret: &str,
        ) -> Result<RpcWireMessage> {
            let client_conf = CelebornConf::new();
            client_conf.set("celeborn.auth.enabled", "true").unwrap();
            client_conf.set("celeborn.rpc.askTimeout", "5s").unwrap();
            client_conf
                .set("celeborn.rpc_service.io.maxRetries", "1")
                .unwrap();
            client_conf
                .set("celeborn.rpc_service.io.retryWait", "10ms")
                .unwrap();
            let client_security = RpcSecurityContext::from_client(
                ClientSaslContext::builder()
                    .with_app_id(app_id)
                    .with_sasl_user(app_id)
                    .with_sasl_password(secret)
                    .build()
                    .expect("client sasl context"),
            );
            let client_env = NettyRpcEnv::new(loopback_config(
                client_conf,
                "client-sys",
                "Client",
                Some(client_security),
            ))?;
            let result = async {
                let endpoint_ref = client_env
                    .setup_endpoint_ref(worker_addr, RpcNameConstants::WORKER_EP)
                    .await?;
                let ping = TransportMessage::new(MessageType::OneWayMessageResponse, Bytes::new());
                endpoint_ref
                    .ask_sync_with_timeout(
                        RpcWireMessage::TransportMessage(ping),
                        RpcTimeout::from_secs(5, "test.ask"),
                    )
                    .await
            }
            .await;
            client_env.shutdown();
            client_env.await_termination().await;
            result
        }

        // 5a. Proactive path: WorkerInternalEndpoint registers PbApplicationMeta beforehand.
        worker_registry
            .register_application_meta(&PbApplicationMeta {
                app_id: "app-proactive".to_string(),
                secret: "proactive-pw-123".to_string(),
            })
            .expect("proactive registration");
        let reply = call_worker_as(worker_addr.clone(), "app-proactive", "proactive-pw-123")
            .await
            .expect("proactive SASL auth must succeed");
        assert!(matches!(reply, RpcWireMessage::TransportMessage(_)));
        assert_eq!(
            meta_requests.load(Ordering::SeqCst),
            0,
            "proactive registration must avoid Master RPC"
        );

        // 5b. Lazy pull path: app-lazy is NOT cached yet; WorkerSecretRegistryImpl pulls from Master!
        assert!(!worker_registry.is_registered("app-lazy"));
        let reply = call_worker_as(worker_addr.clone(), "app-lazy", "lazy-pw-456")
            .await
            .expect("lazy-pulled SASL auth must succeed");
        assert!(matches!(reply, RpcWireMessage::TransportMessage(_)));
        assert_eq!(meta_requests.load(Ordering::SeqCst), 1);
        assert!(worker_registry.is_registered("app-lazy"));

        // Second connection for app-lazy hits local cache without another Master RPC.
        let reply2 = call_worker_as(worker_addr.clone(), "app-lazy", "lazy-pw-456")
            .await
            .expect("cached SASL auth must succeed");
        assert!(matches!(reply2, RpcWireMessage::TransportMessage(_)));
        assert_eq!(meta_requests.load(Ordering::SeqCst), 1);

        // 5c. Unknown application fails SASL authentication cleanly.
        let unknown_err = call_worker_as(worker_addr.clone(), "app-unknown", "bogus-pw").await;
        assert!(unknown_err.is_err(), "unknown app must be rejected by SASL");

        // 5d. Expired shuffle cleanup unregisters app-lazy; after Master also expires it, SASL fails.
        master_secrets.lock().remove("app-lazy");
        worker_registry.unregister("app-lazy");
        assert!(!worker_registry.is_registered("app-lazy"));
        let expired_err = call_worker_as(worker_addr, "app-lazy", "lazy-pw-456").await;
        assert!(
            expired_err.is_err(),
            "expired unregistered app must fail SASL auth"
        );

        // Cleanup environments.
        master_client.close_and_wait().await;
        worker_internal_env.shutdown();
        worker_external_env.shutdown();
        master_env.shutdown();
        worker_internal_env.await_termination().await;
        worker_external_env.await_termination().await;
        master_env.await_termination().await;
    }
}
