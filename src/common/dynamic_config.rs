//! Filesystem dynamic `ConfigService` (SYSTEM / TENANT / TENANT_USER).
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.server.common.service.config`:
//! - [`ConfigLevel`] (`SYSTEM`, `TENANT`, `TENANT_USER`)
//! - [`ConfigType`] (`BYTES`, `STRING`, `TIME_MS`, `BOOLEAN`)
//! - [`DynamicConfig`], [`SystemConfig`], [`TenantConfig`]
//! - [`ConfigService`] trait and [`BaseConfigServiceImpl`]
//! - [`ConfigStore`] trait and [`FsConfigStoreImpl`]
//! - [`FsConfigServiceImpl`] (YAML/file hot reload plus in-memory upsert/delete)
//! - [`DynamicConfigServiceFactory`]

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::proto::domain::{StorageQuota, UserTrafficQuota, WorkerTagsMeta, WorkerTrafficQuota};
use parking_lot::{Condvar, Mutex, RwLock};
use saphyr::{LoadableYamlNode, Mapping as YamlMapping, Scalar as YamlScalar, Yaml};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::sync::LazyLock;
use tracing::{error, warn};

use crate::common::conf::{entries as conf_entries, CelebornConf};
use crate::common::config_entry::{
    parse_bool, parse_byte_string_as_bytes, parse_time_string_as_ms, ByteUnit, ConfigBuilder,
    ConfigEntry,
};
use crate::common::error::{CelebornError, Result};

/// Short name of the filesystem dynamic config store backend (`FsConfigStoreImpl#getName`).
pub const FS_STORE_NAME: &str = "FS";

/// JVM service class name of the filesystem dynamic config service (`FsConfigStoreImpl#getService`).
pub const FS_SERVICE_CLASS_NAME: &str =
    "org.apache.celeborn.server.common.service.config.FsConfigServiceImpl";

const CONF_TENANT_ID: &str = "tenantId";
const CONF_TENANT_USERS: &str = "users";
const CONF_TENANT_NAME: &str = "name";
const CONF_LEVEL: &str = "level";
const CONF_CONFIG: &str = "config";
const TAGS_CONFIG: &str = "tags";

/// Callback invoked whenever dynamic configuration is updated.
pub type ConfigUpdateListener = Arc<dyn Fn() + Send + Sync>;

// ---------------------------------------------------------------------------
// Dynamic Config Entries (Quota & Tags) matching CelebornConf.scala
// ---------------------------------------------------------------------------

/// Dynamic quota and tag [`ConfigEntry`] definitions queried by [`DynamicConfig`].
pub mod dynamic_entries {
    use super::*;

    pub static CLUSTER_QUOTA_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.cluster.enabled")
            .categories(["quota", "master"])
            .doc("Whether to enable cluster-level quota.")
            .version("0.6.0")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static TENANT_QUOTA_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.tenant.enabled")
            .categories(["quota", "master"])
            .doc("Whether to enable tenant-level quota.")
            .version("0.6.0")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static USER_QUOTA_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.user.enabled")
            .categories(["quota", "master"])
            .doc("Whether to enable user-level quota.")
            .version("0.6.0")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static QUOTA_INTERRUPT_SHUFFLE_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.interruptShuffle.enabled")
            .categories(["quota", "client"])
            .doc("Whether to enable interrupt shuffle when quota exceeds.")
            .version("0.6.0")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static QUOTA_TENANT_DISK_BYTES_WRITTEN: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.tenant.diskBytesWritten")
            .categories(["quota"])
            .dynamic()
            .doc("Tenant level quota dynamic configuration for written disk bytes.")
            .version("0.5.0")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_TENANT_DISK_FILE_COUNT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.tenant.diskFileCount")
            .categories(["quota"])
            .dynamic()
            .doc("Tenant level quota dynamic configuration for written disk file count.")
            .version("0.5.0")
            .long_conf()
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_TENANT_HDFS_BYTES_WRITTEN: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.tenant.hdfsBytesWritten")
            .categories(["quota"])
            .dynamic()
            .doc("Tenant level quota dynamic configuration for written hdfs bytes.")
            .version("0.5.0")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_TENANT_HDFS_FILE_COUNT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.tenant.hdfsFileCount")
            .categories(["quota"])
            .dynamic()
            .doc("Tenant level quota dynamic configuration for written hdfs file count.")
            .version("0.5.0")
            .long_conf()
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_CLUSTER_DISK_BYTES_WRITTEN: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.cluster.diskBytesWritten")
            .categories(["quota"])
            .dynamic()
            .doc("Cluster level quota dynamic configuration for written disk bytes.")
            .version("0.6.0")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_CLUSTER_DISK_FILE_COUNT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.cluster.diskFileCount")
            .categories(["quota"])
            .dynamic()
            .doc("Cluster level quota dynamic configuration for written disk file count.")
            .version("0.6.0")
            .long_conf()
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_CLUSTER_HDFS_BYTES_WRITTEN: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.cluster.hdfsBytesWritten")
            .categories(["quota"])
            .dynamic()
            .doc("Cluster level quota dynamic configuration for written hdfs bytes.")
            .version("0.6.0")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_CLUSTER_HDFS_FILE_COUNT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.cluster.hdfsFileCount")
            .categories(["quota"])
            .dynamic()
            .doc("Cluster level quota dynamic configuration for written hdfs file count.")
            .version("0.6.0")
            .long_conf()
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_USER_DISK_BYTES_WRITTEN: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.user.diskBytesWritten")
            .categories(["quota"])
            .dynamic()
            .doc("User level quota dynamic configuration for written disk bytes.")
            .version("0.6.0")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_USER_DISK_FILE_COUNT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.user.diskFileCount")
            .categories(["quota"])
            .dynamic()
            .doc("User level quota dynamic configuration for written disk file count.")
            .version("0.6.0")
            .long_conf()
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_USER_HDFS_BYTES_WRITTEN: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.user.hdfsBytesWritten")
            .categories(["quota"])
            .dynamic()
            .doc("User level quota dynamic configuration for written hdfs bytes.")
            .version("0.6.0")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(i64::MAX)
    });

    pub static QUOTA_USER_HDFS_FILE_COUNT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.quota.user.hdfsFileCount")
            .categories(["quota"])
            .dynamic()
            .doc("User level quota dynamic configuration for written hdfs file count.")
            .version("0.6.0")
            .long_conf()
            .create_with_default(i64::MAX)
    });

    pub static TAGS_EXPR: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.tags.tagsExpr")
            .categories(["master", "client"])
            .dynamic()
            .doc("Expression to filter workers by tags.")
            .version("0.6.0")
            .string_conf()
            .create_with_default(String::new())
    });

    pub static PREFER_CLIENT_TAGS_EXPR: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        ConfigBuilder::new("celeborn.tags.preferClientTagsExpr")
            .categories(["master"])
            .dynamic()
            .doc("When true, prefer the tags expression provided by the client.")
            .version("0.6.0")
            .boolean_conf()
            .create_with_default(false)
    });
}

// ---------------------------------------------------------------------------
// ConfigLevel, ConfigType, and Cluster Record Models
// ---------------------------------------------------------------------------

/// Dynamic configuration hierarchy level (`ConfigLevel.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ConfigLevel {
    System,
    Tenant,
    TenantUser,
}

impl ConfigLevel {
    /// All config levels in canonical order (`ConfigLevel.values()`).
    pub const ALL: [ConfigLevel; 3] = [Self::System, Self::Tenant, Self::TenantUser];

    /// Canonical wire/YAML name (`"SYSTEM"`, `"TENANT"`, `"TENANT_USER"`).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::System => "SYSTEM",
            Self::Tenant => "TENANT",
            Self::TenantUser => "TENANT_USER",
        }
    }
}

impl fmt::Display for ConfigLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ConfigLevel {
    type Err = CelebornError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "SYSTEM" => Ok(Self::System),
            "TENANT" => Ok(Self::Tenant),
            "TENANT_USER" => Ok(Self::TenantUser),
            other => Err(CelebornError::invalid_config(format!(
                "Unknown dynamic config level: {other}"
            ))),
        }
    }
}

/// Value parsing mode matching `DynamicConfig.ConfigType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConfigType {
    Bytes,
    String,
    TimeMs,
    Boolean,
}

/// Record model mirroring `ClusterSystemConfig.java`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterSystemConfig {
    pub config_key: String,
    pub config_value: String,
}

impl ClusterSystemConfig {
    pub fn new(config_key: impl Into<String>, config_value: impl Into<String>) -> Self {
        Self {
            config_key: config_key.into(),
            config_value: config_value.into(),
        }
    }
}

/// Record model mirroring `ClusterTenantConfig.java`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterTenantConfig {
    pub tenant_id: String,
    pub level: ConfigLevel,
    pub name: Option<String>,
    pub config_key: String,
    pub config_value: String,
}

impl ClusterTenantConfig {
    pub fn new(
        tenant_id: impl Into<String>,
        level: ConfigLevel,
        name: Option<String>,
        config_key: impl Into<String>,
        config_value: impl Into<String>,
    ) -> Self {
        let normalized_name = normalize_opt_name(name);
        Self {
            tenant_id: tenant_id.into(),
            level,
            name: normalized_name,
            config_key: config_key.into(),
            config_value: config_value.into(),
        }
    }
}

/// Record model mirroring `ClusterTag.java`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterTag {
    pub tag: String,
    pub worker_id: String,
}

impl ClusterTag {
    pub fn new(tag: impl Into<String>, worker_id: impl Into<String>) -> Self {
        Self {
            tag: tag.into(),
            worker_id: worker_id.into(),
        }
    }
}

// ---------------------------------------------------------------------------
// Dynamic Value Conversion
// ---------------------------------------------------------------------------

/// Trait for primitive and string types convertible by [`DynamicConfig::convert`] and
/// [`DynamicConfig::format_value`].
pub trait DynamicConfigValue: Sized + Clone + Send + Sync + 'static {
    /// Converts a canonical string value (after byte/time preprocessing) into `Self`.
    fn from_dynamic_str(value: &str) -> std::result::Result<Self, String>;
}

impl DynamicConfigValue for String {
    fn from_dynamic_str(value: &str) -> std::result::Result<Self, String> {
        Ok(value.to_string())
    }
}

impl DynamicConfigValue for bool {
    fn from_dynamic_str(value: &str) -> std::result::Result<Self, String> {
        parse_bool(value, "dynamic_config").map_err(|e| e.to_string())
    }
}

macro_rules! impl_numeric_dynamic_value {
    ($($t:ty),* $(,)?) => {
        $(
            impl DynamicConfigValue for $t {
                fn from_dynamic_str(value: &str) -> std::result::Result<Self, String> {
                    value.trim().parse::<$t>().map_err(|e| e.to_string())
                }
            }
        )*
    };
}

impl_numeric_dynamic_value!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize, f32, f64);

fn preprocess_value(
    config_value: &str,
    config_type: ConfigType,
) -> std::result::Result<String, String> {
    match config_type {
        ConfigType::Bytes => parse_byte_string_as_bytes(config_value.trim())
            .map(|v| v.to_string())
            .map_err(|e| e.to_string()),
        ConfigType::TimeMs => parse_time_string_as_ms(config_value.trim())
            .map(|v| v.to_string())
            .map_err(|e| e.to_string()),
        ConfigType::Boolean => parse_bool(config_value.trim(), "dynamic_config")
            .map(|v| v.to_string())
            .map_err(|e| e.to_string()),
        ConfigType::String => Ok(config_value.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Internal Shared Cache for Cycle-Free Parent Resolution
// ---------------------------------------------------------------------------

struct ConfigCache {
    system_config: RwLock<Arc<SystemConfig>>,
    tenant_configs: RwLock<HashMap<String, Arc<TenantConfig>>>,
    tenant_user_configs: RwLock<HashMap<(String, String), Arc<TenantConfig>>>,
}

impl ConfigCache {
    fn new(celeborn_conf: CelebornConf) -> Self {
        Self {
            system_config: RwLock::new(Arc::new(SystemConfig::new(celeborn_conf))),
            tenant_configs: RwLock::new(HashMap::new()),
            tenant_user_configs: RwLock::new(HashMap::new()),
        }
    }

    fn get_system_config(&self) -> Arc<SystemConfig> {
        Arc::clone(&self.system_config.read())
    }

    fn get_raw_tenant_config(&self, tenant_id: &str) -> Option<Arc<TenantConfig>> {
        self.tenant_configs.read().get(tenant_id).map(Arc::clone)
    }

    fn get_tenant_config(&self, tenant_id: &str) -> DynamicConfig {
        match self.get_raw_tenant_config(tenant_id) {
            Some(tc) if !tc.is_empty() => DynamicConfig::Tenant(tc),
            _ => DynamicConfig::System(self.get_system_config()),
        }
    }

    fn get_raw_tenant_user_config(
        &self,
        tenant_id: &str,
        user_id: &str,
    ) -> Option<Arc<TenantConfig>> {
        self.tenant_user_configs
            .read()
            .get(&(tenant_id.to_string(), user_id.to_string()))
            .map(Arc::clone)
    }

    fn get_tenant_user_config(&self, tenant_id: &str, user_id: &str) -> DynamicConfig {
        match self.get_raw_tenant_user_config(tenant_id, user_id) {
            Some(tc) if !tc.is_empty() => DynamicConfig::Tenant(tc),
            _ => self.get_tenant_config(tenant_id),
        }
    }
}

#[derive(Clone)]
enum ParentLookup {
    CacheWeak(Weak<ConfigCache>),
    ServiceWeak(Weak<dyn ConfigService>),
    ServiceArc(Arc<dyn ConfigService>),
}

impl ParentLookup {
    fn resolve(&self, tenant_id: &str, name: Option<&str>) -> Option<DynamicConfig> {
        match self {
            Self::CacheWeak(weak) => {
                let cache = weak.upgrade()?;
                if name.is_none() {
                    Some(DynamicConfig::System(cache.get_system_config()))
                } else {
                    Some(cache.get_tenant_config(tenant_id))
                }
            }
            Self::ServiceWeak(weak) => {
                let svc = weak.upgrade()?;
                if name.is_none() {
                    Some(DynamicConfig::System(svc.get_system_config_from_cache()))
                } else {
                    Some(svc.get_tenant_config_from_cache(tenant_id))
                }
            }
            Self::ServiceArc(svc) => {
                if name.is_none() {
                    Some(DynamicConfig::System(svc.get_system_config_from_cache()))
                } else {
                    Some(svc.get_tenant_config_from_cache(tenant_id))
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// SystemConfig
// ---------------------------------------------------------------------------

/// System-level dynamic configuration backed by static [`CelebornConf`] defaults
/// (`SystemConfig.java`).
pub struct SystemConfig {
    celeborn_conf: CelebornConf,
    configs: RwLock<HashMap<String, String>>,
    tags: RwLock<Option<HashMap<String, HashSet<String>>>>,
}

impl fmt::Debug for SystemConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SystemConfig")
            .field("configs", &*self.configs.read())
            .field("tags", &*self.tags.read())
            .finish()
    }
}

impl fmt::Display for SystemConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DynamicConfig{{configs={:?}}}", *self.configs.read())
    }
}

impl SystemConfig {
    /// Creates a new `SystemConfig` backed by `celeborn_conf` with an empty override map.
    pub fn new(celeborn_conf: CelebornConf) -> Self {
        Self {
            celeborn_conf,
            configs: RwLock::new(HashMap::new()),
            tags: RwLock::new(None),
        }
    }

    /// Creates a `SystemConfig` initialized with `configs`.
    pub fn with_configs(celeborn_conf: CelebornConf, configs: HashMap<String, String>) -> Self {
        Self {
            celeborn_conf,
            configs: RwLock::new(configs),
            tags: RwLock::new(None),
        }
    }

    /// Returns a reference to the backing static [`CelebornConf`].
    #[inline]
    pub fn celeborn_conf(&self) -> &CelebornConf {
        &self.celeborn_conf
    }

    /// Always returns `None` since system config is the root dynamic level.
    #[inline]
    pub fn parent_level_config(&self) -> Option<DynamicConfig> {
        None
    }

    /// Returns a cloned snapshot of all system-level dynamic key-value pairs.
    pub fn get_configs(&self) -> HashMap<String, String> {
        self.configs.read().clone()
    }

    /// Returns `true` if no system-level dynamic overrides are currently configured.
    pub fn is_empty(&self) -> bool {
        self.configs.read().is_empty()
    }

    /// Replaces the entire system-level dynamic config map.
    pub fn set_configs(&self, configs: HashMap<String, String>) {
        *self.configs.write() = configs;
    }

    /// Replaces system-level configs from a slice of [`ClusterSystemConfig`] rows.
    pub fn set_configs_from_cluster(&self, configs: &[ClusterSystemConfig]) {
        let mut new_configs = HashMap::with_capacity(configs.len());
        for c in configs {
            new_configs.insert(c.config_key.clone(), c.config_value.clone());
        }
        self.set_configs(new_configs);
    }

    /// Upserts key-value entries into the system-level dynamic config map.
    pub fn upsert_configs(&self, updates: HashMap<String, String>) {
        let mut guard = self.configs.write();
        guard.extend(updates);
    }

    /// Removes the specified keys from the system-level dynamic config map.
    pub fn delete_keys(&self, keys: &[String]) {
        let mut guard = self.configs.write();
        for key in keys {
            guard.remove(key);
        }
    }

    /// Returns the configured worker tag mapping (`tag -> set of worker IDs`), if set.
    pub fn get_tags(&self) -> Option<HashMap<String, HashSet<String>>> {
        self.tags.read().clone()
    }

    /// Replaces the worker tag mapping (`SystemConfig#setTags(Map)`).
    pub fn set_tags(&self, tags: HashMap<String, HashSet<String>>) {
        *self.tags.write() = Some(tags);
    }

    /// Clears the worker tag mapping back to `None`.
    pub fn clear_tags(&self) {
        *self.tags.write() = None;
    }

    /// Replaces worker tags from a slice of [`ClusterTag`] rows (`SystemConfig#setTags(List)`).
    pub fn set_tags_from_cluster(&self, tags: &[ClusterTag]) {
        let mut new_tags: HashMap<String, HashSet<String>> = HashMap::new();
        for t in tags {
            new_tags
                .entry(t.tag.clone())
                .or_default()
                .insert(t.worker_id.clone());
        }
        self.set_tags(new_tags);
    }

    /// Reads `config_key` from this level only, returning `default_value` if absent or invalid.
    pub fn get_with_default_value<T: DynamicConfigValue>(
        &self,
        config_key: &str,
        default_value: T,
        config_type: ConfigType,
    ) -> T {
        let raw = self.configs.read().get(config_key).cloned();
        match raw.and_then(|v| DynamicConfig::format_value(config_key, &v, config_type)) {
            Some(parsed) => parsed,
            None => default_value,
        }
    }

    /// Reads `config_key` from system-level dynamic overrides, falling back to `celeborn_conf`
    /// via `config_entry` if absent or malformed.
    pub fn get_value<T, V>(
        &self,
        config_key: &str,
        config_entry: Option<&ConfigEntry<V>>,
        config_type: ConfigType,
    ) -> Option<T>
    where
        T: DynamicConfigValue,
        V: Clone + Send + Sync + fmt::Display + 'static,
    {
        let raw = self.configs.read().get(config_key).cloned();
        if let Some(parsed) =
            raw.and_then(|v| DynamicConfig::format_value::<T>(config_key, &v, config_type))
        {
            return Some(parsed);
        }

        if let Some(entry) = config_entry {
            match self.celeborn_conf.get_entry(entry) {
                Ok(val) => {
                    let s = val.to_string();
                    match DynamicConfig::convert::<T>(&s) {
                        Ok(converted) => return Some(converted),
                        Err(err) => {
                            warn!(
                                "Failed to convert static config {} value '{}' : {}",
                                config_key, s, err
                            );
                        }
                    }
                }
                Err(err) => {
                    if !entry.is_optional() {
                        warn!(
                            "Static config {} value is not valid ({}), falling back to default",
                            config_key, err
                        );
                        if let Some(default_val) = entry.default_value() {
                            if let Ok(converted) =
                                DynamicConfig::convert::<T>(&default_val.to_string())
                            {
                                return Some(converted);
                            }
                        }
                    }
                }
            }
        }
        None
    }

    /// Convenience helper resolving a [`ConfigEntry<T>`] from system dynamic config -> static
    /// [`CelebornConf`] -> entry default.
    pub fn get_entry_value<T>(&self, entry: &ConfigEntry<T>, config_type: ConfigType) -> T
    where
        T: DynamicConfigValue + fmt::Display + Default,
    {
        self.get_value::<T, T>(entry.key(), Some(entry), config_type)
            .or_else(|| entry.default_value())
            .unwrap_or_default()
    }

    /// Resolves tenant-level [`StorageQuota`].
    pub fn get_tenant_storage_quota(&self) -> StorageQuota {
        StorageQuota::new(
            self.get_entry_value(
                &dynamic_entries::QUOTA_TENANT_DISK_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_TENANT_DISK_FILE_COUNT,
                ConfigType::String,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_TENANT_HDFS_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_TENANT_HDFS_FILE_COUNT,
                ConfigType::String,
            ),
        )
    }

    /// Resolves cluster-level [`StorageQuota`].
    pub fn get_cluster_storage_quota(&self) -> StorageQuota {
        StorageQuota::new(
            self.get_entry_value(
                &dynamic_entries::QUOTA_CLUSTER_DISK_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_CLUSTER_DISK_FILE_COUNT,
                ConfigType::String,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_CLUSTER_HDFS_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_CLUSTER_HDFS_FILE_COUNT,
                ConfigType::String,
            ),
        )
    }

    /// Resolves user-level [`StorageQuota`].
    pub fn get_user_storage_quota(&self) -> StorageQuota {
        StorageQuota::new(
            self.get_entry_value(
                &dynamic_entries::QUOTA_USER_DISK_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_USER_DISK_FILE_COUNT,
                ConfigType::String,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_USER_HDFS_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_USER_HDFS_FILE_COUNT,
                ConfigType::String,
            ),
        )
    }

    /// Resolves per-user produce-speed congestion control [`UserTrafficQuota`].
    pub fn get_user_traffic_quota(&self) -> UserTrafficQuota {
        UserTrafficQuota::new(
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_USER_PRODUCE_SPEED_HIGH_WATERMARK,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_USER_PRODUCE_SPEED_LOW_WATERMARK,
                ConfigType::Bytes,
            ),
        )
    }

    /// Resolves worker-level congestion control [`WorkerTrafficQuota`].
    pub fn get_worker_traffic_quota(&self) -> WorkerTrafficQuota {
        WorkerTrafficQuota::new(
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_DISK_BUFFER_HIGH_WATERMARK,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_DISK_BUFFER_LOW_WATERMARK,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_WORKER_PRODUCE_SPEED_HIGH_WATERMARK,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_WORKER_PRODUCE_SPEED_LOW_WATERMARK,
                ConfigType::Bytes,
            ),
        )
    }

    /// Resolves [`WorkerTagsMeta`].
    pub fn get_worker_tags_meta(&self) -> WorkerTagsMeta {
        WorkerTagsMeta::new(
            self.get_entry_value(&dynamic_entries::TAGS_EXPR, ConfigType::String),
            self.get_entry_value(
                &dynamic_entries::PREFER_CLIENT_TAGS_EXPR,
                ConfigType::String,
            ),
        )
    }

    /// Whether shuffle interruption on quota exhaustion is enabled.
    pub fn interrupt_shuffle_enabled(&self) -> bool {
        self.get_entry_value(
            &dynamic_entries::QUOTA_INTERRUPT_SHUFFLE_ENABLED,
            ConfigType::Boolean,
        )
    }

    /// Whether cluster-level quota is enabled.
    pub fn cluster_quota_enabled(&self) -> bool {
        self.get_entry_value(&dynamic_entries::CLUSTER_QUOTA_ENABLED, ConfigType::Boolean)
    }

    /// Whether tenant-level quota is enabled.
    pub fn tenant_quota_enabled(&self) -> bool {
        self.get_entry_value(&dynamic_entries::TENANT_QUOTA_ENABLED, ConfigType::Boolean)
    }

    /// Whether user-level quota is enabled.
    pub fn user_quota_enabled(&self) -> bool {
        self.get_entry_value(&dynamic_entries::USER_QUOTA_ENABLED, ConfigType::Boolean)
    }
}

// ---------------------------------------------------------------------------
// TenantConfig
// ---------------------------------------------------------------------------

/// Tenant-level or tenant-user-level dynamic configuration (`TenantConfig.java`).
///
/// When `name` is `None`, this represents a `TENANT`-level override whose parent is the
/// `SYSTEM` config. When `name` is `Some(user)`, this represents a `TENANT_USER`-level override
/// whose parent is the `TENANT` config (falling back to `SYSTEM`).
pub struct TenantConfig {
    tenant_id: String,
    name: Option<String>,
    parent_lookup: ParentLookup,
    configs: RwLock<HashMap<String, String>>,
}

impl fmt::Debug for TenantConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantConfig")
            .field("tenant_id", &self.tenant_id)
            .field("name", &self.name)
            .field("configs", &*self.configs.read())
            .finish()
    }
}

impl fmt::Display for TenantConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DynamicConfig{{configs={:?}}}", *self.configs.read())
    }
}

impl TenantConfig {
    /// Creates a `TenantConfig` backed by a strong `Arc<dyn ConfigService>` for parent lookups.
    pub fn new(
        config_service: Arc<dyn ConfigService>,
        tenant_id: impl Into<String>,
        name: Option<String>,
        configs: HashMap<String, String>,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            name: normalize_opt_name(name),
            parent_lookup: ParentLookup::ServiceArc(config_service),
            configs: RwLock::new(configs),
        }
    }

    /// Creates a `TenantConfig` backed by a `Weak<dyn ConfigService>` (avoids reference cycles
    /// when stored inside a custom `ConfigService` implementation).
    pub fn with_weak_service(
        config_service: Weak<dyn ConfigService>,
        tenant_id: impl Into<String>,
        name: Option<String>,
        configs: HashMap<String, String>,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            name: normalize_opt_name(name),
            parent_lookup: ParentLookup::ServiceWeak(config_service),
            configs: RwLock::new(configs),
        }
    }

    /// Creates a `TenantConfig` from [`ClusterTenantConfig`] records.
    pub fn from_cluster_configs(
        config_service: Arc<dyn ConfigService>,
        tenant_id: impl Into<String>,
        name: Option<String>,
        tenant_configs: &[ClusterTenantConfig],
    ) -> Self {
        let mut map = HashMap::with_capacity(tenant_configs.len());
        for t in tenant_configs {
            map.insert(t.config_key.clone(), t.config_value.clone());
        }
        Self::new(config_service, tenant_id, name, map)
    }

    fn with_cache(
        cache: Weak<ConfigCache>,
        tenant_id: impl Into<String>,
        name: Option<String>,
        configs: HashMap<String, String>,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            name: normalize_opt_name(name),
            parent_lookup: ParentLookup::CacheWeak(cache),
            configs: RwLock::new(configs),
        }
    }

    /// Tenant identifier (`TenantConfig#getTenantId`).
    #[inline]
    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// Optional user name for `TENANT_USER` level (`TenantConfig#getName`).
    #[inline]
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Effective [`ConfigLevel`] of this config (`Tenant` if `name` is `None`, else `TenantUser`).
    #[inline]
    pub fn level(&self) -> ConfigLevel {
        if self.name.is_none() {
            ConfigLevel::Tenant
        } else {
            ConfigLevel::TenantUser
        }
    }

    /// Returns a cloned snapshot of all key-value pairs defined directly at this level.
    pub fn get_configs(&self) -> HashMap<String, String> {
        self.configs.read().clone()
    }

    /// Returns `true` if this tenant/user config has no key-value entries.
    pub fn is_empty(&self) -> bool {
        self.configs.read().is_empty()
    }

    /// Always returns `None` for tenant/tenant-user levels (worker tags live at `SYSTEM` level).
    #[inline]
    pub fn get_tags(&self) -> Option<HashMap<String, HashSet<String>>> {
        None
    }

    /// Resolves the parent level [`DynamicConfig`]:
    /// - If `name` is `None` (`TENANT`), returns `SYSTEM` config.
    /// - If `name` is `Some(_)` (`TENANT_USER`), returns `TENANT` config (or `SYSTEM` fallback).
    pub fn parent_level_config(&self) -> Option<DynamicConfig> {
        self.parent_lookup
            .resolve(&self.tenant_id, self.name.as_deref())
    }

    /// Reads `config_key` from this level only, returning `default_value` if absent or invalid.
    pub fn get_with_default_value<T: DynamicConfigValue>(
        &self,
        config_key: &str,
        default_value: T,
        config_type: ConfigType,
    ) -> T {
        let raw = self.configs.read().get(config_key).cloned();
        match raw.and_then(|v| DynamicConfig::format_value(config_key, &v, config_type)) {
            Some(parsed) => parsed,
            None => default_value,
        }
    }

    /// Reads `config_key` from this level, walking up to parent levels and finally static
    /// [`CelebornConf`] if absent or malformed.
    pub fn get_value<T, V>(
        &self,
        config_key: &str,
        config_entry: Option<&ConfigEntry<V>>,
        config_type: ConfigType,
    ) -> Option<T>
    where
        T: DynamicConfigValue,
        V: Clone + Send + Sync + fmt::Display + 'static,
    {
        let raw = self.configs.read().get(config_key).cloned();
        if let Some(parsed) =
            raw.and_then(|v| DynamicConfig::format_value::<T>(config_key, &v, config_type))
        {
            return Some(parsed);
        }
        self.parent_level_config()
            .and_then(|parent| parent.get_value(config_key, config_entry, config_type))
    }

    /// Convenience helper resolving a [`ConfigEntry<T>`] through the full dynamic hierarchy.
    pub fn get_entry_value<T>(&self, entry: &ConfigEntry<T>, config_type: ConfigType) -> T
    where
        T: DynamicConfigValue + fmt::Display + Default,
    {
        self.get_value::<T, T>(entry.key(), Some(entry), config_type)
            .or_else(|| entry.default_value())
            .unwrap_or_default()
    }

    /// Resolves tenant-level [`StorageQuota`].
    pub fn get_tenant_storage_quota(&self) -> StorageQuota {
        StorageQuota::new(
            self.get_entry_value(
                &dynamic_entries::QUOTA_TENANT_DISK_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_TENANT_DISK_FILE_COUNT,
                ConfigType::String,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_TENANT_HDFS_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_TENANT_HDFS_FILE_COUNT,
                ConfigType::String,
            ),
        )
    }

    /// Resolves cluster-level [`StorageQuota`].
    pub fn get_cluster_storage_quota(&self) -> StorageQuota {
        StorageQuota::new(
            self.get_entry_value(
                &dynamic_entries::QUOTA_CLUSTER_DISK_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_CLUSTER_DISK_FILE_COUNT,
                ConfigType::String,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_CLUSTER_HDFS_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_CLUSTER_HDFS_FILE_COUNT,
                ConfigType::String,
            ),
        )
    }

    /// Resolves user-level [`StorageQuota`].
    pub fn get_user_storage_quota(&self) -> StorageQuota {
        StorageQuota::new(
            self.get_entry_value(
                &dynamic_entries::QUOTA_USER_DISK_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_USER_DISK_FILE_COUNT,
                ConfigType::String,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_USER_HDFS_BYTES_WRITTEN,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &dynamic_entries::QUOTA_USER_HDFS_FILE_COUNT,
                ConfigType::String,
            ),
        )
    }

    /// Resolves per-user produce-speed congestion control [`UserTrafficQuota`].
    pub fn get_user_traffic_quota(&self) -> UserTrafficQuota {
        UserTrafficQuota::new(
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_USER_PRODUCE_SPEED_HIGH_WATERMARK,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_USER_PRODUCE_SPEED_LOW_WATERMARK,
                ConfigType::Bytes,
            ),
        )
    }

    /// Resolves worker-level congestion control [`WorkerTrafficQuota`].
    pub fn get_worker_traffic_quota(&self) -> WorkerTrafficQuota {
        WorkerTrafficQuota::new(
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_DISK_BUFFER_HIGH_WATERMARK,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_DISK_BUFFER_LOW_WATERMARK,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_WORKER_PRODUCE_SPEED_HIGH_WATERMARK,
                ConfigType::Bytes,
            ),
            self.get_entry_value(
                &conf_entries::WORKER_CONGESTION_CONTROL_WORKER_PRODUCE_SPEED_LOW_WATERMARK,
                ConfigType::Bytes,
            ),
        )
    }

    /// Resolves [`WorkerTagsMeta`].
    pub fn get_worker_tags_meta(&self) -> WorkerTagsMeta {
        WorkerTagsMeta::new(
            self.get_entry_value(&dynamic_entries::TAGS_EXPR, ConfigType::String),
            self.get_entry_value(
                &dynamic_entries::PREFER_CLIENT_TAGS_EXPR,
                ConfigType::String,
            ),
        )
    }

    /// Whether shuffle interruption on quota exhaustion is enabled.
    pub fn interrupt_shuffle_enabled(&self) -> bool {
        self.get_entry_value(
            &dynamic_entries::QUOTA_INTERRUPT_SHUFFLE_ENABLED,
            ConfigType::Boolean,
        )
    }

    /// Whether cluster-level quota is enabled.
    pub fn cluster_quota_enabled(&self) -> bool {
        self.get_entry_value(&dynamic_entries::CLUSTER_QUOTA_ENABLED, ConfigType::Boolean)
    }

    /// Whether tenant-level quota is enabled.
    pub fn tenant_quota_enabled(&self) -> bool {
        self.get_entry_value(&dynamic_entries::TENANT_QUOTA_ENABLED, ConfigType::Boolean)
    }

    /// Whether user-level quota is enabled.
    pub fn user_quota_enabled(&self) -> bool {
        self.get_entry_value(&dynamic_entries::USER_QUOTA_ENABLED, ConfigType::Boolean)
    }
}

fn normalize_opt_name(name: Option<String>) -> Option<String> {
    name.filter(|n| !n.trim().is_empty())
}

// ---------------------------------------------------------------------------
// DynamicConfig (Unified Polymorphic Handle)
// ---------------------------------------------------------------------------

/// Runtime dynamic configuration view at `SYSTEM`, `TENANT`, or `TENANT_USER` level
/// (`DynamicConfig.java`).
///
/// Resolution priority is `TENANT_USER` -> `TENANT` -> `SYSTEM` -> static [`CelebornConf`].
#[derive(Debug, Clone)]
pub enum DynamicConfig {
    System(Arc<SystemConfig>),
    Tenant(Arc<TenantConfig>),
}

impl From<Arc<SystemConfig>> for DynamicConfig {
    fn from(value: Arc<SystemConfig>) -> Self {
        Self::System(value)
    }
}

impl From<SystemConfig> for DynamicConfig {
    fn from(value: SystemConfig) -> Self {
        Self::System(Arc::new(value))
    }
}

impl From<Arc<TenantConfig>> for DynamicConfig {
    fn from(value: Arc<TenantConfig>) -> Self {
        Self::Tenant(value)
    }
}

impl From<TenantConfig> for DynamicConfig {
    fn from(value: TenantConfig) -> Self {
        Self::Tenant(Arc::new(value))
    }
}

impl fmt::Display for DynamicConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::System(s) => fmt::Display::fmt(s, f),
            Self::Tenant(t) => fmt::Display::fmt(t, f),
        }
    }
}

impl DynamicConfig {
    /// Parses `config_value` according to `config_type` and converts to `T`, logging a warning
    /// and returning `None` if parsing fails (`DynamicConfig#formatValue`).
    pub fn format_value<T: DynamicConfigValue>(
        config_key: &str,
        config_value: &str,
        config_type: ConfigType,
    ) -> Option<T> {
        let processed = match preprocess_value(config_value, config_type) {
            Ok(v) => v,
            Err(err) => {
                warn!(
                    "Config {} value format is not valid ({}), refer to parent if exist",
                    config_key, err
                );
                return None;
            }
        };
        match Self::convert::<T>(&processed) {
            Ok(val) => Some(val),
            Err(err) => {
                warn!(
                    "Config {} value format is not valid ({}), refer to parent if exist",
                    config_key, err
                );
                None
            }
        }
    }

    /// Converts a canonical string representation to `T` (`DynamicConfig#convert`).
    pub fn convert<T: DynamicConfigValue>(value: &str) -> std::result::Result<T, String> {
        T::from_dynamic_str(value)
    }

    /// Returns the parent-level dynamic configuration, or `None` at `SYSTEM` level.
    pub fn parent_level_config(&self) -> Option<DynamicConfig> {
        match self {
            Self::System(s) => s.parent_level_config(),
            Self::Tenant(t) => t.parent_level_config(),
        }
    }

    /// Returns a snapshot of the raw key-value map at this level.
    pub fn get_configs(&self) -> HashMap<String, String> {
        match self {
            Self::System(s) => s.get_configs(),
            Self::Tenant(t) => t.get_configs(),
        }
    }

    /// Returns the worker tag map if this is a [`SystemConfig`] with tags configured.
    pub fn get_tags(&self) -> Option<HashMap<String, HashSet<String>>> {
        match self {
            Self::System(s) => s.get_tags(),
            Self::Tenant(t) => t.get_tags(),
        }
    }

    /// Reads `config_key` from this level only, returning `default_value` if absent or invalid.
    pub fn get_with_default_value<T: DynamicConfigValue>(
        &self,
        config_key: &str,
        default_value: T,
        config_type: ConfigType,
    ) -> T {
        match self {
            Self::System(s) => s.get_with_default_value(config_key, default_value, config_type),
            Self::Tenant(t) => t.get_with_default_value(config_key, default_value, config_type),
        }
    }

    /// Reads `config_key` from this level with full parent + static [`CelebornConf`] fallback.
    pub fn get_value<T, V>(
        &self,
        config_key: &str,
        config_entry: Option<&ConfigEntry<V>>,
        config_type: ConfigType,
    ) -> Option<T>
    where
        T: DynamicConfigValue,
        V: Clone + Send + Sync + fmt::Display + 'static,
    {
        match self {
            Self::System(s) => s.get_value(config_key, config_entry, config_type),
            Self::Tenant(t) => t.get_value(config_key, config_entry, config_type),
        }
    }

    /// Resolves a typed [`ConfigEntry<T>`] across the dynamic hierarchy with entry default fallback.
    pub fn get_entry_value<T>(&self, entry: &ConfigEntry<T>, config_type: ConfigType) -> T
    where
        T: DynamicConfigValue + fmt::Display + Default,
    {
        match self {
            Self::System(s) => s.get_entry_value(entry, config_type),
            Self::Tenant(t) => t.get_entry_value(entry, config_type),
        }
    }

    /// Resolves tenant-level [`StorageQuota`].
    pub fn get_tenant_storage_quota(&self) -> StorageQuota {
        match self {
            Self::System(s) => s.get_tenant_storage_quota(),
            Self::Tenant(t) => t.get_tenant_storage_quota(),
        }
    }

    /// Resolves cluster-level [`StorageQuota`].
    pub fn get_cluster_storage_quota(&self) -> StorageQuota {
        match self {
            Self::System(s) => s.get_cluster_storage_quota(),
            Self::Tenant(t) => t.get_cluster_storage_quota(),
        }
    }

    /// Resolves user-level [`StorageQuota`].
    pub fn get_user_storage_quota(&self) -> StorageQuota {
        match self {
            Self::System(s) => s.get_user_storage_quota(),
            Self::Tenant(t) => t.get_user_storage_quota(),
        }
    }

    /// Resolves per-user produce-speed congestion control [`UserTrafficQuota`].
    pub fn get_user_traffic_quota(&self) -> UserTrafficQuota {
        match self {
            Self::System(s) => s.get_user_traffic_quota(),
            Self::Tenant(t) => t.get_user_traffic_quota(),
        }
    }

    /// Resolves worker-level congestion control [`WorkerTrafficQuota`].
    pub fn get_worker_traffic_quota(&self) -> WorkerTrafficQuota {
        match self {
            Self::System(s) => s.get_worker_traffic_quota(),
            Self::Tenant(t) => t.get_worker_traffic_quota(),
        }
    }

    /// Resolves [`WorkerTagsMeta`].
    pub fn get_worker_tags_meta(&self) -> WorkerTagsMeta {
        match self {
            Self::System(s) => s.get_worker_tags_meta(),
            Self::Tenant(t) => t.get_worker_tags_meta(),
        }
    }

    /// Whether shuffle interruption on quota exhaustion is enabled.
    pub fn interrupt_shuffle_enabled(&self) -> bool {
        match self {
            Self::System(s) => s.interrupt_shuffle_enabled(),
            Self::Tenant(t) => t.interrupt_shuffle_enabled(),
        }
    }

    /// Whether cluster-level quota is enabled.
    pub fn cluster_quota_enabled(&self) -> bool {
        match self {
            Self::System(s) => s.cluster_quota_enabled(),
            Self::Tenant(t) => t.cluster_quota_enabled(),
        }
    }

    /// Whether tenant-level quota is enabled.
    pub fn tenant_quota_enabled(&self) -> bool {
        match self {
            Self::System(s) => s.tenant_quota_enabled(),
            Self::Tenant(t) => t.tenant_quota_enabled(),
        }
    }

    /// Whether user-level quota is enabled.
    pub fn user_quota_enabled(&self) -> bool {
        match self {
            Self::System(s) => s.user_quota_enabled(),
            Self::Tenant(t) => t.user_quota_enabled(),
        }
    }
}

// ---------------------------------------------------------------------------
// ConfigService & ConfigStore Traits
// ---------------------------------------------------------------------------

/// Dynamic configuration management service with in-memory cache (`ConfigService.java`).
pub trait ConfigService: Send + Sync {
    /// Gets the static configuration [`CelebornConf`].
    fn get_celeborn_conf(&self) -> &CelebornConf;

    /// Gets the system-level dynamic configuration [`SystemConfig`] from cache.
    fn get_system_config_from_cache(&self) -> Arc<SystemConfig>;

    /// Lists all raw tenant-level dynamic configurations [`TenantConfig`] from cache.
    fn list_raw_tenant_configs_from_cache(&self) -> Vec<Arc<TenantConfig>>;

    /// Gets the raw tenant-level dynamic configuration [`TenantConfig`] from cache.
    fn get_raw_tenant_config_from_cache(&self, tenant_id: &str) -> Option<Arc<TenantConfig>>;

    /// Gets the tenant-level [`DynamicConfig`] from cache, falling back to `SYSTEM` when the
    /// tenant-level config is missing or empty.
    fn get_tenant_config_from_cache(&self, tenant_id: &str) -> DynamicConfig {
        match self.get_raw_tenant_config_from_cache(tenant_id) {
            Some(tc) if !tc.is_empty() => DynamicConfig::Tenant(tc),
            _ => DynamicConfig::System(self.get_system_config_from_cache()),
        }
    }

    /// Lists all raw tenant-user-level dynamic configurations [`TenantConfig`] from cache.
    fn list_raw_tenant_user_configs_from_cache(&self) -> Vec<Arc<TenantConfig>>;

    /// Gets the raw tenant-user-level dynamic configuration [`TenantConfig`] from cache.
    fn get_raw_tenant_user_config_from_cache(
        &self,
        tenant_id: &str,
        user_id: &str,
    ) -> Option<Arc<TenantConfig>>;

    /// Gets the tenant-user-level [`DynamicConfig`] from cache, falling back to `TENANT` and then
    /// `SYSTEM` when missing or empty.
    fn get_tenant_user_config_from_cache(&self, tenant_id: &str, user_id: &str) -> DynamicConfig {
        match self.get_raw_tenant_user_config_from_cache(tenant_id, user_id) {
            Some(tc) if !tc.is_empty() => DynamicConfig::Tenant(tc),
            _ => self.get_tenant_config_from_cache(tenant_id),
        }
    }

    /// Refreshes the cached dynamic configurations from the backing store.
    fn refresh_cache(&self) -> Result<()>;

    /// Registers a listener to be invoked when dynamic configurations are updated.
    fn register_listener_on_config_update(&self, listener: ConfigUpdateListener);

    /// Shuts down the dynamic configuration service and any background refresh thread.
    fn shutdown(&self);

    /// Upserts system-level dynamic configurations.
    fn upsert_system_config(&self, system_configs: HashMap<String, String>) -> Result<()>;

    /// Upserts tenant-level or tenant-user-level dynamic configurations.
    fn upsert_tenant_config(
        &self,
        config_level: ConfigLevel,
        tenant_id: &str,
        name: Option<&str>,
        tenant_configs: HashMap<String, String>,
    ) -> Result<()>;

    /// Deletes system-level dynamic configurations by keys.
    fn delete_system_config_by_keys(&self, config_keys: &[String]) -> Result<()>;

    /// Deletes tenant-level or tenant-user-level dynamic configurations by keys.
    fn delete_tenant_config_by_keys(
        &self,
        config_level: ConfigLevel,
        tenant_id: &str,
        name: Option<&str>,
        config_keys: &[String],
    ) -> Result<()>;
}

/// Store backend descriptor for dynamic config services (`ConfigStore.java`).
pub trait ConfigStore: Send + Sync {
    /// Short name of the store backend (e.g. `"FS"`).
    fn name(&self) -> &str;

    /// Service class/implementation name (e.g. [`FS_SERVICE_CLASS_NAME`]).
    fn service(&self) -> &str;

    /// Instantiates a [`ConfigService`] backed by this store.
    fn create_service(&self, celeborn_conf: CelebornConf) -> Result<Arc<dyn ConfigService>>;
}

// ---------------------------------------------------------------------------
// BaseConfigServiceImpl
// ---------------------------------------------------------------------------

struct RefreshWorker {
    stop_signal: Arc<(Mutex<bool>, Condvar)>,
    thread: Option<JoinHandle<()>>,
}

/// Shared base state, cache, listener registry, and periodic refresh scheduler
/// (`BaseConfigServiceImpl.java`).
pub struct BaseConfigServiceImpl {
    celeborn_conf: CelebornConf,
    cache: Arc<ConfigCache>,
    listeners: Mutex<Vec<ConfigUpdateListener>>,
    refresher: Mutex<Option<RefreshWorker>>,
    is_shutdown: AtomicBool,
}

impl BaseConfigServiceImpl {
    /// Creates a new base config service with an empty cache initialized from `celeborn_conf`.
    pub fn new(celeborn_conf: CelebornConf) -> Self {
        let cache = Arc::new(ConfigCache::new(celeborn_conf.clone()));
        Self {
            celeborn_conf,
            cache,
            listeners: Mutex::new(Vec::new()),
            refresher: Mutex::new(None),
            is_shutdown: AtomicBool::new(false),
        }
    }

    /// Starts the daemon background refresh thread (`celeborn-config-refresher`) using
    /// `celeborn.dynamicConfig.refresh.interval`.
    ///
    /// `tick_fn` is called after each delay. If it returns `Ok(true)`, listeners are notified;
    /// if it returns `Ok(false)`, no notification is fired; if it returns `Err(e)`, the error is
    /// logged and the scheduler continues running.
    pub fn start_refresh_scheduler<F>(&self, tick_fn: F) -> Result<()>
    where
        F: Fn() -> Result<bool> + Send + 'static,
    {
        let interval_ms = self.celeborn_conf.dynamic_config_refresh_interval()?;
        if interval_ms <= 0 {
            return Err(CelebornError::invalid_config(format!(
                "celeborn.dynamicConfig.refresh.interval must be positive, got {interval_ms}ms"
            )));
        }
        let delay = Duration::from_millis(interval_ms as u64);

        let mut guard = self.refresher.lock();
        if self.is_shutdown.load(Ordering::SeqCst) || guard.is_some() {
            return Ok(());
        }

        let stop_signal = Arc::new((Mutex::new(false), Condvar::new()));
        let worker_signal = Arc::clone(&stop_signal);

        let handle = thread::Builder::new()
            .name("celeborn-config-refresher".to_string())
            .spawn(move || {
                let (lock, cvar) = &*worker_signal;
                loop {
                    let mut stopped = lock.lock();
                    if *stopped {
                        break;
                    }
                    cvar.wait_for(&mut stopped, delay);
                    if *stopped {
                        break;
                    }
                    drop(stopped);

                    match tick_fn() {
                        Ok(_) => {}
                        Err(e) => {
                            error!(
                                "Failed to refresh dynamic configs. Encounter exception: {}.",
                                e
                            );
                        }
                    }
                }
            })
            .map_err(CelebornError::Io)?;

        *guard = Some(RefreshWorker {
            stop_signal,
            thread: Some(handle),
        });
        Ok(())
    }

    /// Returns the static [`CelebornConf`].
    #[inline]
    pub fn get_celeborn_conf(&self) -> &CelebornConf {
        &self.celeborn_conf
    }

    /// Returns the cached [`SystemConfig`].
    pub fn get_system_config_from_cache(&self) -> Arc<SystemConfig> {
        self.cache.get_system_config()
    }

    /// Lists all cached raw tenant-level [`TenantConfig`] entries.
    pub fn list_raw_tenant_configs_from_cache(&self) -> Vec<Arc<TenantConfig>> {
        self.cache.tenant_configs.read().values().cloned().collect()
    }

    /// Gets the raw tenant-level [`TenantConfig`] for `tenant_id`.
    pub fn get_raw_tenant_config_from_cache(&self, tenant_id: &str) -> Option<Arc<TenantConfig>> {
        self.cache.get_raw_tenant_config(tenant_id)
    }

    /// Gets the tenant-level [`DynamicConfig`] with `SYSTEM` fallback.
    pub fn get_tenant_config_from_cache(&self, tenant_id: &str) -> DynamicConfig {
        self.cache.get_tenant_config(tenant_id)
    }

    /// Lists all cached raw tenant-user-level [`TenantConfig`] entries.
    pub fn list_raw_tenant_user_configs_from_cache(&self) -> Vec<Arc<TenantConfig>> {
        self.cache
            .tenant_user_configs
            .read()
            .values()
            .cloned()
            .collect()
    }

    /// Gets the raw tenant-user-level [`TenantConfig`] for `(tenant_id, user_id)`.
    pub fn get_raw_tenant_user_config_from_cache(
        &self,
        tenant_id: &str,
        user_id: &str,
    ) -> Option<Arc<TenantConfig>> {
        self.cache.get_raw_tenant_user_config(tenant_id, user_id)
    }

    /// Gets the tenant-user-level [`DynamicConfig`] with `TENANT` -> `SYSTEM` fallback.
    pub fn get_tenant_user_config_from_cache(
        &self,
        tenant_id: &str,
        user_id: &str,
    ) -> DynamicConfig {
        self.cache.get_tenant_user_config(tenant_id, user_id)
    }

    /// Constructs a cycle-free [`TenantConfig`] linked to this service's internal cache.
    pub fn new_tenant_config(
        &self,
        tenant_id: impl Into<String>,
        name: Option<String>,
        configs: HashMap<String, String>,
    ) -> Arc<TenantConfig> {
        Arc::new(TenantConfig::with_cache(
            Arc::downgrade(&self.cache),
            tenant_id,
            name,
            configs,
        ))
    }

    /// Atomically replaces the cached system configs, system tags, tenant configs, and tenant-user
    /// configs.
    pub fn replace_all_configs(
        &self,
        system_configs: HashMap<String, String>,
        system_tags: Option<HashMap<String, HashSet<String>>>,
        tenant_configs: HashMap<String, Arc<TenantConfig>>,
        tenant_user_configs: HashMap<(String, String), Arc<TenantConfig>>,
    ) {
        let sys = self.cache.get_system_config();
        sys.set_configs(system_configs);
        match system_tags {
            Some(tags) => sys.set_tags(tags),
            None => sys.clear_tags(),
        }
        *self.cache.tenant_configs.write() = tenant_configs;
        *self.cache.tenant_user_configs.write() = tenant_user_configs;
    }

    /// Upserts key-value pairs into the cached `SYSTEM` config.
    pub fn upsert_system_config_in_cache(&self, system_configs: HashMap<String, String>) {
        self.cache
            .get_system_config()
            .upsert_configs(system_configs);
    }

    /// Upserts key-value pairs into a cached `TENANT` or `TENANT_USER` config.
    pub fn upsert_tenant_config_in_cache(
        &self,
        config_level: ConfigLevel,
        tenant_id: &str,
        name: Option<&str>,
        tenant_configs: HashMap<String, String>,
    ) -> Result<()> {
        validate_tenant_target(config_level, tenant_id, name)?;
        match config_level {
            ConfigLevel::Tenant => {
                let mut guard = self.cache.tenant_configs.write();
                if let Some(existing) = guard.get(tenant_id) {
                    existing.configs.write().extend(tenant_configs);
                } else {
                    let tc = self.new_tenant_config(tenant_id, None, tenant_configs);
                    guard.insert(tenant_id.to_string(), tc);
                }
            }
            ConfigLevel::TenantUser => {
                let user_name = name.expect("validated non-empty user name");
                let key = (tenant_id.to_string(), user_name.to_string());
                let mut guard = self.cache.tenant_user_configs.write();
                if let Some(existing) = guard.get(&key) {
                    existing.configs.write().extend(tenant_configs);
                } else {
                    let tc = self.new_tenant_config(
                        tenant_id,
                        Some(user_name.to_string()),
                        tenant_configs,
                    );
                    guard.insert(key, tc);
                }
            }
            ConfigLevel::System => unreachable!("rejected by validate_tenant_target"),
        }
        Ok(())
    }

    /// Deletes keys from the cached `SYSTEM` config.
    pub fn delete_system_config_in_cache(&self, config_keys: &[String]) {
        self.cache.get_system_config().delete_keys(config_keys);
    }

    /// Deletes keys from a cached `TENANT` or `TENANT_USER` config.
    ///
    /// If all keys are removed from a tenant or tenant-user entry, the empty entry is pruned from
    /// the cache so lookups cleanly fall back to the parent level.
    pub fn delete_tenant_config_in_cache(
        &self,
        config_level: ConfigLevel,
        tenant_id: &str,
        name: Option<&str>,
        config_keys: &[String],
    ) -> Result<()> {
        validate_tenant_target(config_level, tenant_id, name)?;
        match config_level {
            ConfigLevel::Tenant => {
                let mut guard = self.cache.tenant_configs.write();
                let remove_entry = if let Some(existing) = guard.get(tenant_id) {
                    let mut cfg = existing.configs.write();
                    for k in config_keys {
                        cfg.remove(k);
                    }
                    cfg.is_empty()
                } else {
                    false
                };
                if remove_entry {
                    guard.remove(tenant_id);
                }
            }
            ConfigLevel::TenantUser => {
                let user_name = name.expect("validated non-empty user name");
                let key = (tenant_id.to_string(), user_name.to_string());
                let mut guard = self.cache.tenant_user_configs.write();
                let remove_entry = if let Some(existing) = guard.get(&key) {
                    let mut cfg = existing.configs.write();
                    for k in config_keys {
                        cfg.remove(k);
                    }
                    cfg.is_empty()
                } else {
                    false
                };
                if remove_entry {
                    guard.remove(&key);
                }
            }
            ConfigLevel::System => unreachable!("rejected by validate_tenant_target"),
        }
        Ok(())
    }

    /// Registers a listener invoked on dynamic configuration updates.
    pub fn register_listener_on_config_update(&self, listener: ConfigUpdateListener) {
        self.listeners.lock().push(listener);
    }

    /// Invokes all registered config update listeners without holding the listener lock.
    pub fn notify_listeners_on_config_update(&self) {
        let snapshot: Vec<ConfigUpdateListener> = self.listeners.lock().clone();
        for listener in snapshot {
            listener();
        }
    }

    /// Returns `true` if [`Self::shutdown`] has been called.
    pub fn is_shutdown(&self) -> bool {
        self.is_shutdown.load(Ordering::SeqCst)
    }

    /// Stops and joins the background refresh thread. Idempotent.
    pub fn shutdown(&self) {
        self.is_shutdown.store(true, Ordering::SeqCst);
        let worker = self.refresher.lock().take();
        if let Some(mut worker) = worker {
            {
                let (lock, cvar) = &*worker.stop_signal;
                let mut stopped = lock.lock();
                *stopped = true;
                cvar.notify_all();
            }
            if let Some(handle) = worker.thread.take() {
                if handle.thread().id() != thread::current().id() {
                    let _ = handle.join();
                }
            }
        }
    }
}

impl Drop for BaseConfigServiceImpl {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn validate_tenant_target(
    config_level: ConfigLevel,
    tenant_id: &str,
    name: Option<&str>,
) -> Result<()> {
    match config_level {
        ConfigLevel::System => Err(CelebornError::invalid_config(
            "ConfigLevel::System is not valid for tenant config operations; use system config methods",
        )),
        ConfigLevel::Tenant => {
            if tenant_id.trim().is_empty() {
                return Err(CelebornError::invalid_config(
                    "tenant_id must not be empty for TENANT config",
                ));
            }
            Ok(())
        }
        ConfigLevel::TenantUser => {
            if tenant_id.trim().is_empty() {
                return Err(CelebornError::invalid_config(
                    "tenant_id must not be empty for TENANT_USER config",
                ));
            }
            match name {
                Some(n) if !n.trim().is_empty() => Ok(()),
                _ => Err(CelebornError::invalid_config(
                    "user name must not be empty for TENANT_USER config",
                )),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// FsConfigServiceImpl (YAML/File Hot Reload + In-Memory Upsert/Delete)
// ---------------------------------------------------------------------------

struct FsRefreshState {
    last_loaded_bytes: Option<Vec<u8>>,
}

/// Filesystem-backed dynamic [`ConfigService`] (`FsConfigServiceImpl.java`).
///
/// Loads `SYSTEM`, `TENANT`, and `TENANT_USER` dynamic configurations (and `SYSTEM` worker tags)
/// from a YAML file (default `${CELEBORN_CONF_DIR}/dynamicConfig.yaml` or
/// `celeborn.dynamicConfig.store.fs.path`), hot-reloads whenever the file changes on disk or
/// [`ConfigService::refresh_cache`] is called, and additionally supports runtime in-memory
/// upsert/delete operations for REST v1 `/api/v1/conf/dynamic/{upsert,delete}` endpoints.
pub struct FsConfigServiceImpl {
    base: Arc<BaseConfigServiceImpl>,
    refresh_state: Arc<Mutex<FsRefreshState>>,
}

impl FsConfigServiceImpl {
    /// Creates a new `FsConfigServiceImpl`, performs the initial YAML load, and starts the
    /// periodic background refresh thread.
    pub fn new(celeborn_conf: CelebornConf) -> Result<Self> {
        // Validate refresh interval before initial I/O so misconfiguration fails cleanly.
        let interval_ms = celeborn_conf.dynamic_config_refresh_interval()?;
        if interval_ms <= 0 {
            return Err(CelebornError::invalid_config(format!(
                "celeborn.dynamicConfig.refresh.interval must be positive, got {interval_ms}ms"
            )));
        }

        let base = Arc::new(BaseConfigServiceImpl::new(celeborn_conf));
        let refresh_state = Arc::new(Mutex::new(FsRefreshState {
            last_loaded_bytes: None,
        }));

        // Initial synchronous load (matches BaseConfigServiceImpl constructor calling refreshCache()).
        Self::refresh_from_disk(&base, &refresh_state, true)?;

        // Start background periodic refresh loop holding a Weak reference to `base` so dropping
        // `FsConfigServiceImpl` never leaks a reference cycle.
        let weak_base = Arc::downgrade(&base);
        let state_for_loop = Arc::clone(&refresh_state);
        base.start_refresh_scheduler(move || {
            let Some(base_arc) = weak_base.upgrade() else {
                return Ok(false);
            };
            let updated = Self::refresh_from_disk(&base_arc, &state_for_loop, false)?;
            if updated {
                base_arc.notify_listeners_on_config_update();
            }
            Ok(updated)
        })?;

        Ok(Self {
            base,
            refresh_state,
        })
    }

    /// Resolves and validates the YAML dynamic configuration file path.
    pub fn resolve_config_file(celeborn_conf: &CelebornConf) -> Result<PathBuf> {
        let config_path = match celeborn_conf.dynamic_config_store_fs_path()? {
            Some(path) if !path.trim().is_empty() => PathBuf::from(path),
            _ => {
                let conf_dir = celeborn_conf
                    .getenv("CELEBORN_CONF_DIR")
                    .unwrap_or_else(|| {
                        let home = celeborn_conf
                            .getenv("CELEBORN_HOME")
                            .unwrap_or_else(|| ".".to_string());
                        let mut p = PathBuf::from(home);
                        p.push("conf");
                        p.to_string_lossy().into_owned()
                    });
                Path::new(&conf_dir).join("dynamicConfig.yaml")
            }
        };

        if !config_path.exists() {
            return Err(CelebornError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "Dynamic config file {} does not exist",
                    config_path.display()
                ),
            )));
        }
        if !config_path.is_file() {
            return Err(CelebornError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Dynamic config file {} is not a normal file",
                    config_path.display()
                ),
            )));
        }
        Ok(config_path)
    }

    fn refresh_from_disk(
        base: &BaseConfigServiceImpl,
        refresh_state: &Mutex<FsRefreshState>,
        force: bool,
    ) -> Result<bool> {
        let mut state = refresh_state.lock();
        let path = Self::resolve_config_file(base.get_celeborn_conf())?;
        let raw_bytes = fs::read(&path)?;

        if !force && state.last_loaded_bytes.as_deref() == Some(raw_bytes.as_slice()) {
            return Ok(false);
        }

        let yaml_str = std::str::from_utf8(&raw_bytes).map_err(|e| {
            CelebornError::invalid_config(format!(
                "Dynamic config file {} is not valid UTF-8: {e}",
                path.display()
            ))
        })?;

        let parsed = parse_dynamic_config_yaml(yaml_str, base)?;
        base.replace_all_configs(
            parsed.system_configs,
            parsed.system_tags,
            parsed.tenant_configs,
            parsed.tenant_user_configs,
        );
        state.last_loaded_bytes = Some(raw_bytes);
        Ok(true)
    }
}

impl Drop for FsConfigServiceImpl {
    fn drop(&mut self) {
        self.base.shutdown();
    }
}

impl ConfigService for FsConfigServiceImpl {
    fn get_celeborn_conf(&self) -> &CelebornConf {
        self.base.get_celeborn_conf()
    }

    fn get_system_config_from_cache(&self) -> Arc<SystemConfig> {
        self.base.get_system_config_from_cache()
    }

    fn list_raw_tenant_configs_from_cache(&self) -> Vec<Arc<TenantConfig>> {
        self.base.list_raw_tenant_configs_from_cache()
    }

    fn get_raw_tenant_config_from_cache(&self, tenant_id: &str) -> Option<Arc<TenantConfig>> {
        self.base.get_raw_tenant_config_from_cache(tenant_id)
    }

    fn get_tenant_config_from_cache(&self, tenant_id: &str) -> DynamicConfig {
        self.base.get_tenant_config_from_cache(tenant_id)
    }

    fn list_raw_tenant_user_configs_from_cache(&self) -> Vec<Arc<TenantConfig>> {
        self.base.list_raw_tenant_user_configs_from_cache()
    }

    fn get_raw_tenant_user_config_from_cache(
        &self,
        tenant_id: &str,
        user_id: &str,
    ) -> Option<Arc<TenantConfig>> {
        self.base
            .get_raw_tenant_user_config_from_cache(tenant_id, user_id)
    }

    fn get_tenant_user_config_from_cache(&self, tenant_id: &str, user_id: &str) -> DynamicConfig {
        self.base
            .get_tenant_user_config_from_cache(tenant_id, user_id)
    }

    fn refresh_cache(&self) -> Result<()> {
        Self::refresh_from_disk(&self.base, &self.refresh_state, true)?;
        self.base.notify_listeners_on_config_update();
        Ok(())
    }

    fn register_listener_on_config_update(&self, listener: ConfigUpdateListener) {
        self.base.register_listener_on_config_update(listener);
    }

    fn shutdown(&self) {
        self.base.shutdown();
    }

    fn upsert_system_config(&self, system_configs: HashMap<String, String>) -> Result<()> {
        {
            let _guard = self.refresh_state.lock();
            self.base.upsert_system_config_in_cache(system_configs);
        }
        self.base.notify_listeners_on_config_update();
        Ok(())
    }

    fn upsert_tenant_config(
        &self,
        config_level: ConfigLevel,
        tenant_id: &str,
        name: Option<&str>,
        tenant_configs: HashMap<String, String>,
    ) -> Result<()> {
        {
            let _guard = self.refresh_state.lock();
            self.base.upsert_tenant_config_in_cache(
                config_level,
                tenant_id,
                name,
                tenant_configs,
            )?;
        }
        self.base.notify_listeners_on_config_update();
        Ok(())
    }

    fn delete_system_config_by_keys(&self, config_keys: &[String]) -> Result<()> {
        {
            let _guard = self.refresh_state.lock();
            self.base.delete_system_config_in_cache(config_keys);
        }
        self.base.notify_listeners_on_config_update();
        Ok(())
    }

    fn delete_tenant_config_by_keys(
        &self,
        config_level: ConfigLevel,
        tenant_id: &str,
        name: Option<&str>,
        config_keys: &[String],
    ) -> Result<()> {
        {
            let _guard = self.refresh_state.lock();
            self.base
                .delete_tenant_config_in_cache(config_level, tenant_id, name, config_keys)?;
        }
        self.base.notify_listeners_on_config_update();
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// YAML Parsing Helpers
// ---------------------------------------------------------------------------

struct ParsedDynamicYaml {
    system_configs: HashMap<String, String>,
    system_tags: Option<HashMap<String, HashSet<String>>>,
    tenant_configs: HashMap<String, Arc<TenantConfig>>,
    tenant_user_configs: HashMap<(String, String), Arc<TenantConfig>>,
}

fn parse_dynamic_config_yaml(
    yaml_str: &str,
    base: &BaseConfigServiceImpl,
) -> Result<ParsedDynamicYaml> {
    let docs = Yaml::load_from_str(yaml_str).map_err(|e| {
        CelebornError::invalid_config(format!("Failed to parse dynamic config YAML: {e}"))
    })?;

    let mut system_configs = HashMap::new();
    let mut system_tags: Option<HashMap<String, HashSet<String>>> = None;
    let mut tenant_configs: HashMap<String, Arc<TenantConfig>> = HashMap::new();
    let mut tenant_user_configs: HashMap<(String, String), Arc<TenantConfig>> = HashMap::new();

    let Some(root) = docs.into_iter().next() else {
        return Ok(ParsedDynamicYaml {
            system_configs,
            system_tags,
            tenant_configs,
            tenant_user_configs,
        });
    };

    let entries = match root {
        Yaml::Value(YamlScalar::Null) => {
            return Ok(ParsedDynamicYaml {
                system_configs,
                system_tags,
                tenant_configs,
                tenant_user_configs,
            })
        }
        Yaml::Sequence(seq) => seq,
        _ => {
            return Err(CelebornError::invalid_config(
                "Dynamic config YAML root must be a sequence of config entries",
            ));
        }
    };

    for entry in &entries {
        let Some(map) = entry.as_mapping() else {
            return Err(CelebornError::invalid_config(
                "Each dynamic config YAML entry must be a mapping",
            ));
        };

        let level_str = mapping_get_scalar_string(map, CONF_LEVEL);
        let is_system = level_str
            .as_deref()
            .is_some_and(|l| l.eq_ignore_ascii_case(ConfigLevel::System.as_str()));

        if is_system {
            if let Some(cfg_val) = mapping_get(map, CONF_CONFIG) {
                system_configs.extend(extract_string_map(cfg_val)?);
            }
            if let Some(tags_val) = mapping_get(map, TAGS_CONFIG) {
                let parsed_tags = extract_tags_map(tags_val)?;
                match &mut system_tags {
                    Some(existing) => {
                        for (tag, workers) in parsed_tags {
                            existing.entry(tag).or_default().extend(workers);
                        }
                    }
                    None => {
                        system_tags = Some(parsed_tags);
                    }
                }
            }
            continue;
        }

        if let Some(tenant_id) = mapping_get_scalar_string(map, CONF_TENANT_ID) {
            let is_top_level_tenant_user = level_str
                .as_deref()
                .is_some_and(|l| l.eq_ignore_ascii_case(ConfigLevel::TenantUser.as_str()));

            if is_top_level_tenant_user {
                if let (Some(user_name), Some(cfg_val)) = (
                    mapping_get_scalar_string(map, CONF_TENANT_NAME),
                    mapping_get(map, CONF_CONFIG),
                ) {
                    let cfgs = extract_string_map(cfg_val)?;
                    tenant_user_configs.insert(
                        (tenant_id.clone(), user_name.clone()),
                        base.new_tenant_config(tenant_id, Some(user_name), cfgs),
                    );
                }
                continue;
            }

            if let Some(cfg_val) = mapping_get(map, CONF_CONFIG) {
                let cfgs = extract_string_map(cfg_val)?;
                tenant_configs.insert(
                    tenant_id.clone(),
                    base.new_tenant_config(tenant_id.clone(), None, cfgs),
                );
            }

            if let Some(users_val) = mapping_get(map, CONF_TENANT_USERS) {
                if !users_val.is_null() {
                    let Some(users_seq) = users_val.as_sequence() else {
                        return Err(CelebornError::invalid_config(format!(
                            "Dynamic config 'users' for tenant '{tenant_id}' must be a sequence"
                        )));
                    };
                    for user_entry in users_seq {
                        let Some(user_map) = user_entry.as_mapping() else {
                            return Err(CelebornError::invalid_config(format!(
                                "Each user entry under tenant '{tenant_id}' must be a mapping"
                            )));
                        };
                        if let (Some(user_name), Some(cfg_val)) = (
                            mapping_get_scalar_string(user_map, CONF_TENANT_NAME),
                            mapping_get(user_map, CONF_CONFIG),
                        ) {
                            let cfgs = extract_string_map(cfg_val)?;
                            tenant_user_configs.insert(
                                (tenant_id.clone(), user_name.clone()),
                                base.new_tenant_config(tenant_id.clone(), Some(user_name), cfgs),
                            );
                        }
                    }
                }
            }
        }
    }

    Ok(ParsedDynamicYaml {
        system_configs,
        system_tags,
        tenant_configs,
        tenant_user_configs,
    })
}

fn mapping_get<'a, 'input>(
    map: &'a YamlMapping<'input>,
    key: &'input str,
) -> Option<&'a Yaml<'input>> {
    map.get(&Yaml::Value(YamlScalar::String(Cow::Borrowed(key))))
}

fn mapping_get_scalar_string<'input>(
    map: &YamlMapping<'input>,
    key: &'input str,
) -> Option<String> {
    mapping_get(map, key).and_then(yaml_scalar_to_string)
}

fn yaml_to_json(val: &Yaml<'_>) -> serde_json::Value {
    match val {
        Yaml::Value(YamlScalar::Null) | Yaml::BadValue | Yaml::Alias(_) => serde_json::Value::Null,
        Yaml::Value(YamlScalar::Boolean(b)) => serde_json::Value::Bool(*b),
        Yaml::Value(YamlScalar::Integer(i)) => serde_json::Value::Number((*i).into()),
        Yaml::Value(YamlScalar::FloatingPoint(f)) => serde_json::Number::from_f64(f.into_inner())
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Yaml::Value(YamlScalar::String(s)) => serde_json::Value::String(s.to_string()),
        Yaml::Representation(s, _, _) => serde_json::Value::String(s.to_string()),
        Yaml::Tagged(_, inner) => yaml_to_json(inner),
        Yaml::Sequence(seq) => serde_json::Value::Array(seq.iter().map(yaml_to_json).collect()),
        Yaml::Mapping(map) => {
            let mut obj = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                if let Some(key) = yaml_scalar_to_string(k) {
                    obj.insert(key, yaml_to_json(v));
                }
            }
            serde_json::Value::Object(obj)
        }
    }
}

fn yaml_scalar_to_string(val: &Yaml<'_>) -> Option<String> {
    match val {
        Yaml::Value(YamlScalar::Null) | Yaml::BadValue | Yaml::Alias(_) => None,
        Yaml::Value(YamlScalar::Boolean(b)) => Some(b.to_string()),
        Yaml::Value(YamlScalar::Integer(i)) => Some(i.to_string()),
        Yaml::Value(YamlScalar::FloatingPoint(f)) => Some(f.into_inner().to_string()),
        Yaml::Value(YamlScalar::String(s)) => Some(s.to_string()),
        Yaml::Representation(s, _, _) => Some(s.to_string()),
        Yaml::Tagged(_, inner) => yaml_scalar_to_string(inner),
        Yaml::Sequence(_) | Yaml::Mapping(_) => serde_json::to_string(&yaml_to_json(val)).ok(),
    }
}

fn extract_string_map(val: &Yaml<'_>) -> Result<HashMap<String, String>> {
    if val.is_null() {
        return Ok(HashMap::new());
    }
    let Some(map) = val.as_mapping() else {
        return Err(CelebornError::invalid_config(
            "Dynamic config 'config' section must be a mapping",
        ));
    };
    let mut out = HashMap::with_capacity(map.len());
    for (k, v) in map {
        let Some(key_str) = yaml_scalar_to_string(k) else {
            continue;
        };
        if let Some(val_str) = yaml_scalar_to_string(v) {
            out.insert(key_str, val_str);
        }
    }
    Ok(out)
}

fn extract_tags_map(val: &Yaml<'_>) -> Result<HashMap<String, HashSet<String>>> {
    if val.is_null() {
        return Ok(HashMap::new());
    }
    let Some(map) = val.as_mapping() else {
        return Err(CelebornError::invalid_config(
            "Dynamic config 'tags' section must be a mapping",
        ));
    };
    let mut out = HashMap::with_capacity(map.len());
    for (k, v) in map {
        if v.is_null() {
            continue;
        }
        let Some(tag_name) = yaml_scalar_to_string(k) else {
            continue;
        };
        let Some(seq) = v.as_sequence() else {
            return Err(CelebornError::invalid_config(format!(
                "Dynamic config tag '{tag_name}' value must be a sequence of worker IDs"
            )));
        };
        let workers: HashSet<String> = seq.iter().filter_map(yaml_scalar_to_string).collect();
        out.insert(tag_name, workers);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// FsConfigStoreImpl
// ---------------------------------------------------------------------------

/// Filesystem [`ConfigStore`] backend descriptor (`FsConfigStoreImpl.java`).
#[derive(Debug, Default, Clone, Copy)]
pub struct FsConfigStoreImpl;

impl ConfigStore for FsConfigStoreImpl {
    fn name(&self) -> &str {
        FS_STORE_NAME
    }

    fn service(&self) -> &str {
        FS_SERVICE_CLASS_NAME
    }

    fn create_service(&self, celeborn_conf: CelebornConf) -> Result<Arc<dyn ConfigService>> {
        Ok(Arc::new(FsConfigServiceImpl::new(celeborn_conf)?))
    }
}

// ---------------------------------------------------------------------------
// DynamicConfigServiceFactory
// ---------------------------------------------------------------------------

static INSTANCE: Mutex<Option<Arc<dyn ConfigService>>> = Mutex::new(None);
static REGISTERED_STORES: LazyLock<RwLock<Vec<Arc<dyn ConfigStore>>>> =
    LazyLock::new(|| RwLock::new(vec![Arc::new(FsConfigStoreImpl)]));

/// Factory for creating and managing the singleton [`ConfigService`] instance
/// (`DynamicConfigServiceFactory.java`).
pub struct DynamicConfigServiceFactory;

impl DynamicConfigServiceFactory {
    /// Registers an additional [`ConfigStore`] backend implementation (analogous to Java
    /// `ServiceLoader<ConfigStore>`).
    pub fn register_store(store: Arc<dyn ConfigStore>) {
        let mut stores = REGISTERED_STORES.write();
        if let Some(existing) = stores
            .iter_mut()
            .find(|s| s.name().eq_ignore_ascii_case(store.name()))
        {
            *existing = store;
        } else {
            stores.push(store);
        }
    }

    /// Returns all registered [`ConfigStore`] backends.
    pub fn registered_stores() -> Vec<Arc<dyn ConfigStore>> {
        REGISTERED_STORES.read().clone()
    }

    /// Gets or initializes the process-wide singleton [`ConfigService`] based on
    /// `celeborn.dynamicConfig.store.backend`.
    ///
    /// Returns `Ok(None)` if `celeborn.dynamicConfig.store.backend` is not configured.
    pub fn get_config_service(
        celeborn_conf: &CelebornConf,
    ) -> Result<Option<Arc<dyn ConfigService>>> {
        let backend_opt = celeborn_conf.dynamic_config_store_backend()?;
        let Some(backend) = backend_opt.filter(|s| !s.trim().is_empty()) else {
            return Ok(None);
        };

        let mut guard = INSTANCE.lock();
        if let Some(existing) = guard.as_ref() {
            return Ok(Some(Arc::clone(existing)));
        }

        let service = Self::instantiate_backend(&backend, celeborn_conf.clone())?;
        *guard = Some(Arc::clone(&service));
        Ok(Some(service))
    }

    /// Creates a fresh, non-singleton [`ConfigService`] instance for `celeborn_conf` without
    /// mutating the global factory cache.
    pub fn create_config_service(
        celeborn_conf: &CelebornConf,
    ) -> Result<Option<Arc<dyn ConfigService>>> {
        let backend_opt = celeborn_conf.dynamic_config_store_backend()?;
        let Some(backend) = backend_opt.filter(|s| !s.trim().is_empty()) else {
            return Ok(None);
        };
        Self::instantiate_backend(&backend, celeborn_conf.clone()).map(Some)
    }

    /// Shuts down and clears the cached singleton [`ConfigService`] instance (for testing and
    /// clean teardown, matching `DynamicConfigServiceFactory#reset`).
    pub fn reset() {
        let existing = INSTANCE.lock().take();
        if let Some(svc) = existing {
            svc.shutdown();
        }
    }

    fn instantiate_backend(
        backend: &str,
        celeborn_conf: CelebornConf,
    ) -> Result<Arc<dyn ConfigService>> {
        let trimmed = backend.trim();
        let stores = REGISTERED_STORES.read().clone();
        for store in &stores {
            if store.name().eq_ignore_ascii_case(trimmed) || store.service() == trimmed {
                return store.create_service(celeborn_conf);
            }
        }
        if trimmed == "FsConfigServiceImpl" {
            return FsConfigStoreImpl.create_service(celeborn_conf);
        }
        Err(CelebornError::invalid_config(format!(
            "Unsupported dynamic config store backend: {trimmed}"
        )))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tempfile::TempDir;

    fn write_yaml(dir: &TempDir, name: &str, content: &str) -> PathBuf {
        let path = dir.path().join(name);
        fs::write(&path, content).expect("write yaml");
        path
    }

    fn make_fs_conf(yaml_path: &Path) -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set("celeborn.dynamicConfig.store.backend", "FS")
            .unwrap();
        conf.set(
            "celeborn.dynamicConfig.store.fs.path",
            yaml_path.to_str().unwrap(),
        )
        .unwrap();
        conf
    }

    #[test]
    fn config_level_parse_display_and_serde() {
        assert_eq!(
            ConfigLevel::from_str("SYSTEM").unwrap(),
            ConfigLevel::System
        );
        assert_eq!(
            ConfigLevel::from_str("tenant").unwrap(),
            ConfigLevel::Tenant
        );
        assert_eq!(
            ConfigLevel::from_str("TENANT_USER").unwrap(),
            ConfigLevel::TenantUser
        );
        assert!(ConfigLevel::from_str("UNKNOWN").is_err());

        assert_eq!(ConfigLevel::System.to_string(), "SYSTEM");
        assert_eq!(ConfigLevel::Tenant.to_string(), "TENANT");
        assert_eq!(ConfigLevel::TenantUser.to_string(), "TENANT_USER");

        let json = serde_json::to_string(&ConfigLevel::TenantUser).unwrap();
        assert_eq!(json, "\"TENANT_USER\"");
        let parsed: ConfigLevel = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, ConfigLevel::TenantUser);
    }

    #[test]
    fn format_value_and_convert_handle_all_config_types_and_invalid_values() {
        assert_eq!(
            DynamicConfig::format_value::<i64>("k", "64m", ConfigType::Bytes),
            Some(64 * 1024 * 1024)
        );
        assert_eq!(
            DynamicConfig::format_value::<i64>("k", "15s", ConfigType::TimeMs),
            Some(15_000)
        );
        assert_eq!(
            DynamicConfig::format_value::<bool>("k", "true", ConfigType::Boolean),
            Some(true)
        );
        assert_eq!(
            DynamicConfig::format_value::<bool>("k", "FALSE", ConfigType::String),
            Some(false)
        );
        assert_eq!(
            DynamicConfig::format_value::<i32>("k", "42", ConfigType::String),
            Some(42)
        );
        assert_eq!(
            DynamicConfig::format_value::<f64>("k", "3.5", ConfigType::String),
            Some(3.5)
        );
        assert_eq!(
            DynamicConfig::format_value::<String>("k", "prod,ssd", ConfigType::String),
            Some("prod,ssd".to_string())
        );

        // Invalid values return None so callers fall back cleanly.
        assert_eq!(
            DynamicConfig::format_value::<i64>("k", "not-bytes", ConfigType::Bytes),
            None
        );
        assert_eq!(
            DynamicConfig::format_value::<i64>("k", "bad-time", ConfigType::TimeMs),
            None
        );
        assert_eq!(
            DynamicConfig::format_value::<bool>("k", "maybe", ConfigType::Boolean),
            None
        );
        assert_eq!(
            DynamicConfig::format_value::<i64>("k", "abc", ConfigType::String),
            None
        );
    }

    #[test]
    fn fs_yaml_loading_hierarchy_fallback_and_quotas() {
        let dir = TempDir::new().unwrap();
        let yaml = r#"
- level: SYSTEM
  config:
    celeborn.quota.tenant.diskBytesWritten: 10g
    celeborn.quota.tenant.diskFileCount: 1000
    celeborn.quota.cluster.diskBytesWritten: 100g
    celeborn.quota.user.diskBytesWritten: 2g
    celeborn.quota.interruptShuffle.enabled: true
    celeborn.quota.cluster.enabled: false
    celeborn.worker.congestionControl.diskBuffer.high.watermark: 512m
    celeborn.worker.congestionControl.diskBuffer.low.watermark: 256m
    celeborn.worker.congestionControl.workerProduceSpeed.high.watermark: 1g
    celeborn.worker.congestionControl.workerProduceSpeed.low.watermark: 500m
    celeborn.worker.congestionControl.userProduceSpeed.high.watermark: 100m
    celeborn.worker.congestionControl.userProduceSpeed.low.watermark: 50m
    celeborn.tags.tagsExpr: prod
    celeborn.tags.preferClientTagsExpr: true
    celeborn.null.ignored: null
  tags:
    prod:
      - host1:9097
      - host2:9097
    canary:
      - host3:9097
- tenantId: tenant_01
  level: TENANT
  config:
    celeborn.quota.tenant.diskBytesWritten: 5g
    celeborn.worker.congestionControl.userProduceSpeed.high.watermark: 80m
    celeborn.tags.tagsExpr: canary
  users:
    - name: user_01
      config:
        celeborn.worker.congestionControl.userProduceSpeed.low.watermark: 20m
        celeborn.quota.tenant.diskFileCount: 250
    - name: user_bad
      config:
        celeborn.worker.congestionControl.userProduceSpeed.high.watermark: invalid_bytes
- tenantId: tenant_empty
  level: TENANT
  config: {}
  users:
    - name: user_only
      config:
        celeborn.worker.congestionControl.userProduceSpeed.low.watermark: 10m
"#;
        let path = write_yaml(&dir, "dynamicConfig.yaml", yaml);
        let conf = make_fs_conf(&path);
        // Set a static fallback value not present in YAML.
        conf.set("celeborn.quota.tenant.hdfsBytesWritten", "50g")
            .unwrap();

        let svc = FsConfigServiceImpl::new(conf).unwrap();

        // System config
        let sys = svc.get_system_config_from_cache();
        assert!(!sys.get_configs().contains_key("celeborn.null.ignored"));
        let worker_quota = sys.get_worker_traffic_quota();
        assert_eq!(worker_quota.disk_buffer_high_watermark, 512 * 1024 * 1024);
        assert_eq!(worker_quota.disk_buffer_low_watermark, 256 * 1024 * 1024);
        assert_eq!(
            worker_quota.worker_produce_speed_high_watermark,
            1024 * 1024 * 1024
        );
        assert_eq!(
            worker_quota.worker_produce_speed_low_watermark,
            500 * 1024 * 1024
        );
        assert!(sys.interrupt_shuffle_enabled());
        assert!(!sys.cluster_quota_enabled());
        assert!(sys.tenant_quota_enabled());
        assert!(sys.user_quota_enabled());

        let cluster_quota = sys.get_cluster_storage_quota();
        assert_eq!(cluster_quota.disk_bytes_written, 100 * 1024 * 1024 * 1024);
        assert_eq!(cluster_quota.disk_file_count, i64::MAX);

        let user_storage_quota = sys.get_user_storage_quota();
        assert_eq!(
            user_storage_quota.disk_bytes_written,
            2 * 1024 * 1024 * 1024
        );

        let tags = sys.get_tags().expect("tags should be loaded");
        assert_eq!(tags["prod"].len(), 2);
        assert!(tags["prod"].contains("host1:9097"));
        assert!(tags["canary"].contains("host3:9097"));

        let sys_tags_meta = sys.get_worker_tags_meta();
        assert_eq!(sys_tags_meta.tags_expr, "prod");
        assert!(sys_tags_meta.prefer_client_tag_expr);

        // Tenant config overrides SYSTEM and falls back to SYSTEM and static CelebornConf
        let tenant_cfg = svc.get_tenant_config_from_cache("tenant_01");
        let t_storage = tenant_cfg.get_tenant_storage_quota();
        assert_eq!(t_storage.disk_bytes_written, 5 * 1024 * 1024 * 1024); // TENANT
        assert_eq!(t_storage.disk_file_count, 1000); // SYSTEM
        assert_eq!(t_storage.hdfs_bytes_written, 50 * 1024 * 1024 * 1024); // Static CelebornConf
        assert_eq!(t_storage.hdfs_file_count, i64::MAX); // ConfigEntry default
        assert_eq!(tenant_cfg.get_worker_tags_meta().tags_expr, "canary");
        assert!(tenant_cfg.get_worker_tags_meta().prefer_client_tag_expr);
        assert_eq!(tenant_cfg.get_tags(), None);

        // Tenant user config overrides TENANT -> SYSTEM -> CelebornConf
        let user_cfg = svc.get_tenant_user_config_from_cache("tenant_01", "user_01");
        let u_traffic = user_cfg.get_user_traffic_quota();
        assert_eq!(
            u_traffic.user_produce_speed_high_watermark,
            80 * 1024 * 1024
        ); // TENANT
        assert_eq!(u_traffic.user_produce_speed_low_watermark, 20 * 1024 * 1024); // TENANT_USER
        assert_eq!(user_cfg.get_tenant_storage_quota().disk_file_count, 250); // TENANT_USER

        // Invalid value at TENANT_USER falls back to TENANT (80m)
        let bad_user_cfg = svc.get_tenant_user_config_from_cache("tenant_01", "user_bad");
        assert_eq!(
            bad_user_cfg
                .get_user_traffic_quota()
                .user_produce_speed_high_watermark,
            80 * 1024 * 1024
        );

        // Empty TENANT falls back to SYSTEM; user under empty tenant still falls back to SYSTEM
        let empty_tenant_cfg = svc.get_tenant_config_from_cache("tenant_empty");
        assert!(matches!(empty_tenant_cfg, DynamicConfig::System(_)));
        let user_only_cfg = svc.get_tenant_user_config_from_cache("tenant_empty", "user_only");
        assert_eq!(
            user_only_cfg
                .get_user_traffic_quota()
                .user_produce_speed_high_watermark,
            100 * 1024 * 1024 // SYSTEM
        );
        assert_eq!(
            user_only_cfg
                .get_user_traffic_quota()
                .user_produce_speed_low_watermark,
            10 * 1024 * 1024 // TENANT_USER
        );

        // Missing tenant/user falls back to SYSTEM
        let unknown_user = svc.get_tenant_user_config_from_cache("no_tenant", "no_user");
        assert_eq!(
            unknown_user
                .get_user_traffic_quota()
                .user_produce_speed_high_watermark,
            100 * 1024 * 1024
        );

        // get_with_default_value only reads local level (does NOT walk parent)
        assert_eq!(
            user_cfg.get_with_default_value(
                "celeborn.worker.congestionControl.userProduceSpeed.high.watermark",
                12345_i64,
                ConfigType::Bytes
            ),
            12345_i64
        );

        svc.shutdown();
    }

    #[test]
    fn fs_hot_reload_manual_and_periodic_and_invalid_yaml_recovery() {
        let dir = TempDir::new().unwrap();
        let initial_yaml = r#"
- level: SYSTEM
  config:
    celeborn.worker.congestionControl.diskBuffer.high.watermark: 100m
"#;
        let path = write_yaml(&dir, "dynamicConfig.yaml", initial_yaml);
        let conf = make_fs_conf(&path);
        conf.set("celeborn.dynamicConfig.refresh.interval", "30ms")
            .unwrap();

        let svc = FsConfigServiceImpl::new(conf).unwrap();
        let update_count = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&update_count);
        svc.register_listener_on_config_update(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));

        assert_eq!(
            svc.get_system_config_from_cache()
                .get_worker_traffic_quota()
                .disk_buffer_high_watermark,
            100 * 1024 * 1024
        );

        // Edit file on disk and wait for automatic background hot reload.
        let updated_yaml = r#"
- level: SYSTEM
  config:
    celeborn.worker.congestionControl.diskBuffer.high.watermark: 250m
- tenantId: t1
  level: TENANT
  config:
    celeborn.quota.tenant.diskFileCount: 777
"#;
        fs::write(&path, updated_yaml).unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while svc
            .get_system_config_from_cache()
            .get_worker_traffic_quota()
            .disk_buffer_high_watermark
            != 250 * 1024 * 1024
        {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for background YAML hot reload"
            );
            thread::sleep(Duration::from_millis(15));
        }
        assert!(update_count.load(Ordering::SeqCst) >= 1);
        assert_eq!(
            svc.get_tenant_config_from_cache("t1")
                .get_tenant_storage_quota()
                .disk_file_count,
            777
        );

        // Writing invalid YAML must fail refresh_cache without clobbering existing valid cache.
        fs::write(&path, "not: [valid: yaml").unwrap();
        assert!(svc.refresh_cache().is_err());
        assert_eq!(
            svc.get_system_config_from_cache()
                .get_worker_traffic_quota()
                .disk_buffer_high_watermark,
            250 * 1024 * 1024
        );

        // Restoring valid empty YAML clears previous configs on manual refresh_cache.
        fs::write(&path, "").unwrap();
        svc.refresh_cache().unwrap();
        assert!(svc.get_system_config_from_cache().get_configs().is_empty());
        assert!(svc.list_raw_tenant_configs_from_cache().is_empty());

        svc.shutdown();
        // Shutdown is idempotent.
        svc.shutdown();
    }

    #[test]
    fn fs_in_memory_upsert_and_delete_across_all_levels() {
        let dir = TempDir::new().unwrap();
        let yaml = r#"
- level: SYSTEM
  config:
    celeborn.quota.tenant.diskFileCount: 100
"#;
        let path = write_yaml(&dir, "dynamicConfig.yaml", yaml);
        let conf = make_fs_conf(&path);
        // Short refresh interval to verify unchanged file does not wipe in-memory upserts.
        conf.set("celeborn.dynamicConfig.refresh.interval", "30ms")
            .unwrap();

        let svc = FsConfigServiceImpl::new(conf).unwrap();
        let notifications = Arc::new(AtomicUsize::new(0));
        let n = Arc::clone(&notifications);
        svc.register_listener_on_config_update(Arc::new(move || {
            n.fetch_add(1, Ordering::SeqCst);
        }));

        // Upsert SYSTEM config
        svc.upsert_system_config(HashMap::from([
            (
                "celeborn.worker.congestionControl.diskBuffer.high.watermark".to_string(),
                "300m".to_string(),
            ),
            (
                "celeborn.quota.tenant.diskFileCount".to_string(),
                "200".to_string(),
            ),
        ]))
        .unwrap();
        assert_eq!(notifications.load(Ordering::SeqCst), 1);
        assert_eq!(
            svc.get_system_config_from_cache()
                .get_worker_traffic_quota()
                .disk_buffer_high_watermark,
            300 * 1024 * 1024
        );
        assert_eq!(
            svc.get_system_config_from_cache()
                .get_tenant_storage_quota()
                .disk_file_count,
            200
        );

        // Upsert TENANT config
        svc.upsert_tenant_config(
            ConfigLevel::Tenant,
            "tenant_a",
            None,
            HashMap::from([(
                "celeborn.quota.tenant.diskFileCount".to_string(),
                "50".to_string(),
            )]),
        )
        .unwrap();
        assert_eq!(
            svc.get_tenant_config_from_cache("tenant_a")
                .get_tenant_storage_quota()
                .disk_file_count,
            50
        );

        // Upsert TENANT_USER config
        svc.upsert_tenant_config(
            ConfigLevel::TenantUser,
            "tenant_a",
            Some("alice"),
            HashMap::from([
                (
                    "celeborn.quota.tenant.diskFileCount".to_string(),
                    "10".to_string(),
                ),
                (
                    "celeborn.worker.congestionControl.userProduceSpeed.high.watermark".to_string(),
                    "40m".to_string(),
                ),
            ]),
        )
        .unwrap();
        assert_eq!(
            svc.get_tenant_user_config_from_cache("tenant_a", "alice")
                .get_tenant_storage_quota()
                .disk_file_count,
            10
        );
        assert_eq!(
            svc.get_tenant_user_config_from_cache("tenant_a", "alice")
                .get_user_traffic_quota()
                .user_produce_speed_high_watermark,
            40 * 1024 * 1024
        );

        // Wait past a couple refresh ticks: unchanged file must NOT overwrite in-memory upserts.
        thread::sleep(Duration::from_millis(90));
        assert_eq!(
            svc.get_tenant_user_config_from_cache("tenant_a", "alice")
                .get_tenant_storage_quota()
                .disk_file_count,
            10
        );

        // Validation errors for invalid level / missing tenant or user
        assert!(svc
            .upsert_tenant_config(ConfigLevel::System, "tenant_a", None, HashMap::new())
            .is_err());
        assert!(svc
            .upsert_tenant_config(ConfigLevel::Tenant, "", None, HashMap::new())
            .is_err());
        assert!(svc
            .upsert_tenant_config(ConfigLevel::TenantUser, "tenant_a", None, HashMap::new())
            .is_err());

        // Delete one key from TENANT_USER -> falls back to TENANT for that key, retains other key
        svc.delete_tenant_config_by_keys(
            ConfigLevel::TenantUser,
            "tenant_a",
            Some("alice"),
            &["celeborn.quota.tenant.diskFileCount".to_string()],
        )
        .unwrap();
        assert_eq!(
            svc.get_tenant_user_config_from_cache("tenant_a", "alice")
                .get_tenant_storage_quota()
                .disk_file_count,
            50
        );
        assert_eq!(
            svc.get_tenant_user_config_from_cache("tenant_a", "alice")
                .get_user_traffic_quota()
                .user_produce_speed_high_watermark,
            40 * 1024 * 1024
        );

        // Delete remaining key from TENANT_USER -> raw entry pruned
        svc.delete_tenant_config_by_keys(
            ConfigLevel::TenantUser,
            "tenant_a",
            Some("alice"),
            &["celeborn.worker.congestionControl.userProduceSpeed.high.watermark".to_string()],
        )
        .unwrap();
        assert!(svc
            .get_raw_tenant_user_config_from_cache("tenant_a", "alice")
            .is_none());

        // Delete TENANT key -> raw entry pruned, falls back to SYSTEM (200)
        svc.delete_tenant_config_by_keys(
            ConfigLevel::Tenant,
            "tenant_a",
            None,
            &["celeborn.quota.tenant.diskFileCount".to_string()],
        )
        .unwrap();
        assert!(svc.get_raw_tenant_config_from_cache("tenant_a").is_none());
        assert_eq!(
            svc.get_tenant_config_from_cache("tenant_a")
                .get_tenant_storage_quota()
                .disk_file_count,
            200
        );

        // Delete SYSTEM key -> falls back to ConfigEntry default (i64::MAX)
        svc.delete_system_config_by_keys(&["celeborn.quota.tenant.diskFileCount".to_string()])
            .unwrap();
        assert_eq!(
            svc.get_system_config_from_cache()
                .get_tenant_storage_quota()
                .disk_file_count,
            i64::MAX
        );

        svc.shutdown();
    }

    #[test]
    fn default_fs_path_uses_celeborn_conf_dir_and_home_env_and_validates_file() {
        let dir = TempDir::new().unwrap();
        let conf_dir = dir.path().join("conf");
        fs::create_dir_all(&conf_dir).unwrap();
        let yaml_path = conf_dir.join("dynamicConfig.yaml");
        fs::write(&yaml_path, "- level: SYSTEM\n  config:\n    k: v\n").unwrap();

        // Via CELEBORN_CONF_DIR
        let conf_dir_str = conf_dir.to_string_lossy().into_owned();
        let conf = CelebornConf::with_env(move |k| {
            if k == "CELEBORN_CONF_DIR" {
                Some(conf_dir_str.clone())
            } else {
                None
            }
        });
        assert_eq!(
            FsConfigServiceImpl::resolve_config_file(&conf).unwrap(),
            yaml_path
        );

        // Via CELEBORN_HOME
        let home_str = dir.path().to_string_lossy().into_owned();
        let conf_home = CelebornConf::with_env(move |k| {
            if k == "CELEBORN_HOME" {
                Some(home_str.clone())
            } else {
                None
            }
        });
        assert_eq!(
            FsConfigServiceImpl::resolve_config_file(&conf_home).unwrap(),
            yaml_path
        );

        // Missing file -> error
        let missing_conf = CelebornConf::new();
        missing_conf
            .set(
                "celeborn.dynamicConfig.store.fs.path",
                dir.path().join("does_not_exist.yaml").to_str().unwrap(),
            )
            .unwrap();
        assert!(FsConfigServiceImpl::new(missing_conf).is_err());

        // Directory instead of normal file -> error
        let dir_conf = CelebornConf::new();
        dir_conf
            .set(
                "celeborn.dynamicConfig.store.fs.path",
                conf_dir.to_str().unwrap(),
            )
            .unwrap();
        assert!(FsConfigServiceImpl::new(dir_conf).is_err());
    }

    #[test]
    fn factory_store_resolution_singleton_and_reset() {
        DynamicConfigServiceFactory::reset();

        // Unconfigured backend -> None
        let empty_conf = CelebornConf::new();
        assert!(DynamicConfigServiceFactory::get_config_service(&empty_conf)
            .unwrap()
            .is_none());

        // Unsupported backend -> Error
        let bad_conf = CelebornConf::new();
        bad_conf
            .set("celeborn.dynamicConfig.store.backend", "UNKNOWN_BACKEND")
            .unwrap();
        assert!(DynamicConfigServiceFactory::create_config_service(&bad_conf).is_err());

        // FS short name and Java class name both work
        let dir = TempDir::new().unwrap();
        let path = write_yaml(
            &dir,
            "dynamicConfig.yaml",
            "- level: SYSTEM\n  config:\n    celeborn.quota.tenant.diskFileCount: 321\n",
        );

        let fs_conf = make_fs_conf(&path);
        let svc1 = DynamicConfigServiceFactory::get_config_service(&fs_conf)
            .unwrap()
            .expect("FS service created");
        let svc2 = DynamicConfigServiceFactory::get_config_service(&fs_conf)
            .unwrap()
            .expect("singleton returned");
        assert!(Arc::ptr_eq(&svc1, &svc2));
        assert_eq!(
            svc1.get_system_config_from_cache()
                .get_tenant_storage_quota()
                .disk_file_count,
            321
        );

        // Class-name lookup via create_config_service
        let class_conf = CelebornConf::new();
        class_conf
            .set(
                "celeborn.dynamicConfig.store.backend",
                FS_SERVICE_CLASS_NAME,
            )
            .unwrap();
        class_conf
            .set(
                "celeborn.dynamicConfig.store.fs.path",
                path.to_str().unwrap(),
            )
            .unwrap();
        let svc3 = DynamicConfigServiceFactory::create_config_service(&class_conf)
            .unwrap()
            .expect("class name lookup works");
        assert_eq!(
            svc3.get_system_config_from_cache()
                .get_tenant_storage_quota()
                .disk_file_count,
            321
        );
        svc3.shutdown();

        // FsConfigStoreImpl metadata
        assert_eq!(FsConfigStoreImpl.name(), "FS");
        assert_eq!(FsConfigStoreImpl.service(), FS_SERVICE_CLASS_NAME);

        DynamicConfigServiceFactory::reset();
    }

    #[test]
    fn cluster_model_constructors_populate_system_and_tenant_configs() {
        let dir = TempDir::new().unwrap();
        let path = write_yaml(&dir, "dynamicConfig.yaml", "[]");
        let svc: Arc<dyn ConfigService> =
            Arc::new(FsConfigServiceImpl::new(make_fs_conf(&path)).unwrap());

        let sys = svc.get_system_config_from_cache();
        sys.set_configs_from_cluster(&[ClusterSystemConfig::new(
            "celeborn.quota.tenant.diskFileCount",
            "999",
        )]);
        sys.set_tags_from_cluster(&[
            ClusterTag::new("gpu", "w1:9097"),
            ClusterTag::new("gpu", "w2:9097"),
        ]);
        assert_eq!(sys.get_tenant_storage_quota().disk_file_count, 999);
        assert_eq!(sys.get_tags().unwrap()["gpu"].len(), 2);

        let tc = TenantConfig::from_cluster_configs(
            Arc::clone(&svc),
            "t_cluster",
            Some("u_cluster".to_string()),
            &[ClusterTenantConfig::new(
                "t_cluster",
                ConfigLevel::TenantUser,
                Some("u_cluster".to_string()),
                "celeborn.quota.tenant.diskBytesWritten",
                "16g",
            )],
        );
        assert_eq!(tc.tenant_id(), "t_cluster");
        assert_eq!(tc.name(), Some("u_cluster"));
        assert_eq!(tc.level(), ConfigLevel::TenantUser);
        assert_eq!(
            tc.get_tenant_storage_quota().disk_bytes_written,
            16 * 1024 * 1024 * 1024
        );
        // Falls back to SystemConfig (999)
        assert_eq!(tc.get_tenant_storage_quota().disk_file_count, 999);

        svc.shutdown();
    }
}
