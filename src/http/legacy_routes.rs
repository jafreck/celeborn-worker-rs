//! Legacy plain-text worker HTTP endpoints matching Apache Celeborn's
//! `ApiBaseResource`, `ApiRequestContext`, `ApiWorkerResource`, `HttpService`, and `Worker`.
//!
//! Exposed routes:
//! - `GET /ping`
//! - `GET /conf`
//! - `GET /listDynamicConfigs` (`?level=...&tenant=...&name=...`)
//! - `GET /workerInfo`
//! - `GET /threadDump`
//! - `GET /shuffle`
//! - `GET /applications`
//! - `GET /listPartitionLocationInfo`
//! - `GET /unavailablePeers`
//! - `GET /isShutdown`
//! - `GET /isDecommissioning`
//! - `GET /isRegistered`
//! - `POST /exit` (`type=<Decommission|Graceful|Immediately>` form parameter)

use std::collections::HashMap;
use std::sync::Arc;

use crate::common::conf::{entries, CelebornConf};
use crate::common::dynamic_config::{ConfigLevel, ConfigService, TenantConfig};
use crate::common::utils::Utils;
use axum::body::Bytes;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, State};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use http::{header, HeaderValue, StatusCode};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::http::backend::WorkerHttpBackend;

/// Maximum accepted body size for `POST /exit` form payloads (64 KiB).
pub const MAX_EXIT_BODY_BYTES: usize = 64 * 1024;

/// Content-Type header value used for all legacy plain-text responses.
const TEXT_PLAIN_UTF8: HeaderValue = HeaderValue::from_static("text/plain; charset=utf-8");

/// Column padding offset appended to the maximum key width in `/conf` and `/listDynamicConfigs`,
/// matching `HttpService.config` (`configKey.padTo(maxKeyLength + 10, " ")`).
const CONFIG_KEY_PADDING_OFFSET: usize = 10;

/// Minimum column width for peer unique IDs in `/unavailablePeers`,
/// matching `Worker.getUnavailablePeers` (`peer.toUniqueId.padTo(50, " ")`).
const UNAVAILABLE_PEER_ID_WIDTH: usize = 50;

// ============================================================================
// ApiRequestContext & RestExceptionMapper equivalents
// ============================================================================

/// Normalizes an optional query/form parameter by trimming surrounding whitespace and
/// defaulting missing values to an empty string (`ApiRequestContext.normalizeParam`).
pub fn normalize_param(param: Option<&str>) -> String {
    param.map(|s| s.trim().to_string()).unwrap_or_default()
}

/// JSON error payload matching `RestExceptionMapper.toResponse` (`{"message": "..."}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestErrorBody {
    pub message: String,
}

/// Structured HTTP REST error matching `RestExceptionMapper`.
///
/// Serializes as `application/json` with body `{"message": "..."}` and the configured
/// HTTP [`StatusCode`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestError {
    pub status: StatusCode,
    pub message: String,
}

impl RestError {
    /// Creates a [`RestError`] with an explicit HTTP status and message.
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    /// Creates a `400 Bad Request` error.
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    /// Creates a `404 Not Found` error.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    /// Creates a `503 Service Unavailable` error.
    pub fn service_unavailable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, message)
    }

    /// Creates a `500 Internal Server Error` error.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
    }
}

impl IntoResponse for RestError {
    fn into_response(self) -> Response {
        warn!(
            status = self.status.as_u16(),
            message = %self.message,
            "Error occurs on accessing REST API."
        );
        (
            self.status,
            Json(RestErrorBody {
                message: self.message,
            }),
        )
            .into_response()
    }
}

// ============================================================================
// Query / Form Parameter Types
// ============================================================================

/// Query parameters for `GET /listDynamicConfigs`.
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
pub struct DynamicConfigQuery {
    pub level: Option<String>,
    pub tenant: Option<String>,
    pub name: Option<String>,
}

/// Optional query parameters accepted as a fallback on `POST /exit`.
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
struct ExitQuery {
    #[serde(rename = "type")]
    exit_type: Option<String>,
}

// ============================================================================
// Router Construction
// ============================================================================

/// Builds the stateless Axum [`Router`] for all legacy plain-text operational routes
/// (`ApiBaseResource` + `ApiWorkerResource`), sharing [`Arc<dyn WorkerHttpBackend>`] state.
pub fn legacy_routes() -> Router<Arc<dyn WorkerHttpBackend>> {
    Router::new()
        // ApiBaseResource
        .route("/ping", get(ping_handler))
        .route("/conf", get(conf_handler))
        .route("/listDynamicConfigs", get(list_dynamic_configs_handler))
        .route("/workerInfo", get(worker_info_handler))
        .route("/threadDump", get(thread_dump_handler))
        .route("/shuffle", get(shuffle_handler))
        .route("/applications", get(applications_handler))
        // ApiWorkerResource
        .route(
            "/listPartitionLocationInfo",
            get(list_partition_location_info_handler),
        )
        .route("/unavailablePeers", get(unavailable_peers_handler))
        .route("/isShutdown", get(is_shutdown_handler))
        .route("/isDecommissioning", get(is_decommissioning_handler))
        .route("/isRegistered", get(is_registered_handler))
        .route("/exit", post(exit_handler))
}

/// Builds a ready-to-serve Axum [`Router`] for all legacy plain-text routes bound to `backend`.
pub fn legacy_router(backend: Arc<dyn WorkerHttpBackend>) -> Router {
    legacy_routes().with_state(backend)
}

// ============================================================================
// Plain-Text Formatting Functions (HttpService & Worker parity)
// ============================================================================

/// Formats static worker configuration with secret redaction (`HttpService.getConf`).
pub fn format_conf(conf: &CelebornConf) -> String {
    let mut out =
        String::from("=========================== Configuration ============================\n");
    let redacted = conf.get_all_redacted();
    if !redacted.is_empty() {
        let max_key_len = redacted
            .iter()
            .map(|(k, _)| k.chars().count())
            .max()
            .unwrap_or(0);
        for (key, value) in redacted {
            out.push_str(&format_config_entry(&key, &value, max_key_len));
        }
    }
    out
}

/// Formats dynamic configurations across `SYSTEM`, `TENANT`, and `TENANT_USER` levels
/// (`HttpService.getDynamicConfigs`).
pub fn format_dynamic_configs(
    backend: &dyn WorkerHttpBackend,
    level: &str,
    tenant: &str,
    name: &str,
) -> String {
    let Some(config_service) = backend.config_service() else {
        return format!(
            "Dynamic configuration is disabled. Please check whether to config `{}`.",
            entries::DYNAMIC_CONFIG_STORE_BACKEND.key()
        );
    };

    let mut out = String::from(
        "=========================== Dynamic Configuration ============================\n",
    );
    if level.is_empty() {
        let sections: Vec<String> = ConfigLevel::ALL
            .iter()
            .map(|cfg_level| {
                format_dynamic_level(config_service.as_ref(), cfg_level.as_str(), tenant, name)
            })
            .collect();
        out.push_str(&sections.join("\n"));
    } else {
        out.push_str(&format_dynamic_level(
            config_service.as_ref(),
            level,
            tenant,
            name,
        ));
    }
    out
}

/// Formats worker metadata (`Worker.getWorkerInfo`).
pub fn format_worker_info(backend: &dyn WorkerHttpBackend) -> String {
    let info = backend.worker_info();
    format!("====================== WorkerInfo of Worker ===========================\n{info}\n")
}

/// Formats thread stack traces (`HttpService.getThreadDump`).
pub fn format_thread_dump(backend: &dyn WorkerHttpBackend) -> String {
    let service = capitalize_first(backend.service_name());
    let dump: Vec<String> = backend
        .thread_dump()
        .into_iter()
        .map(|trace| trace.to_string())
        .collect();
    format!(
        "========================= {service} ThreadDump ==========================\n{}\n",
        dump.join("\n")
    )
}

/// Formats running shuffle keys on this worker (`Worker.getShuffleList`).
pub fn format_shuffle_list(backend: &dyn WorkerHttpBackend) -> String {
    let mut out =
        String::from("======================= Shuffle Key List ============================\n");
    for shuffle_key in backend.shuffle_keys() {
        out.push_str(&shuffle_key);
        out.push('\n');
    }
    out
}

/// Formats running application IDs on this worker (`Worker.getApplicationList`).
pub fn format_application_list(backend: &dyn WorkerHttpBackend) -> String {
    let mut out = String::from(
        "================= LifecycleManager Application List ======================\n",
    );
    for app_id in backend.application_ids() {
        out.push_str(&app_id);
        out.push('\n');
    }
    out
}

/// Formats living partition locations on this worker (`Worker.listPartitionLocationInfo`).
pub fn format_partition_location_info(backend: &dyn WorkerHttpBackend) -> String {
    let info = backend.partition_location_info();
    format!("==================== Partition Location Info =========================\n{info}\n")
}

/// Formats unavailable peer workers and their last timeout timestamps (`Worker.getUnavailablePeers`).
pub fn format_unavailable_peers(backend: &dyn WorkerHttpBackend) -> String {
    let mut out =
        String::from("==================== Unavailable Peers of Worker =====================\n");
    for peer in backend.unavailable_peers() {
        let unique_id = peer.worker.to_unique_id();
        let padded_id = pad_right(&unique_id, UNAVAILABLE_PEER_ID_WIDTH);
        let formatted_ts = Utils::format_timestamp(peer.last_timeout_ms);
        out.push_str(&padded_id);
        out.push_str(&formatted_ts);
        out.push('\n');
    }
    out
}

/// Formats worker shutdown state (`Worker.isShutdown`).
pub fn format_is_shutdown(backend: &dyn WorkerHttpBackend) -> String {
    format!(
        "========================= Worker Shutdown ==========================\n{}\n",
        backend.is_shutdown()
    )
}

/// Formats worker decommission state (`Worker.isDecommissioning`).
pub fn format_is_decommissioning(backend: &dyn WorkerHttpBackend) -> String {
    format!(
        "========================= Worker Decommission ==========================\n{}\n",
        backend.is_decommissioning()
    )
}

/// Formats worker Master registration state (`Worker.isRegistered`).
pub fn format_is_registered(backend: &dyn WorkerHttpBackend) -> String {
    format!(
        "========================= Worker Registered ==========================\n{}\n",
        backend.is_registered()
    )
}

// ============================================================================
// Axum Route Handlers
// ============================================================================

async fn ping_handler() -> Response {
    plain_text_response("pong")
}

async fn conf_handler(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Response {
    plain_text_response(format_conf(backend.conf()))
}

async fn list_dynamic_configs_handler(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
    query: Result<Query<DynamicConfigQuery>, QueryRejection>,
) -> Response {
    let Query(params) = match query {
        Ok(q) => q,
        Err(err) => return RestError::bad_request(err.body_text()).into_response(),
    };

    let level = normalize_param(params.level.as_deref());
    let tenant = normalize_param(params.tenant.as_deref());
    let name = normalize_param(params.name.as_deref());

    plain_text_response(format_dynamic_configs(
        backend.as_ref(),
        &level,
        &tenant,
        &name,
    ))
}

async fn worker_info_handler(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Response {
    plain_text_response(format_worker_info(backend.as_ref()))
}

async fn thread_dump_handler(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Response {
    plain_text_response(format_thread_dump(backend.as_ref()))
}

async fn shuffle_handler(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Response {
    plain_text_response(format_shuffle_list(backend.as_ref()))
}

async fn applications_handler(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Response {
    plain_text_response(format_application_list(backend.as_ref()))
}

async fn list_partition_location_info_handler(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
) -> Response {
    plain_text_response(format_partition_location_info(backend.as_ref()))
}

async fn unavailable_peers_handler(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Response {
    plain_text_response(format_unavailable_peers(backend.as_ref()))
}

async fn is_shutdown_handler(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Response {
    plain_text_response(format_is_shutdown(backend.as_ref()))
}

async fn is_decommissioning_handler(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Response {
    plain_text_response(format_is_decommissioning(backend.as_ref()))
}

async fn is_registered_handler(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Response {
    plain_text_response(format_is_registered(backend.as_ref()))
}

async fn exit_handler(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
    query: Result<Query<ExitQuery>, QueryRejection>,
    body: Bytes,
) -> Response {
    if body.len() > MAX_EXIT_BODY_BYTES {
        return RestError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("Exit request body exceeds maximum size of {MAX_EXIT_BODY_BYTES} bytes"),
        )
        .into_response();
    }

    let form_type = match extract_form_param(&body, "type") {
        Ok(val) => val,
        Err(msg) => return RestError::bad_request(msg).into_response(),
    };

    let raw_type = if form_type.is_some() {
        form_type
    } else {
        match query {
            Ok(Query(q)) => q.exit_type,
            Err(err) => return RestError::bad_request(err.body_text()).into_response(),
        }
    };

    let exit_type = normalize_param(raw_type.as_deref());
    plain_text_response(backend.exit(&exit_type))
}

// ============================================================================
// Internal Formatting & Form Parsing Helpers
// ============================================================================

fn plain_text_response(body: impl Into<String>) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, TEXT_PLAIN_UTF8)],
        body.into(),
    )
        .into_response()
}

fn format_dynamic_level(
    config_service: &dyn ConfigService,
    level: &str,
    tenant: &str,
    name: &str,
) -> String {
    let mut out =
        format!("=========================== Level: {level} ============================\n");
    if level.eq_ignore_ascii_case(ConfigLevel::System.as_str()) {
        let sys_configs = config_service.get_system_config_from_cache().get_configs();
        out.push_str(&format_config_map(&sys_configs));
    } else if level.eq_ignore_ascii_case(ConfigLevel::Tenant.as_str()) {
        out.push_str(&format_tenant_configs(config_service, tenant));
    } else if level.eq_ignore_ascii_case(ConfigLevel::TenantUser.as_str()) {
        out.push_str(&format_tenant_user_configs(config_service, tenant, name));
    }
    out
}

fn format_tenant_configs(config_service: &dyn ConfigService, tenant: &str) -> String {
    let mut tenant_configs: Vec<Arc<TenantConfig>> = if tenant.is_empty() {
        config_service.list_raw_tenant_configs_from_cache()
    } else {
        config_service
            .get_raw_tenant_config_from_cache(tenant)
            .into_iter()
            .collect()
    };
    tenant_configs.sort_by(|a, b| a.tenant_id().cmp(b.tenant_id()));

    tenant_configs
        .into_iter()
        .map(|tc| {
            format!(
                "\n=========================== Tenant: {} ============================\n{}",
                tc.tenant_id(),
                format_config_map(&tc.get_configs())
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_tenant_user_configs(
    config_service: &dyn ConfigService,
    tenant: &str,
    name: &str,
) -> String {
    let mut tenant_user_configs: Vec<Arc<TenantConfig>> = if tenant.is_empty() && name.is_empty() {
        config_service.list_raw_tenant_user_configs_from_cache()
    } else if !tenant.is_empty() && !name.is_empty() {
        config_service
            .get_raw_tenant_user_config_from_cache(tenant, name)
            .into_iter()
            .collect()
    } else {
        Vec::new()
    };
    tenant_user_configs.sort_by(|a, b| {
        a.tenant_id()
            .cmp(b.tenant_id())
            .then_with(|| a.name().unwrap_or("").cmp(b.name().unwrap_or("")))
    });

    tenant_user_configs
        .into_iter()
        .map(|tc| {
            format!(
                "\n=========================== Tenant: {}, Name: {} ============================\n{}",
                tc.tenant_id(),
                tc.name().unwrap_or(""),
                format_config_map(&tc.get_configs())
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_config_map(configs: &HashMap<String, String>) -> String {
    if configs.is_empty() {
        return String::new();
    }
    let mut entries: Vec<(&String, &String)> = configs.iter().collect();
    entries.sort_by(|a, b| a.0.cmp(b.0));
    let max_key_len = entries
        .iter()
        .map(|(k, _)| k.chars().count())
        .max()
        .unwrap_or(0);

    let mut out = String::new();
    for (key, value) in entries {
        out.push_str(&format_config_entry(key, value, max_key_len));
    }
    out
}

fn format_config_entry(key: &str, value: &str, max_key_len: usize) -> String {
    let padded_key = pad_right(key, max_key_len + CONFIG_KEY_PADDING_OFFSET);
    format!("{padded_key}{value}\n")
}

fn pad_right(s: &str, width: usize) -> String {
    let char_len = s.chars().count();
    let pad = width.saturating_sub(char_len);
    let mut out = String::with_capacity(s.len() + pad);
    out.push_str(s);
    for _ in 0..pad {
        out.push(' ');
    }
    out
}

fn capitalize_first(s: &str) -> String {
    let mut chars = s.chars();
    match chars.next() {
        None => String::new(),
        Some(first) => {
            let mut out = String::with_capacity(s.len());
            for ch in first.to_uppercase() {
                out.push(ch);
            }
            out.push_str(chars.as_str());
            out
        }
    }
}

/// Extracts the first matching parameter from an `application/x-www-form-urlencoded` body.
fn extract_form_param(body: &[u8], target_key: &str) -> Result<Option<String>, String> {
    if body.is_empty() {
        return Ok(None);
    }

    for pair in body.split(|&b| b == b'&') {
        if pair.is_empty() {
            continue;
        }
        let (raw_key, raw_val) = match pair.iter().position(|&b| b == b'=') {
            Some(eq_idx) => (&pair[..eq_idx], &pair[eq_idx + 1..]),
            None => (pair, &[][..]),
        };
        let key = decode_form_component(raw_key)?;
        if key == target_key {
            let val = decode_form_component(raw_val)?;
            return Ok(Some(val));
        }
    }
    Ok(None)
}

fn decode_form_component(input: &[u8]) -> Result<String, String> {
    let mut out = Vec::with_capacity(input.len());
    let mut i = 0;
    while i < input.len() {
        match input[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= input.len() {
                    return Err("Malformed percent-encoding in form payload".to_string());
                }
                let hi = decode_hex_nibble(input[i + 1])
                    .ok_or_else(|| "Malformed percent-encoding in form payload".to_string())?;
                let lo = decode_hex_nibble(input[i + 2])
                    .ok_or_else(|| "Malformed percent-encoding in form payload".to_string())?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| "Invalid UTF-8 in form payload".to_string())
}

fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::common::dynamic_config::FsConfigServiceImpl;
    use crate::common::utils::ThreadStackTrace;
    use crate::proto::domain::{PartitionLocation, PartitionMode, WorkerInfo, WorkerStatus};
    use crate::proto::pb::pb_worker_status;
    use axum::body::Body;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use base64::Engine as _;
    use http::{Method, Request};
    use tempfile::NamedTempFile;
    use tower::ServiceExt;

    use crate::http::auth::{
        AuthenticationError, AuthenticationFilter, BasicPrincipal, HttpAuthenticationFactory,
        PasswdAuthenticationProvider, PasswordCredential, Principal,
    };
    use crate::http::backend::{InMemoryWorkerHttpBackend, UnavailablePeer};

    fn make_backend() -> Arc<InMemoryWorkerHttpBackend> {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.rpc.port", "9091").unwrap();
        conf.set("celeborn.worker.push.port", "9092").unwrap();
        conf.set("celeborn.auth.secret.password", "super-secret-value")
            .unwrap();
        let worker_info = WorkerInfo::new("127.0.0.1", 9091, 9092, 9093, 9094);
        Arc::new(InMemoryWorkerHttpBackend::new(conf, worker_info))
    }

    async fn send_request(router: &Router, req: Request<Body>) -> (StatusCode, String, String) {
        let resp = router.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8(bytes.to_vec()).unwrap();
        (status, content_type, body)
    }

    fn get_req(uri: &str) -> Request<Body> {
        Request::builder()
            .method(Method::GET)
            .uri(uri)
            .body(Body::empty())
            .unwrap()
    }

    fn make_dynamic_config_service() -> (NamedTempFile, Arc<dyn ConfigService>) {
        let file = NamedTempFile::new().unwrap();
        let yaml = r#"
- level: SYSTEM
  config:
    celeborn.quota.cluster.diskBytesWritten: 100g
    celeborn.quota.tenant.diskFileCount: "500"
- tenantId: tenant_b
  level: TENANT
  config:
    celeborn.quota.tenant.diskBytesWritten: 20g
  users:
    - name: bob
      config:
        celeborn.quota.user.diskBytesWritten: 5g
- tenantId: tenant_a
  level: TENANT
  config:
    celeborn.quota.tenant.diskBytesWritten: 10g
  users:
    - name: alice
      config:
        celeborn.quota.user.diskBytesWritten: 2g
"#;
        std::fs::write(file.path(), yaml).unwrap();

        let conf = CelebornConf::new();
        conf.set("celeborn.dynamicConfig.store.backend", "FS")
            .unwrap();
        conf.set(
            "celeborn.dynamicConfig.store.fs.path",
            file.path().to_str().unwrap(),
        )
        .unwrap();
        conf.set("celeborn.dynamicConfig.refresh.interval", "1h")
            .unwrap();

        let service: Arc<dyn ConfigService> = Arc::new(FsConfigServiceImpl::new(conf).unwrap());
        (file, service)
    }

    #[test]
    fn normalize_param_trims_and_handles_none() {
        assert_eq!(normalize_param(None), "");
        assert_eq!(normalize_param(Some("")), "");
        assert_eq!(normalize_param(Some("   \t\n ")), "");
        assert_eq!(normalize_param(Some("  SYSTEM  ")), "SYSTEM");
    }

    #[tokio::test]
    async fn rest_error_formats_json_message() {
        let resp = RestError::bad_request("invalid param").into_response();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: RestErrorBody = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            parsed,
            RestErrorBody {
                message: "invalid param".to_string()
            }
        );

        let err500 = RestError::internal("boom").into_response();
        assert_eq!(err500.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn ping_returns_plain_text_pong() {
        let backend = make_backend();
        let router = legacy_router(backend);

        let (status, ct, body) = send_request(&router, get_req("/ping")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ct, "text/plain; charset=utf-8");
        assert_eq!(body, "pong");
    }

    #[tokio::test]
    async fn conf_returns_sorted_padded_and_redacted_entries() {
        let backend = make_backend();
        let router = legacy_router(backend);

        let (status, ct, body) = send_request(&router, get_req("/conf")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ct, "text/plain; charset=utf-8");

        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(
            lines[0],
            "=========================== Configuration ============================"
        );
        // Secret must be redacted and never leaked.
        assert!(!body.contains("super-secret-value"));
        assert!(body.contains("celeborn.auth.secret.password"));
        assert!(body.contains("*********(redacted)"));

        // Keys must be sorted alphabetically and aligned to maxKeyLength + 10.
        let max_len = "celeborn.auth.secret.password".len();
        let expected_first = format!(
            "{}*********(redacted)",
            pad_right("celeborn.auth.secret.password", max_len + 10)
        );
        let expected_second = format!(
            "{}9092",
            pad_right("celeborn.worker.push.port", max_len + 10)
        );
        let expected_third = format!(
            "{}9091",
            pad_right("celeborn.worker.rpc.port", max_len + 10)
        );
        assert_eq!(lines[1], expected_first);
        assert_eq!(lines[2], expected_second);
        assert_eq!(lines[3], expected_third);
    }

    #[tokio::test]
    async fn conf_handles_empty_configuration() {
        let conf = CelebornConf::new();
        let worker_info = WorkerInfo::new("127.0.0.1", 9091, 9092, 9093, 9094);
        let backend = Arc::new(InMemoryWorkerHttpBackend::new(conf, worker_info));
        let router = legacy_router(backend);

        let (status, _, body) = send_request(&router, get_req("/conf")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            "=========================== Configuration ============================\n"
        );
    }

    #[tokio::test]
    async fn list_dynamic_configs_when_disabled_returns_notice() {
        let backend = make_backend();
        let router = legacy_router(backend);

        let (status, ct, body) = send_request(&router, get_req("/listDynamicConfigs")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ct, "text/plain; charset=utf-8");
        assert_eq!(
            body,
            "Dynamic configuration is disabled. Please check whether to config `celeborn.dynamicConfig.store.backend`."
        );
    }

    #[tokio::test]
    async fn list_dynamic_configs_supports_all_levels_and_filters() {
        let (_tmp, config_service) = make_dynamic_config_service();
        let backend = make_backend();
        backend.set_config_service(Some(Arc::clone(&config_service)));
        let router = legacy_router(backend);

        // No level -> all three levels (SYSTEM, TENANT, TENANT_USER).
        let (status, _, all_body) = send_request(&router, get_req("/listDynamicConfigs")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(all_body.starts_with(
            "=========================== Dynamic Configuration ============================\n"
        ));
        assert!(all_body
            .contains("=========================== Level: SYSTEM ============================"));
        assert!(all_body
            .contains("=========================== Level: TENANT ============================"));
        assert!(all_body.contains(
            "=========================== Level: TENANT_USER ============================"
        ));
        assert!(all_body.contains("celeborn.quota.cluster.diskBytesWritten"));
        assert!(all_body.contains("Tenant: tenant_a"));
        assert!(all_body.contains("Tenant: tenant_b"));
        assert!(all_body.contains("Tenant: tenant_a, Name: alice"));
        assert!(all_body.contains("Tenant: tenant_b, Name: bob"));
        // tenant_a must appear before tenant_b (sorted by tenantId).
        let pos_a = all_body.find("Tenant: tenant_a ").unwrap();
        let pos_b = all_body.find("Tenant: tenant_b ").unwrap();
        assert!(pos_a < pos_b);

        // Case-insensitive + whitespace-trimmed level=system.
        let (status, _, sys_body) =
            send_request(&router, get_req("/listDynamicConfigs?level=%20system%20")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(sys_body.contains("Level: system"));
        assert!(sys_body.contains("celeborn.quota.cluster.diskBytesWritten"));
        assert!(!sys_body.contains("Tenant: tenant_a"));

        // Filtered TENANT.
        let (status, _, tenant_body) = send_request(
            &router,
            get_req("/listDynamicConfigs?level=TENANT&tenant=%20tenant_a%20"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(tenant_body.contains("Tenant: tenant_a"));
        assert!(!tenant_body.contains("Tenant: tenant_b"));

        // Missing TENANT does not panic and returns level header cleanly.
        let (status, _, missing_tenant) = send_request(
            &router,
            get_req("/listDynamicConfigs?level=TENANT&tenant=does_not_exist"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            missing_tenant,
            "=========================== Dynamic Configuration ============================\n\
             =========================== Level: TENANT ============================\n"
        );

        // Filtered TENANT_USER with both tenant and name.
        let (status, _, user_body) = send_request(
            &router,
            get_req("/listDynamicConfigs?level=TENANT_USER&tenant=tenant_b&name=bob"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(user_body.contains("Tenant: tenant_b, Name: bob"));
        assert!(user_body.contains("celeborn.quota.user.diskBytesWritten"));
        assert!(!user_body.contains("Name: alice"));

        // Partial TENANT_USER (only tenant without name) returns empty section.
        let (status, _, partial_user) = send_request(
            &router,
            get_req("/listDynamicConfigs?level=TENANT_USER&tenant=tenant_b"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(!partial_user.contains("Name: bob"));

        // Unknown level returns level header without panicking.
        let (status, _, unknown_level) =
            send_request(&router, get_req("/listDynamicConfigs?level=INVALID")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            unknown_level,
            "=========================== Dynamic Configuration ============================\n\
             =========================== Level: INVALID ============================\n"
        );

        config_service.shutdown();
    }

    #[tokio::test]
    async fn worker_info_shuffle_applications_and_partitions() {
        let backend = make_backend();
        backend.set_shuffle_keys(vec!["app-1-0".to_string(), "app-2-1".to_string()]);
        backend.set_application_ids(Some(vec!["app-1".to_string(), "app-2".to_string()]));

        let primary_loc = PartitionLocation::new(
            0,
            0,
            "127.0.0.1",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Primary,
        );
        backend
            .partition_location_info()
            .add_primary_partitions("app-1-0", vec![primary_loc]);

        let router = legacy_router(Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>);

        // /workerInfo
        let (status, ct, body) = send_request(&router, get_req("/workerInfo")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ct, "text/plain; charset=utf-8");
        assert!(body.starts_with(
            "====================== WorkerInfo of Worker ===========================\n"
        ));
        assert!(body.contains("127.0.0.1"));
        assert!(body.ends_with('\n'));

        // /shuffle
        let (status, _, body) = send_request(&router, get_req("/shuffle")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            "======================= Shuffle Key List ============================\n\
             app-1-0\n\
             app-2-1\n"
        );

        // /applications
        let (status, _, body) = send_request(&router, get_req("/applications")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            "================= LifecycleManager Application List ======================\n\
             app-1\n\
             app-2\n"
        );

        // /listPartitionLocationInfo
        let (status, _, body) = send_request(&router, get_req("/listPartitionLocationInfo")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.starts_with(
            "==================== Partition Location Info =========================\n"
        ));
        assert!(body.contains("app-1-0"));
        assert!(body.ends_with('\n'));
    }

    #[tokio::test]
    async fn thread_dump_formats_header_and_stack_traces() {
        let backend = make_backend();
        backend.set_thread_dump(Some(vec![ThreadStackTrace {
            thread_id: 42,
            thread_name: "worker-main".to_string(),
            thread_state: "RUNNABLE".to_string(),
            stack_trace: vec!["celeborn::worker::run".to_string()],
            blocked_by_thread_id: None,
            blocked_by_lock: String::new(),
            holding_locks: Vec::new(),
            synchronizers: Vec::new(),
            monitors: Vec::new(),
            lock_name: None,
            lock_owner_name: None,
            suspended: false,
            in_native: false,
        }]));
        let router = legacy_router(backend);

        let (status, ct, body) = send_request(&router, get_req("/threadDump")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ct, "text/plain; charset=utf-8");
        assert!(body.starts_with(
            "========================= Worker ThreadDump ==========================\n"
        ));
        assert!(body.contains("\"worker-main\" Id=42 RUNNABLE"));
        assert!(body.contains("celeborn::worker::run"));
        assert!(body.ends_with('\n'));
    }

    #[tokio::test]
    async fn unavailable_peers_pads_unique_id_and_formats_timestamp() {
        let backend = make_backend();
        let peer1 = WorkerInfo::new("10.0.0.2", 9091, 9092, 9093, 9094);
        let peer2 = WorkerInfo::new(
            "very-long-worker-hostname-exceeding-fifty-characters.example.internal",
            9091,
            9092,
            9093,
            9094,
        );
        let ts1 = 1_700_000_000_000_i64;
        let ts2 = 1_700_000_060_000_i64;
        backend.set_unavailable_peers(vec![
            UnavailablePeer::new(peer1.clone(), ts1),
            UnavailablePeer::new(peer2.clone(), ts2),
        ]);
        let router = legacy_router(backend);

        let (status, ct, body) = send_request(&router, get_req("/unavailablePeers")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ct, "text/plain; charset=utf-8");

        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(
            lines[0],
            "==================== Unavailable Peers of Worker ====================="
        );
        assert_eq!(
            lines[1],
            format!(
                "{}{}",
                pad_right(&peer1.to_unique_id(), 50),
                Utils::format_timestamp(ts1)
            )
        );
        assert_eq!(
            lines[2],
            format!("{}{}", peer2.to_unique_id(), Utils::format_timestamp(ts2))
        );
    }

    #[tokio::test]
    async fn worker_lifecycle_boolean_routes_reflect_live_state() {
        let backend = make_backend();
        let router = legacy_router(Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>);

        let (s1, _, b1) = send_request(&router, get_req("/isRegistered")).await;
        let (s2, _, b2) = send_request(&router, get_req("/isShutdown")).await;
        let (s3, _, b3) = send_request(&router, get_req("/isDecommissioning")).await;
        assert_eq!(
            (s1, s2, s3),
            (StatusCode::OK, StatusCode::OK, StatusCode::OK)
        );
        assert_eq!(
            b1,
            "========================= Worker Registered ==========================\nfalse\n"
        );
        assert_eq!(
            b2,
            "========================= Worker Shutdown ==========================\nfalse\n"
        );
        assert_eq!(
            b3,
            "========================= Worker Decommission ==========================\nfalse\n"
        );

        backend.set_registered(true);
        backend.set_shutdown(true);
        backend.set_worker_status(WorkerStatus::from_state(
            pb_worker_status::State::InDecommission,
            1_000,
        ));

        let (_, _, b1) = send_request(&router, get_req("/isRegistered")).await;
        let (_, _, b2) = send_request(&router, get_req("/isShutdown")).await;
        let (_, _, b3) = send_request(&router, get_req("/isDecommissioning")).await;
        assert_eq!(
            b1,
            "========================= Worker Registered ==========================\ntrue\n"
        );
        assert_eq!(
            b2,
            "========================= Worker Shutdown ==========================\ntrue\n"
        );
        assert_eq!(
            b3,
            "========================= Worker Decommission ==========================\ntrue\n"
        );
    }

    #[tokio::test]
    async fn post_exit_handles_form_body_empty_body_query_fallback_and_errors() {
        let backend = make_backend();
        let router = legacy_router(Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>);

        // Standard application/x-www-form-urlencoded POST.
        let req = Request::builder()
            .method(Method::POST)
            .uri("/exit")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from("type=%20Decommission%20&extra=ignored"))
            .unwrap();
        let (status, ct, body) = send_request(&router, req).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ct, "text/plain; charset=utf-8");
        assert!(body.contains("Exit worker by Decommission triggered"));

        // Empty body without Content-Type -> passes "".
        let req = Request::builder()
            .method(Method::POST)
            .uri("/exit")
            .body(Body::empty())
            .unwrap();
        let (status, _, body) = send_request(&router, req).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("Exit worker by  triggered"));

        // Query fallback when form body is empty.
        let req = Request::builder()
            .method(Method::POST)
            .uri("/exit?type=Graceful")
            .body(Body::empty())
            .unwrap();
        let (status, _, body) = send_request(&router, req).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("Exit worker by Graceful triggered"));

        // Form body takes precedence over query parameter.
        let req = Request::builder()
            .method(Method::POST)
            .uri("/exit?type=Graceful")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from("type=Immediately"))
            .unwrap();
        let (status, _, body) = send_request(&router, req).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("Exit worker by Immediately triggered"));

        assert_eq!(
            backend.recorded_exit_calls(),
            vec!["Decommission", "", "Graceful", "Immediately"]
        );

        // Malformed percent-encoding -> 400 JSON error.
        let req = Request::builder()
            .method(Method::POST)
            .uri("/exit")
            .body(Body::from("type=%ZZ"))
            .unwrap();
        let (status, ct, body) = send_request(&router, req).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(ct, "application/json");
        let parsed: RestErrorBody = serde_json::from_str(&body).unwrap();
        assert!(parsed.message.contains("percent-encoding"));

        // Oversized body -> 413 JSON error.
        let oversized = vec![b'a'; MAX_EXIT_BODY_BYTES + 1];
        let req = Request::builder()
            .method(Method::POST)
            .uri("/exit")
            .body(Body::from(oversized))
            .unwrap();
        let (status, ct, body) = send_request(&router, req).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(ct, "application/json");
        let parsed: RestErrorBody = serde_json::from_str(&body).unwrap();
        assert!(parsed.message.contains("exceeds maximum size"));

        // GET /exit -> 405 Method Not Allowed.
        let (status, _, _) = send_request(&router, get_req("/exit")).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    }

    struct TestBasicProvider;

    impl PasswdAuthenticationProvider for TestBasicProvider {
        fn authenticate(
            &self,
            credential: &dyn PasswordCredential,
        ) -> Result<Box<dyn Principal>, AuthenticationError> {
            match (credential.username(), credential.password()) {
                ("admin", "admin-pass") | ("viewer", "viewer-pass") => {
                    Ok(Box::new(BasicPrincipal::new(credential.username())))
                }
                _ => Err(AuthenticationError::failed("Invalid credentials")),
            }
        }
    }

    #[tokio::test]
    async fn legacy_routes_compose_with_authentication_filter() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.auth.supportedSchemes", "BASIC")
            .unwrap();
        conf.set(
            "celeborn.worker.http.auth.basic.provider",
            "test.LegacyBasicProvider",
        )
        .unwrap();
        conf.set("celeborn.worker.http.auth.administers", "admin")
            .unwrap();

        let factory = Arc::new(HttpAuthenticationFactory::new());
        factory.register_password_provider_instance(
            "test.LegacyBasicProvider",
            Arc::new(TestBasicProvider),
        );
        let filter = Arc::new(AuthenticationFilter::with_factory(conf, "worker", factory).unwrap());

        let backend = make_backend();
        let router = filter.layer_router(legacy_router(
            Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>
        ));

        // Unauthenticated GET /ping is rejected with 401.
        let (status, _, _) = send_request(&router, get_req("/ping")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        // Viewer can call read-only GET /ping.
        let viewer_auth = format!("Basic {}", BASE64_STANDARD.encode("viewer:viewer-pass"));
        let req = Request::builder()
            .method(Method::GET)
            .uri("/ping")
            .header(header::AUTHORIZATION, &viewer_auth)
            .body(Body::empty())
            .unwrap();
        let (status, _, body) = send_request(&router, req).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "pong");

        // Non-admin viewer cannot call mutative POST /exit -> 403 Forbidden.
        let req = Request::builder()
            .method(Method::POST)
            .uri("/exit")
            .header(header::AUTHORIZATION, &viewer_auth)
            .body(Body::from("type=Graceful"))
            .unwrap();
        let (status, _, _) = send_request(&router, req).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(backend.recorded_exit_calls().is_empty());

        // Admin can call POST /exit -> 200 OK.
        let admin_auth = format!("Basic {}", BASE64_STANDARD.encode("admin:admin-pass"));
        let req = Request::builder()
            .method(Method::POST)
            .uri("/exit")
            .header(header::AUTHORIZATION, &admin_auth)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from("type=Graceful"))
            .unwrap();
        let (status, _, body) = send_request(&router, req).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("Exit worker by Graceful triggered"));
        assert_eq!(backend.recorded_exit_calls(), vec!["Graceful"]);
    }
}
