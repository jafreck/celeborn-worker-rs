#![forbid(unsafe_code)]

//! Worker HTTP(S) server exposing both OpenAPI v1 JSON API and legacy plain-text routes.

pub mod auth;
pub mod backend;
pub mod legacy_routes;
pub mod server;
pub mod v1_common;
pub mod v1_worker;

pub use auth::{
    authentication_middleware, AnonymousAuthenticationProviderImpl, AuditRecord, AuditSink,
    AuthOutcome, AuthenticationError, AuthenticationFilter, AuthenticationHandler,
    BasicAuthenticationHandler, BasicPrincipal, BearerAuthenticationHandler, Credential,
    DefaultPasswordCredential, DefaultTokenCredential, HttpAuthContext, HttpAuthScheme,
    HttpAuthSchemes, HttpAuthUtils, HttpAuthenticationFactory, PasswdAuthenticationProvider,
    PasswordCredential, PasswordProviderFactory, Principal, RestAuditLogger,
    TokenAuthenticationProvider, TokenCredential, TokenProviderFactory,
    ANONYMOUS_AUTH_PROVIDER_CLASS, AUTHORIZATION_HEADER, BYPASS_DEFAULT_API_PATHS, CLIENT_IP_KEY,
    WWW_AUTHENTICATE_HEADER,
};
pub use backend::{
    InMemoryWorkerHttpBackend, UnavailablePeer, WorkerExitType, WorkerHttpBackend, SERVICE_MASTER,
    SERVICE_WORKER,
};
pub use v1_common::{
    format_roaring_bitmap, ApiError, ApiErrorResponse, ApiUtils, ApplicationsResponse,
    ConfResponse, ConfigData, ContainerInfo, DeleteDynamicConfigRequest, DynamicConfig,
    DynamicConfigLevel, DynamicConfigResponse, HandleResponse, LoggerInfo, LoggerInfos,
    PartitionLocationData, PartitionLocationMode, PartitionLocationStorage, PartitionLocations,
    ShufflePartitionLocations, ShufflePartitionsResponse, ShufflesResponse, ThreadStack,
    ThreadStackResponse, UnAvailablePeersResponse, UpsertDynamicConfigRequest, WorkerData,
    WorkerExitRequest, WorkerId, WorkerInfoResponse, WorkerResourceConsumption,
    WorkerTimestampData, MAX_BITMAP_STRING_LEN,
};
