#![forbid(unsafe_code)]

//! Worker HTTP(S) server exposing both OpenAPI v1 JSON API and legacy plain-text routes.

pub mod auth;
pub mod backend;
pub mod legacy_routes;
pub mod server;
pub mod v1_common;
pub mod v1_worker;
