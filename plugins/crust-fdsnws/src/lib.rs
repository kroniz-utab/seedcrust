//! `crust-fdsnws`: CrustComP Plugin serving FDSN Web Services v1.x (`dataselect`, `station`,
//! `event`, `availability`) with strict FDSN Commonalities v1.2 HTTP compliance, dynamically
//! generated ObsPy-hardened WADL and OpenAPI 3.1 descriptors, and independent HTTP/1.1 + HTTP/2
//! TLS listeners.

#![forbid(unsafe_code)]

pub mod auth;
pub mod availability;
pub mod config;
pub mod dataselect;
pub mod error;
pub mod event;
pub mod index;
pub mod openapi;
pub mod request;
pub mod runtime;
pub mod server;
pub mod station;
pub mod ui;
pub mod wadl;
