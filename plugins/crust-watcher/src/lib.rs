//! `crust-watcher`: CrustComP Plugin for station latency monitoring, with a pull-based,
//! versioned `axum` HTTP JSON API, `MmapInventory` coordinate enrichment, `ScopeFilter`
//! enforcement, opt-in Prometheus `/metrics`, and dual SeedLink + `shm://` ingestion.

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod config;
pub mod http;
pub mod ingest;
pub mod latency;
#[path = "../../shared/local_seedcrust.rs"]
pub mod local_seedcrust;
pub mod metrics;
pub mod persistence;
pub mod runtime;
pub mod slink_info;
pub mod state;
