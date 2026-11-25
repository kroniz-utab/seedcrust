//! `crust-watcher`: CrustComP Plugin replacing SeisComP `slmon` / `slmon2` with a pull-based,
//! versioned `axum` HTTP JSON API, `MmapInventory` coordinate enrichment, `ScopeFilter`
//! enforcement, opt-in Prometheus `/metrics`, and dual SeedLink + `shm://` ingestion.

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod config;
pub mod http;
pub mod ingest;
pub mod latency;
pub mod logging;
pub mod metrics;
pub mod persistence;
pub mod runtime;
pub mod slink_info;
pub mod state;
