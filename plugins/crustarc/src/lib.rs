//! CrustComP Plugin and standalone `slarchive`-compatible waveform archiver.

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod archive;
pub mod cli;
pub mod config;
pub mod daemon;
pub mod error;
pub mod logging;
pub mod retention;
pub mod stream;
