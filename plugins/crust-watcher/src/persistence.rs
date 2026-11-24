use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use crust_config::{ConfigError, CrustRoot, write_file_atomic};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const STATE_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum PersistenceError {
    #[error("configuration/atomic write error: {0}")]
    Config(#[from] ConfigError),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

/// Persisted snapshot of `last_data` / `last_feed` state written atomically to `state.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PersistedState {
    pub schema_version: u32,
    pub saved_at_ns: i64,
    #[serde(default)]
    pub stations: Vec<PersistedStation>,
    #[serde(default)]
    pub streams: Vec<PersistedStream>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedStation {
    pub target: String,
    pub network: String,
    pub station: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub group: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedStream {
    pub target: String,
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub data_type: String,
    #[serde(default)]
    pub begin_time_ns: Option<i64>,
    #[serde(default)]
    pub last_data_ns: Option<i64>,
    #[serde(default)]
    pub last_feed_ns: Option<i64>,
}

/// Canonical path `$CRUSTCOMP_ROOT/var/data/crust-watcher/state.json`.
pub fn state_file_path(root: &CrustRoot) -> PathBuf {
    root.var_data_dir().join("crust-watcher").join("state.json")
}

/// Load `state.json` if present. Returns `Ok(None)` when the file does not exist.
pub fn load_state(path: &Path) -> Result<Option<PersistedState>, PersistenceError> {
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(source) if source.kind() == ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(PersistenceError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    let state: PersistedState = serde_json::from_slice(&bytes)?;
    Ok(Some(state))
}

/// Atomically persist `state.json` via temporary file, `fsync`, and `rename`.
pub fn save_state_atomic(path: &Path, state: &PersistedState) -> Result<(), PersistenceError> {
    let bytes = serde_json::to_vec_pretty(state)?;
    write_file_atomic(path, &bytes)?;
    Ok(())
}
