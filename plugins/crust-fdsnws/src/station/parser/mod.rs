mod response_xml;
mod sc3ml;
mod seed;
mod stationxml;
mod xml_util;

use std::fs;
use std::path::{Path, PathBuf};

use crate::error::current_utc_nstime;
use crate::station::cache::{StationCacheData, StationError, system_time_to_ns};

pub(crate) use xml_util::{
    BaseNodeAttrsRef, derive_channel_source_id, parse_optional_time_ns, push_base_node_attrs,
};
pub use xml_util::{format_iso_trimmed, format_stationxml_time};

/// Maximum permitted raw inventory file size (256 MiB) to guard against OOM on corrupt files.
pub const MAX_INVENTORY_FILE_BYTES: u64 = 256 * 1024 * 1024;

/// Supported native seismic Inventory file formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InventoryFormat {
    StationXml,
    Sc3ml,
    DatalessSeed,
}

impl InventoryFormat {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StationXml => xml_util::FORMAT_STATIONXML,
            Self::Sc3ml => xml_util::FORMAT_SC3ML,
            Self::DatalessSeed => xml_util::FORMAT_SEED,
        }
    }
}

/// Recursively collect inventory files under `dir`, skipping dotfiles, following symlinks to
/// regular files while skipping symlinked directories to prevent symlink loops.
pub fn collect_inventory_files(dir: &Path) -> Result<Vec<PathBuf>, StationError> {
    let mut files = Vec::new();
    if !dir.is_dir() {
        return Ok(files);
    }
    collect_recursive(dir, &mut files)?;
    files.sort();
    Ok(files)
}

fn collect_recursive(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), StationError> {
    let entries = fs::read_dir(dir).map_err(|source| StationError::Io {
        path: dir.to_path_buf(),
        source,
    })?;
    for entry in entries {
        let entry = entry.map_err(|source| StationError::Io {
            path: dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        let sym_meta = fs::symlink_metadata(&path).map_err(|source| StationError::Io {
            path: path.clone(),
            source,
        })?;
        if sym_meta.file_type().is_symlink() {
            if let Ok(target_meta) = fs::metadata(&path)
                && target_meta.is_file()
            {
                out.push(path);
            }
            // Skip symlinked directories and broken/looping symlinks.
            continue;
        }
        if sym_meta.is_dir() {
            collect_recursive(&path, out)?;
        } else if sym_meta.is_file() {
            out.push(path);
        }
    }
    Ok(())
}

/// Auto-detect Inventory format from file contents and optional extension hint.
pub fn detect_format(path: Option<&Path>, bytes: &[u8]) -> Result<InventoryFormat, StationError> {
    let display_path = path.unwrap_or_else(|| Path::new("<memory>"));

    if let Ok(text) = std::str::from_utf8(bytes) {
        let trimmed = text.trim_start_matches('\u{feff}').trim_start();
        if trimmed.starts_with('<') {
            if contains_tag(trimmed, "FDSNStationXML") {
                return Ok(InventoryFormat::StationXml);
            }
            if contains_tag(trimmed, "seiscomp") || contains_tag(trimmed, "Inventory") {
                return Ok(InventoryFormat::Sc3ml);
            }
        }
    }

    if seed::looks_like_seed_volume(bytes) {
        return Ok(InventoryFormat::DatalessSeed);
    }

    if let Some(ext) = path.and_then(|p| p.extension()).and_then(|e| e.to_str()) {
        match ext.to_ascii_lowercase().as_str() {
            "sc3ml" => return Ok(InventoryFormat::Sc3ml),
            "dataless" | "seed" | "dlsv" => return Ok(InventoryFormat::DatalessSeed),
            _ => {}
        }
    }

    Err(StationError::UnknownFormat {
        path: display_path.to_path_buf(),
        reason: "expected FDSN StationXML (<FDSNStationXML>), SeisComP SC3ML (<seiscomp>), or Dataless SEED volume".to_string(),
    })
}

fn contains_tag(xml: &str, tag: &str) -> bool {
    let mut end = xml.len().min(4096);
    while end > 0 && !xml.is_char_boundary(end) {
        end -= 1;
    }
    let prefix = &xml[..end];
    prefix.contains(&format!("<{tag}")) || prefix.contains(&format!(":{tag}"))
}

/// Parse an Inventory payload from raw bytes using current UTC time as fallback update timestamp.
pub fn parse_inventory_bytes(
    path: Option<&Path>,
    bytes: &[u8],
) -> Result<StationCacheData, StationError> {
    let now_ns = current_utc_nstime().as_nanos();
    parse_inventory_bytes_with_mtime(path, bytes, now_ns)
}

/// Read and parse an Inventory file from disk into [`StationCacheData`].
pub fn parse_inventory_file(path: &Path) -> Result<StationCacheData, StationError> {
    let meta = fs::metadata(path).map_err(|source| StationError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if meta.len() > MAX_INVENTORY_FILE_BYTES {
        return Err(StationError::Parse {
            format: "inventory",
            path: path.to_path_buf(),
            reason: format!(
                "file size {} bytes exceeds maximum allowed {} bytes",
                meta.len(),
                MAX_INVENTORY_FILE_BYTES
            ),
        });
    }
    let mtime_ns = meta
        .modified()
        .map(system_time_to_ns)
        .unwrap_or_else(|_| current_utc_nstime().as_nanos());
    let bytes = fs::read(path).map_err(|source| StationError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    parse_inventory_bytes_with_mtime(Some(path), &bytes, mtime_ns)
}

fn parse_inventory_bytes_with_mtime(
    path: Option<&Path>,
    bytes: &[u8],
    file_mtime_ns: i64,
) -> Result<StationCacheData, StationError> {
    let display_path = path.unwrap_or_else(|| Path::new("<memory>"));
    let format = detect_format(path, bytes)?;
    match format {
        InventoryFormat::StationXml => {
            let text = std::str::from_utf8(bytes).map_err(|err| StationError::Parse {
                format: format.as_str(),
                path: display_path.to_path_buf(),
                reason: format!("invalid UTF-8: {err}"),
            })?;
            stationxml::parse_stationxml(text, display_path, file_mtime_ns)
        }
        InventoryFormat::Sc3ml => {
            let text = std::str::from_utf8(bytes).map_err(|err| StationError::Parse {
                format: format.as_str(),
                path: display_path.to_path_buf(),
                reason: format!("invalid UTF-8: {err}"),
            })?;
            sc3ml::parse_sc3ml(text, display_path, file_mtime_ns)
        }
        InventoryFormat::DatalessSeed => {
            seed::parse_dataless_seed(bytes, display_path, file_mtime_ns)
        }
    }
}
