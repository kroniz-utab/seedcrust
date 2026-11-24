use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crust_config::write_file_atomic;
use crust_mseed::{MseedError, detect_record_len, parse_header};
use crust_plugin_sdk::log_structured;
use crust_slink_proto::glob_match;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::config::{MseedScanDriverConfig, SeedcrustConfig};
use crate::drivers::{Driver, DriverError, DriverFuture, IngestedPacket};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FileKey {
    inode: u64,
    path: PathBuf,
}

#[derive(Debug, Clone)]
struct FileNode {
    offset: u64,
    mtime_secs: i64,
    last_scan_secs: i64,
    idle_counter: u32,
    quiet: bool,
    invalid: bool,
}

/// Native `mseedscan` Driver recursively scanning filesystem directories for miniSEED v2/v3
/// records with inode/offset state persistence.
pub struct MseedScanDriver {
    cfg: MseedScanDriverConfig,
    stop_tx: Option<watch::Sender<bool>>,
    task: Option<JoinHandle<()>>,
}

impl MseedScanDriver {
    pub fn new(cfg: MseedScanDriverConfig) -> Self {
        Self {
            cfg,
            stop_tx: None,
            task: None,
        }
    }
}

impl Driver for MseedScanDriver {
    fn name(&self) -> &str {
        &self.cfg.name
    }

    fn start(
        &mut self,
        tx: mpsc::Sender<IngestedPacket>,
    ) -> DriverFuture<'_, Result<(), DriverError>> {
        Box::pin(async move {
            let (stop_tx, mut stop_rx) = watch::channel(false);
            let cfg = self.cfg.clone();

            let task = tokio::spawn(async move {
                let mut state: HashMap<FileKey, FileNode> = HashMap::new();
                let state_path = (!cfg.state_file.trim().is_empty())
                    .then(|| PathBuf::from(cfg.state_file.trim()));

                if let Some(sp) = &state_path {
                    load_scan_state(sp, &mut state);
                }

                let mut next_new = cfg.next_new;
                let mut last_state_save = unix_now_secs();
                let scan_interval = Duration::from_millis(cfg.scan_interval_ms.max(50));

                loop {
                    if *stop_rx.borrow() {
                        break;
                    }

                    let scan_ts = unix_now_secs();
                    let mut seen_keys = HashSet::new();

                    for root_dir in &cfg.dirs {
                        let root_path = PathBuf::from(root_dir);
                        let mut records = Vec::new();
                        scan_dir_recursive(
                            &root_path,
                            cfg.max_recursion,
                            0,
                            &cfg,
                            scan_ts,
                            next_new,
                            &mut state,
                            &mut seen_keys,
                            &mut records,
                        );
                        for raw_mseed in records {
                            if *stop_rx.borrow() {
                                break;
                            }
                            let pkt = IngestedPacket {
                                raw_mseed,
                                driver_name: cfg.name.clone(),
                            };
                            if tx.send(pkt).await.is_err() {
                                return;
                            }
                        }
                    }

                    state.retain(|k, _| seen_keys.contains(k));
                    next_new = false;

                    if let Some(sp) = &state_path
                        && cfg.state_save_interval_secs > 0
                        && scan_ts.saturating_sub(last_state_save)
                            >= cfg.state_save_interval_secs as i64
                    {
                        save_scan_state(sp, &state);
                        last_state_save = scan_ts;
                    }

                    tokio::select! {
                        _ = tokio::time::sleep(scan_interval) => {}
                        _ = stop_rx.changed() => {
                            if *stop_rx.borrow() {
                                break;
                            }
                        }
                    }
                }

                if let Some(sp) = &state_path {
                    save_scan_state(sp, &state);
                }
            });

            self.stop_tx = Some(stop_tx);
            self.task = Some(task);
            Ok(())
        })
    }

    fn reload(&mut self, config: &SeedcrustConfig) -> DriverFuture<'_, Result<(), DriverError>> {
        let next = config
            .drivers
            .mseedscan
            .iter()
            .find(|c| c.name == self.cfg.name)
            .cloned();
        Box::pin(async move {
            if let Some(cfg) = next {
                self.cfg = cfg;
            }
            Ok(())
        })
    }

    fn stop(&mut self) -> DriverFuture<'_, Result<(), DriverError>> {
        Box::pin(async move {
            if let Some(tx) = self.stop_tx.take() {
                let _ = tx.send(true);
            }
            if let Some(task) = self.task.take() {
                let _ = task.await;
            }
            Ok(())
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_dir_recursive(
    dir: &Path,
    max_depth: usize,
    depth: usize,
    cfg: &MseedScanDriverConfig,
    scan_ts: i64,
    next_new: bool,
    state: &mut HashMap<FileKey, FileNode>,
    seen_keys: &mut HashSet<FileKey>,
    out_records: &mut Vec<Vec<u8>>,
) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<PathBuf> = rd.filter_map(|e| e.ok().map(|ent| ent.path())).collect();
    entries.sort();

    for path in entries {
        // Skip broken symlinks quietly just like mseedscan.c.
        let Ok(meta) = fs::metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            if depth < max_depth {
                scan_dir_recursive(
                    &path,
                    max_depth,
                    depth + 1,
                    cfg,
                    scan_ts,
                    next_new,
                    state,
                    seen_keys,
                    out_records,
                );
            }
            continue;
        }
        if !meta.is_file() {
            continue;
        }

        let file_name = path
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        if !matches_filters(&file_name, &cfg.file_match, &cfg.file_reject) {
            continue;
        }

        let key = FileKey {
            inode: meta.ino(),
            path: path.clone(),
        };
        seen_keys.insert(key.clone());

        let mtime_secs = meta.mtime();
        let file_len = meta.size();
        let node = state.entry(key).or_insert_with(|| FileNode {
            offset: if next_new { file_len } else { 0 },
            mtime_secs,
            last_scan_secs: scan_ts,
            idle_counter: 0,
            quiet: false,
            invalid: false,
        });
        node.last_scan_secs = scan_ts;

        if node.invalid || node.quiet {
            continue;
        }

        if cfg.quiet_secs > 0 && scan_ts.saturating_sub(mtime_secs) >= cfg.quiet_secs as i64 {
            node.quiet = true;
            continue;
        }

        if file_len < node.offset {
            node.offset = 0;
        }

        let modified = mtime_secs != node.mtime_secs || file_len > node.offset;
        if !modified {
            if cfg.idle_secs > 0 && scan_ts.saturating_sub(mtime_secs) >= cfg.idle_secs as i64 {
                if node.idle_counter > 0 {
                    node.idle_counter -= 1;
                    continue;
                }
                node.idle_counter = cfg.idle_delay_scans;
            }
            continue;
        }

        node.idle_counter = 0;
        node.mtime_secs = mtime_secs;

        read_new_records(&path, node, out_records);
    }
}

fn read_new_records(path: &Path, node: &mut FileNode, out_records: &mut Vec<Vec<u8>>) {
    let Ok(mut file) = File::open(path) else {
        return;
    };
    if file.seek(SeekFrom::Start(node.offset)).is_err() {
        return;
    }

    let mut buf = Vec::new();
    if file.read_to_end(&mut buf).is_err() {
        return;
    }

    let mut pos = 0usize;
    while pos < buf.len() {
        let slice = &buf[pos..];
        match detect_record_len(slice) {
            Ok((_ver, reclen)) => {
                if slice.len() < reclen {
                    // Partial record currently being written; retry on next scan.
                    break;
                }
                let rec = &slice[..reclen];
                if parse_header(rec).is_err() {
                    if node.offset == 0 && pos == 0 {
                        node.invalid = true;
                    }
                    break;
                }
                out_records.push(rec.to_vec());
                pos += reclen;
            }
            Err(MseedError::Truncated { .. }) => {
                break;
            }
            Err(MseedError::NotMiniSeed) => {
                if node.offset == 0 && pos == 0 {
                    node.invalid = true;
                    log_structured(
                        "WARN",
                        "seedcrust",
                        &format!("mseedscan skipping non-miniSEED file {}", path.display()),
                    );
                }
                break;
            }
            Err(_) => {
                if node.offset == 0 && pos == 0 {
                    node.invalid = true;
                }
                break;
            }
        }
    }

    node.offset = node.offset.saturating_add(pos as u64);
}

fn matches_filters(name: &str, match_pat: &str, reject_pat: &str) -> bool {
    let m = match_pat.trim();
    if !m.is_empty() && !glob_match(name, m) {
        return false;
    }
    let r = reject_pat.trim();
    r.is_empty() || !glob_match(name, r)
}

fn load_scan_state(path: &Path, state: &mut HashMap<FileKey, FileNode>) {
    let Ok(content) = fs::read_to_string(path) else {
        return;
    };
    let now = unix_now_secs();
    for line in content.lines() {
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() < 5 {
            continue;
        }
        let Ok(inode) = parts[0].parse::<u64>() else {
            continue;
        };
        let Ok(offset) = parts[1].parse::<u64>() else {
            continue;
        };
        let Ok(mtime_secs) = parts[2].parse::<i64>() else {
            continue;
        };
        let invalid = parts[3] == "1";
        let file_path = PathBuf::from(parts[4]);
        state.insert(
            FileKey {
                inode,
                path: file_path,
            },
            FileNode {
                offset,
                mtime_secs,
                last_scan_secs: now,
                idle_counter: 0,
                quiet: false,
                invalid,
            },
        );
    }
}

fn save_scan_state(path: &Path, state: &HashMap<FileKey, FileNode>) {
    let mut lines = String::new();
    for (k, v) in state {
        let inv = if v.invalid { 1 } else { 0 };
        lines.push_str(&format!(
            "{}\t{}\t{}\t{}\t{}\n",
            k.inode,
            v.offset,
            v.mtime_secs,
            inv,
            k.path.display()
        ));
    }
    let _ = write_file_atomic(path, lines.as_bytes());
}

fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
