use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crust_config::write_file_atomic;
use crust_mseed::header::MS3_MAX_RECLEN;
use crust_mseed::{MseedError, detect_record_len, parse_header};
use crust_plugin_sdk::log_structured;
use crust_slink_proto::glob_match;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::config::MseedScanDriverConfig;
use crate::drivers::{Driver, DriverError, DriverFuture, IngestedPacket};

const SCAN_CHUNK_BYTES: usize = 256 * 1024;
const MIN_HEADER_TAIL_BYTES: usize = 4096;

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
    stop_flag: Option<Arc<AtomicBool>>,
    stop_tx: Option<watch::Sender<bool>>,
    task: Option<JoinHandle<()>>,
}

impl Drop for MseedScanDriver {
    fn drop(&mut self) {
        if let Some(flag) = &self.stop_flag {
            flag.store(true, Ordering::Release);
        }
    }
}

impl MseedScanDriver {
    pub fn new(cfg: MseedScanDriverConfig) -> Self {
        Self {
            cfg,
            stop_flag: None,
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
            let stop_flag = Arc::new(AtomicBool::new(false));
            let stop_bg = Arc::clone(&stop_flag);
            let (stop_tx, mut stop_rx) = watch::channel(false);
            let cfg = self.cfg.clone();

            let task = tokio::spawn(async move {
                let state_path = (!cfg.state_file.trim().is_empty())
                    .then(|| PathBuf::from(cfg.state_file.trim()));

                let mut state = if let Some(sp) = state_path.clone() {
                    tokio::task::spawn_blocking(move || {
                        let mut map = HashMap::new();
                        load_scan_state(&sp, &mut map);
                        map
                    })
                    .await
                    .unwrap_or_default()
                } else {
                    HashMap::new()
                };

                let mut next_new = cfg.next_new;
                let mut last_state_save = unix_now_secs();
                let scan_interval = Duration::from_millis(cfg.scan_interval_ms.max(50));

                loop {
                    if *stop_rx.borrow() || stop_bg.load(Ordering::Acquire) {
                        break;
                    }

                    let scan_ts = unix_now_secs();
                    let scan_cfg = cfg.clone();
                    let scan_tx = tx.clone();
                    let scan_stop = Arc::clone(&stop_bg);
                    let scan_state_path = state_path.clone();
                    let mut scan_state = std::mem::take(&mut state);

                    let scan_res = tokio::task::spawn_blocking(move || {
                        let mut seen_keys = HashSet::new();
                        let mut keep_running = true;
                        for root_dir in &scan_cfg.dirs {
                            if !scan_dir_recursive(
                                Path::new(root_dir),
                                scan_cfg.max_recursion,
                                0,
                                &scan_cfg,
                                scan_ts,
                                next_new,
                                &mut scan_state,
                                &mut seen_keys,
                                &scan_tx,
                                &scan_stop,
                            ) {
                                keep_running = false;
                                break;
                            }
                        }
                        if keep_running {
                            scan_state.retain(|k, _| seen_keys.contains(k));
                            if let Some(sp) = &scan_state_path
                                && scan_cfg.state_save_interval_secs > 0
                                && scan_ts.saturating_sub(last_state_save)
                                    >= scan_cfg.state_save_interval_secs as i64
                            {
                                save_scan_state(sp, &scan_state);
                                last_state_save = scan_ts;
                            }
                        }
                        (scan_state, last_state_save, keep_running)
                    })
                    .await;

                    match scan_res {
                        Ok((next_state, saved_ts, keep_running)) => {
                            state = next_state;
                            last_state_save = saved_ts;
                            if !keep_running {
                                break;
                            }
                        }
                        Err(_) => return,
                    }

                    next_new = false;

                    tokio::select! {
                        _ = tokio::time::sleep(scan_interval) => {}
                        _ = stop_rx.changed() => {
                            if *stop_rx.borrow() {
                                break;
                            }
                        }
                    }
                }

                if let Some(sp) = state_path {
                    let _ = tokio::task::spawn_blocking(move || save_scan_state(&sp, &state)).await;
                }
            });

            self.stop_flag = Some(stop_flag);
            self.stop_tx = Some(stop_tx);
            self.task = Some(task);
            Ok(())
        })
    }

    fn is_running(&self) -> bool {
        self.task.as_ref().is_some_and(|t| !t.is_finished())
    }

    fn stop(&mut self) -> DriverFuture<'_, Result<(), DriverError>> {
        Box::pin(async move {
            if let Some(flag) = self.stop_flag.take() {
                flag.store(true, Ordering::Release);
            }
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
    tx: &mpsc::Sender<IngestedPacket>,
    stop: &AtomicBool,
) -> bool {
    if stop.load(Ordering::Acquire) {
        return false;
    }
    let Ok(rd) = fs::read_dir(dir) else {
        return true;
    };
    let mut entries: Vec<PathBuf> = rd.filter_map(|e| e.ok().map(|ent| ent.path())).collect();
    entries.sort();

    for path in entries {
        if stop.load(Ordering::Acquire) {
            return false;
        }
        // Skip broken symlinks quietly just like mseedscan.c.
        let Ok(meta) = fs::metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            if depth < max_depth
                && !scan_dir_recursive(
                    &path,
                    max_depth,
                    depth + 1,
                    cfg,
                    scan_ts,
                    next_new,
                    state,
                    seen_keys,
                    tx,
                    stop,
                )
            {
                return false;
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

        if !read_new_records(&path, node, &cfg.name, tx, stop) {
            return false;
        }
    }
    true
}

fn read_new_records(
    path: &Path,
    node: &mut FileNode,
    driver_name: &str,
    tx: &mpsc::Sender<IngestedPacket>,
    stop: &AtomicBool,
) -> bool {
    let Ok(mut file) = File::open(path) else {
        return true;
    };
    if file.seek(SeekFrom::Start(node.offset)).is_err() {
        return true;
    }

    let mut chunk = vec![0u8; SCAN_CHUNK_BYTES];
    let mut buf = Vec::with_capacity(SCAN_CHUNK_BYTES);
    let mut target_len = SCAN_CHUNK_BYTES;
    let mut eof = false;
    let mut total_consumed = 0u64;
    let mut channel_open = true;

    loop {
        if stop.load(Ordering::Acquire) {
            channel_open = false;
            break;
        }

        while !eof && buf.len() < target_len {
            match file.read(&mut chunk) {
                Ok(0) => {
                    eof = true;
                    break;
                }
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    eof = true;
                    break;
                }
            }
        }

        if buf.is_empty() {
            break;
        }

        let mut pos = 0usize;
        let mut need_more = false;
        let mut desired_len: Option<usize> = None;
        let mut fatal = false;

        while pos < buf.len() {
            if stop.load(Ordering::Acquire) {
                channel_open = false;
                fatal = true;
                break;
            }
            let slice = &buf[pos..];
            // Wait for the next chunk before inspecting short trailing slices so split v2
            // blockette chains are never misclassified as non-miniSEED.
            if !eof && slice.len() < MIN_HEADER_TAIL_BYTES {
                need_more = true;
                break;
            }

            match detect_record_len(slice) {
                Ok((_ver, reclen)) => {
                    if reclen > MS3_MAX_RECLEN {
                        if node.offset == 0 && total_consumed == 0 {
                            node.invalid = true;
                        }
                        fatal = true;
                        break;
                    }
                    if slice.len() < reclen {
                        desired_len = Some(reclen);
                        need_more = true;
                        break;
                    }
                    let rec = &slice[..reclen];
                    if parse_header(rec).is_err() {
                        if node.offset == 0 && total_consumed == 0 {
                            node.invalid = true;
                        }
                        fatal = true;
                        break;
                    }
                    if tx
                        .blocking_send(IngestedPacket {
                            raw_mseed: rec.to_vec(),
                            driver_name: driver_name.to_string(),
                        })
                        .is_err()
                    {
                        channel_open = false;
                        fatal = true;
                        break;
                    }
                    pos += reclen;
                    total_consumed = total_consumed.saturating_add(reclen as u64);
                }
                Err(MseedError::Truncated { .. }) => {
                    if slice.len() >= MS3_MAX_RECLEN {
                        if node.offset == 0 && total_consumed == 0 {
                            node.invalid = true;
                        }
                        fatal = true;
                        break;
                    }
                    desired_len = Some(
                        slice
                            .len()
                            .saturating_add(SCAN_CHUNK_BYTES)
                            .min(MS3_MAX_RECLEN),
                    );
                    need_more = true;
                    break;
                }
                Err(MseedError::NotMiniSeed) => {
                    if node.offset == 0 && total_consumed == 0 {
                        node.invalid = true;
                        log_structured(
                            "WARN",
                            "seedcrust",
                            &format!("mseedscan skipping non-miniSEED file {}", path.display()),
                        );
                    }
                    fatal = true;
                    break;
                }
                Err(_) => {
                    if node.offset == 0 && total_consumed == 0 {
                        node.invalid = true;
                    }
                    fatal = true;
                    break;
                }
            }
        }

        if pos > 0 {
            buf.drain(..pos);
        }

        if fatal || (eof && (buf.is_empty() || need_more)) {
            break;
        }

        target_len = desired_len
            .unwrap_or(SCAN_CHUNK_BYTES)
            .max(SCAN_CHUNK_BYTES);
    }

    node.offset = node.offset.saturating_add(total_consumed);
    channel_open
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
