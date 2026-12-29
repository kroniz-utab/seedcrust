use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crust_mseed::{MseedError, detect_record_len, parse_header};
use crust_plugin_sdk::log_structured;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::config::MseedFifoDriverConfig;
use crate::drivers::{Driver, DriverError, DriverFuture, IngestedPacket};

/// Native `mseedfifo` Driver reading framed miniSEED v2/v3 records from a POSIX named FIFO.
pub struct MseedFifoDriver {
    cfg: MseedFifoDriverConfig,
    stop_flag: Option<Arc<AtomicBool>>,
    task: Option<JoinHandle<()>>,
}

impl Drop for MseedFifoDriver {
    fn drop(&mut self) {
        if let Some(flag) = &self.stop_flag {
            flag.store(true, Ordering::Release);
        }
    }
}

impl MseedFifoDriver {
    pub fn new(cfg: MseedFifoDriverConfig) -> Self {
        Self {
            cfg,
            stop_flag: None,
            task: None,
        }
    }
}

impl Driver for MseedFifoDriver {
    fn name(&self) -> &str {
        &self.cfg.name
    }

    fn start(
        &mut self,
        tx: mpsc::Sender<IngestedPacket>,
    ) -> DriverFuture<'_, Result<(), DriverError>> {
        Box::pin(async move {
            let path = PathBuf::from(self.cfg.fifo_path.trim());
            ensure_fifo(&path, self.cfg.create_fifo)?;

            let stop_flag = Arc::new(AtomicBool::new(false));
            let stop_bg = Arc::clone(&stop_flag);
            let cfg = self.cfg.clone();

            let task = tokio::task::spawn_blocking(move || {
                run_fifo_reader_loop(&path, &cfg, &tx, &stop_bg);
            });

            self.stop_flag = Some(stop_flag);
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
            if let Some(task) = self.task.take() {
                let _ = task.await;
            }
            Ok(())
        })
    }
}

/// Checks the path the way `start` would, without creating anything.
pub(super) fn validate(cfg: &MseedFifoDriverConfig) -> Result<(), DriverError> {
    let path = Path::new(cfg.fifo_path.trim());
    fifo_c_path(path)?;
    match fs::metadata(path) {
        Ok(meta) => check_is_fifo(path, &meta),
        Err(_) => Ok(()),
    }
}

fn check_is_fifo(path: &Path, meta: &fs::Metadata) -> Result<(), DriverError> {
    if meta.file_type().is_fifo() {
        return Ok(());
    }
    Err(DriverError::InvalidConfig(format!(
        "{} exists but is not a FIFO",
        path.display()
    )))
}

fn fifo_c_path(path: &Path) -> Result<CString, DriverError> {
    CString::new(path.as_os_str().as_encoded_bytes())
        .map_err(|_| DriverError::InvalidConfig("FIFO path contains NUL byte".into()))
}

fn ensure_fifo(path: &Path, create_fifo: bool) -> Result<(), DriverError> {
    match fs::metadata(path) {
        Ok(meta) => check_is_fifo(path, &meta),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && create_fifo => {
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent)?;
            }
            let c_path = fifo_c_path(path)?;
            // SAFETY: `c_path` is a valid NUL-terminated path passed to POSIX `mkfifo`.
            let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o644) };
            if rc != 0 {
                return Err(DriverError::Io(std::io::Error::last_os_error()));
            }
            Ok(())
        }
        Err(e) => Err(DriverError::Io(e)),
    }
}

fn open_fifo_nonblocking(path: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
}

fn run_fifo_reader_loop(
    path: &Path,
    cfg: &MseedFifoDriverConfig,
    tx: &mpsc::Sender<IngestedPacket>,
    stop: &AtomicBool,
) {
    let mut buf: Vec<u8> = Vec::with_capacity(8192);
    let mut chunk = [0u8; 4096];

    while !stop.load(Ordering::Acquire) {
        let mut file = match open_fifo_nonblocking(path) {
            Ok(f) => f,
            Err(err) => {
                log_structured(
                    "WARN",
                    "seedcrust",
                    &format!("mseedfifo '{}' open error: {err}", cfg.name),
                );
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }
        };

        let mut had_writer = false;
        loop {
            if stop.load(Ordering::Acquire) {
                return;
            }

            let mut pfd = libc::pollfd {
                fd: file.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: `pfd` points to a valid `pollfd` struct with `nfds = 1`.
            let poll_rc = unsafe { libc::poll(&mut pfd, 1, 50) };
            if poll_rc < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            if poll_rc == 0 {
                continue;
            }

            match file.read(&mut chunk) {
                Ok(0) => {
                    if !had_writer {
                        // Writer has not opened yet or closed immediately; avoid tight loop.
                        std::thread::sleep(Duration::from_millis(25));
                    }
                    if cfg.reopen_on_eof {
                        break;
                    }
                    return;
                }
                Ok(n) => {
                    had_writer = true;
                    buf.extend_from_slice(&chunk[..n]);
                    drain_mseed_frames(&mut buf, &cfg.name, tx);
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
    }
}

fn drain_mseed_frames(buf: &mut Vec<u8>, driver_name: &str, tx: &mpsc::Sender<IngestedPacket>) {
    let mut consumed = 0usize;
    while consumed < buf.len() {
        let slice = &buf[consumed..];
        match detect_record_len(slice) {
            Ok((_ver, reclen)) => {
                if slice.len() < reclen {
                    break;
                }
                let rec = &slice[..reclen];
                if parse_header(rec).is_ok() {
                    let _ = tx.blocking_send(IngestedPacket {
                        raw_mseed: rec.to_vec(),
                        driver_name: driver_name.to_string(),
                    });
                }
                consumed += reclen;
            }
            Err(MseedError::Truncated { .. }) => break,
            Err(_) => {
                // Resynchronize one byte forward on malformed bytes.
                consumed += 1;
            }
        }
    }
    if consumed > 0 {
        buf.drain(..consumed);
    }
}
