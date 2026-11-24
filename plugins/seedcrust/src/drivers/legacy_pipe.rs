use std::fs::File;
use std::io::Read;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crust_mseed::parse_header;
use crust_plugin_sdk::log_structured;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::config::{LegacyPipeDriverConfig, SeedcrustConfig};
use crate::drivers::{Driver, DriverError, DriverFuture, IngestedPacket};

/// SeisComP `PLUGIN_FD` file descriptor (`reference/seedlink/libs/plugin/plugin.h`).
pub const PLUGIN_FD: libc::c_int = 63;
/// Exact LP64 `sizeof(struct PluginPacketHeader)` on Linux `x86_64`.
pub const PLUGIN_HEADER_SIZE: usize = 60;
pub const PLUGIN_MAX_DATA_BYTES: usize = 4000;

/// SeisComP `enum PluginPacketType` wire tags (`plugin.h`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum PluginPacketType {
    RawDataTime = 8,
    RawData = 9,
    RawDataGap = 10,
    RawDataFlush = 11,
    Log = 12,
    Mseed = 13,
}

impl PluginPacketType {
    pub fn from_i32(v: i32) -> Option<Self> {
        match v {
            8 => Some(Self::RawDataTime),
            9 => Some(Self::RawData),
            10 => Some(Self::RawDataGap),
            11 => Some(Self::RawDataFlush),
            12 => Some(Self::Log),
            13 => Some(Self::Mseed),
            _ => None,
        }
    }
}

/// Clean-room 60-byte LP64 representation of SeisComP's `struct PluginPacketHeader`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginPacketHeader {
    pub packtype: i32,
    pub station: String,
    pub channel: String,
    pub year: i32,
    pub yday: i32,
    pub hour: i32,
    pub minute: i32,
    pub second: i32,
    pub usec: i32,
    pub usec_correction: i32,
    pub timing_quality: i32,
    pub data_size: i32,
}

impl PluginPacketHeader {
    /// Decode one 60-byte LP64 wire header.
    pub fn decode(bytes: &[u8; PLUGIN_HEADER_SIZE]) -> Self {
        let packtype = read_i32_ne(bytes, 0);
        let station = decode_c_field(&bytes[4..14]);
        let channel = decode_c_field(&bytes[14..24]);
        let year = read_i32_ne(bytes, 24);
        let yday = read_i32_ne(bytes, 28);
        let hour = read_i32_ne(bytes, 32);
        let minute = read_i32_ne(bytes, 36);
        let second = read_i32_ne(bytes, 40);
        let usec = read_i32_ne(bytes, 44);
        let usec_correction = read_i32_ne(bytes, 48);
        let timing_quality = read_i32_ne(bytes, 52);
        let data_size = read_i32_ne(bytes, 56);
        Self {
            packtype,
            station,
            channel,
            year,
            yday,
            hour,
            minute,
            second,
            usec,
            usec_correction,
            timing_quality,
            data_size,
        }
    }

    /// Encode into the exact 60-byte LP64 wire header.
    pub fn encode(&self) -> [u8; PLUGIN_HEADER_SIZE] {
        let mut out = [0u8; PLUGIN_HEADER_SIZE];
        out[0..4].copy_from_slice(&self.packtype.to_ne_bytes());
        encode_c_field(&mut out[4..14], &self.station);
        encode_c_field(&mut out[14..24], &self.channel);
        out[24..28].copy_from_slice(&self.year.to_ne_bytes());
        out[28..32].copy_from_slice(&self.yday.to_ne_bytes());
        out[32..36].copy_from_slice(&self.hour.to_ne_bytes());
        out[36..40].copy_from_slice(&self.minute.to_ne_bytes());
        out[40..44].copy_from_slice(&self.second.to_ne_bytes());
        out[44..48].copy_from_slice(&self.usec.to_ne_bytes());
        out[48..52].copy_from_slice(&self.usec_correction.to_ne_bytes());
        out[52..56].copy_from_slice(&self.timing_quality.to_ne_bytes());
        out[56..60].copy_from_slice(&self.data_size.to_ne_bytes());
        out
    }

    /// Expected wire payload length in bytes following this header (`seedlink.cc`).
    pub fn payload_byte_len(&self) -> Result<usize, String> {
        let ptype = PluginPacketType::from_i32(self.packtype)
            .ok_or_else(|| format!("unknown fd 63 packet type {}", self.packtype))?;
        let raw_bytes = match ptype {
            PluginPacketType::RawDataTime | PluginPacketType::RawData => {
                if self.data_size < 0 {
                    return Err(format!("negative raw data_size {}", self.data_size));
                }
                (self.data_size as usize).saturating_mul(4)
            }
            PluginPacketType::Log | PluginPacketType::Mseed => {
                if self.data_size < 0 {
                    return Err(format!("negative packet data_size {}", self.data_size));
                }
                self.data_size as usize
            }
            PluginPacketType::RawDataGap | PluginPacketType::RawDataFlush => 0,
        };
        if raw_bytes > PLUGIN_MAX_DATA_BYTES {
            return Err(format!(
                "fd 63 payload {raw_bytes} exceeds PLUGIN_MAX_DATA_BYTES ({PLUGIN_MAX_DATA_BYTES})"
            ));
        }
        Ok(raw_bytes)
    }
}

/// Decoded `fd 63` wire message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LegacyPipeFrame {
    Mseed {
        header: PluginPacketHeader,
        record: Vec<u8>,
    },
    Log {
        header: PluginPacketHeader,
        message: String,
    },
    UnsupportedRaw {
        packtype: i32,
        station: String,
        channel: String,
        payload_bytes: usize,
    },
}

/// Read one complete [`LegacyPipeFrame`] from any `Read` stream (pipe or byte slice).
pub fn read_legacy_pipe_frame<R: Read>(reader: &mut R) -> Result<Option<LegacyPipeFrame>, String> {
    let mut hdr_buf = [0u8; PLUGIN_HEADER_SIZE];
    match read_exact_or_eof(reader, &mut hdr_buf) {
        Ok(false) => return Ok(None),
        Ok(true) => {}
        Err(err) => return Err(format!("header read error: {err}")),
    }

    let header = PluginPacketHeader::decode(&hdr_buf);
    let payload_len = header.payload_byte_len()?;
    let mut payload = vec![0u8; payload_len];
    if payload_len > 0 {
        reader
            .read_exact(&mut payload)
            .map_err(|e| format!("payload read error: {e}"))?;
    }

    decode_legacy_frame_with_payload(header, payload).map(Some)
}

fn decode_legacy_frame_with_payload(
    header: PluginPacketHeader,
    payload: Vec<u8>,
) -> Result<LegacyPipeFrame, String> {
    let payload_len = payload.len();
    match PluginPacketType::from_i32(header.packtype) {
        Some(PluginPacketType::Mseed) => Ok(LegacyPipeFrame::Mseed {
            header,
            record: payload,
        }),
        Some(PluginPacketType::Log) => {
            let msg = String::from_utf8_lossy(&payload)
                .trim_end_matches(['\r', '\n', '\0'])
                .to_string();
            Ok(LegacyPipeFrame::Log {
                header,
                message: msg,
            })
        }
        Some(
            PluginPacketType::RawDataTime
            | PluginPacketType::RawData
            | PluginPacketType::RawDataGap
            | PluginPacketType::RawDataFlush,
        ) => Ok(LegacyPipeFrame::UnsupportedRaw {
            packtype: header.packtype,
            station: header.station,
            channel: header.channel,
            payload_bytes: payload_len,
        }),
        None => Err(format!("unknown fd 63 packet type {}", header.packtype)),
    }
}

/// Opt-in `fd 63` Legacy Shim Driver spawning external SeisComP-compatible miniSEED plugins.
pub struct LegacyPipeDriver {
    cfg: LegacyPipeDriverConfig,
    stop_flag: Option<Arc<AtomicBool>>,
    task: Option<JoinHandle<()>>,
}

impl Drop for LegacyPipeDriver {
    fn drop(&mut self) {
        if let Some(flag) = &self.stop_flag {
            flag.store(true, Ordering::Release);
        }
    }
}

impl LegacyPipeDriver {
    pub fn new(cfg: LegacyPipeDriverConfig) -> Self {
        Self {
            cfg,
            stop_flag: None,
            task: None,
        }
    }
}

impl Driver for LegacyPipeDriver {
    fn name(&self) -> &str {
        &self.cfg.name
    }

    fn start(
        &mut self,
        tx: mpsc::Sender<IngestedPacket>,
    ) -> DriverFuture<'_, Result<(), DriverError>> {
        Box::pin(async move {
            if !self.cfg.enabled {
                return Ok(());
            }
            let stop_flag = Arc::new(AtomicBool::new(false));
            let stop_bg = Arc::clone(&stop_flag);
            let cfg = self.cfg.clone();

            let task = tokio::task::spawn_blocking(move || {
                run_legacy_pipe_loop(&cfg, &tx, &stop_bg);
            });

            self.stop_flag = Some(stop_flag);
            self.task = Some(task);
            Ok(())
        })
    }

    fn reload(&mut self, config: &SeedcrustConfig) -> DriverFuture<'_, Result<(), DriverError>> {
        let next = config
            .drivers
            .legacy_pipe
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

fn run_legacy_pipe_loop(
    cfg: &LegacyPipeDriverConfig,
    tx: &mpsc::Sender<IngestedPacket>,
    stop: &AtomicBool,
) {
    while !stop.load(Ordering::Acquire) {
        let (mut child, mut pipe_read) = match spawn_child_with_fd63(cfg) {
            Ok(pair) => pair,
            Err(err) => {
                log_structured(
                    "ERROR",
                    "seedcrust",
                    &format!("legacy_pipe '{}' failed to spawn: {err}", cfg.name),
                );
                sleep_interruptible(Duration::from_millis(cfg.restart_delay_ms.max(100)), stop);
                continue;
            }
        };

        // Drain pipe frames on this thread while polling for `stop` so blocking children terminate promptly.
        loop {
            if stop.load(Ordering::Acquire) {
                terminate_child(&mut child, Duration::from_millis(cfg.shutdown_timeout_ms));
                return;
            }

            match read_pipe_frame_interruptible(&mut pipe_read, stop) {
                Ok(Some(LegacyPipeFrame::Mseed { header: _, record })) => {
                    if parse_header(&record).is_ok() {
                        if tx
                            .blocking_send(IngestedPacket {
                                raw_mseed: record,
                                driver_name: cfg.name.clone(),
                            })
                            .is_err()
                        {
                            terminate_child(
                                &mut child,
                                Duration::from_millis(cfg.shutdown_timeout_ms),
                            );
                            return;
                        }
                    } else {
                        log_structured(
                            "WARN",
                            "seedcrust",
                            &format!("legacy_pipe '{}' dropped invalid miniSEED packet", cfg.name),
                        );
                    }
                }
                Ok(Some(LegacyPipeFrame::Log { header, message })) => {
                    log_structured(
                        "INFO",
                        "seedcrust",
                        &format!("[legacy_pipe:{}:{}] {message}", cfg.name, header.station),
                    );
                }
                Ok(Some(LegacyPipeFrame::UnsupportedRaw {
                    packtype,
                    station,
                    channel,
                    ..
                })) => {
                    log_structured(
                        "WARN",
                        "seedcrust",
                        &format!(
                            "legacy_pipe '{}' rejected unsupported PluginRawData* packet (type={packtype}, station={station}, channel={channel}) in v0.1",
                            cfg.name
                        ),
                    );
                }
                Ok(None) => break,
                Err(err) => {
                    log_structured(
                        "WARN",
                        "seedcrust",
                        &format!("legacy_pipe '{}' read error: {err}", cfg.name),
                    );
                    break;
                }
            }
        }

        terminate_child(&mut child, Duration::from_millis(cfg.shutdown_timeout_ms));
        if stop.load(Ordering::Acquire) {
            return;
        }
        sleep_interruptible(Duration::from_millis(cfg.restart_delay_ms.max(100)), stop);
    }
}

fn spawn_child_with_fd63(cfg: &LegacyPipeDriverConfig) -> std::io::Result<(Child, File)> {
    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `fds` is a valid 2-element array passed to `pipe2`.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let read_fd = fds[0];
    let write_fd = fds[1];

    let mut cmd = Command::new(&cfg.command);
    cmd.args(&cfg.args);
    if cfg.append_plugin_name {
        cmd.arg(&cfg.name);
    }
    cmd.stdin(Stdio::null());
    cmd.stdout(Stdio::inherit());
    cmd.stderr(Stdio::inherit());

    // SAFETY: `pre_exec` runs between `fork` and `exec` using only async-signal-safe `dup2`
    // and `close` calls to bind the pipe write end onto `PLUGIN_FD` (`63`).
    unsafe {
        cmd.pre_exec(move || {
            if write_fd != PLUGIN_FD {
                if libc::dup2(write_fd, PLUGIN_FD) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                libc::close(write_fd);
            } else {
                // Clear FD_CLOEXEC if `pipe2` happened to return fd 63 directly.
                let flags = libc::fcntl(PLUGIN_FD, libc::F_GETFD);
                if flags >= 0 {
                    libc::fcntl(PLUGIN_FD, libc::F_SETFD, flags & !libc::FD_CLOEXEC);
                }
            }
            libc::close(read_fd);
            Ok(())
        });
    }

    let spawn_res = cmd.spawn();
    // SAFETY: Parent always closes its copy of `write_fd` so child EOF propagates cleanly.
    unsafe {
        libc::close(write_fd);
    }
    match spawn_res {
        Ok(child) => {
            // SAFETY: `read_fd` is a valid owned pipe fd not shared with anyone else.
            let pipe_read = unsafe { File::from_raw_fd(read_fd) };
            Ok((child, pipe_read))
        }
        Err(err) => {
            // SAFETY: Close `read_fd` on spawn failure.
            unsafe {
                libc::close(read_fd);
            }
            Err(err)
        }
    }
}

fn terminate_child(child: &mut Child, timeout: Duration) {
    if let Ok(Some(_)) = child.try_wait() {
        return;
    }
    let pid = child.id() as libc::pid_t;
    // SAFETY: `pid` belongs to the live `Child` owned exclusively here.
    unsafe {
        libc::kill(pid, libc::SIGTERM);
    }
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn sleep_interruptible(dur: Duration, stop: &AtomicBool) {
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline && !stop.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn read_pipe_frame_interruptible(
    pipe: &mut File,
    stop: &AtomicBool,
) -> Result<Option<LegacyPipeFrame>, String> {
    let mut hdr_buf = [0u8; PLUGIN_HEADER_SIZE];
    if !read_exact_interruptible(pipe, &mut hdr_buf, stop)
        .map_err(|e| format!("header read error: {e}"))?
    {
        return Ok(None);
    }
    let header = PluginPacketHeader::decode(&hdr_buf);
    let payload_len = header.payload_byte_len()?;
    let mut payload = vec![0u8; payload_len];
    if payload_len > 0
        && !read_exact_interruptible(pipe, &mut payload, stop)
            .map_err(|e| format!("payload read error: {e}"))?
    {
        return Err("unexpected EOF in fd 63 payload".to_string());
    }
    decode_legacy_frame_with_payload(header, payload).map(Some)
}

fn read_exact_interruptible(
    pipe: &mut File,
    buf: &mut [u8],
    stop: &AtomicBool,
) -> std::io::Result<bool> {
    let mut off = 0usize;
    while off < buf.len() {
        if stop.load(Ordering::Acquire) {
            return Ok(false);
        }
        let mut pfd = libc::pollfd {
            fd: pipe.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` is a valid stack `pollfd` with `nfds = 1`.
        let rc = unsafe { libc::poll(&mut pfd, 1, 50) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if rc == 0 {
            continue;
        }
        match pipe.read(&mut buf[off..]) {
            Ok(0) => {
                if off == 0 {
                    return Ok(false);
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated fd 63 frame",
                ));
            }
            Ok(n) => off += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

fn read_exact_or_eof<R: Read>(reader: &mut R, buf: &mut [u8]) -> std::io::Result<bool> {
    let mut off = 0usize;
    while off < buf.len() {
        match reader.read(&mut buf[off..]) {
            Ok(0) => {
                if off == 0 {
                    return Ok(false);
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated fd 63 header",
                ));
            }
            Ok(n) => off += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

fn read_i32_ne(buf: &[u8; PLUGIN_HEADER_SIZE], off: usize) -> i32 {
    i32::from_ne_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

fn decode_c_field(bytes: &[u8]) -> String {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end]).trim().to_string()
}

fn encode_c_field(dst: &mut [u8], val: &str) {
    dst.fill(0);
    let b = val.as_bytes();
    let len = b.len().min(dst.len());
    dst[..len].copy_from_slice(&b[..len]);
}
