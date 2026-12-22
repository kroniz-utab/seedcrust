use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};

use crust_ipc::{IpcError, ShmRingWriter};
use crust_plugin_sdk::log_structured;
use crust_recordstream::{MseedFormatVersion, WaveformEnvelope};
use tokio::sync::watch;

use crate::ringbuffer::{RingBuffer, RingError, RingPacket};

/// Non-blocking SPMC `shm://` waveform publisher wrapping [`crust_ipc::ShmRingWriter`].
pub struct ShmEgress {
    writer: Mutex<ShmRingWriter>,
    /// Lock on `<path>.lock`; the SHM file itself is replaced by rename in `create`, so it can't carry the lock.
    _lock: File,
}

impl ShmEgress {
    pub fn create(
        path: impl AsRef<Path>,
        slot_count: u32,
        slot_data_capacity: u32,
    ) -> Result<Self, IpcError> {
        let path = path.as_ref();
        let mut lock_path = path.as_os_str().to_owned();
        lock_path.push(".lock");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        lock.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => IpcError::Io(std::io::Error::other(format!(
                "shm {} is already locked by another seedcrust process",
                path.display()
            ))),
            TryLockError::Error(err) => IpcError::Io(err),
        })?;
        let writer = ShmRingWriter::create(path, slot_count, slot_data_capacity)?;
        Ok(Self {
            writer: Mutex::new(writer),
            _lock: lock,
        })
    }

    /// Publish one [`RingPacket`] as a [`WaveformEnvelope`] (`TOPIC_WAVEFORM`) with zero
    /// backpressure on slow/stalled readers.
    pub fn publish(&self, pkt: &RingPacket) {
        let format_version = match pkt.mseed_version {
            2 => MseedFormatVersion::V2,
            3 => MseedFormatVersion::V3,
            other => {
                log_structured(
                    "WARN",
                    "seedcrust",
                    &format!("skipping shm publish for unsupported miniSEED version {other}"),
                );
                return;
            }
        };
        let env = WaveformEnvelope {
            source_id: pkt.source_id.clone(),
            sequence: pkt.seq,
            format_version,
            record: pkt.raw.clone(),
        };
        let frame = match env.to_ipc_frame() {
            Ok(f) => f,
            Err(err) => {
                log_structured(
                    "WARN",
                    "seedcrust",
                    &format!("failed to encode WaveformEnvelope seq {}: {err}", pkt.seq),
                );
                return;
            }
        };

        if let Ok(mut guard) = self.writer.lock()
            && let Err(err) = guard.write_frame(&frame)
        {
            log_structured(
                "WARN",
                "seedcrust",
                &format!("shm:// publish error for seq {}: {err}", pkt.seq),
            );
        }
    }
}

/// Shared ingestion hub appending to [`RingBuffer`], publishing to `shm://`, and notifying
/// active SeedLink streaming sessions.
#[derive(Clone)]
pub struct IngestPipeline {
    ring: Arc<RwLock<RingBuffer>>,
    shm: Option<Arc<ShmEgress>>,
    notify_tx: watch::Sender<u64>,
    ingest_lock: Arc<Mutex<()>>,
}

impl IngestPipeline {
    pub fn new(ring: Arc<RwLock<RingBuffer>>, shm: Option<Arc<ShmEgress>>) -> Self {
        let initial_seq = ring.read().ok().and_then(|g| g.newest_seq()).unwrap_or(0);
        let (notify_tx, _) = watch::channel(initial_seq);
        Self {
            ring,
            shm,
            notify_tx,
            ingest_lock: Arc::new(Mutex::new(())),
        }
    }

    pub fn ring(&self) -> &Arc<RwLock<RingBuffer>> {
        &self.ring
    }

    pub fn subscribe_seq(&self) -> watch::Receiver<u64> {
        self.notify_tx.subscribe()
    }

    /// Persist a raw miniSEED record into the Ringbuffer, publish to `shm://` in sequence order,
    /// and wake waiting SeedLink streaming tasks.
    pub fn ingest_record(&self, raw: &[u8]) -> Result<RingPacket, RingError> {
        let _order_guard = self
            .ingest_lock
            .lock()
            .map_err(|_| RingError::InvalidConfig("ingest mutex poisoned".to_string()))?;
        let pkt = {
            let mut guard = self.ring.write().map_err(|_| {
                RingError::InvalidConfig("ringbuffer write lock poisoned".to_string())
            })?;
            guard.append(raw)?
        };
        if let Some(shm) = &self.shm {
            shm.publish(&pkt);
        }
        let _ = self.notify_tx.send(pkt.seq);
        Ok(pkt)
    }
}
