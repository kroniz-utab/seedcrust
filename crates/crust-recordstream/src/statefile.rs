use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;

use crust_slink_proto::{StreamConfig, glob_match, to_comma_datetime, to_iso_datetime};

use crate::error::RecordStreamError;

const HEADER_V2: &str = "#V2 StationID  Sequence  [Timestamp]";

/// On-disk State File serialization format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StateFileFormat {
    /// Modern `#V2 StationID Sequence [Timestamp]` format (default).
    #[default]
    V2,
    /// Legacy `NET STA Seq [YYYY,MM,DD,HH,MM,SS]` format.
    Legacy,
}

/// Non-fatal malformed-line warning encountered while parsing a [`StateFile`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateParseWarning {
    pub line_number: usize,
    pub message: String,
}

/// Single stream checkpoint entry in a [`StateFile`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateEntry {
    /// Canonical station identifier (`NET_STA`, wildcard `*`, or pattern).
    pub station_id: String,
    /// Last consumed 64-bit monotonic [`Sequence`](u64) (`None` = `UNSET` / `-1`).
    pub sequence: Option<u64>,
    /// Optional ISO-8601 UTC timestamp of the last packet.
    pub timestamp: Option<String>,
}

/// Atomically persisted per-stream Sequence checkpoint file (`#V2` or legacy format).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StateFile {
    pub entries: Vec<StateEntry>,
    /// Opaque server ring identity (`#RINGEPOCH <hex>` comment line, `#V2` format only so legacy
    /// `libslink` parsers never see it). `None` for files written before epochs existed.
    pub ring_epoch: Option<String>,
}

impl StateFile {
    pub fn new(entries: Vec<StateEntry>) -> Self {
        Self {
            entries,
            ring_epoch: None,
        }
    }

    /// Load a state file from disk. Returns `Ok(None)` if the file does not exist.
    pub fn load(
        path: impl AsRef<Path>,
    ) -> Result<Option<(Self, Vec<StateParseWarning>)>, RecordStreamError> {
        let path = path.as_ref();
        let content = match fs::read_to_string(path) {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(RecordStreamError::Io(e)),
        };
        Ok(Some(Self::parse(&content)))
    }

    /// Parse `#V2` or legacy state file text. Malformed individual lines are skipped and recorded
    /// in `warnings` so subsequent valid entries still recover (matching `libslink` behavior).
    pub fn parse(content: &str) -> (Self, Vec<StateParseWarning>) {
        let mut entries = Vec::new();
        let mut warnings = Vec::new();
        let mut is_v2 = false;
        let mut ring_epoch = None;

        for (idx, raw_line) in content.lines().enumerate() {
            let line_number = idx + 1;
            let line = raw_line.trim_end_matches('\r');
            let fields: Vec<&str> = line.split_ascii_whitespace().collect();
            if fields.is_empty() {
                continue;
            }

            if fields[0].len() >= 3 && fields[0][..3].eq_ignore_ascii_case("#V2") {
                is_v2 = true;
                continue;
            }
            if fields[0].eq_ignore_ascii_case("#RINGEPOCH") {
                ring_epoch = fields.get(1).map(|e| e.to_string());
                continue;
            }
            if fields[0].starts_with('#') {
                continue;
            }

            let (station_id, seq_str, time_opt) = if is_v2 {
                if fields.len() < 2 {
                    warnings.push(StateParseWarning {
                        line_number,
                        message: format!("expected at least 2 fields in #V2 line: '{line}'"),
                    });
                    continue;
                }
                (fields[0].to_string(), fields[1], fields.get(2).copied())
            } else {
                if fields.len() < 3 {
                    warnings.push(StateParseWarning {
                        line_number,
                        message: format!("expected at least 3 fields in legacy line: '{line}'"),
                    });
                    continue;
                }
                let sid = if fields[0] == "XX" && fields[1] == "UNI" {
                    "*".to_string()
                } else {
                    let combined = format!("{}_{}", fields[0], fields[1]);
                    if combined.len() >= 22 {
                        warnings.push(StateParseWarning {
                            line_number,
                            message: format!("legacy station ID too long: '{combined}'"),
                        });
                        continue;
                    }
                    combined
                };
                (sid, fields[2], fields.get(3).copied())
            };

            let sequence = if seq_str == "UNSET" || seq_str == "-1" {
                None
            } else if seq_str.is_empty() || !seq_str.bytes().all(|b| b.is_ascii_digit()) {
                warnings.push(StateParseWarning {
                    line_number,
                    message: format!("invalid sequence number '{seq_str}'"),
                });
                continue;
            } else {
                match seq_str.parse::<u64>() {
                    Ok(seq) => Some(seq),
                    Err(_) => {
                        warnings.push(StateParseWarning {
                            line_number,
                            message: format!("sequence number out of u64 range: '{seq_str}'"),
                        });
                        continue;
                    }
                }
            };

            let timestamp = match time_opt {
                Some(ts) => {
                    if ts.len() > 30 {
                        warnings.push(StateParseWarning {
                            line_number,
                            message: format!("timestamp too long: '{ts}'"),
                        });
                        continue;
                    }
                    match to_iso_datetime(ts) {
                        Ok(iso) => Some(iso),
                        Err(e) => {
                            warnings.push(StateParseWarning {
                                line_number,
                                message: format!("invalid timestamp '{ts}': {e}"),
                            });
                            continue;
                        }
                    }
                }
                None => None,
            };

            entries.push(StateEntry {
                station_id,
                sequence,
                timestamp,
            });
        }

        (
            Self {
                entries,
                ring_epoch,
            },
            warnings,
        )
    }

    /// Format this state file in either `#V2` or legacy format.
    pub fn format(&self, format: StateFileFormat) -> String {
        let mut out = String::new();
        match format {
            StateFileFormat::V2 => {
                out.push_str(HEADER_V2);
                out.push('\n');
                if let Some(epoch) = &self.ring_epoch {
                    out.push_str(&format!("#RINGEPOCH {epoch}\n"));
                }
                for entry in &self.entries {
                    let is_pattern = entry.station_id != "*"
                        && (entry.station_id.contains('*') || entry.station_id.contains('?'));
                    if is_pattern {
                        out.push_str(&format!("{} UNSET\n", entry.station_id));
                    } else {
                        let seq_s = match entry.sequence {
                            Some(s) => s.to_string(),
                            None => "UNSET".to_string(),
                        };
                        match &entry.timestamp {
                            Some(ts) if !ts.is_empty() => {
                                out.push_str(&format!("{} {} {}\n", entry.station_id, seq_s, ts));
                            }
                            _ => {
                                out.push_str(&format!("{} {}\n", entry.station_id, seq_s));
                            }
                        }
                    }
                }
            }
            StateFileFormat::Legacy => {
                for entry in &self.entries {
                    let (net, sta) = if entry.station_id == "*" {
                        ("XX", "UNI")
                    } else if let Some((n, s)) = entry.station_id.split_once('_') {
                        (n, s)
                    } else {
                        ("XX", entry.station_id.as_str())
                    };
                    let seq_s = match entry.sequence {
                        Some(s) => s.to_string(),
                        None => "-1".to_string(),
                    };
                    match entry
                        .timestamp
                        .as_deref()
                        .filter(|t| !t.is_empty())
                        .and_then(|t| to_comma_datetime(t).ok())
                    {
                        Some(ts) => {
                            out.push_str(&format!("{net} {sta} {seq_s} {ts}\n"));
                        }
                        None => {
                            out.push_str(&format!("{net} {sta} {seq_s}\n"));
                        }
                    }
                }
            }
        }
        out
    }

    /// Persist atomically via `<path>.tmp` -> `write` -> `flush` -> `fsync` -> `rename`.
    pub fn write_atomic(
        &self,
        path: impl AsRef<Path>,
        format: StateFileFormat,
    ) -> Result<(), RecordStreamError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }

        let mut tmp_os = path.as_os_str().to_os_string();
        tmp_os.push(".tmp");
        let tmp_path = std::path::PathBuf::from(tmp_os);

        let content = self.format(format);
        let write_result = (|| -> Result<(), RecordStreamError> {
            let file = File::create(&tmp_path)?;
            let mut writer = BufWriter::new(file);
            writer.write_all(content.as_bytes())?;
            writer.flush()?;
            let file = writer
                .into_inner()
                .map_err(|e| RecordStreamError::Io(e.into_error()))?;
            file.sync_all()?;
            drop(file);
            fs::rename(&tmp_path, path)?;
            Ok(())
        })();

        if write_result.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        write_result
    }

    /// Apply saved sequence/timestamp checkpoints onto configured [`StreamConfig`] entries,
    /// materializing concrete entries for wildcard subscriptions when matched.
    pub fn apply_to_streams(&self, streams: &mut Vec<StreamConfig>) {
        for entry in &self.entries {
            if let Some(st) = streams
                .iter_mut()
                .find(|s| s.station_id == entry.station_id)
            {
                st.last_seq = entry.sequence;
                st.last_timestamp = entry.timestamp.clone();
            } else if let Some(wild) = streams
                .iter()
                .find(|s| s.is_wildcard() && glob_match(&entry.station_id, &s.station_id))
                .cloned()
            {
                streams.push(StreamConfig {
                    station_id: entry.station_id.clone(),
                    selectors: wild.selectors,
                    last_seq: entry.sequence,
                    last_timestamp: entry.timestamp.clone(),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_file_roundtrips_ring_epoch_comment() {
        let mut sf = StateFile::new(vec![StateEntry {
            station_id: "XX_TEST".into(),
            sequence: Some(7),
            timestamp: None,
        }]);
        sf.ring_epoch = Some("00ab12cd34ef5678".into());
        let text = sf.format(StateFileFormat::V2);
        assert!(text.contains("#RINGEPOCH 00ab12cd34ef5678\n"));
        let (back, warnings) = StateFile::parse(&text);
        assert!(warnings.is_empty());
        assert_eq!(back.ring_epoch.as_deref(), Some("00ab12cd34ef5678"));
        assert_eq!(back.entries, sf.entries);

        // Legacy format never carries the comment; files without it load with no epoch.
        assert!(!sf.format(StateFileFormat::Legacy).contains("RINGEPOCH"));
        let (old, warnings) = StateFile::parse("#V2 StationID  Sequence  [Timestamp]\nXX_TEST 7\n");
        assert!(warnings.is_empty());
        assert_eq!(old.ring_epoch, None);
    }

    #[test]
    fn apply_to_streams_updates_concrete_and_materializes_wildcard_entries() {
        let state = StateFile::new(vec![
            StateEntry {
                station_id: "XX_CONC".into(),
                sequence: Some(42),
                timestamp: Some("2024-06-01T00:00:00Z".into()),
            },
            StateEntry {
                station_id: "YY_WILD".into(),
                sequence: Some(99),
                timestamp: None,
            },
            StateEntry {
                station_id: "ZZ_OTHER".into(),
                sequence: Some(7),
                timestamp: None,
            },
        ]);

        let mut streams = vec![
            StreamConfig {
                station_id: "XX_CONC".into(),
                selectors: vec!["BHZ".into()],
                last_seq: None,
                last_timestamp: None,
            },
            StreamConfig {
                station_id: "YY_*".into(),
                selectors: vec!["HH?".into()],
                last_seq: None,
                last_timestamp: None,
            },
        ];

        state.apply_to_streams(&mut streams);

        assert_eq!(streams.len(), 3);
        assert_eq!(streams[0].last_seq, Some(42));
        assert_eq!(
            streams[0].last_timestamp.as_deref(),
            Some("2024-06-01T00:00:00Z")
        );
        assert_eq!(streams[2].station_id, "YY_WILD");
        assert_eq!(streams[2].selectors, vec!["HH?".to_string()]);
        assert_eq!(streams[2].last_seq, Some(99));
    }
}
