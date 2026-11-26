//! Pure-Rust, `#![forbid(unsafe_code)]`, zero-`tokio` miniSEED v2/v3 codec,
//! canonical FDSN [`SourceId`], and leap-second-aware [`NsTime`].
//!
//! Clean-room translation of EarthScope `libmseed 3.1.11` algorithms (Apache-2.0).

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod crc32c;
pub mod decode;
pub mod encode;
pub mod error;
pub mod header;
pub mod source_id;
pub mod time;

pub use crc32c::crc32c;
pub use decode::{DecodedSamples, decode_data};
pub use encode::{
    PackOptions, SampleSlice, encode_float32, encode_float64, encode_int16, encode_int32,
    encode_steim1, encode_steim2, encode_text, pack_records, pack_v2, pack_v3, repack_to_v2,
    repack_to_v2_records, repack_to_v3,
};
pub use error::MseedError;
pub use header::{
    B2000Opaque, Encoding, Endian, MseedRecord, ParseOptions, RecordHeader, V2HeaderMeta,
    detect_record_len, nominal_sample_rate, parse_header, parse_header_with_options, parse_record,
};
pub use source_id::{SourceId, V2Nslc};
pub use time::{
    LeapSecondEntry, LeapSecondTable, NSTMODULUS, NsTime, Subseconds, TimeFormat, YmdHmsNs,
    load_leap_seconds_file, load_leap_seconds_from_env,
};
