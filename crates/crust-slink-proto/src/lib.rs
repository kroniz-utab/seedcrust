//! Pure-Rust, `#![forbid(unsafe_code)]`, zero-`tokio` SeedLink v3.1 and FDSN SeedLink v4.0
//! wire protocol codec, glob matcher, and client/server state machines.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod command;
pub mod error;
pub mod frame;
pub mod glob;
pub mod state_machine;
pub mod types;
pub mod utils;

pub use command::{Command, DataSeq, StationArg, try_read_command_line};
pub use error::ProtoError;
pub use frame::{
    PAYLOAD_FMT_EVENT, PAYLOAD_FMT_JSON, PAYLOAD_FMT_MSEED2, PAYLOAD_FMT_MSEED3,
    PAYLOAD_FMT_OPAQUE, PAYLOAD_FMT_TIMING, PAYLOAD_SUB_DATA, PAYLOAD_SUB_JSON_ERROR,
    PAYLOAD_SUB_JSON_INFO, SL_FRAME_SIZE_V3, SL_HEAD_SIZE_V3, SL_HEAD_SIZE_V4,
    SL_MAX_PAYLOAD_LEN_V4, SL_RECORD_SIZE_V3, V3Frame, V4Frame, build_v3_info_record,
    chunk_v3_info_xml, extract_v3_info_xml,
};
pub use glob::glob_match;
pub use state_machine::{
    ClientHandshake, ClientPhase, ClientSession, CrossVersionEncoder, EncodedPacket, ServerAction,
    ServerPhase, ServerSession, ServerStationSlot, StreamConfig, StreamProgress,
    encode_packet_for_protocol,
};
pub use types::{
    AuthCredentials, HelloResponse, InfoLevel, ProtocolVersion, ServerReply, StreamSelector,
    V4ErrorCode, selectors_match,
};
pub use utils::{
    SL_ALL_DATA_SEQUENCE, SL_UNSET_SEQUENCE, doy_to_md, format_v3_seq, parse_v3_seq, parse_v4_seq,
    to_comma_datetime, to_iso_datetime, v3_to_v4_selector, v3_wire_seq,
};
