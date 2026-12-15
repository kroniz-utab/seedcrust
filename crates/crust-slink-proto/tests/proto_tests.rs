use crust_mseed::{
    Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2, pack_v3, parse_header,
};
use crust_slink_proto::{
    AuthCredentials, ClientHandshake, ClientSession, Command, CrossVersionEncoder, DataSeq,
    HelloResponse, InfoLevel, ProtocolVersion, ServerAction, ServerPhase, ServerReply,
    ServerSession, StationArg, StreamConfig, StreamSelector, V3Frame, V4ErrorCode, V4Frame,
    chunk_v3_info_xml, doy_to_md, extract_v3_info_xml, format_v3_seq, glob_match, parse_v3_seq,
    parse_v4_seq, selectors_match, to_comma_datetime, to_iso_datetime, v3_to_v4_selector,
    v3_wire_seq,
};

fn make_ms2(net: &str, sta: &str, loc: &str, cha: &str) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, loc, cha).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[1, 2, 3, 4, 5]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

fn make_ms3(sid_str: &str) -> Vec<u8> {
    let sid = SourceId::parse(sid_str).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    pack_v3(&opts, SampleSlice::I32(&[10, 20, 30, 40]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

#[test]
fn glob_and_genutils_edge_cases() {
    assert!(glob_match("XX_TEST", "XX_*"));
    assert!(glob_match("aaaa", "a*a*a"));
    assert!(!glob_match("aaab", "a*a*a"));
    assert!(glob_match("]", "[]a]"));
    assert!(glob_match("-", "[-az]"));
    assert!(!glob_match("m", "[-az]"));
    assert!(!glob_match("a", "[abc"));
    assert!(glob_match("*.txt", "\\**.txt"));

    assert_eq!(doy_to_md(2024, 60).unwrap(), (2, 29));
    assert_eq!(doy_to_md(2023, 60).unwrap(), (3, 1));
    assert_eq!(
        to_iso_datetime("2024,08,03,17,23,18").unwrap(),
        "2024-08-03T17:23:18Z"
    );
    assert_eq!(
        to_comma_datetime("2024-08-03T17:23:18.5Z").unwrap(),
        "2024,08,03,17,23,18"
    );
    assert_eq!(v3_to_v4_selector("BHZ").unwrap(), "*_B_H_Z");
    assert_eq!(v3_to_v4_selector("!--BHZ").unwrap(), "!_B_H_Z");
    assert_eq!(v3_to_v4_selector("!EH?.D").unwrap(), "!*_E_H_?.D");

    assert_eq!(v3_wire_seq(16_777_216), 0);
    assert_eq!(v3_wire_seq(16_777_217), 1);
    assert_eq!(&format_v3_seq(0xABCDEF), b"ABCDEF");
    assert_eq!(parse_v3_seq(b"ABCDEF").unwrap(), 0xABCDEF);
    assert!(parse_v3_seq(b"+00001").is_err());
    assert_eq!(parse_v4_seq("99999999999").unwrap(), 99_999_999_999);
    assert!(parse_v4_seq("-1").is_err());
}

#[test]
fn hello_capability_negotiation_matches_libslink_spec() {
    let h4 = HelloResponse::parse(
        "SeedLink v4.0 (seedcrust) :: SLPROTO:3.1 SLPROTO:4.0 CAP AUTH:USERPASS",
        "Test Org",
    )
    .unwrap();
    assert!(h4.supports_v3());
    assert!(h4.supports_v4());
    assert!(h4.has_cap_flag());
    assert!(h4.has_capability("AUTH:USERPASS"));

    // Future minor v4.1 is accepted as v4.0
    let h41 = HelloResponse::parse("SeedLink v4.1 (test) :: SLPROTO:4.1", "Org").unwrap();
    assert!(h41.supports_v4());

    // Unknown future major v5.0 only falls back to v3.x
    let h5 = HelloResponse::parse("SeedLink v5.0 (test) :: SLPROTO:5.0", "Org").unwrap();
    assert!(!h5.supports_v4());
    assert!(h5.supports_v3());

    let hs = ClientHandshake::new("test-client", vec![]);
    assert_eq!(hs.select_protocol(&h5).unwrap(), ProtocolVersion::V3_1);
    assert_eq!(hs.select_protocol(&h4).unwrap(), ProtocolVersion::V4_0);
}

#[test]
fn v3_and_v4_command_roundtrip_and_length_limits() {
    let c = Command::parse("STATION TEST XX\r\n", Some(ProtocolVersion::V3_1)).unwrap();
    assert_eq!(
        c,
        Command::Station(StationArg::V3 {
            station: "TEST".into(),
            network: Some("XX".into())
        })
    );
    assert_eq!(
        c.to_wire(ProtocolVersion::V3_1).unwrap(),
        "STATION TEST XX\r\n"
    );

    let c4 = Command::parse(
        "DATA ALL 2024-01-01T00:00:00Z 2024-01-02T00:00:00Z\r",
        Some(ProtocolVersion::V4_0),
    )
    .unwrap();
    assert_eq!(
        c4,
        Command::Data {
            seq: Some(DataSeq::All),
            start_time: Some("2024-01-01T00:00:00Z".into()),
            end_time: Some("2024-01-02T00:00:00Z".into()),
        }
    );

    // v3 TIME rejected on v4
    assert!(Command::parse("TIME 2024,01,01,00,00,00\r\n", Some(ProtocolVersion::V4_0)).is_err());
    // v4 line > 255 bytes rejected
    let too_long = format!("USERAGENT {}\r", "a".repeat(250));
    assert!(Command::parse(&too_long, Some(ProtocolVersion::V4_0)).is_err());

    let auth_up = Command::Auth(AuthCredentials::UserPass {
        username: "alice".into(),
        password: "secret".into(),
    });
    assert_eq!(
        auth_up.to_wire(ProtocolVersion::V4_0).unwrap(),
        "AUTH USERPASS alice secret\r\n"
    );

    let info_filt = Command::parse("INFO STREAMS XX_*\r", Some(ProtocolVersion::V4_0)).unwrap();
    assert_eq!(
        info_filt,
        Command::Info {
            level: InfoLevel::Streams,
            filter: Some("XX_*".into()),
        }
    );

    let reply_ext = ServerReply::parse("OK\rextra info\r\n").unwrap();
    assert_eq!(reply_ext.to_wire_v3(), "OK\rextra info\r\n");
    let reply_err4 = ServerReply::parse("ERROR AUTH invalid credentials\r\n").unwrap();
    assert_eq!(
        reply_err4,
        ServerReply::Error {
            code: Some(V4ErrorCode::Auth),
            message: Some("invalid credentials".into()),
            extended: None,
        }
    );
}

#[test]
fn v3_sl_and_slinfo_and_v4_se_frame_codecs() {
    let ms2 = make_ms2("XX", "TEST", "00", "BHZ");
    let v3_pkt = V3Frame::Data {
        seq: 0x1234AB,
        payload: ms2.clone(),
    };
    let wire_v3 = v3_pkt.encode().unwrap();
    assert_eq!(wire_v3.len(), 520);
    assert_eq!(&wire_v3[..8], b"SL1234AB");
    let (decoded_v3, consumed) = V3Frame::try_decode(&wire_v3).unwrap().unwrap();
    assert_eq!(consumed, 520);
    assert_eq!(decoded_v3, v3_pkt);

    // Multi-packet SLINFO chunking & reassembly
    let big_xml = format!("<seedlink>{}</seedlink>", "x".repeat(900));
    let info_frames = chunk_v3_info_xml(big_xml.as_bytes()).unwrap();
    assert!(info_frames.len() >= 2);
    let mut stream_bytes = Vec::new();
    for f in &info_frames {
        stream_bytes.extend_from_slice(&f.encode().unwrap());
    }
    stream_bytes.extend_from_slice(b"END");

    let mut off = 0;
    let mut reassembled = Vec::new();
    let mut saw_end = false;
    while off < stream_bytes.len() {
        let (frame, used) = V3Frame::try_decode(&stream_bytes[off..]).unwrap().unwrap();
        off += used;
        match frame {
            V3Frame::Info { continued, payload } => {
                reassembled.extend_from_slice(extract_v3_info_xml(&payload).unwrap());
                if !continued {
                    assert_eq!(String::from_utf8(reassembled.clone()).unwrap(), big_xml);
                }
            }
            V3Frame::End => saw_end = true,
            V3Frame::Data { .. } => panic!("unexpected data"),
        }
    }
    assert!(saw_end);

    // v4 SE 17-byte LE framing + 64-bit seq + zero-length JSON error
    let ms3 = make_ms3("FDSN:XX_TEST_00_B_H_Z");
    let big_seq = (1u64 << 63) + 77;
    let v4_pkt = V4Frame::mseed_data(3, big_seq, "XX_TEST", ms3.clone()).unwrap();
    let wire_v4 = v4_pkt.encode().unwrap();
    assert_eq!(&wire_v4[..4], b"SE3D");
    let (dec_v4, used_v4) = V4Frame::try_decode(&wire_v4).unwrap().unwrap();
    assert_eq!(used_v4, wire_v4.len());
    assert_eq!(dec_v4, v4_pkt);

    let zero_err = V4Frame::json_error(1, "XX_TEST", Vec::new())
        .encode()
        .unwrap();
    let (dec_err, _) = V4Frame::try_decode(&zero_err).unwrap().unwrap();
    assert_eq!(
        dec_err,
        V4Frame::Packet {
            format: b'J',
            subformat: b'E',
            seq: 1,
            station_id: "XX_TEST".into(),
            payload: Vec::new(),
        }
    );
}

#[test]
fn server_single_station_prior_exclusion_and_select_negation() {
    // 1. Single-station v3 mode (DATA directly without STATION or OK)
    let mut uni_srv = ServerSession::new(false).with_single_station("XX_TEST");
    assert_eq!(
        uni_srv.handle_command("SELECT 00BHZ.D\r\n"),
        vec![ServerAction::SendReply(ServerReply::Ok { extended: None })]
    );
    assert_eq!(
        uni_srv.handle_command("DATA 00000A\r\n"),
        vec![ServerAction::StartTransfer { fetch_only: false }]
    );
    assert_eq!(uni_srv.phase, ServerPhase::Streaming);

    // 2. Multi-station v4 prior-match exclusion + SELECT reset + !negation + :filter
    let mut srv = ServerSession::new(false);
    srv.handle_command("SLPROTO 4.0\r\n");
    srv.handle_command("STATION XX_A\r\n");
    srv.handle_command("SELECT 00_B_H_Z\r\n");
    srv.handle_command("SELECT\r\n"); // reset
    srv.handle_command("SELECT 00_B_H_?:decim\r\n");
    srv.handle_command("SELECT !00_B_H_N\r\n");
    srv.handle_command("DATA 5\r\n");
    srv.handle_command("STATION XX_*\r\n");
    srv.handle_command("DATA\r\n");
    srv.handle_command("END\r\n");

    // Slot 0 matches XX_A BHZ, excludes BHN; Slot 1 matches XX_B but excludes XX_A (prior match!)
    let sid_a_z = SourceId::parse("FDSN:XX_A_00_B_H_Z").unwrap();
    let sid_a_n = SourceId::parse("FDSN:XX_A_00_B_H_N").unwrap();
    let sid_b_z = SourceId::parse("FDSN:XX_B_00_B_H_Z").unwrap();
    assert!(srv.slots[0].matches("XX_A", &sid_a_z, 'D'));
    assert!(!srv.slots[0].matches("XX_A", &sid_a_n, 'D'));
    assert!(srv.slots[1].matches("XX_B", &sid_b_z, 'D'));
    assert!(srv.matches_packet("XX_A", &sid_a_z, 'D'));
    assert!(!srv.matches_packet("XX_A", &sid_a_n, 'D'));
    assert!(srv.matches_packet("XX_B", &sid_b_z, 'D'));

    // Selector semantics standalone
    let sels = vec![
        StreamSelector::parse("00_B_H_?").unwrap(),
        StreamSelector::parse("!00_B_H_N").unwrap(),
    ];
    assert!(selectors_match(&sels, &sid_a_z, 'D'));
    assert!(!selectors_match(&sels, &sid_a_n, 'D'));
}

#[test]
fn client_wildcard_resume_ordering_and_cross_version_bridge() {
    let hs = ClientHandshake::new(
        "test",
        vec![StreamConfig {
            station_id: "XX_*".into(),
            selectors: vec!["BHZ".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    let mut sess = ClientSession::new(hs);
    sess.record_packet("XX_A", 2, None);
    sess.record_packet("XX_B", 4, None);

    let cmds = sess
        .handshake
        .build_stream_commands(ProtocolVersion::V4_0)
        .unwrap();
    let wire: Vec<String> = cmds
        .iter()
        .map(|c| {
            c.to_wire(ProtocolVersion::V4_0)
                .unwrap()
                .trim_end()
                .to_string()
        })
        .collect();
    assert_eq!(
        wire,
        vec![
            "STATION XX_A",
            "SELECT *_B_H_Z",
            "DATA 3",
            "STATION XX_B",
            "SELECT *_B_H_Z",
            "DATA 5",
            "STATION XX_*",
            "SELECT *_B_H_Z",
            "DATA",
            "END",
        ]
    );

    // Cross-version bridge: v3 record -> v3 client (repacked 512B v2), v3 long SID -> cleanly skipped
    let ms3_ok = make_ms3("FDSN:XX_TEST_00_B_H_Z");
    let v3_pkts =
        CrossVersionEncoder::encode(ProtocolVersion::V3_1, 0x100_0005, "XX_TEST", &ms3_ok).unwrap();
    assert_eq!(v3_pkts.len(), 1);
    assert_eq!(v3_pkts[0].bytes.len(), 520);
    assert_eq!(&v3_pkts[0].bytes[..8], b"SL000005");
    assert_eq!(
        parse_header(&v3_pkts[0].bytes[8..]).unwrap().format_version,
        2
    );

    let ms3_long = make_ms3("FDSN:LONGNET_LONGSTA_00_B_H_Z");
    let skipped =
        CrossVersionEncoder::encode(ProtocolVersion::V3_1, 9, "LONGNET_LONGSTA", &ms3_long)
            .unwrap();
    assert!(skipped.is_empty());

    let v4_pkts =
        CrossVersionEncoder::encode(ProtocolVersion::V4_0, 9, "LONGNET_LONGSTA", &ms3_long)
            .unwrap();
    assert_eq!(v4_pkts.len(), 1);
    assert_eq!(&v4_pkts[0].bytes[..4], b"SE3D");
}

#[test]
fn v4_frame_rejects_oversized_payload_len_immediately() {
    use crust_slink_proto::{ProtoError, SL_HEAD_SIZE_V4};

    let make_header = |payload_len: u32| -> Vec<u8> {
        let mut buf = Vec::with_capacity(SL_HEAD_SIZE_V4);
        buf.extend_from_slice(b"SE3D");
        buf.extend_from_slice(&payload_len.to_le_bytes());
        buf.extend_from_slice(&1u64.to_le_bytes());
        buf.push(0); // sid_len
        buf
    };

    // Exactly 16 MiB payload_len is accepted at header check (needs more bytes).
    let at_limit = make_header(16 * 1024 * 1024);
    assert_eq!(V4Frame::try_decode(&at_limit).unwrap(), None);

    // 16 MiB + 1 byte must be rejected immediately without waiting for payload bytes.
    let over_limit = make_header(16 * 1024 * 1024 + 1);
    let err = V4Frame::try_decode(&over_limit).unwrap_err();
    assert!(
        matches!(err, ProtoError::InvalidFrame(_)),
        "expected InvalidFrame, got {err:?}"
    );

    // 4 GiB - 1 header must also be rejected immediately.
    let max_u32 = make_header(u32::MAX);
    assert!(matches!(
        V4Frame::try_decode(&max_u32),
        Err(ProtoError::InvalidFrame(_))
    ));
}

#[test]
fn server_v3_mixed_fetch_and_data_preserves_per_slot_fetch_mode() {
    let mut srv = ServerSession::new(false);
    srv.handle_command("STATION FSTA XX\r\n");
    srv.handle_command("FETCH 000000\r\n");
    srv.handle_command("STATION DSTA XX\r\n");
    srv.handle_command("DATA 000000\r\n");
    let actions = srv.handle_command("END\r\n");
    assert_eq!(
        actions,
        vec![ServerAction::StartTransfer { fetch_only: false }]
    );
    assert_eq!(srv.phase, ServerPhase::Streaming);
    assert_eq!(srv.slots.len(), 2);
    assert!(srv.slots[0].fetch_mode);
    assert!(!srv.slots[1].fetch_mode);

    // Overriding FETCH with TIME resets fetch_mode; overriding TIME with FETCH clears end_time.
    let mut srv2 = ServerSession::new(false);
    srv2.handle_command("STATION S1 XX\r\n");
    srv2.handle_command("FETCH 000000\r\n");
    srv2.handle_command("TIME 2024,05,01,12,00,00 2024,05,01,12,01,00\r\n");
    srv2.handle_command("STATION S2 XX\r\n");
    srv2.handle_command("TIME 2024,05,01,12,00,00 2024,05,01,12,01,00\r\n");
    srv2.handle_command("FETCH 000000\r\n");
    srv2.handle_command("END\r\n");
    assert!(!srv2.slots[0].fetch_mode);
    assert_eq!(srv2.slots[0].start_seq, None);
    assert!(srv2.slots[1].fetch_mode);
    assert_eq!(srv2.slots[1].end_time, None);
}

#[test]
fn dialup_wildcard_with_concrete_stream_preserves_wildcard_last_seq() {
    let mut hs = ClientHandshake::new(
        "test",
        vec![
            StreamConfig {
                station_id: "*".into(),
                selectors: vec![],
                last_seq: Some(42),
                last_timestamp: None,
            },
            StreamConfig {
                station_id: "XX_A".into(),
                selectors: vec![],
                last_seq: Some(42),
                last_timestamp: None,
            },
        ],
    );
    hs.dialup = true;

    let cmds = hs.build_stream_commands(ProtocolVersion::V4_0).unwrap();
    let rendered: Vec<String> = cmds
        .iter()
        .map(|c| c.to_wire(ProtocolVersion::V4_0).unwrap())
        .collect();
    assert_eq!(
        rendered,
        vec![
            "STATION XX_A\r\n",
            "DATA 43\r\n",
            "STATION *\r\n",
            "DATA 43\r\n",
            "ENDFETCH\r\n",
        ],
        "dialup ENDFETCH must preserve wildcard resume sequence when concrete stations overlap"
    );
}

#[test]
fn v3_data_and_fetch_digit_only_hex_sequences_without_slproto() {
    // v3 client without SLPROTO: DATA 000010 must parse as hex 0x10 (16), not decimal 10.
    let mut srv1 = ServerSession::new(false).with_single_station("XX_TEST");
    assert_eq!(
        srv1.handle_command("HELLO\r\n"),
        vec![ServerAction::SendHello]
    );
    assert!(!srv1.protocol_locked);
    assert_eq!(
        srv1.handle_command("DATA 000010\r\n"),
        vec![ServerAction::StartTransfer { fetch_only: false }]
    );
    assert_eq!(srv1.slots[0].start_seq, Some(16));

    // DATA 000100 -> hex 0x100 (256)
    let mut srv2 = ServerSession::new(false).with_single_station("XX_TEST");
    assert_eq!(
        srv2.handle_command("DATA 000100\r\n"),
        vec![ServerAction::StartTransfer { fetch_only: false }]
    );
    assert_eq!(srv2.slots[0].start_seq, Some(256));

    // FETCH 000010 -> hex 0x10 (16)
    let mut srv3 = ServerSession::new(false).with_single_station("XX_TEST");
    assert_eq!(
        srv3.handle_command("FETCH 000010\r\n"),
        vec![ServerAction::StartTransfer { fetch_only: true }]
    );
    assert_eq!(srv3.slots[0].start_seq, Some(16));
    assert!(srv3.slots[0].fetch_mode);

    // v4 negotiation via HELLO + SLPROTO 4.0 still parses decimal DATA 10 (= 10)
    // and rejects v3-only FETCH.
    let mut srv4 = ServerSession::new(false);
    assert_eq!(
        srv4.handle_command("HELLO\r\n"),
        vec![ServerAction::SendHello]
    );
    assert_eq!(
        srv4.handle_command("SLPROTO 4.0\r\n"),
        vec![ServerAction::SendReply(ServerReply::Ok { extended: None })]
    );
    assert!(srv4.protocol_locked);
    assert_eq!(srv4.protocol, ProtocolVersion::V4_0);
    srv4.handle_command("STATION XX_TEST\r\n");
    srv4.handle_command("DATA 10\r\n");
    srv4.handle_command("END\r\n");
    assert_eq!(srv4.slots[0].start_seq, Some(10));

    let mut srv4_fetch = ServerSession::new(false);
    srv4_fetch.handle_command("SLPROTO 4.0\r\n");
    let err_actions = srv4_fetch.handle_command("FETCH 000010\r\n");
    assert!(matches!(
        err_actions.as_slice(),
        [ServerAction::SendReply(ServerReply::Error { .. })]
    ));
}

#[test]
fn issue68_v3_try_decode_resyncs_not_miniseed_frame_followed_by_sl_slinfo_and_end() {
    let corrupt_x = vec![b'X'; 512];
    let corrupt_y = vec![b'Y'; 512];
    assert_eq!(
        crust_mseed::detect_record_len(&corrupt_x),
        Err(crust_mseed::MseedError::NotMiniSeed)
    );

    let ms2 = make_ms2("XX", "TEST", "00", "BHZ");
    let make_v3_raw = |seq: u32, payload: &[u8]| {
        let mut raw = Vec::with_capacity(8 + payload.len());
        raw.extend_from_slice(b"SL");
        raw.extend_from_slice(&format_v3_seq(u64::from(seq)));
        raw.extend_from_slice(payload);
        raw
    };

    // 1) Corrupt SL frame followed by valid SL frame
    let mut buf_sl = make_v3_raw(1, &corrupt_x);
    buf_sl.extend_from_slice(
        &V3Frame::Data {
            seq: 2,
            payload: ms2.clone(),
        }
        .encode()
        .unwrap(),
    );
    let (f1, used1) = V3Frame::try_decode(&buf_sl).unwrap().unwrap();
    assert_eq!(used1, 520);
    assert_eq!(
        f1,
        V3Frame::Data {
            seq: 1,
            payload: corrupt_x.clone()
        }
    );
    let (f2, used2) = V3Frame::try_decode(&buf_sl[used1..]).unwrap().unwrap();
    assert_eq!(used2, 520);
    assert_eq!(
        f2,
        V3Frame::Data {
            seq: 2,
            payload: ms2.clone()
        }
    );

    // 2) Corrupt SL frame followed by SLINFO frame
    let info_frames = chunk_v3_info_xml(b"<seedlink/>").unwrap();
    let mut buf_info = make_v3_raw(3, &corrupt_x);
    buf_info.extend_from_slice(&info_frames[0].encode().unwrap());
    let (f3, used3) = V3Frame::try_decode(&buf_info).unwrap().unwrap();
    assert_eq!(used3, 520);
    assert_eq!(
        f3,
        V3Frame::Data {
            seq: 3,
            payload: corrupt_x.clone()
        }
    );
    let (f_info, used_info) = V3Frame::try_decode(&buf_info[used3..]).unwrap().unwrap();
    assert_eq!(used_info, 520);
    assert!(matches!(f_info, V3Frame::Info { .. }));

    // 3) Corrupt SL frame followed directly by 3-byte END sentinel
    let mut buf_end = make_v3_raw(4, &corrupt_x);
    buf_end.extend_from_slice(b"END");
    let (f4, used4) = V3Frame::try_decode(&buf_end).unwrap().unwrap();
    assert_eq!(used4, 520);
    assert_eq!(
        f4,
        V3Frame::Data {
            seq: 4,
            payload: corrupt_x.clone()
        }
    );
    let (f_end, used_end) = V3Frame::try_decode(&buf_end[used4..]).unwrap().unwrap();
    assert_eq!(used_end, 3);
    assert_eq!(f_end, V3Frame::End);

    // 4) Chained corrupt frames followed by valid SL frame
    let mut buf_chain = make_v3_raw(5, &corrupt_x);
    buf_chain.extend_from_slice(&make_v3_raw(6, &corrupt_y));
    buf_chain.extend_from_slice(
        &V3Frame::Data {
            seq: 7,
            payload: ms2.clone(),
        }
        .encode()
        .unwrap(),
    );
    let (c1, u1) = V3Frame::try_decode(&buf_chain).unwrap().unwrap();
    assert_eq!(u1, 520);
    assert_eq!(
        c1,
        V3Frame::Data {
            seq: 5,
            payload: corrupt_x.clone()
        }
    );
    let (c2, u2) = V3Frame::try_decode(&buf_chain[u1..]).unwrap().unwrap();
    assert_eq!(u2, 520);
    assert_eq!(
        c2,
        V3Frame::Data {
            seq: 6,
            payload: corrupt_y
        }
    );
    let (c3, u3) = V3Frame::try_decode(&buf_chain[u1 + u2..]).unwrap().unwrap();
    assert_eq!(u3, 520);
    assert_eq!(
        c3,
        V3Frame::Data {
            seq: 7,
            payload: ms2
        }
    );

    // 5) Truncated isolated corrupt frame awaits more bytes; >64 KiB corrupt garbage fails bounded
    let isolated = make_v3_raw(8, &corrupt_x);
    assert_eq!(V3Frame::try_decode(&isolated).unwrap(), None);
    let oversized_garbage = make_v3_raw(9, &vec![b'Z'; 70_000]);
    assert!(V3Frame::try_decode(&oversized_garbage).is_err());
}

#[test]
fn station_beyond_max_slots_returns_error_and_session_stays_usable() {
    let mut srv = ServerSession::new(false).with_max_slots(3);
    for sta in ["XX_A", "XX_B", "XX_C"] {
        let actions = srv.handle_command(&format!("STATION {sta}\r\n"));
        assert!(matches!(
            actions[0],
            ServerAction::SendReply(ServerReply::Ok { .. })
        ));
        srv.handle_command("DATA\r\n");
    }
    let actions = srv.handle_command("STATION XX_D\r\n");
    assert!(matches!(
        actions[0],
        ServerAction::SendReply(ServerReply::Error { .. })
    ));
    // The rejected STATION must not flush or replace the pending slot, so repeated attempts
    // cannot grow the slot list past the cap. Stream commands stay rejected too: they may not
    // modify the previous station's pending slot.
    for _ in 0..5 {
        let rejected = srv.handle_command("STATION XX_D\r\n");
        assert!(matches!(
            rejected[0],
            ServerAction::SendReply(ServerReply::Error {
                code: Some(V4ErrorCode::Limit),
                ..
            })
        ));
        let ignored = srv.handle_command("SELECT 00_B_H_Z\r\n");
        assert!(matches!(
            ignored.as_slice(),
            [ServerAction::SendReply(ServerReply::Error {
                code: Some(V4ErrorCode::Unexpected),
                ..
            })]
        ));
    }
    let actions = srv.handle_command("END\r\n");
    assert_eq!(
        actions,
        vec![ServerAction::StartTransfer { fetch_only: false }]
    );
    assert_eq!(srv.slots.len(), 3);
    assert!(srv.slots[2].selectors.is_empty());

    // 0 = unlimited.
    let mut open = ServerSession::new(false).with_max_slots(0);
    for i in 0..50 {
        open.handle_command(&format!("STATION XX_S{i}\r\n"));
    }
    open.handle_command("END\r\n");
    assert_eq!(open.slots.len(), 50);
}

#[test]
fn v3_command_line_over_255_bytes_is_rejected() {
    let long = format!("STATION {} XX\r\n", "A".repeat(300));
    for proto in [Some(ProtocolVersion::V3_1), None] {
        assert!(matches!(
            Command::parse(&long, proto),
            Err(crust_slink_proto::ProtoError::CommandTooLong { .. })
        ));
    }
    let mut srv = ServerSession::new(false);
    assert!(matches!(
        srv.handle_command(&long)[0],
        ServerAction::SendReply(ServerReply::Error { .. })
    ));

    // v4 keeps the ordinary 255-byte cap for non-AUTH commands.
    let long_v4 = format!("STATION {} \r\n", "A".repeat(300));
    assert!(matches!(
        Command::parse(&long_v4, Some(ProtocolVersion::V4_0)),
        Err(crust_slink_proto::ProtoError::CommandTooLong { max: 255, .. })
    ));
    // A verb that merely starts with AUTH does not get the exception.
    let auth_like = format!("AUTHX {}\r\n", "A".repeat(300));
    assert!(matches!(
        Command::parse(&auth_like, Some(ProtocolVersion::V4_0)),
        Err(crust_slink_proto::ProtoError::CommandTooLong { max: 255, .. })
    ));
    // AUTH before v4 negotiation (proto unknown) or in v3 stays at 255 bytes.
    let auth_300 = format!("AUTH JWT {}\r\n", "a".repeat(300));
    for proto in [Some(ProtocolVersion::V3_1), None] {
        assert!(matches!(
            Command::parse(&auth_300, proto),
            Err(crust_slink_proto::ProtoError::CommandTooLong { max: 255, .. })
        ));
    }
}

#[test]
fn v4_auth_round_trips_at_8192_bytes() {
    const MAX: usize = crust_slink_proto::command::DEFAULT_MAX_AUTH_LINE_BYTES;
    assert_eq!(MAX, 8192);

    let token = "T".repeat(MAX - "AUTH JWT ".len());
    let creds = AuthCredentials::Jwt(token.clone());
    let wire = Command::Auth(creds.clone())
        .to_wire(ProtocolVersion::V4_0)
        .unwrap();
    assert_eq!(wire.trim_end_matches("\r\n").len(), MAX);

    // Mixed-case verb and scheme on input still parse to the same credentials.
    let mixed = format!("aUtH jWt {token}");
    assert_eq!(
        Command::parse(&mixed, Some(ProtocolVersion::V4_0)),
        Ok(Command::Auth(creds.clone()))
    );
    assert_eq!(
        Command::parse(&format!("{mixed}\r\n"), Some(ProtocolVersion::V4_0)),
        Ok(Command::Auth(creds.clone()))
    );
    // v3 has no AUTH exception.
    assert!(matches!(
        Command::parse(&mixed, Some(ProtocolVersion::V3_1)),
        Err(crust_slink_proto::ProtoError::CommandTooLong { max: 255, .. })
    ));

    // The server session accepts an in-limit AUTH after v4 negotiation.
    let mut srv = ServerSession::new(false);
    srv.handle_command("SLPROTO 4.0\r\n");
    let actions = srv.handle_command(&format!("AUTH JWT {token}\r\n"));
    assert!(
        matches!(actions.as_slice(), [ServerAction::VerifyAuth(AuthCredentials::Jwt(t))] if t == &token)
    );

    // One byte over is rejected by both codec directions.
    let long_token = "T".repeat(MAX - "AUTH JWT ".len() + 1);
    let long = format!("AUTH JWT {long_token}");
    assert_eq!(long.len(), MAX + 1);
    assert!(matches!(
        Command::parse(&long, Some(ProtocolVersion::V4_0)),
        Err(crust_slink_proto::ProtoError::CommandTooLong { len, max }) if len == MAX + 1 && max == MAX
    ));
    assert!(matches!(
        Command::Auth(AuthCredentials::Jwt(long_token)).to_wire(ProtocolVersion::V4_0),
        Err(crust_slink_proto::ProtoError::CommandTooLong { len, max }) if len == MAX + 1 && max == MAX
    ));
}

#[test]
fn prior_pattern_claims_station_even_when_selectors_reject() {
    let mut srv = ServerSession::new(false);
    srv.handle_command("SLPROTO 4.0\r\n");
    srv.handle_command("STATION XX_A\r\n");
    srv.handle_command("SELECT 00_B_H_Z\r\n");
    srv.handle_command("STATION XX_*\r\n");
    srv.handle_command("END\r\n");
    let sid_a_n = SourceId::parse("FDSN:XX_A_00_B_H_N").unwrap();
    let sid_b_n = SourceId::parse("FDSN:XX_B_00_B_H_N").unwrap();
    assert!(!srv.matches_packet("XX_A", &sid_a_n, 'D'));
    assert!(srv.matches_packet("XX_B", &sid_b_n, 'D'));
}

/// After a rejected `STATION` (unparsable here, visibility or max_slots elsewhere), stream
/// commands must not modify the previous station's pending slot: they answer `ERROR UNEXPECTED`
/// until the next accepted `STATION`.
#[test]
fn stream_commands_after_rejected_station_are_ignored_and_answer_error() {
    use crust_slink_proto::{ServerPhase, V4ErrorCode};

    let unexpected = |actions: &[ServerAction]| {
        matches!(
            actions,
            [ServerAction::SendReply(ServerReply::Error {
                code: Some(V4ErrorCode::Unexpected),
                ..
            })]
        )
    };

    let mut srv = ServerSession::new(false);
    srv.handle_command("STATION XX_A\r\n");
    srv.handle_command("SELECT 00_B_H_Z\r\n");
    srv.handle_command("DATA 000005\r\n");
    // Invalid STATION line: too many arguments for v3.
    assert!(matches!(
        srv.handle_command("STATION XX_B XX_C XX_D\r\n")[0],
        ServerAction::SendReply(ServerReply::Error { .. })
    ));
    let select = srv.handle_command("SELECT 00_L_H_Z\r\n");
    assert!(unexpected(&select), "got {select:?}");
    let data = srv.handle_command("DATA 000009\r\n");
    assert!(unexpected(&data), "got {data:?}");
    let time = srv.handle_command("TIME 2024,05,01,12,00,00\r\n");
    assert!(unexpected(&time), "got {time:?}");
    let fetch = srv.handle_command("FETCH 000000\r\n");
    assert!(unexpected(&fetch), "got {fetch:?}");

    let end = srv.handle_command("END\r\n");
    assert_eq!(end, vec![ServerAction::StartTransfer { fetch_only: false }]);
    assert_eq!(srv.phase, ServerPhase::Streaming);
    assert_eq!(srv.slots.len(), 1, "rejected STATION must not add a slot");
    assert_eq!(srv.slots[0].station_pattern, "XX_A");
    assert_eq!(srv.slots[0].start_seq, Some(5));
    assert_eq!(srv.slots[0].selectors.len(), 1);

    // The next accepted STATION restores normal handling.
    let mut srv = ServerSession::new(false);
    srv.handle_command("STATION XX_A\r\n");
    srv.handle_command("STATION XX_B XX_C XX_D\r\n");
    srv.handle_command("STATION XX_C\r\n");
    let select = srv.handle_command("SELECT 00_L_H_Z\r\n");
    assert!(matches!(
        select.as_slice(),
        [ServerAction::SendReply(ServerReply::Ok { .. })]
    ));
    srv.handle_command("DATA\r\n");
    srv.handle_command("END\r\n");
    assert_eq!(srv.slots.len(), 2);
    assert_eq!(srv.slots[1].station_pattern, "XX_C");
}

#[test]
fn rejected_station_without_any_accepted_station_ends_as_empty_fetch() {
    use crust_slink_proto::ServerPhase;

    let mut srv = ServerSession::new(false);
    srv.handle_command("BATCH\r\n");
    srv.handle_command("STATION XX_B XX_C XX_D\r\n");
    // BATCH keeps stream-command errors silent.
    assert!(srv.handle_command("SELECT 00_B_H_Z\r\n").is_empty());
    assert!(
        srv.handle_command("TIME 2024,05,01,12,00,00\r\n")
            .is_empty()
    );
    let end = srv.handle_command("END\r\n");
    // Nothing was accepted: finish at once as an empty fetch instead of idling.
    assert_eq!(end, vec![ServerAction::StartTransfer { fetch_only: true }]);
    assert_eq!(srv.phase, ServerPhase::Fetching);
    assert!(srv.slots.is_empty());

    // A rejected STATION followed by an accepted one is a normal streaming transfer.
    let mut srv = ServerSession::new(false);
    srv.handle_command("STATION XX_B XX_C XX_D\r\n");
    srv.handle_command("STATION XX_A\r\n");
    srv.handle_command("DATA\r\n");
    let end = srv.handle_command("END\r\n");
    assert_eq!(end, vec![ServerAction::StartTransfer { fetch_only: false }]);
}

/// A `STATION` refused for missing authentication is a rejected `STATION`: logging in afterwards
/// must not let its `DATA` open a default slot.
#[test]
fn station_before_auth_does_not_open_a_default_slot_after_login() {
    let mut srv = ServerSession::new(true);
    srv.handle_command("STATION XX_A\r\n");
    srv.authenticated = true;
    assert!(matches!(
        srv.handle_command("DATA\r\n").as_slice(),
        [ServerAction::SendReply(ServerReply::Error { .. })]
    ));
    srv.handle_command("STATION XX_A\r\n");
    srv.handle_command("DATA\r\n");
    srv.handle_command("END\r\n");
    assert_eq!(srv.slots.len(), 1);
    assert_eq!(srv.slots[0].station_pattern, "XX_A");
}
