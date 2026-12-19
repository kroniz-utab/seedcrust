use crust_mseed::{
    DecodedSamples, Encoding, Endian, LeapSecondTable, MseedError, NsTime, PackOptions,
    ParseOptions, SampleSlice, SourceId, Subseconds, TimeFormat, crc32c, decode_data,
    detect_record_len, nominal_sample_rate, pack_v2, pack_v3, parse_header,
    parse_header_with_options, parse_record, repack_to_v2, repack_to_v2_records, repack_to_v3,
};

#[test]
fn source_id_canonical_and_v2_roundtrip() {
    let sid = SourceId::parse("XFDSN:IU_ANMO_00_B_H_Z").unwrap();
    assert_eq!(sid.to_string(), "FDSN:IU_ANMO_00_B_H_Z");
    assert_eq!(sid.to_seed_string(), "IU.ANMO.00.BHZ");
    let v2 = sid.to_v2_nslc().unwrap();
    assert_eq!(&v2.network, b"IU");
    assert_eq!(&v2.station, b"ANMO ");
    assert_eq!(&v2.location, b"00");
    assert_eq!(&v2.channel, b"BHZ");
    assert_eq!(
        SourceId::from_v2_nslc(&v2.network, &v2.station, &v2.location, &v2.channel).unwrap(),
        sid
    );

    // Lossless empty location "" <-> "  " and short network/station
    let empty_loc = SourceId::parse("FDSN:G_TAM__L_H_Z").unwrap();
    let v2_empty = empty_loc.to_v2_nslc().unwrap();
    assert_eq!(&v2_empty.network, b"G ");
    assert_eq!(&v2_empty.station, b"TAM  ");
    assert_eq!(&v2_empty.location, b"  ");
    assert_eq!(&v2_empty.channel, b"LHZ");
    assert_eq!(
        SourceId::from_v2_nslc(
            &v2_empty.network,
            &v2_empty.station,
            &v2_empty.location,
            &v2_empty.channel
        )
        .unwrap(),
        empty_loc
    );

    // Typed error when v3 extended fields exceed v2 limits
    let long_sta = SourceId::parse("FDSN:IU_LONGSTA_00_B_H_Z").unwrap();
    assert!(matches!(
        long_sta.to_v2_nslc(),
        Err(MseedError::SourceIdExceedsV2 {
            field: "station",
            max_len: 5,
            ..
        })
    ));

    let long_sub = SourceId::parse("FDSN:IU_ANMO_00_B_H_Z1").unwrap();
    assert!(matches!(
        long_sub.to_v2_nslc(),
        Err(MseedError::SourceIdExceedsV2 {
            field: "subsource",
            max_len: 1,
            ..
        })
    ));
}

#[test]
fn nstime_iso_btime_and_leap_seconds() {
    let t = NsTime::parse_str("2025-05-01T12:34:56.123456789Z").unwrap();
    assert_eq!(
        t.format(TimeFormat::IsoMonthDayZ, Subseconds::Nano)
            .unwrap(),
        "2025-05-01T12:34:56.123456789Z"
    );
    let (btime, usec) = t.to_btime_with_usec(true).unwrap();
    let decoded = NsTime::from_btime(&btime, true).unwrap().unwrap();
    // 123456789 ns rounds to 123457 us -> fsec = 1235, usec = -43
    assert_eq!(usec, -43);
    let reconstructed = NsTime(decoded.0 + i64::from(usec) * 1_000);
    assert_eq!(reconstructed.0, 1_746_102_896_123_457_000);

    // Pre-1970 negative timestamp
    let neg = NsTime::parse_str("1965-03-15T06:07:08.500000000Z").unwrap();
    assert!(neg.0 < 0);
    assert_eq!(
        neg.format(TimeFormat::IsoMonthDayZ, Subseconds::NanoMicroNone)
            .unwrap(),
        "1965-03-15T06:07:08.500000Z"
    );

    // Leap second span adjustment (2016-12-31T23:59:60Z)
    let table = LeapSecondTable::embedded();
    assert_eq!(table.tai_utc_offset(t), Some(37));
    let before = NsTime::parse_str("2016-12-31T23:59:50Z").unwrap();
    let after_15s = before.sample_time_with(15, 1.0, &table);
    assert_eq!(
        after_15s
            .format(TimeFormat::IsoMonthDayZ, Subseconds::None)
            .unwrap(),
        "2017-01-01T00:00:04Z"
    );

    // Custom leap-second override file parsing & env loader
    let custom_file = "# NTP leap-second table\n# 2030-01-01\n4102444800 38 # 1 Jan 2030\n";
    let custom = LeapSecondTable::parse(custom_file).unwrap();
    assert_eq!(
        custom.tai_utc_offset(NsTime::parse_str("2030-01-01T00:00:01Z").unwrap()),
        Some(38)
    );

    let tmp_path = std::env::temp_dir().join(format!("seedcrust-ls-{}.list", std::process::id()));
    std::fs::write(&tmp_path, custom_file).unwrap();
    let count = crust_mseed::load_leap_seconds_file(&tmp_path).unwrap();
    assert_eq!(count, 1);
    let _ = std::fs::remove_file(&tmp_path);
    // Restore embedded table in global state for other tests
    let _ = crust_mseed::load_leap_seconds_from_env("LIBMSEED_LEAPSECOND_FILE_UNSET");
}

#[test]
fn v2_be_and_le_headers_blockettes_and_sizes() {
    // Verify 0/0 sample rate does not panic
    assert_eq!(nominal_sample_rate(0, 0), 0.0);
    assert_eq!(nominal_sample_rate(100, 0), 100.0);

    // Test record sizes from 256 B to 1 MiB (1_048_576)
    let sid = SourceId::parse("FDSN:XX_TEST_00_B_H_Z").unwrap();
    let t0 = NsTime::parse_str("2025-02-03T04:05:06.123456Z").unwrap();
    for &reclen in &[256usize, 512, 4096, 65536, 1_048_576] {
        let mut opts = PackOptions::new(sid.clone(), t0, 100.0);
        opts.record_len = reclen;
        opts.encoding = Encoding::Steim2;
        let samples = vec![10, 20, 35, 50, 42, -10];
        let (recs, packed) = pack_v2(&opts, SampleSlice::I32(&samples)).unwrap();
        assert_eq!(packed, samples.len());
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].len(), reclen);

        let parsed = parse_record(&recs[0]).unwrap();
        assert_eq!(parsed.header.format_version, 2);
        assert_eq!(parsed.header.record_len, reclen);
        assert_eq!(parsed.header.start_time, t0);
        assert_eq!(
            parsed.decode_samples().unwrap(),
            DecodedSamples::I32(samples)
        );
    }

    // Craft a little-endian v2 record with B1000, B1001, B100, B2000, and unapplied time_correction
    let mut rec = vec![0u8; 512];
    rec[0..6].copy_from_slice(b"000042");
    rec[6] = b'D';
    rec[7] = b' ';
    rec[8..13].copy_from_slice(b"LE01 ");
    rec[13..15].copy_from_slice(b"  ");
    rec[15..18].copy_from_slice(b"HHZ");
    rec[18..20].copy_from_slice(b"XX");
    rec[20..22].copy_from_slice(&2025u16.to_le_bytes());
    rec[22..24].copy_from_slice(&34u16.to_le_bytes());
    rec[24] = 10;
    rec[25] = 20;
    rec[26] = 30;
    rec[28..30].copy_from_slice(&5000u16.to_le_bytes()); // 0.5s
    rec[30..32].copy_from_slice(&2u16.to_le_bytes()); // 2 samples
    rec[32..34].copy_from_slice(&0i16.to_le_bytes()); // 0/0 sample rate in fixed header
    rec[34..36].copy_from_slice(&0i16.to_le_bytes());
    rec[36] = 0x00; // act_flags: bit 1 clear -> time_correction NOT yet applied
    rec[39] = 4;
    rec[40..44].copy_from_slice(&10_000i32.to_le_bytes()); // +1.0s unapplied time_correction
    rec[44..46].copy_from_slice(&128u16.to_le_bytes()); // data_offset
    rec[46..48].copy_from_slice(&48u16.to_le_bytes()); // first blockette

    // B1000 at 48 -> next 56
    rec[48..50].copy_from_slice(&1000u16.to_le_bytes());
    rec[50..52].copy_from_slice(&56u16.to_le_bytes());
    rec[52] = Encoding::Int32.as_u8();
    rec[53] = 0; // LE payload
    rec[54] = 9; // 2^9 = 512

    // B1001 at 56 -> next 64
    rec[56..58].copy_from_slice(&1001u16.to_le_bytes());
    rec[58..60].copy_from_slice(&64u16.to_le_bytes());
    rec[60] = 88; // timing quality
    rec[61] = (-15i8) as u8; // -15 usec

    // B100 at 64 -> next 76
    rec[64..66].copy_from_slice(&100u16.to_le_bytes());
    rec[66..68].copy_from_slice(&76u16.to_le_bytes());
    rec[68..72].copy_from_slice(&123.456f32.to_le_bytes());

    // B2000 at 76 (len=22: 15 header + 3 hdr bytes + 4 payload bytes) -> next 0
    rec[76..78].copy_from_slice(&2000u16.to_le_bytes());
    rec[78..80].copy_from_slice(&0u16.to_le_bytes());
    rec[80..82].copy_from_slice(&22u16.to_le_bytes());
    rec[82..84].copy_from_slice(&18u16.to_le_bytes()); // data_offset inside B2000
    rec[84..88].copy_from_slice(&7u32.to_le_bytes()); // recnum
    rec[88] = 1; // BE
    rec[89] = 0;
    rec[90] = 1;
    rec[91..94].copy_from_slice(b"HDR");
    rec[94..98].copy_from_slice(b"OPA!");

    // Payload at 128 (LE INT32)
    rec[128..132].copy_from_slice(&1001i32.to_le_bytes());
    rec[132..136].copy_from_slice(&(-2002i32).to_le_bytes());

    let parsed = parse_record(&rec).unwrap();
    let h = &parsed.header;
    assert_eq!(h.header_byte_order, Endian::Little);
    assert_eq!(h.payload_byte_order, Endian::Little);
    assert_eq!(h.source_id.to_string(), "FDSN:XX_LE01__H_H_Z");
    assert!((h.sample_rate_hz() - 123.456).abs() < 1e-3);
    let expected_t = NsTime::from_yday_hms_ns(2025, 34, 10, 20, 31, 499_985_000).unwrap();
    assert_eq!(h.start_time, expected_t);
    let v2m = h.v2.as_ref().unwrap();
    assert_eq!(v2m.timing_quality, Some(88));
    assert_eq!(v2m.b1001_usec, -15);
    assert_eq!(v2m.time_correction, 10_000);
    assert_eq!(v2m.b2000.len(), 1);
    assert_eq!(v2m.b2000[0].headers, b"HDR");
    assert_eq!(v2m.b2000[0].payload, b"OPA!");
    assert_eq!(
        parsed.decode_samples().unwrap(),
        DecodedSamples::I32(vec![1001, -2002])
    );
}

#[test]
fn v3_crc_extra_headers_and_repacking() {
    let sid = SourceId::parse("FDSN:IU_COLA_00_B_H_Z").unwrap();
    let t0 = NsTime::parse_str("2025-07-01T00:00:00.000123456Z").unwrap();
    let mut opts = PackOptions::new(sid.clone(), t0, 40.0);
    opts.encoding = Encoding::Steim2;
    opts.extra_json = Some(serde_json::json!({
        "FDSN": { "Time": { "Quality": 95 } }
    }));
    let samples: Vec<i32> = (0..120).map(|i| (i * 13) - 500).collect();
    let (v3_recs, packed) = pack_v3(&opts, SampleSlice::I32(&samples)).unwrap();
    assert_eq!(packed, 120);
    assert_eq!(v3_recs.len(), 1);

    let parsed_v3 = parse_record(&v3_recs[0]).unwrap();
    assert_eq!(parsed_v3.header.format_version, 3);
    assert_eq!(
        parsed_v3.header.extra_headers().unwrap().unwrap()["FDSN"]["Time"]["Quality"],
        95
    );
    assert_eq!(
        parsed_v3.decode_samples().unwrap(),
        DecodedSamples::I32(samples.clone())
    );

    // Corrupting payload triggers InvalidCrc
    let mut corrupted = v3_recs[0].clone();
    let last = corrupted.len() - 1;
    corrupted[last] ^= 0xFF;
    assert!(matches!(
        parse_header(&corrupted),
        Err(MseedError::InvalidCrc { .. })
    ));
    assert!(
        parse_header_with_options(
            &corrupted,
            ParseOptions {
                validate_crc: false,
                validate_extra_json: true
            }
        )
        .is_ok()
    );

    // Repack v3 -> 512-byte v2 (SeedLink v3 bridge) and back to v3
    let v2_512 = repack_to_v2(&v3_recs[0], 512).unwrap();
    assert_eq!(v2_512.len(), 512);
    let parsed_v2 = parse_record(&v2_512).unwrap();
    assert_eq!(parsed_v2.header.format_version, 2);
    assert_eq!(
        parsed_v2.header.v2.as_ref().unwrap().timing_quality,
        Some(95)
    );
    assert_eq!(
        parsed_v2.decode_samples().unwrap(),
        DecodedSamples::I32(samples.clone())
    );

    let v3_roundtrip = repack_to_v3(&v2_512).unwrap();
    let parsed_rt = parse_record(&v3_roundtrip).unwrap();
    assert_eq!(
        parsed_rt.decode_samples().unwrap(),
        DecodedSamples::I32(samples)
    );

    // Oversized v3 -> split into multiple 512-byte v2 records
    let big_samples: Vec<i32> = (0..1500).map(|i| (i * 77) % 10_000).collect();
    let (big_v3, _) = pack_v3(&opts, SampleSlice::I32(&big_samples)).unwrap();
    let split_v2 = repack_to_v2_records(&big_v3[0], 512).unwrap();
    assert!(split_v2.len() > 1);
    let mut reassembled = Vec::new();
    for r in &split_v2 {
        assert_eq!(r.len(), 512);
        let p = parse_record(r).unwrap();
        if let DecodedSamples::I32(chunk) = p.decode_samples().unwrap() {
            reassembled.extend_from_slice(&chunk);
        }
    }
    assert_eq!(reassembled, big_samples);
}

#[test]
fn legacy_formats_decode_and_malformed_inputs_never_panic() {
    // Legacy formats: GEOSCOPE24, GEOSCOPE163, GEOSCOPE164, CDSN, SRO, DWWSSN
    let g24 = [0x00u8, 0x01, 0x02, 0xFF, 0xFF, 0xFE];
    assert_eq!(
        decode_data(&g24, Encoding::Geoscope24, 2, Endian::Big).unwrap(),
        DecodedSamples::F32(vec![258.0, -2.0])
    );

    let g163 = 0x2800u16.to_be_bytes(); // gain=2 (4), mantissa=2048 -> 0.0
    assert_eq!(
        decode_data(&g163, Encoding::Geoscope163, 1, Endian::Big).unwrap(),
        DecodedSamples::F32(vec![0.0])
    );

    let cdsn = 0x5FFFu16.to_be_bytes(); // gain=1 (mult=2, x4), mantissa=8191 -> 0
    assert_eq!(
        decode_data(&cdsn, Encoding::Cdsn, 1, Endian::Big).unwrap(),
        DecodedSamples::I32(vec![0])
    );

    let sro = 0xA001u16.to_be_bytes(); // gain=10 (exp=0), mantissa=1 -> 1
    assert_eq!(
        decode_data(&sro, Encoding::Sro, 1, Endian::Big).unwrap(),
        DecodedSamples::I32(vec![1])
    );

    let dwwssn = (-321i16).to_be_bytes();
    assert_eq!(
        decode_data(&dwwssn, Encoding::Dwwssn, 1, Endian::Big).unwrap(),
        DecodedSamples::I32(vec![-321])
    );

    // Malformed, truncated, cyclic, and fuzz-like buffers must return Err without panicking
    assert!(parse_header(&[]).is_err());
    assert!(parse_header(&[0u8; 39]).is_err());
    assert!(parse_header(&[b'X'; 64]).is_err());
    assert!(detect_record_len(&[0u8; 10]).is_err());
    assert_eq!(crc32c(&[], 0), 0);

    // Cyclic v2 blockette chain + bad B1000 reclen exponent
    let mut bad_v2 = vec![b' '; 256];
    bad_v2[0..6].copy_from_slice(b"000001");
    bad_v2[6] = b'D';
    bad_v2[20..22].copy_from_slice(&2025u16.to_be_bytes());
    bad_v2[22..24].copy_from_slice(&1u16.to_be_bytes());
    bad_v2[24] = 0;
    bad_v2[25] = 0;
    bad_v2[26] = 0;
    bad_v2[44..46].copy_from_slice(&64u16.to_be_bytes());
    bad_v2[46..48].copy_from_slice(&48u16.to_be_bytes());
    bad_v2[48..50].copy_from_slice(&1000u16.to_be_bytes());
    bad_v2[50..52].copy_from_slice(&48u16.to_be_bytes()); // cyclic!
    bad_v2[54] = 255; // out-of-range shift exponent!
    assert!(parse_header(&bad_v2).is_err());

    // Deterministic pseudo-random fuzz sweep across 500 mutated buffers
    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    for len in 0..500usize {
        let mut buf = vec![0u8; (len * 7) % 600];
        for b in &mut buf {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            *b = rng as u8;
        }
        let _ = detect_record_len(&buf);
        let _ = parse_header(&buf);
        let _ = parse_record(&buf);
    }
}

fn craft_v3_steim_record_with_sample_count(encoding: Encoding, sample_count: u32) -> Vec<u8> {
    let sid = b"FDSN:XX_TEST_00_B_H_Z";
    let data_len = 64usize;
    let total_len = 40 + sid.len() + data_len;
    let mut rec = vec![0u8; total_len];
    rec[0..3].copy_from_slice(b"MS\x03");
    rec[8..10].copy_from_slice(&2025u16.to_le_bytes());
    rec[10..12].copy_from_slice(&1u16.to_le_bytes());
    rec[15] = encoding.as_u8();
    rec[16..24].copy_from_slice(&1.0f64.to_le_bytes());
    rec[24..28].copy_from_slice(&sample_count.to_le_bytes());
    rec[32] = 1;
    rec[33] = sid.len() as u8;
    rec[36..40].copy_from_slice(&(data_len as u32).to_le_bytes());
    rec[40..40 + sid.len()].copy_from_slice(sid);
    let crc = crc32c(&rec, 0);
    rec[28..32].copy_from_slice(&crc.to_le_bytes());
    rec
}

#[test]
fn steim_rejects_unbounded_sample_count_without_oom() {
    for encoding in [Encoding::Steim1, Encoding::Steim2] {
        let rec = craft_v3_steim_record_with_sample_count(encoding, u32::MAX);
        let parsed = parse_record(&rec).unwrap();
        let err = parsed.decode_samples().unwrap_err();
        assert!(
            matches!(err, MseedError::Truncated { .. }),
            "expected Truncated for {encoding:?}, got {err:?}"
        );
        let repack_err = repack_to_v2_records(&rec, 512).unwrap_err();
        assert!(
            matches!(repack_err, MseedError::Truncated { .. }),
            "expected Truncated on repack for {encoding:?}, got {repack_err:?}"
        );
    }
}

#[test]
fn pack_v2_multi_record_preserves_sub100us_start_time() {
    let sid = SourceId::parse("FDSN:XX_TEST_00_B_H_Z").unwrap();
    let t0 = NsTime::parse_str("2025-05-01T00:00:00.000000Z").unwrap();
    let mut opts = PackOptions::new(sid, t0, 30.0);
    opts.record_len = 512;
    opts.encoding = Encoding::Steim2;
    opts.extra_json = None;

    let samples = vec![1i32; 1000];
    let (recs, packed) = pack_v2(&opts, SampleSlice::I32(&samples)).unwrap();
    assert_eq!(packed, 1000);
    assert!(recs.len() >= 2);

    let r0 = parse_record(&recs[0]).unwrap();
    let r1 = parse_record(&recs[1]).unwrap();
    let expected_r1_ns = ((i128::from(r0.header.sample_count) * 1_000_000_000 + 15) / 30) as i64;
    let expected_r1_us_rounded = ((expected_r1_ns + 500) / 1_000) * 1_000;
    assert_eq!(r1.header.start_time, NsTime(t0.0 + expected_r1_us_rounded));
}

#[test]
fn repack_to_v2_rejects_header_offsets_exceeding_u16() {
    // Construct a valid 128 KiB big-endian v2 Steim-2 record whose B1000 + B2000 header
    // ends at 65_528 (< 65_536) so input data_offset fits u16, but Steim-2 64-byte
    // alignment on repack pushes data_offset to 65_536 (> u16::MAX).
    let reclen = 131_072usize;
    let mut rec = vec![0u8; reclen];
    rec[0..6].copy_from_slice(b"000001");
    rec[6] = b'D';
    rec[7] = b' ';
    rec[8..13].copy_from_slice(b"TEST ");
    rec[13..15].copy_from_slice(b"00");
    rec[15..18].copy_from_slice(b"BHZ");
    rec[18..20].copy_from_slice(b"XX");
    rec[20..22].copy_from_slice(&2025u16.to_be_bytes());
    rec[22..24].copy_from_slice(&1u16.to_be_bytes());
    rec[30..32].copy_from_slice(&0u16.to_be_bytes());
    rec[32..34].copy_from_slice(&100i16.to_be_bytes());
    rec[34..36].copy_from_slice(&1i16.to_be_bytes());
    rec[39] = 2;
    rec[44..46].copy_from_slice(&65_528u16.to_be_bytes());
    rec[46..48].copy_from_slice(&48u16.to_be_bytes());

    // B1000 at 48 -> next 56
    rec[48..50].copy_from_slice(&1000u16.to_be_bytes());
    rec[50..52].copy_from_slice(&56u16.to_be_bytes());
    rec[52] = Encoding::Steim2.as_u8();
    rec[53] = 1; // BE
    rec[54] = 17; // 2^17 = 131_072

    // B2000 at 56 -> next 0, length 65_472 -> ends at 65_528
    let b2k_len = 65_472u16;
    rec[56..58].copy_from_slice(&2000u16.to_be_bytes());
    rec[58..60].copy_from_slice(&0u16.to_be_bytes());
    rec[60..62].copy_from_slice(&b2k_len.to_be_bytes());
    rec[62..64].copy_from_slice(&15u16.to_be_bytes());
    rec[68] = 1; // BE

    let err = repack_to_v2(&rec, 262_144).unwrap_err();
    assert!(
        matches!(err, MseedError::InvalidHeader(_)),
        "expected InvalidHeader on >64 KiB v2 data_offset, got {err:?}"
    );
}

#[test]
fn btime_fsec_range_is_validated() {
    let btime = |fsec: u16| {
        let mut b = [0u8; 10];
        b[0..2].copy_from_slice(&2025u16.to_be_bytes());
        b[2..4].copy_from_slice(&1u16.to_be_bytes());
        b[8..10].copy_from_slice(&fsec.to_be_bytes());
        b
    };
    assert!(NsTime::from_btime(&btime(9999), true).unwrap().is_some());
    // 10_000..=42_949 failed only by luck (nsec >= 1e9); above that u32 overflowed (panic in debug).
    for fsec in [10_000, 42_949, 42_950, 65_535] {
        assert!(
            matches!(
                NsTime::from_btime(&btime(fsec), true),
                Err(MseedError::InvalidTime(_))
            ),
            "fsec {fsec}"
        );
    }
}
