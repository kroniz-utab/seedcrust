#[cfg(not(has_libmseed_oracle))]
#[test]
fn oracle_skipped_when_libmseed_absent() {
    // Ensures `cargo test` passes cleanly in CI/worktrees without external seiscomp checkout.
    assert_eq!(crust_mseed::crc32c(b"123456789", 0), 0xE306_9283);
}

#[cfg(has_libmseed_oracle)]
mod differential {
    use std::ffi::{CStr, CString};

    use crust_mseed::{
        DecodedSamples, Encoding, Endian, LeapSecondTable, NsTime, PackOptions, SampleSlice,
        SourceId, Subseconds, TimeFormat, crc32c, decode_data, encode_steim1, encode_steim2,
        pack_v2, pack_v3, parse_record, repack_to_v2, repack_to_v3,
    };
    use mseed_oracle::ffi;

    struct Lcg(u64);
    impl Lcg {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
            self.0
        }
        fn next_i32(&mut self, bound: i32) -> i32 {
            let v = (self.next_u64() >> 32) as i32;
            v % bound
        }
    }

    #[test]
    fn oracle_crc32c_bit_for_bit() {
        assert_eq!(crc32c(&[], 0), unsafe {
            ffi::oracle_crc32c(std::ptr::null(), 0, 0)
        });
        let mut rng = Lcg(0x1234_5678_9ABC_DEF0);
        for len in [1usize, 2, 3, 4, 7, 8, 9, 15, 64, 512, 4096] {
            let buf: Vec<u8> = (0..len).map(|_| rng.next_u64() as u8).collect();
            let rust_crc = crc32c(&buf, 0);
            let c_crc = unsafe { ffi::oracle_crc32c(buf.as_ptr(), buf.len() as i32, 0) };
            assert_eq!(rust_crc, c_crc, "CRC mismatch for len={len}");

            let prev = 0xA5A5_5A5A;
            let rust_chained = crc32c(&buf, prev);
            let c_chained = unsafe { ffi::oracle_crc32c(buf.as_ptr(), buf.len() as i32, prev) };
            assert_eq!(
                rust_chained, c_chained,
                "chained CRC mismatch for len={len}"
            );
        }
    }

    #[test]
    fn oracle_source_id_parity() {
        let cases = [
            ("FDSN:IU_ANMO_00_B_H_Z", "IU", "ANMO", "00", "BHZ"),
            ("FDSN:G_TAM__L_H_Z", "G", "TAM", "", "LHZ"),
            ("FDSN:XX_S1234_99_H_N_1", "XX", "S1234", "99", "HN1"),
        ];
        for (urn, exp_net, exp_sta, exp_loc, exp_cha) in cases {
            let sid = SourceId::parse(urn).unwrap();
            assert_eq!(sid.network(), exp_net);
            assert_eq!(sid.station(), exp_sta);
            assert_eq!(sid.location(), exp_loc);
            assert_eq!(sid.channel_code(), exp_cha);

            let c_urn = CString::new(urn).unwrap();
            let mut net = [0i8; 8];
            let mut sta = [0i8; 16];
            let mut loc = [0i8; 8];
            let mut cha = [0i8; 16];
            let rc = unsafe {
                ffi::oracle_sid2nslc(
                    c_urn.as_ptr(),
                    net.as_mut_ptr(),
                    net.len(),
                    sta.as_mut_ptr(),
                    sta.len(),
                    loc.as_mut_ptr(),
                    loc.len(),
                    cha.as_mut_ptr(),
                    cha.len(),
                )
            };
            assert_eq!(rc, 0);
            assert_eq!(
                unsafe { CStr::from_ptr(net.as_ptr()) }.to_str().unwrap(),
                sid.network()
            );
            assert_eq!(
                unsafe { CStr::from_ptr(sta.as_ptr()) }.to_str().unwrap(),
                sid.station()
            );
            assert_eq!(
                unsafe { CStr::from_ptr(loc.as_ptr()) }.to_str().unwrap(),
                sid.location()
            );
            assert_eq!(
                unsafe { CStr::from_ptr(cha.as_ptr()) }.to_str().unwrap(),
                sid.channel_code()
            );

            let mut back_sid = [0i8; 64];
            let c_net = CString::new(exp_net).unwrap();
            let c_sta = CString::new(exp_sta).unwrap();
            let c_loc = CString::new(exp_loc).unwrap();
            let c_cha = CString::new(exp_cha).unwrap();
            let len = unsafe {
                ffi::oracle_nslc2sid(
                    back_sid.as_mut_ptr(),
                    64,
                    c_net.as_ptr(),
                    c_sta.as_ptr(),
                    c_loc.as_ptr(),
                    c_cha.as_ptr(),
                )
            };
            assert!(len > 0);
            assert_eq!(
                unsafe { CStr::from_ptr(back_sid.as_ptr()) }
                    .to_str()
                    .unwrap(),
                sid.as_urn()
            );
        }
    }

    #[test]
    fn oracle_nstime_and_leap_seconds_parity() {
        let samples = [
            "1965-06-15T12:00:00.123456789Z",
            "1970-01-01T00:00:00Z",
            "2000-02-29T23:59:59.999999999Z",
            "2016-12-31T23:59:50Z",
            "2025-11-23T05:06:07.000001000Z",
            "2099-12-31T23:59:59.500Z",
        ];
        for s in samples {
            let rust_t = NsTime::parse_str(s).unwrap();
            let cs = CString::new(s).unwrap();
            let c_t = unsafe { ffi::oracle_timestr2nstime(cs.as_ptr()) };
            assert_eq!(rust_t.0, c_t, "timestr2nstime mismatch on {s}");

            let rust_iso = rust_t
                .format(TimeFormat::IsoMonthDayZ, Subseconds::Nano)
                .unwrap();
            let mut buf = [0i8; 40];
            let rc = unsafe { ffi::oracle_nstime2timestr(c_t, buf.as_mut_ptr(), buf.len(), 1, 2) };
            assert_eq!(rc, 0);
            let c_iso = unsafe { CStr::from_ptr(buf.as_ptr()) }.to_str().unwrap();
            assert_eq!(rust_iso, c_iso, "nstime2timestr mismatch on {s}");

            let (ry, ryd, rh, rm, rs, rn) = rust_t.to_yday_hms_ns().unwrap();
            let (mut cy, mut cyd, mut ch, mut cm, mut cs_v, mut cn) =
                (0u16, 0u16, 0u8, 0u8, 0u8, 0u32);
            let rc2 = unsafe {
                ffi::oracle_nstime2time(
                    c_t, &mut cy, &mut cyd, &mut ch, &mut cm, &mut cs_v, &mut cn,
                )
            };
            assert_eq!(rc2, 0);
            assert_eq!(
                (ry as u16, ryd, rh, rm, rs, rn),
                (cy, cyd, ch, cm, cs_v, cn)
            );
        }

        // Leap second sample_time parity across 2016-12-31T23:59:60Z
        let table = LeapSecondTable::embedded();
        let start = NsTime::parse_str("2016-12-31T23:59:50Z").unwrap();
        for offset in 0..=30i64 {
            for rate in [1.0, 20.0, -2.0] {
                let r = start.sample_time_with(offset, rate, &table);
                let c = unsafe { ffi::oracle_sampletime(start.0, offset, rate) };
                assert_eq!(
                    r.0, c,
                    "sample_time mismatch at offset={offset}, rate={rate}"
                );
            }
        }
    }

    #[test]
    fn oracle_steim1_steim2_encode_decode_bit_for_bit() {
        let mut rng = Lcg(0xCAFE_BABE_DEAD_BEEF);
        let bounds = [7, 15, 31, 127, 511, 16_383, 32_767, 100_000];
        for case_idx in 0..40 {
            let n = 1 + (case_idx * 17) % 450;
            let bound = bounds[case_idx % bounds.len()];
            let samples: Vec<i32> = (0..n).map(|_| rng.next_i32(bound)).collect();
            let mut rust_s1 = vec![0u8; 4096];
            let mut c_s1 = vec![0u8; 4096];
            let mut c_bytes1 = 0u32;
            let (r_cnt1, r_bytes1) = encode_steim1(&samples, &mut rust_s1, 0, true).unwrap();
            let c_cnt1 = unsafe {
                ffi::oracle_encode_steim1(
                    samples.as_ptr(),
                    samples.len() as u64,
                    c_s1.as_mut_ptr(),
                    c_s1.len() as u64,
                    0,
                    &mut c_bytes1,
                    1,
                )
            };
            assert_eq!(r_cnt1 as i64, c_cnt1);
            assert_eq!(r_bytes1 as u32, c_bytes1);
            assert_eq!(&rust_s1[..r_bytes1], &c_s1[..c_bytes1 as usize]);

            let mut rust_s2 = vec![0u8; 4096];
            let mut c_s2 = vec![0u8; 4096];
            let mut c_bytes2 = 0u32;
            let (r_cnt2, r_bytes2) = encode_steim2(&samples, &mut rust_s2, 0, true).unwrap();
            let c_cnt2 = unsafe {
                ffi::oracle_encode_steim2(
                    samples.as_ptr(),
                    samples.len() as u64,
                    c_s2.as_mut_ptr(),
                    c_s2.len() as u64,
                    0,
                    &mut c_bytes2,
                    1,
                )
            };
            assert_eq!(r_cnt2 as i64, c_cnt2);
            assert_eq!(r_bytes2 as u32, c_bytes2);
            assert_eq!(&rust_s2[..r_bytes2], &c_s2[..c_bytes2 as usize]);

            // Cross-decode C frames in Rust and Rust frames in C
            let r_dec = decode_data(
                &c_s2[..c_bytes2 as usize],
                Encoding::Steim2,
                r_cnt2,
                Endian::Big,
            )
            .unwrap();
            assert_eq!(r_dec, DecodedSamples::I32(samples[..r_cnt2].to_vec()));

            let mut c_out = vec![0i32; r_cnt2];
            let mut stype = 0i8;
            let c_dec = unsafe {
                ffi::oracle_decode_data(
                    rust_s2.as_ptr(),
                    r_bytes2 as u64,
                    Encoding::Steim2.as_u8(),
                    r_cnt2 as u64,
                    c_out.as_mut_ptr().cast(),
                    (c_out.len() * 4) as u64,
                    &mut stype,
                    1,
                )
            };
            assert_eq!(c_dec, r_cnt2 as i64);
            assert_eq!(c_out, samples[..r_cnt2]);
        }
    }

    #[test]
    fn oracle_legacy_decoders_parity() {
        let mut rng = Lcg(0x7777_8888_9999_AAAA);
        let raw_bytes: Vec<u8> = (0..120).map(|_| rng.next_u64() as u8).collect();

        // GEOSCOPE24 (BE -> swapflag=1), GEOSCOPE163, GEOSCOPE164
        for enc in [
            Encoding::Geoscope24,
            Encoding::Geoscope163,
            Encoding::Geoscope164,
        ] {
            let sc = 30usize;
            let r_dec = decode_data(&raw_bytes, enc, sc, Endian::Big).unwrap();
            let mut c_out = vec![0f32; sc];
            let mut stype = 0i8;
            let c_cnt = unsafe {
                ffi::oracle_decode_data(
                    raw_bytes.as_ptr(),
                    raw_bytes.len() as u64,
                    enc.as_u8(),
                    sc as u64,
                    c_out.as_mut_ptr().cast(),
                    (sc * 4) as u64,
                    &mut stype,
                    1,
                )
            };
            assert_eq!(c_cnt, sc as i64);
            assert_eq!(r_dec, DecodedSamples::F32(c_out));
        }

        // CDSN, DWWSSN
        for enc in [Encoding::Cdsn, Encoding::Dwwssn] {
            let sc = 40usize;
            let r_dec = decode_data(&raw_bytes, enc, sc, Endian::Big).unwrap();
            let mut c_out = vec![0i32; sc];
            let mut stype = 0i8;
            let c_cnt = unsafe {
                ffi::oracle_decode_data(
                    raw_bytes.as_ptr(),
                    raw_bytes.len() as u64,
                    enc.as_u8(),
                    sc as u64,
                    c_out.as_mut_ptr().cast(),
                    (sc * 4) as u64,
                    &mut stype,
                    1,
                )
            };
            assert_eq!(c_cnt, sc as i64);
            assert_eq!(r_dec, DecodedSamples::I32(c_out));
        }

        // SRO (valid exponents: gainrange 0..=10 -> high nibble 0..=10)
        let mut sro_bytes = Vec::new();
        for i in 0..22u16 {
            let gain = (i % 11) << 12;
            let mant = (i * 173) & 0x0FFF;
            sro_bytes.extend_from_slice(&(gain | mant).to_be_bytes());
        }
        let r_sro = decode_data(&sro_bytes, Encoding::Sro, 22, Endian::Big).unwrap();
        let mut c_sro = vec![0i32; 22];
        let mut stype = 0i8;
        let c_cnt = unsafe {
            ffi::oracle_decode_data(
                sro_bytes.as_ptr(),
                sro_bytes.len() as u64,
                Encoding::Sro.as_u8(),
                22,
                c_sro.as_mut_ptr().cast(),
                (22 * 4) as u64,
                &mut stype,
                1,
            )
        };
        assert_eq!(c_cnt, 22);
        assert_eq!(r_sro, DecodedSamples::I32(c_sro));
    }

    #[test]
    fn oracle_pack_parse_repack_v2_and_v3_bit_for_bit() {
        let sid_str = "FDSN:IU_ANMO_00_B_H_Z";
        let sid = SourceId::parse(sid_str).unwrap();
        let t0 = NsTime::parse_str("2025-04-10T11:22:33.123456000Z").unwrap();
        let extra = r#"{"FDSN":{"Time":{"Quality":92}}}"#;

        let int_samples: Vec<i32> = (0..100).map(|i| (i - 50) * 123).collect();
        let f32_samples: Vec<f32> = (0..64).map(|i| i as f32 * 0.25 - 4.0).collect();
        let f64_samples: Vec<f64> = (0..32).map(|i| i as f64 * 0.125 - 2.0).collect();
        let text_samples = b"2025-04-10 SeedCrust oracle log message\n".to_vec();

        // Compare Rust pack_v2/pack_v3 vs C msr3_pack bit-for-bit across all modern encodings
        for format_ver in [2u8, 3u8] {
            for (enc, samprate) in [
                (Encoding::Steim2, 40.0),
                (Encoding::Steim1, 100.0),
                (Encoding::Int16, 20.0),
                (Encoding::Int32, 33.3333), // triggers B100 in v2!
                (Encoding::Float32, 50.0),
                (Encoding::Float64, 1.0),
                (Encoding::Text, 0.0),
            ] {
                let mut opts = PackOptions::new(sid.clone(), t0, samprate);
                opts.encoding = enc;
                opts.record_len = 512;
                opts.pub_version = 2;
                opts.extra_json = Some(serde_json::from_str(extra).unwrap());

                let (rust_recs, rust_packed) = match enc {
                    Encoding::Text => {
                        if format_ver == 2 {
                            pack_v2(&opts, SampleSlice::Text(&text_samples)).unwrap()
                        } else {
                            pack_v3(&opts, SampleSlice::Text(&text_samples)).unwrap()
                        }
                    }
                    Encoding::Float32 => {
                        if format_ver == 2 {
                            pack_v2(&opts, SampleSlice::F32(&f32_samples)).unwrap()
                        } else {
                            pack_v3(&opts, SampleSlice::F32(&f32_samples)).unwrap()
                        }
                    }
                    Encoding::Float64 => {
                        if format_ver == 2 {
                            pack_v2(&opts, SampleSlice::F64(&f64_samples)).unwrap()
                        } else {
                            pack_v3(&opts, SampleSlice::F64(&f64_samples)).unwrap()
                        }
                    }
                    _ => {
                        if format_ver == 2 {
                            pack_v2(&opts, SampleSlice::I32(&int_samples)).unwrap()
                        } else {
                            pack_v3(&opts, SampleSlice::I32(&int_samples)).unwrap()
                        }
                    }
                };
                assert_eq!(rust_recs.len(), 1);

                let c_sid = CString::new(sid_str).unwrap();
                let c_extra = CString::new(extra).unwrap();
                let mut c_buf = vec![0u8; 4096];
                let mut c_len = 0usize;
                let mut c_packed = 0i64;

                let (samples_ptr, numsamples, stype) = match enc {
                    Encoding::Text => (
                        text_samples.as_ptr().cast(),
                        text_samples.len() as i64,
                        b't' as i8,
                    ),
                    Encoding::Float32 => (
                        f32_samples.as_ptr().cast(),
                        f32_samples.len() as i64,
                        b'f' as i8,
                    ),
                    Encoding::Float64 => (
                        f64_samples.as_ptr().cast(),
                        f64_samples.len() as i64,
                        b'd' as i8,
                    ),
                    _ => (
                        int_samples.as_ptr().cast(),
                        int_samples.len() as i64,
                        b'i' as i8,
                    ),
                };

                let c_recs = unsafe {
                    ffi::oracle_pack_record(
                        format_ver,
                        512,
                        i16::from(enc.as_u8()),
                        c_sid.as_ptr(),
                        t0.0,
                        samprate,
                        2,
                        0,
                        c_extra.as_ptr(),
                        samples_ptr,
                        numsamples,
                        stype,
                        c_buf.as_mut_ptr(),
                        c_buf.len(),
                        &mut c_len,
                        &mut c_packed,
                    )
                };
                assert_eq!(c_recs, 1, "C pack failed for ver={format_ver}, enc={enc}");
                assert_eq!(rust_packed as i64, c_packed);
                assert_eq!(
                    rust_recs[0],
                    &c_buf[..c_len],
                    "byte-for-byte pack mismatch for ver={format_ver}, enc={enc}"
                );

                // Parse C output with Rust and Rust output with C
                let parsed = parse_record(&c_buf[..c_len]).unwrap();
                assert_eq!(parsed.header.format_version, format_ver);
                assert_eq!(parsed.header.encoding, enc);
                assert_eq!(parsed.header.source_id, sid);

                let mut out_fv = 0u8;
                let mut out_reclen = 0i32;
                let mut out_sid = [0i8; 64];
                let mut out_st = 0i64;
                let mut out_sr = 0.0f64;
                let mut out_enc = 0i16;
                let mut out_pub = 0u8;
                let mut out_flags = 0u8;
                let mut out_sc = 0i64;
                let mut out_crc = 0u32;
                let mut out_extra = [0i8; 256];
                let mut out_extralen = 0u16;
                let mut out_samples = vec![0u8; 4096];
                let mut out_stype = 0i8;
                let mut out_num = 0i64;

                let rc = unsafe {
                    ffi::oracle_parse_record(
                        rust_recs[0].as_ptr(),
                        rust_recs[0].len() as u64,
                        1,
                        1,
                        &mut out_fv,
                        &mut out_reclen,
                        out_sid.as_mut_ptr(),
                        out_sid.len(),
                        &mut out_st,
                        &mut out_sr,
                        &mut out_enc,
                        &mut out_pub,
                        &mut out_flags,
                        &mut out_sc,
                        &mut out_crc,
                        out_extra.as_mut_ptr(),
                        out_extra.len(),
                        &mut out_extralen,
                        out_samples.as_mut_ptr().cast(),
                        out_samples.len() as u64,
                        &mut out_stype,
                        &mut out_num,
                    )
                };
                assert_eq!(
                    rc, 0,
                    "C msr3_parse rejected Rust record ver={format_ver}, enc={enc}"
                );
                assert_eq!(out_fv, format_ver);
                assert_eq!(out_reclen as usize, parsed.header.record_len);
                assert_eq!(out_st, parsed.header.start_time.0);
                assert_eq!(out_sc as u32, parsed.header.sample_count);

                // Repack Steim2 parity: v2 <-> v3
                if format_ver == 2 && enc == Encoding::Steim2 {
                    let r_v3 = repack_to_v3(&rust_recs[0]).unwrap();
                    let mut c_v3 = vec![0u8; 4096];
                    let c_v3_len = unsafe {
                        ffi::oracle_repack_mseed3(
                            rust_recs[0].as_ptr(),
                            rust_recs[0].len() as u64,
                            c_v3.as_mut_ptr(),
                            c_v3.len() as u32,
                        )
                    };
                    assert!(c_v3_len > 0);
                    // Note: libmseed's msr3_data_bounds (unpack.c:1113) forgets +*dataoffset
                    // when trimming trailing zero Steim frames, leaving one extra zero frame
                    // (64B) in c_v3 vs r_v3; verify decoded samples & headers match identically,
                    // and repack_to_v2 is byte-for-byte identical.
                    let pr_v3 = parse_record(&r_v3).unwrap();
                    let pc_v3 = parse_record(&c_v3[..c_v3_len as usize]).unwrap();
                    assert_eq!(pr_v3.header.source_id, pc_v3.header.source_id);
                    assert_eq!(pr_v3.header.start_time, pc_v3.header.start_time);
                    assert_eq!(pr_v3.header.sample_count, pc_v3.header.sample_count);
                    assert_eq!(pr_v3.payload, pc_v3.payload);
                    assert_eq!(
                        pr_v3.decode_samples().unwrap(),
                        pc_v3.decode_samples().unwrap()
                    );

                    let r_v2 = repack_to_v2(&r_v3, 512).unwrap();
                    let mut c_v2 = vec![0u8; 512];
                    let c_v2_len = unsafe {
                        ffi::oracle_repack_mseed2(
                            r_v3.as_ptr(),
                            r_v3.len() as u64,
                            512,
                            c_v2.as_mut_ptr(),
                            c_v2.len() as u32,
                        )
                    };
                    assert_eq!(c_v2_len, 512);
                    assert_eq!(r_v2, c_v2);
                }
            }
        }
    }

    #[test]
    fn oracle_le_v2_record_and_time_correction_parity() {
        let mut rec = vec![0u8; 512];
        rec[0..6].copy_from_slice(b"000007");
        rec[6] = b'Q';
        rec[7] = b' ';
        rec[8..13].copy_from_slice(b"ANMO ");
        rec[13..15].copy_from_slice(b"00");
        rec[15..18].copy_from_slice(b"BHZ");
        rec[18..20].copy_from_slice(b"IU");
        rec[20..22].copy_from_slice(&2025u16.to_le_bytes());
        rec[22..24].copy_from_slice(&120u16.to_le_bytes());
        rec[24] = 14;
        rec[25] = 15;
        rec[26] = 16;
        rec[28..30].copy_from_slice(&2500u16.to_le_bytes());
        rec[30..32].copy_from_slice(&4u16.to_le_bytes());
        rec[32..34].copy_from_slice(&20i16.to_le_bytes());
        rec[34..36].copy_from_slice(&1i16.to_le_bytes());
        rec[36] = 0x00; // unapplied time_correction
        rec[39] = 2;
        rec[40..44].copy_from_slice(&(-5000i32).to_le_bytes()); // -0.5s
        rec[44..46].copy_from_slice(&64u16.to_le_bytes());
        rec[46..48].copy_from_slice(&48u16.to_le_bytes());

        // B1000
        rec[48..50].copy_from_slice(&1000u16.to_le_bytes());
        rec[50..52].copy_from_slice(&56u16.to_le_bytes());
        rec[52] = Encoding::Int32.as_u8();
        rec[53] = 0; // LE payload
        rec[54] = 9; // 512B

        // B1001
        rec[56..58].copy_from_slice(&1001u16.to_le_bytes());
        rec[58..60].copy_from_slice(&0u16.to_le_bytes());
        rec[60] = 99;
        rec[61] = 25; // +25 usec

        let samples = [10i32, -20, 30, -40];
        for (i, s) in samples.iter().enumerate() {
            rec[64 + i * 4..68 + i * 4].copy_from_slice(&s.to_le_bytes());
        }

        let r_parsed = parse_record(&rec).unwrap();
        let mut out_fv = 0u8;
        let mut out_reclen = 0i32;
        let mut out_sid = [0i8; 64];
        let mut out_st = 0i64;
        let mut out_sr = 0.0f64;
        let mut out_enc = 0i16;
        let mut out_pub = 0u8;
        let mut out_flags = 0u8;
        let mut out_sc = 0i64;
        let mut out_crc = 0u32;
        let mut out_extra = [0i8; 256];
        let mut out_extralen = 0u16;
        let mut out_samples = [0i32; 4];
        let mut out_stype = 0i8;
        let mut out_num = 0i64;

        let rc = unsafe {
            ffi::oracle_parse_record(
                rec.as_ptr(),
                rec.len() as u64,
                0,
                1,
                &mut out_fv,
                &mut out_reclen,
                out_sid.as_mut_ptr(),
                out_sid.len(),
                &mut out_st,
                &mut out_sr,
                &mut out_enc,
                &mut out_pub,
                &mut out_flags,
                &mut out_sc,
                &mut out_crc,
                out_extra.as_mut_ptr(),
                out_extra.len(),
                &mut out_extralen,
                out_samples.as_mut_ptr().cast(),
                16,
                &mut out_stype,
                &mut out_num,
            )
        };
        assert_eq!(rc, 0);
        assert_eq!(r_parsed.header.format_version, out_fv);
        assert_eq!(r_parsed.header.record_len, out_reclen as usize);
        assert_eq!(r_parsed.header.start_time.0, out_st);
        assert_eq!(r_parsed.header.sample_rate, out_sr);
        assert_eq!(r_parsed.header.pub_version, out_pub);
        assert_eq!(
            r_parsed.decode_samples().unwrap(),
            DecodedSamples::I32(out_samples.to_vec())
        );
    }
}
