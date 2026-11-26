//! Differential oracle tests verifying `crust-slink-proto` and `crust-recordstream` against
//! EarthScope `libslink 4.4.0` (`globmatch.c`, `genutils.c`, `payload.c`, and `statefile.c` specs).

#[cfg(has_libslink_oracle)]
mod differential {
    use std::ffi::{CStr, CString};
    use std::os::raw::c_int;

    use crust_mseed::{
        Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2, pack_v3, parse_header,
    };
    use crust_recordstream::{StateFile, StateFileFormat};
    use crust_slink_proto::{
        doy_to_md, glob_match, to_comma_datetime, to_iso_datetime, v3_to_v4_selector,
    };
    use slink_oracle::ffi;

    #[test]
    fn oracle_globmatch_parity_with_libslink() {
        let cases = [
            ("abc", "abc"),
            ("abc", "abd"),
            ("abc", "ab"),
            ("ab", "abc"),
            ("", ""),
            ("a", ""),
            ("", "*"),
            ("abc", "a?c"),
            ("ac", "a?c"),
            ("abc", "???"),
            ("ab", "???"),
            ("anything.txt", "*.txt"),
            ("x", "*"),
            ("aXbXc", "a*c"),
            ("ac", "a*c"),
            ("aaaa", "a*a*a"),
            ("aaab", "a*a*a"),
            ("aXaXaXb", "a*b"),
            ("XX_TEST", "XX_*"),
            ("BHZ", "**"),
            ("b", "[abc]"),
            ("d", "[abc]"),
            ("M", "[A-Z]"),
            ("m", "[A-Z]"),
            ("d", "[!abc]"),
            ("a", "[!abc]"),
            ("d", "[^abc]"),
            ("a", "[^abc]"),
            ("]", "[]a]"),
            ("a", "[]a]"),
            ("-", "[-az]"),
            ("z", "[-az]"),
            ("m", "[-az]"),
            ("BHZ", "[BLH]HZ"),
            ("m", "[z-a]"),
            ("z", "[z-a]"),
            ("a", "[z-a]"),
            ("-", "[z-a]"),
            ("*", "\\*"),
            ("x", "\\*"),
            ("?", "\\?"),
            ("[", "\\["),
            ("*.txt", "\\**.txt"),
            ("a", "[abc"),
            ("\\", "\\"),
            ("00_B_H_Z", "00_B_H_?"),
            ("00_B_H_Z", "*_B_H_?"),
            ("IU_ANMO", "IU_A*O"),
        ];

        for (s, p) in cases {
            let cs = CString::new(s).unwrap();
            let cp = CString::new(p).unwrap();
            let c_res = unsafe { ffi::oracle_globmatch(cs.as_ptr(), cp.as_ptr()) } != 0;
            let r_res = glob_match(s, p);
            assert_eq!(r_res, c_res, "glob_match mismatch on ({s:?}, {p:?})");
        }
    }

    #[test]
    fn oracle_genutils_doy_datetime_and_selectors_parity() {
        for year in [1899, 1900, 2023, 2024, 2100, 2101] {
            for yday in [0, 1, 59, 60, 61, 365, 366, 367] {
                let mut cm: c_int = -1;
                let mut cd: c_int = -1;
                let c_rc = unsafe { ffi::oracle_doy2md(year, yday, &mut cm, &mut cd) };
                let r_res = doy_to_md(year, yday);
                match (c_rc, r_res) {
                    (0, Ok((rm, rd))) => {
                        assert_eq!((rm as c_int, rd as c_int), (cm, cd), "({year}, {yday})");
                    }
                    (-1, Err(_)) => {}
                    other => panic!("doy2md mismatch for ({year}, {yday}): {other:?}"),
                }
            }
        }

        let times = [
            "2024,08,03,17,23,18",
            "2024-08-03T17:23:18.5",
            "2024-08-03T17:23:18.5Z",
            "2024,08,03",
            "2024/08/03",
            "2024,08,03,17,23,18,5,9",
        ];
        for t in times {
            let ct = CString::new(t).unwrap();
            let mut iso_buf = vec![0u8; 64];
            let c_iso_rc = unsafe {
                ffi::oracle_isodatetime(iso_buf.as_mut_ptr().cast(), iso_buf.len(), ct.as_ptr())
            };
            let r_iso = to_iso_datetime(t);
            match (c_iso_rc, r_iso) {
                (0, Ok(rs)) => {
                    let cs = unsafe { CStr::from_ptr(iso_buf.as_ptr().cast()) }
                        .to_str()
                        .unwrap();
                    assert_eq!(rs, cs, "isodatetime mismatch on {t:?}");
                }
                (-1, Err(_)) => {}
                other => panic!("isodatetime mismatch on {t:?}: {other:?}"),
            }

            let mut comma_buf = vec![0u8; 64];
            let c_com_rc = unsafe {
                ffi::oracle_commadatetime(
                    comma_buf.as_mut_ptr().cast(),
                    comma_buf.len(),
                    ct.as_ptr(),
                )
            };
            let r_com = to_comma_datetime(t);
            match (c_com_rc, r_com) {
                (0, Ok(rs)) => {
                    let cs = unsafe { CStr::from_ptr(comma_buf.as_ptr().cast()) }
                        .to_str()
                        .unwrap();
                    assert_eq!(rs, cs, "commadatetime mismatch on {t:?}");
                }
                (-1, Err(_)) => {}
                other => panic!("commadatetime mismatch on {t:?}: {other:?}"),
            }
        }

        let selectors = [
            "BHZ", "00BHZ", "--BHZ", "EH?.D", "0BHZ", "!BHZ", "!00BHZ", "!--BHZ", "!EH?.D", "!",
            "!!BHZ", "BH", "B#Z",
        ];
        for sel in selectors {
            let cs = CString::new(sel).unwrap();
            let mut out = vec![0u8; 32];
            let c_rc = unsafe {
                ffi::oracle_v3to4selector(out.as_mut_ptr().cast(), out.len() as c_int, cs.as_ptr())
            };
            let r_res = v3_to_v4_selector(sel);
            match (c_rc, r_res) {
                (0, Ok(rs)) => {
                    let c_str = unsafe { CStr::from_ptr(out.as_ptr().cast()) }
                        .to_str()
                        .unwrap();
                    assert_eq!(rs, c_str, "v3to4selector mismatch on {sel:?}");
                }
                (-1, Err(_)) => {}
                other => panic!("v3to4selector mismatch on {sel:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn oracle_payload_info_and_statefile_fixtures_parity() {
        let sid = SourceId::parse("FDSN:XX_TEST_00_B_H_Z").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 8, 3, 17, 23, 18, 123_456_000).unwrap();
        let mut opts2 = PackOptions::new(sid.clone(), t, 40.0);
        opts2.encoding = Encoding::Steim2;
        opts2.record_len = 512;
        let ms2 = pack_v2(&opts2, SampleSlice::I32(&[1, 2, 3, 4]))
            .unwrap()
            .0
            .pop()
            .unwrap();

        let opts3 = PackOptions::new(sid.clone(), t, 100.0);
        let ms3 = pack_v3(&opts3, SampleSlice::I32(&[10, 20, 30]))
            .unwrap()
            .0
            .pop()
            .unwrap();

        for (fmt_byte, rec) in [(b'2', ms2), (b'3', ms3)] {
            let mut c_sid = vec![0u8; 64];
            let mut c_ts = vec![0u8; 40];
            let mut c_sr = 0.0f64;
            let mut c_cnt = 0u32;
            let rc = unsafe {
                ffi::oracle_payload_info(
                    fmt_byte,
                    rec.as_ptr().cast(),
                    rec.len() as u32,
                    c_sid.as_mut_ptr().cast(),
                    c_sid.len(),
                    c_ts.as_mut_ptr().cast(),
                    c_ts.len(),
                    &mut c_sr,
                    &mut c_cnt,
                )
            };
            assert_eq!(rc, 0);
            let c_sid_str = unsafe { CStr::from_ptr(c_sid.as_ptr().cast()) }
                .to_str()
                .unwrap();
            let hdr = parse_header(&rec).unwrap();
            assert_eq!(hdr.source_id.as_urn(), c_sid_str);
            assert_eq!(hdr.sample_rate_hz(), c_sr);
            assert_eq!(hdr.sample_count, c_cnt);
        }

        // Statefile fixture checks mirroring libslink/tests/test_statefile.c
        let v2_fixture = "#V2 StationID  Sequence  [Timestamp]\n\
                          XX_TEST 100 2024-08-03T17:23:18.123456789Z\n\
                          XX_TST2 UNSET\n\
                          # comment\n\
                          \n\
                          JUSTONEFIELD\n\
                          XX_BAD1 -2\n\
                          XX_BAD2 +5\n\
                          XX_BAD3 99999999999999999999999\n";
        let (sf, warnings) = StateFile::parse(v2_fixture);
        assert_eq!(sf.entries.len(), 2);
        assert_eq!(warnings.len(), 4);
        assert_eq!(sf.entries[0].sequence, Some(100));
        assert_eq!(sf.entries[1].sequence, None);

        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("state");
        sf.write_atomic(&path, StateFileFormat::V2).unwrap();
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(content.starts_with("#V2 StationID  Sequence  [Timestamp]\n"));
    }
}
