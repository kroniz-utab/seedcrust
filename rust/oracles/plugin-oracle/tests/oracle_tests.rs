#[cfg(has_seedlink_plugin_oracle)]
mod differential {
    use std::ffi::CString;
    use std::fs::File;
    use std::os::fd::FromRawFd;

    use crust_mseed::{
        Encoding, NsTime, PackOptions, SampleSlice, SourceId, detect_record_len, pack_v2,
    };
    use plugin_oracle::ffi;
    use seedcrust::drivers::legacy_pipe::{
        LegacyPipeFrame, PLUGIN_HEADER_SIZE, PluginPacketType, read_legacy_pipe_frame,
    };

    fn make_ms2(net: &str, sta: &str, cha: &str, reclen: usize) -> Vec<u8> {
        let sid = SourceId::from_nslc(net, sta, "00", cha).unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 5, 1, 12, 0, 0, 0).unwrap();
        let mut opts = PackOptions::new(sid, t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = reclen;
        pack_v2(&opts, SampleSlice::I32(&[10, 20, 30, 40, 50]))
            .unwrap()
            .0
            .pop()
            .unwrap()
    }

    #[test]
    fn fd63_lp64_header_layout_and_wire_frames_match_plugin_c() {
        let size = unsafe { ffi::oracle_plugin_header_size() };
        assert_eq!(size, PLUGIN_HEADER_SIZE);

        let mut offsets = [0usize; 12];
        unsafe { ffi::oracle_plugin_header_offsets(offsets.as_mut_ptr()) };
        assert_eq!(offsets, [0, 4, 14, 24, 28, 32, 36, 40, 44, 48, 52, 56]);

        let mut fds = [0 as libc::c_int; 2];
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        let read_fd = fds[0];
        let write_fd = fds[1];

        let station = CString::new("XX.TEST").unwrap();
        let channel = CString::new("BHZ").unwrap();
        let log_msg = CString::new("hello from plugin.c").unwrap();
        let ms2 = make_ms2("XX", "TEST", "BHZ", 512);
        let samples = [100i32, 200, 300, 400];

        let sender = std::thread::spawn(move || {
            let r1 = unsafe {
                ffi::oracle_emit_fd63_mseed(
                    write_fd,
                    station.as_ptr(),
                    ms2.as_ptr().cast(),
                    ms2.len() as libc::c_int,
                )
            };
            assert_eq!(r1, 512);

            let r2 = unsafe {
                ffi::oracle_emit_fd63_log(
                    write_fd,
                    station.as_ptr(),
                    2024,
                    122,
                    12,
                    30,
                    45,
                    123456,
                    log_msg.as_ptr(),
                )
            };
            assert!(r2 > 0);

            let r3 = unsafe {
                ffi::oracle_emit_fd63_raw(
                    write_fd,
                    station.as_ptr(),
                    channel.as_ptr(),
                    2024,
                    122,
                    12,
                    31,
                    0,
                    0,
                    0,
                    100,
                    samples.as_ptr(),
                    samples.len() as libc::c_int,
                )
            };
            assert_eq!(r3, (samples.len() * 4) as libc::c_int);

            unsafe { libc::close(write_fd) };
        });

        let mut reader = unsafe { File::from_raw_fd(read_fd) };

        let f1 = read_legacy_pipe_frame(&mut reader).unwrap().unwrap();
        match f1 {
            LegacyPipeFrame::Mseed { header, record } => {
                assert_eq!(header.packtype, PluginPacketType::Mseed as i32);
                assert_eq!(header.station, "XX.TEST");
                assert_eq!(header.data_size, 512);
                assert_eq!(record.len(), 512);
            }
            other => panic!("expected Mseed frame, got {other:?}"),
        }

        let f2 = read_legacy_pipe_frame(&mut reader).unwrap().unwrap();
        match f2 {
            LegacyPipeFrame::Log { header, message } => {
                assert_eq!(header.packtype, PluginPacketType::Log as i32);
                assert_eq!(header.station, "XX.TEST");
                assert_eq!(
                    (
                        header.year,
                        header.yday,
                        header.hour,
                        header.minute,
                        header.second,
                        header.usec
                    ),
                    (2024, 122, 12, 30, 45, 123456)
                );
                assert_eq!(message, "hello from plugin.c");
            }
            other => panic!("expected Log frame, got {other:?}"),
        }

        let f3 = read_legacy_pipe_frame(&mut reader).unwrap().unwrap();
        match f3 {
            LegacyPipeFrame::UnsupportedRaw {
                packtype,
                station,
                channel,
                payload_bytes,
            } => {
                assert_eq!(packtype, PluginPacketType::RawDataTime as i32);
                assert_eq!(station, "XX.TEST");
                assert_eq!(channel, "BHZ");
                assert_eq!(payload_bytes, 16);
            }
            other => panic!("expected UnsupportedRaw frame, got {other:?}"),
        }

        assert!(read_legacy_pipe_frame(&mut reader).unwrap().is_none());
        sender.join().unwrap();
    }

    #[test]
    fn seedutil_find_reclen_parity_with_detect_record_len() {
        for reclen in [256usize, 512, 1024, 4096] {
            let rec = make_ms2("IU", "ANMO", "BHZ", reclen);
            let c_len = unsafe {
                ffi::oracle_seedutil_find_reclen(rec.as_ptr().cast(), rec.len() as libc::c_int)
            };
            let (ver, rust_len) = detect_record_len(&rec).unwrap();
            assert_eq!(ver, 2);
            assert_eq!(c_len as usize, reclen);
            assert_eq!(rust_len, reclen);
        }
    }
}
