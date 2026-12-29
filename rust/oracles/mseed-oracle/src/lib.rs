//! Differential verification harness comparing pure-Rust `crust-mseed` against `libmseed 3.1.11`.

#[cfg(has_libmseed_oracle)]
pub mod ffi {
    use std::os::raw::{c_char, c_double, c_int, c_void};

    unsafe extern "C" {
        pub fn oracle_crc32c(input: *const u8, length: c_int, previous: u32) -> u32;
        pub fn oracle_sid2nslc(
            sid: *const c_char,
            net: *mut c_char,
            netsize: usize,
            sta: *mut c_char,
            stasize: usize,
            loc: *mut c_char,
            locsize: usize,
            chan: *mut c_char,
            chansize: usize,
        ) -> c_int;
        pub fn oracle_nslc2sid(
            sid: *mut c_char,
            sidlen: c_int,
            net: *const c_char,
            sta: *const c_char,
            loc: *const c_char,
            chan: *const c_char,
        ) -> c_int;
        pub fn oracle_time2nstime(
            year: c_int,
            yday: c_int,
            hour: c_int,
            min: c_int,
            sec: c_int,
            nsec: u32,
        ) -> i64;
        pub fn oracle_nstime2time(
            nstime: i64,
            year: *mut u16,
            yday: *mut u16,
            hour: *mut u8,
            min: *mut u8,
            sec: *mut u8,
            nsec: *mut u32,
        ) -> c_int;
        pub fn oracle_timestr2nstime(timestr: *const c_char) -> i64;
        pub fn oracle_nstime2timestr(
            nstime: i64,
            out: *mut c_char,
            outsize: usize,
            timeformat: c_int,
            subseconds: c_int,
        ) -> c_int;
        pub fn oracle_sampletime(time: i64, offset: i64, samprate: c_double) -> i64;
        pub fn oracle_readleapsecondfile(path: *const c_char) -> c_int;
        pub fn oracle_encode_steim1(
            input: *const i32,
            samplecount: u64,
            output: *mut u8,
            outputlen: u64,
            diff0: i32,
            byteswritten: *mut u32,
            swapflag: c_int,
        ) -> i64;
        pub fn oracle_encode_steim2(
            input: *const i32,
            samplecount: u64,
            output: *mut u8,
            outputlen: u64,
            diff0: i32,
            byteswritten: *mut u32,
            swapflag: c_int,
        ) -> i64;
        pub fn oracle_decode_data(
            input: *const u8,
            inputsize: u64,
            encoding: u8,
            samplecount: u64,
            output: *mut c_void,
            outputsize: u64,
            sampletype: *mut c_char,
            swapflag: i8,
        ) -> i64;
        #[allow(clippy::too_many_arguments)]
        pub fn oracle_parse_record(
            record: *const u8,
            recbuflen: u64,
            validate_crc: u8,
            unpack_data: u8,
            out_formatversion: *mut u8,
            out_reclen: *mut i32,
            out_sid: *mut c_char,
            out_sid_cap: usize,
            out_starttime: *mut i64,
            out_samprate: *mut c_double,
            out_encoding: *mut i16,
            out_pubversion: *mut u8,
            out_flags: *mut u8,
            out_samplecnt: *mut i64,
            out_crc: *mut u32,
            out_extra: *mut c_char,
            out_extra_cap: usize,
            out_extralen: *mut u16,
            out_samples: *mut c_void,
            out_samples_cap: u64,
            out_sampletype: *mut c_char,
            out_numsamples: *mut i64,
        ) -> c_int;
        #[allow(clippy::too_many_arguments)]
        pub fn oracle_pack_record(
            formatversion: u8,
            reclen: i32,
            encoding: i16,
            sid: *const c_char,
            starttime: i64,
            samprate: c_double,
            pubversion: u8,
            hdr_flags: u8,
            extra_json: *const c_char,
            samples: *const c_void,
            numsamples: i64,
            sampletype: c_char,
            out_buf: *mut u8,
            out_cap: usize,
            out_len: *mut usize,
            out_packedsamples: *mut i64,
        ) -> c_int;
        pub fn oracle_repack_mseed2(
            in_rec: *const u8,
            in_len: u64,
            target_reclen: i32,
            out_rec: *mut u8,
            out_cap: u32,
        ) -> c_int;
        pub fn oracle_repack_mseed3(
            in_rec: *const u8,
            in_len: u64,
            out_rec: *mut u8,
            out_cap: u32,
        ) -> c_int;
    }
}
