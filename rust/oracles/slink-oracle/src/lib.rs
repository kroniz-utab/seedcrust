//! Differential C-ABI verification harness comparing `crust-slink-proto` and
//! `crust-recordstream` against EarthScope `libslink 4.4.0`.

#[cfg(has_libslink_oracle)]
pub mod ffi {
    use std::os::raw::{c_char, c_double, c_int};

    unsafe extern "C" {
        pub fn oracle_globmatch(string: *const c_char, pattern: *const c_char) -> c_int;
        pub fn oracle_doy2md(
            year: c_int,
            jday: c_int,
            month: *mut c_int,
            mday: *mut c_int,
        ) -> c_int;
        pub fn oracle_isodatetime(
            out: *mut c_char,
            out_cap: usize,
            datetime: *const c_char,
        ) -> c_int;
        pub fn oracle_commadatetime(
            out: *mut c_char,
            out_cap: usize,
            datetime: *const c_char,
        ) -> c_int;
        pub fn oracle_v3to4selector(
            out: *mut c_char,
            out_cap: c_int,
            selector: *const c_char,
        ) -> c_int;
        pub fn oracle_payload_info(
            format: u8,
            payload: *const c_char,
            payload_len: u32,
            sourceid: *mut c_char,
            sourceid_size: usize,
            starttimestr: *mut c_char,
            starttimestr_size: usize,
            samplerate: *mut c_double,
            samplecount: *mut u32,
        ) -> c_int;
    }
}
