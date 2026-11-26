//! Differential C-ABI verification harness comparing `seedcrust`'s `legacy_pipe` (`fd 63`)
//! framing and `mseedscan` record length detection against `reference/seedlink`.

#[cfg(has_seedlink_plugin_oracle)]
pub mod ffi {
    use std::os::raw::{c_char, c_int, c_void};

    unsafe extern "C" {
        pub fn oracle_plugin_header_size() -> usize;
        pub fn oracle_plugin_header_offsets(out: *mut usize);
        pub fn oracle_emit_fd63_mseed(
            pipe_write_fd: c_int,
            station: *const c_char,
            dataptr: *const c_void,
            packet_size: c_int,
        ) -> c_int;
        pub fn oracle_emit_fd63_log(
            pipe_write_fd: c_int,
            station: *const c_char,
            year: c_int,
            yday: c_int,
            hour: c_int,
            minute: c_int,
            second: c_int,
            usec: c_int,
            msg: *const c_char,
        ) -> c_int;
        pub fn oracle_emit_fd63_raw(
            pipe_write_fd: c_int,
            station: *const c_char,
            channel: *const c_char,
            year: c_int,
            yday: c_int,
            hour: c_int,
            minute: c_int,
            second: c_int,
            usec: c_int,
            usec_correction: c_int,
            timing_quality: c_int,
            dataptr: *const i32,
            number_of_samples: c_int,
        ) -> c_int;
        pub fn oracle_seedutil_find_reclen(msrecord: *const c_char, maxheaderlen: c_int) -> c_int;
    }
}
