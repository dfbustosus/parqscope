#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(s) = std::str::from_utf8(data) {
        let _ = parqscope::server::range::parse_range_header(s, 1024 * 1024);
        let _ = parqscope::server::range::parse_range_header(s, 0);
    }
});
