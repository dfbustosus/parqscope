#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = parqscope::parquet_map::decode_parquet_bytes("fuzz.parquet", data);
});
