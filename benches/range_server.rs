use criterion::{criterion_group, criterion_main, Criterion};
use parqscope::server::range::parse_range_header;

fn bench_range_parser(c: &mut Criterion) {
    let headers = [
        "bytes=0-65535",
        "bytes=-8",
        "bytes=1048576-",
        "bytes=0-4095, 8192-16383, 65536-131071",
    ];
    c.bench_function("parse_range_header_mix", |b| {
        b.iter(|| {
            for h in &headers {
                std::hint::black_box(parse_range_header(h, 16_777_216));
            }
        })
    });
}

criterion_group!(benches, bench_range_parser);
criterion_main!(benches);
