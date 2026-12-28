use criterion::{criterion_group, criterion_main, Criterion};
use parqscope::analyze::{analyze_overlaps, attribute_to_regions};
use parqscope::parquet_map::{ByteRegion, RegionKind};
use parqscope::trace::ByteRange;

fn bench_intervals(c: &mut Criterion) {
    let regions: Vec<ByteRegion> = (0..4096_u64)
        .map(|i| ByteRegion {
            start: i * 4096,
            end: (i + 1) * 4096,
            kind: RegionKind::DataPage,
            row_group: Some((i / 64) as usize),
            column_index: Some((i % 64) as usize),
            column_name: None,
            page_index: Some(0),
            compression: None,
            uncompressed_bytes: None,
            row_count: None,
            min_value: None,
            max_value: None,
            null_count: None,
            is_null_page: None,
        })
        .collect();

    let items: Vec<(u64, ByteRange)> = (0..1024_u64)
        .map(|i| {
            let start = (i * 12_000) % (4096 * 4096 - 16_384);
            (i + 1, ByteRange::new(start, start + 16_384))
        })
        .collect();

    c.bench_function("analyze_overlaps_1024", |b| {
        b.iter(|| std::hint::black_box(analyze_overlaps(&items)))
    });

    c.bench_function("attribute_to_regions_4096x1024", |b| {
        b.iter(|| std::hint::black_box(attribute_to_regions(&regions, &items)))
    });
}

criterion_group!(benches, bench_intervals);
criterion_main!(benches);
