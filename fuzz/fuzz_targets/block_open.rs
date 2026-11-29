//! Fuzz a whole block directory: index + one chunk segment + tombstones.
//!
//! The input is split into three length-prefixed slices so the fuzzer can
//! mutate each file independently.

#![no_main]

use std::io::Write;

use libfuzzer_sys::fuzz_target;
use tsdb_reader::{BlockReader, IndexReader, ReaderOptions, Tombstones};

fn split(data: &[u8]) -> (&[u8], &[u8], &[u8]) {
    let mut parts = [&data[..0], &data[..0], &data[..0]];
    let mut rest = data;
    for part in parts.iter_mut() {
        if rest.len() < 4 {
            *part = rest;
            rest = &rest[rest.len()..];
            continue;
        }
        let len = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
        let take = len.min(rest.len() - 4);
        *part = &rest[4..4 + take];
        rest = &rest[4 + take..];
    }
    (parts[0], parts[1], parts[2])
}

fuzz_target!(|data: &[u8]| {
    let (index_bytes, segment, tombstone_bytes) = split(data);

    // In-memory paths first: no filesystem needed.
    let index = match IndexReader::from_bytes(index_bytes.to_vec(), false) {
        Ok(i) => i,
        Err(_) => return,
    };
    let _ = index.validate_layout();
    let _ = index.scan_stats();
    for series in index.series(0).take(64) {
        if series.is_err() {
            break;
        }
    }

    // Then a real directory so block-level wiring is covered too.
    let dir = std::env::temp_dir().join("tsdb-reader-fuzz-block");
    if std::fs::create_dir_all(dir.join("chunks")).is_err() {
        return;
    }
    if std::fs::write(dir.join("index"), index_bytes).is_err() {
        return;
    }
    if std::fs::write(dir.join("chunks/000001"), segment).is_err() {
        return;
    }
    if let Ok(mut f) = std::fs::File::create(dir.join("tombstones")) {
        let _ = f.write_all(tombstone_bytes);
    }
    let _ = std::fs::write(
        dir.join("meta.json"),
        br#"{"ulid":"01ARZ3NDEKTSV4RRFFQ69G5FAV","minTime":0,"maxTime":1,"stats":{},"compaction":{},"version":1}"#,
    );

    let _ = Tombstones::open(&dir, false);
    if let Ok(block) = BlockReader::open(&dir, ReaderOptions::default()) {
        let _ = block.validate();
        let mut iter = block.samples(tsdb_reader::TimeRange::all());
        let mut emitted = 0;
        while let Ok(Some(_)) = iter.next_sample() {
            emitted += 1;
            if emitted > 10_000 {
                break;
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
});
