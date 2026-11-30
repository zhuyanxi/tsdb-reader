//! Fuzz the index reader: TOC, symbols, series iteration and stats scan.

#![no_main]

use libfuzzer_sys::fuzz_target;
use tsdb_reader::{IndexReader, Postings};

fuzz_target!(|data: &[u8]| {
    // CRC verification is exercised by the crc-enabled build; parse errors must
    // never panic in either configuration.
    let reader = match IndexReader::from_bytes(data.to_vec(), true) {
        Ok(r) => r,
        Err(_) => return,
    };
    let _ = reader.validate_layout();
    let _ = reader.scan_stats();
    let _ = reader.validate_postings();
    for name in reader.label_names().unwrap_or_default().iter().take(4) {
        for value in reader.label_values(name).unwrap_or_default().iter().take(4) {
            if let Ok(mut p) = reader.postings(name, value) {
                for _ in 0..16 {
                    if !matches!(p.next(), Ok(Some(_))) {
                        break;
                    }
                }
            }
        }
    }
    if let Ok(mut all) = reader.all_postings() {
        for _ in 0..16 {
            if !matches!(all.next(), Ok(Some(_))) {
                break;
            }
        }
    }
    let mut seen = 0usize;
    for series in reader.series(0) {
        match series {
            Ok(_) => seen += 1,
            Err(_) => break,
        }
        // Stop early on absurdly large inputs to keep each iteration short.
        if seen > 10_000 {
            break;
        }
    }
});
