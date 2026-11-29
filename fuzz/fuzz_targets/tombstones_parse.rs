//! Fuzz the tombstones parser through a real block directory.

#![no_main]

use std::io::Write;

use libfuzzer_sys::fuzz_target;
use tsdb_reader::Tombstones;

fuzz_target!(|data: &[u8]| {
    let dir = std::env::temp_dir().join("tsdb-reader-fuzz-tombstones");
    if std::fs::create_dir_all(&dir).is_err() {
        return;
    }
    let path = dir.join("tombstones");
    let mut file = match std::fs::File::create(&path) {
        Ok(f) => f,
        Err(_) => return,
    };
    if file.write_all(data).is_err() {
        return;
    }
    drop(file);
    let tombstones = match Tombstones::open(&dir, true) {
        Ok(t) => t,
        Err(_) => return,
    };
    // Querying the parsed set must also be panic-free.
    for (reference, intervals) in tombstones.iter_raw() {
        let _ = tombstones.is_deleted(*reference, 0);
        for (mint, maxt) in intervals {
            let _ = tombstones.is_deleted_range(*reference, *mint, *maxt);
        }
    }
    let _ = std::fs::remove_file(&path);
});
