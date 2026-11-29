//! Tombstones reader.
//!
//! The on-disk layout produced by Prometheus is:
//! `magic(4) version(1) flag(1) [ref uvarint, mint varint, maxt varint]* crc32c(4)`.
//! The CRC covers everything after the magic (including version and flag).
//! Intervals are closed: `[mint, maxt]` (Prometheus `Interval.InBounds`).

use std::collections::HashMap;
use std::path::Path;

use crate::checksum;
use crate::error::{Error, Result};
use crate::varint;

const MAGIC_TOMBSTONE: u32 = 0x0130_BA30;

/// Deletion intervals loaded from a block's `tombstones` file.
///
/// Intervals are closed (`[mint, maxt]`) and merged on load, so a timestamp is
/// deleted if it falls inside any interval of its series. A missing file loads
/// as an empty set, which is what most blocks have.
#[derive(Debug, Default, Clone)]
pub struct Tombstones {
    intervals: HashMap<u64, Vec<(i64, i64)>>,
    raw_count: usize,
}

impl Tombstones {
    /// An empty set: nothing is deleted.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Loads `dir/tombstones`, treating a missing file as empty.
    pub fn open(dir: &Path, verify_crc: bool) -> Result<Self> {
        let path = dir.join("tombstones");
        let data = match std::fs::read(&path) {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e.into()),
        };
        if data.len() < 5 + 4 {
            return Err(Error::format("tombstones file too small"));
        }
        let magic = u32::from_be_bytes([data[0], data[1], data[2], data[3]]);
        if magic != MAGIC_TOMBSTONE {
            return Err(Error::format(format!(
                "invalid tombstones magic 0x{magic:08x}"
            )));
        }
        // Layout: magic(4) flag(1) stones... crc(4). The flag doubles as the
        // format version; CRC covers the stones only (excluding magic+flag).
        if data[4] != 1 {
            return Err(Error::Unsupported(format!(
                "tombstones format version {}",
                data[4]
            )));
        }

        let crc_pos = data.len() - 4;
        if verify_crc {
            let want = u32::from_be_bytes([
                data[crc_pos],
                data[crc_pos + 1],
                data[crc_pos + 2],
                data[crc_pos + 3],
            ]);
            checksum::verify(true, want, &data[5..crc_pos], "tombstones")?;
        }

        let mut pos = 5;
        let mut raw: Vec<(u64, i64, i64)> = Vec::new();
        while pos < crc_pos {
            let reference = varint::uvarint(&data, &mut pos)?;
            let mint = varint::varint(&data, &mut pos)?;
            let maxt = varint::varint(&data, &mut pos)?;
            // Tolerate zero padding at the end of the stones section.
            if reference == 0 && mint == 0 && maxt == 0 {
                continue;
            }
            raw.push((reference, mint, maxt));
        }

        let mut map: HashMap<u64, Vec<(i64, i64)>> = HashMap::new();
        for (r, mint, maxt) in &raw {
            map.entry(*r).or_default().push((*mint, *maxt));
        }
        for ivs in map.values_mut() {
            ivs.sort_unstable();
            let mut merged: Vec<(i64, i64)> = Vec::with_capacity(ivs.len());
            for &(mint, maxt) in ivs.iter() {
                if let Some(last) = merged.last_mut() {
                    // Closed intervals; merge touching ranges like Prometheus.
                    if mint <= last.1.saturating_add(1) {
                        last.1 = last.1.max(maxt);
                        continue;
                    }
                }
                merged.push((mint, maxt));
            }
            *ivs = merged;
        }

        Ok(Self {
            intervals: map,
            raw_count: raw.len(),
        })
    }

    /// Merged intervals for one series reference, empty if it has none.
    pub fn intervals(&self, series_ref: u64) -> &[(i64, i64)] {
        self.intervals
            .get(&series_ref)
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Number of tombstone intervals (after merging).
    pub fn total(&self) -> usize {
        self.intervals.values().map(|v| v.len()).sum()
    }

    /// Number of raw stones as stored on disk.
    pub fn raw_count(&self) -> usize {
        self.raw_count
    }

    /// Number of series that have at least one interval.
    pub fn series_count(&self) -> usize {
        self.intervals.len()
    }

    /// Iterates every series reference with its merged intervals.
    pub fn iter_raw(&self) -> impl Iterator<Item = (&u64, &Vec<(i64, i64)>)> {
        self.intervals.iter()
    }

    /// True when `ts` falls inside one of `series_ref`'s intervals.
    pub fn is_deleted(&self, series_ref: u64, ts: i64) -> bool {
        is_deleted(self.intervals(series_ref), ts)
    }

    /// True when every timestamp of `[mint, maxt]` is deleted.
    ///
    /// Handy to skip a whole chunk (or a whole series) without walking its
    /// samples. Because intervals are merged, full coverage means exactly one
    /// interval containing the whole request.
    pub fn is_deleted_range(&self, series_ref: u64, mint: i64, maxt: i64) -> bool {
        if maxt < mint {
            return false;
        }
        let intervals = self.intervals(series_ref);
        match find_interval(intervals, mint) {
            Some(i) => intervals[i].0 <= mint && intervals[i].1 >= maxt,
            None => false,
        }
    }

    /// Adds a deletion interval and re-merges that series.
    ///
    /// Intended for tools that build an in-memory set (tests, filters applied
    /// by a caller) rather than for reconstructing a block's file.
    pub fn insert(&mut self, series_ref: u64, mint: i64, maxt: i64) {
        if maxt < mint {
            return;
        }
        let intervals = self.intervals.entry(series_ref).or_default();
        intervals.push((mint, maxt));
        intervals.sort_unstable();
        let mut merged: Vec<(i64, i64)> = Vec::with_capacity(intervals.len());
        for &(a, b) in intervals.iter() {
            match merged.last_mut() {
                Some(last) if a <= last.1.saturating_add(1) => last.1 = last.1.max(b),
                _ => merged.push((a, b)),
            }
        }
        *intervals = merged;
        self.raw_count += 1;
    }
}

/// Index of the interval that could contain `ts`, if any.
///
/// `intervals` is sorted and merged, so a binary search replaces the linear
/// scan once a series has many deletions (compaction-heavy blocks).
fn find_interval(intervals: &[(i64, i64)], ts: i64) -> Option<usize> {
    if intervals.len() <= 8 {
        return intervals
            .iter()
            .position(|&(mint, maxt)| ts >= mint && ts <= maxt);
    }
    let idx = intervals.partition_point(|&(_, maxt)| maxt < ts);
    match intervals.get(idx) {
        Some(&(mint, maxt)) if ts >= mint && ts <= maxt => Some(idx),
        _ => None,
    }
}

/// Tests a timestamp against an already-sorted interval list.
///
/// Exposed separately so callers that keep their own interval lists do not have
/// to build a [`Tombstones`] value.
#[inline]
pub fn is_deleted(intervals: &[(i64, i64)], ts: i64) -> bool {
    if intervals.is_empty() {
        return false;
    }
    // A linear scan beats a binary search for the usual one or two intervals;
    // `find_interval` switches strategy for long lists.
    find_interval(intervals, ts).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_interval() {
        let ivs = [(10, 20)];
        assert!(!is_deleted(&ivs, 9));
        assert!(is_deleted(&ivs, 10));
        assert!(is_deleted(&ivs, 20));
        assert!(!is_deleted(&ivs, 21));
    }

    #[test]
    fn insert_merges_and_lookup_matches() {
        let mut t = Tombstones::empty();
        t.insert(7, 10, 20);
        t.insert(7, 30, 40);
        t.insert(7, 21, 29);
        assert_eq!(t.intervals(7), &[(10, 40)]);
        assert!(t.is_deleted(7, 10));
        assert!(t.is_deleted(7, 40));
        assert!(!t.is_deleted(7, 41));
        assert!(t.is_deleted_range(7, 12, 38));
        assert!(!t.is_deleted_range(7, 9, 38));
        assert!(!t.is_deleted_range(7, 12, 41));
        assert!(!t.is_deleted_range(8, 12, 38));
    }

    #[test]
    fn long_interval_lists_use_the_binary_search_path() {
        let mut t = Tombstones::empty();
        for i in 0..50 {
            let base = i * 100;
            t.insert(1, base, base + 10);
        }
        assert_eq!(t.intervals(1).len(), 50);
        for i in 0..50 {
            let base = i * 100;
            assert!(t.is_deleted(1, base));
            assert!(t.is_deleted(1, base + 10));
            assert!(!t.is_deleted(1, base + 11));
            assert!(!t.is_deleted(1, base - 1));
        }
        assert!(t.is_deleted_range(1, 2500, 2510));
        assert!(!t.is_deleted_range(1, 2505, 2600));
    }

    #[test]
    fn inverted_intervals_are_ignored_on_insert() {
        let mut t = Tombstones::empty();
        t.insert(1, 10, 5);
        assert!(t.intervals(1).is_empty());
        assert_eq!(t.raw_count(), 0);
    }

    #[test]
    fn merge_touching() {
        let mut ivs = vec![(1, 5), (6, 9), (20, 30)];
        ivs.sort_unstable();
        let mut merged: Vec<(i64, i64)> = Vec::new();
        for &(a, b) in &ivs {
            if let Some(last) = merged.last_mut() {
                if a <= last.1 + 1 {
                    last.1 = last.1.max(b);
                    continue;
                }
            }
            merged.push((a, b));
        }
        assert_eq!(merged, vec![(1, 9), (20, 30)]);
    }
}
