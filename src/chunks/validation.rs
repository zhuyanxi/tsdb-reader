//! Structural checks for chunk segments.
//!
//! `ChunkReader::open` already rejects a header that is not a chunk segment and
//! a file list with gaps. These checks go further and verify that the records
//! tile the segment exactly (no gaps, no overlaps, no trailing bytes) and that
//! every reference the index hands out points at a decodable record.

use crate::chunkenc;
use crate::error::{Error, Result};

use super::segment::{
    check_header, record_bounds, RecordBounds, MAX_LEN_FIELD, SEGMENT_HEADER_SIZE,
};
use super::ChunkReader;

/// Prepends context to a format error without nesting the `invalid format:`
/// prefix twice.
fn contextual(prefix: String, err: Error) -> Error {
    match err {
        Error::Format(msg) => Error::Format(format!("{prefix}: {msg}")),
        other => other,
    }
}

/// What a segment walk found.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SegmentReport {
    /// Number of segment files.
    pub segments: usize,
    /// Number of chunk records across all segments.
    pub records: u64,
    /// Total bytes of all segments.
    pub bytes: u64,
}

impl ChunkReader {
    /// Walks every record of every segment, validating the framing.
    ///
    /// This reads only headers: no chunk body is decoded and no CRC is
    /// computed, so it stays cheap even for multi-gigabyte blocks. A segment
    /// must be tiled exactly by its records; Prometheus never pads a segment,
    /// so leftover bytes mean corruption or a mismatched file.
    pub fn validate_segments(&self) -> Result<SegmentReport> {
        let mut report = SegmentReport {
            segments: self.segment_count(),
            records: 0,
            bytes: self.bytes(),
        };
        for seq in 0..self.segment_count() {
            let seg = self.segment(seq).ok_or_else(|| {
                Error::format(format!("chunk segment {seq} disappeared from the reader"))
            })?;
            check_header(seg, seq as u64)?;
            let mut pos = SEGMENT_HEADER_SIZE;
            while pos < seg.len() {
                if seg.len() - pos < MAX_LEN_FIELD {
                    return Err(Error::format(format!(
                        "chunk segment {seq}: {} trailing bytes at {pos}",
                        seg.len() - pos
                    )));
                }
                let offset = u32::try_from(pos)
                    .map_err(|_| Error::format(format!("segment {seq} is larger than 4 GiB")))?;
                let bounds = record_bounds(seg, offset)
                    .map_err(|e| contextual(format!("chunk segment {seq} at offset {pos}"), e))?;
                let enc = seg[bounds.encoding];
                if !chunkenc::is_known_encoding(enc) {
                    return Err(Error::format(format!(
                        "chunk segment {seq} at offset {pos}: unknown encoding {enc}"
                    )));
                }
                report.records += 1;
                pos = bounds.crc_end;
            }
            if pos != seg.len() {
                return Err(Error::format(format!(
                    "chunk segment {seq}: records end at {pos}, file has {} bytes",
                    seg.len()
                )));
            }
        }
        Ok(report)
    }

    /// Checks that `reference` points at a framed record with a known encoding.
    ///
    /// Mirrors what [`ChunkReader::chunk`] enforces, minus the CRC and without
    /// handing out a slice, so a whole index can be validated cheaply.
    pub fn validate_reference(&self, reference: u64) -> Result<()> {
        let segment = (reference >> 32) as u32;
        let offset = reference as u32;
        let seg = self.segment(segment as usize).ok_or_else(|| {
            Error::format(format!(
                "chunk reference {reference:#x}: segment {segment} out of range ({})",
                self.segment_count()
            ))
        })?;
        let bounds: RecordBounds = record_bounds(seg, offset)?;
        let enc = seg[bounds.encoding];
        if !chunkenc::is_known_encoding(enc) {
            return Err(Error::format(format!(
                "chunk reference {reference:#x}: unknown encoding {enc}"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunkenc::ENC_XOR;
    use std::path::PathBuf;

    fn segment_with(encoding: u8, data: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.push(encoding);
        body.extend_from_slice(data);

        let mut seg = Vec::new();
        seg.extend_from_slice(&0x85BD_40DDu32.to_be_bytes());
        seg.push(1);
        seg.extend_from_slice(&[0, 0, 0]);
        let mut len = Vec::new();
        let mut v = data.len() as u64;
        loop {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            len.push(b);
            if v == 0 {
                break;
            }
        }
        seg.extend_from_slice(&len);
        seg.extend_from_slice(&body);
        seg.extend_from_slice(&crc32c::crc32c(&body).to_be_bytes());
        seg
    }

    fn reader(files: &[Vec<u8>]) -> ChunkReader {
        ChunkReader::from_segments(files.to_vec(), true).unwrap()
    }

    #[test]
    fn a_clean_segment_tiles_exactly() {
        let r = reader(&[segment_with(ENC_XOR, &[1, 2, 3])]);
        let report = r.validate_segments().unwrap();
        assert_eq!(report.segments, 1);
        assert_eq!(report.records, 1);
        assert!(report.bytes > 0);
        r.validate_reference(SEGMENT_HEADER_SIZE as u64).unwrap();
    }

    #[test]
    fn trailing_bytes_are_reported() {
        let mut seg = segment_with(ENC_XOR, &[1, 2, 3]);
        seg.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        let r = reader(&[seg]);
        // Six zero bytes are too short for a length prefix, so the walk stops
        // on them rather than silently accepting a padded segment.
        let error = r.validate_segments().unwrap_err();
        assert!(error.to_string().contains("chunk segment 0"), "{error}");
    }

    #[test]
    fn unknown_encodings_are_reported() {
        let r = reader(&[segment_with(99, &[1, 2, 3])]);
        let error = r.validate_segments().unwrap_err();
        assert!(error.to_string().contains("unknown encoding 99"), "{error}");
        let error = r
            .validate_reference(SEGMENT_HEADER_SIZE as u64)
            .unwrap_err();
        assert!(error.to_string().contains("unknown encoding"), "{error}");
    }

    #[test]
    fn references_into_the_header_are_rejected() {
        let r = reader(&[segment_with(ENC_XOR, &[1])]);
        assert!(r.validate_reference(0).is_err());
        assert!(r.validate_reference(1 << 32).is_err());
    }

    #[test]
    fn the_vendored_block_walks_cleanly() {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/data/block/01M70C8VV61N5H5VWXB17HQQ1R/chunks");
        let r = ChunkReader::open(&dir, true, false).unwrap();
        let report = r.validate_segments().unwrap();
        assert_eq!(report.segments, 1);
        assert!(report.records > 0);
    }
}
