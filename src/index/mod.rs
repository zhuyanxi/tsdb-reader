//! Prometheus TSDB index reader (format v1/v2/v3).
//!
//! Only the symbols and series sections are used: a full export does not need
//! the postings engine, so we deliberately avoid building any label index in
//! memory. Series are visited sequentially in lexicographic label order, which
//! is also the physical order of their chunks in the segment files.
//!
//! Module layout:
//!
//! | Module | Responsibility |
//! |--------|----------------|
//! | [`toc`] | table of contents: section offsets, bounds and ordering |
//! | [`symbols`] | symbol table (v1 inline refs, v2/v3 offset groups) |
//! | [`series`] | series records, chunk metadata, sequential iterator |
//! | `validation` | section boundary and layout checks |

mod series;
mod symbols;
mod toc;

pub mod validation;

pub use series::{ChunkMeta, IndexStats, SeriesIter, SeriesRef};
pub(crate) use symbols::Symbols;
pub use toc::Toc;

use std::path::Path;

use crate::error::{Error, Result};
use crate::storage::{self, Segment};
use crate::varint;

use toc::{be32, TOC_LEN};

const MAGIC_INDEX: u32 = 0xBAAA_D700;
const HEADER_LEN: usize = 5;
/// Series records are padded to 16 bytes so a 32-bit reference can address them.
pub(crate) const SERIES_ALIGN: usize = 16;

/// Sequential reader for the index of one block.
///
/// Only the symbol table and the series section are parsed: a full export does
/// not need postings, so no label index is built in memory. `IndexReader` is
/// `Send` but not `Sync` because the symbol cache is a `RefCell`; see the crate
/// level threading notes.
pub struct IndexReader {
    pub(crate) mmap: Segment,
    pub(crate) version: u8,
    toc: Toc,
    pub(crate) symbols: Symbols,
    /// End of the series section: the first byte that is not a series record.
    pub(crate) series_end: usize,
    verify_crc: bool,
}

impl std::fmt::Debug for IndexReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexReader")
            .field("version", &self.version)
            .field("toc", &self.toc)
            .field("series_end", &self.series_end)
            .finish()
    }
}

impl IndexReader {
    /// Opens and validates an `index` file.
    pub fn open(path: &Path, verify_crc: bool) -> Result<Self> {
        Self::from_segment(storage::open(path)?, verify_crc)
    }

    /// Wraps an already-mapped index file.
    #[cfg(feature = "mmap")]
    pub fn from_mmap(mmap: memmap2::Mmap, verify_crc: bool) -> Result<Self> {
        Self::from_segment(storage::mapped(mmap), verify_crc)
    }

    /// Wraps an index file that is already in memory.
    ///
    /// Useful when the bytes come from an object store, a network stream or a
    /// test fixture instead of the local filesystem.
    pub fn from_bytes(bytes: Vec<u8>, verify_crc: bool) -> Result<Self> {
        Self::from_segment(storage::owned(bytes), verify_crc)
    }

    fn from_segment(mmap: Segment, verify_crc: bool) -> Result<Self> {
        let len = mmap.len();
        if len < HEADER_LEN + TOC_LEN {
            return Err(Error::format("index file too small"));
        }
        let magic = be32(&mmap, 0)?;
        if magic != MAGIC_INDEX {
            return Err(Error::format(format!("invalid index magic 0x{magic:08x}")));
        }
        let version = mmap[4];
        if !(1..=3).contains(&version) {
            return Err(Error::Unsupported(format!(
                "index format version {version}"
            )));
        }

        let toc = Toc::read(&mmap, verify_crc)?;
        let series_start = toc.series as usize;
        if toc.series != 0 && (series_start >= len || series_start < HEADER_LEN) {
            return Err(Error::format("series section offset out of range"));
        }

        // The series section ends where the next section starts. `label_indices`
        // is the canonical boundary for v2/v3; fall back defensively if a writer
        // left it unset.
        let mut series_end = len - TOC_LEN;
        for cand in [toc.label_indices, toc.postings, toc.postings_table] {
            let c = cand as usize;
            if cand != 0 && c > series_start && c <= len - TOC_LEN {
                series_end = series_end.min(c);
            }
        }
        if toc.series == 0 || series_start >= series_end {
            series_end = series_start;
        }

        let symbols = if toc.symbols == 0 || toc.symbols as usize >= len {
            Symbols::empty()
        } else {
            Symbols::new(&mmap, toc.symbols as usize, version, verify_crc)?
        };

        Ok(Self {
            mmap,
            version,
            toc,
            symbols,
            series_end,
            verify_crc,
        })
    }

    /// Index format version (1, 2 or 3).
    pub fn version(&self) -> u8 {
        self.version
    }

    /// Raw table of contents of the file.
    pub fn toc(&self) -> Toc {
        self.toc
    }

    /// Byte offset where the series section starts, after alignment.
    pub fn series_start(&self) -> u64 {
        align_up(self.toc.series as usize, self.align()) as u64
    }

    /// Byte offset where the series section ends.
    pub fn series_end(&self) -> u64 {
        self.series_end as u64
    }

    /// The whole index file as bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.mmap
    }

    /// Number of symbols declared by the symbol table.
    pub fn symbol_count(&self) -> usize {
        self.symbols.count()
    }

    /// True when series records carry a CRC that is being verified.
    pub fn verify_crc(&self) -> bool {
        self.verify_crc
    }

    #[inline]
    pub(crate) fn align(&self) -> usize {
        if self.version == 1 {
            1
        } else {
            SERIES_ALIGN
        }
    }

    /// Iterates series beginning at the given byte offset (0 means "from the
    /// start of the series section").
    pub fn series(&self, start_offset: u64) -> SeriesIter<'_> {
        let start = if start_offset == 0 {
            self.series_start() as usize
        } else {
            start_offset as usize
        };
        SeriesIter {
            index: self,
            pos: start,
            done: false,
        }
    }

    /// Scans the series section without resolving symbols, collecting exact
    /// series and chunk counts.
    ///
    /// Use this when `meta.json` carries no stats. It walks every record but
    /// never touches the symbol table, so it stays cheap on wide label sets.
    pub fn scan_stats(&self) -> Result<IndexStats> {
        let mut pos = self.series_start() as usize;
        let mut stats = IndexStats {
            min_series_offset: pos as u64,
            end_series_offset: pos as u64,
            ..Default::default()
        };
        while pos < self.series_end {
            if self.mmap.get(pos).copied().unwrap_or(0) == 0 {
                break;
            }
            let start = pos;
            let (payload_len, mut p) = varint::peek_uvarint(&self.mmap, pos)?;
            let payload_end = p
                .checked_add(payload_len as usize)
                .ok_or_else(|| Error::format("series length overflow"))?;
            if payload_end + 4 > self.series_end {
                return Err(Error::format("series record exceeds series section"));
            }
            let labels = varint::uvarint(&self.mmap, &mut p)?;
            for _ in 0..labels {
                varint::uvarint(&self.mmap, &mut p)?;
                varint::uvarint(&self.mmap, &mut p)?;
            }
            let chunks = varint::uvarint(&self.mmap, &mut p)?;
            if chunks > 0 {
                varint::varint(&self.mmap, &mut p)?; // mint
                varint::uvarint(&self.mmap, &mut p)?; // maxt - mint
                varint::uvarint(&self.mmap, &mut p)?; // ref
                for _ in 1..chunks {
                    varint::uvarint(&self.mmap, &mut p)?;
                    varint::uvarint(&self.mmap, &mut p)?;
                    varint::varint(&self.mmap, &mut p)?;
                }
            }
            if p > payload_end {
                return Err(Error::format("series payload truncated"));
            }
            stats.series += 1;
            stats.chunks += chunks;

            let next = align_up(payload_end + 4, self.align());
            pos = next;
            stats.end_series_offset = next as u64;
            if next <= start {
                return Err(Error::format("series parser made no progress"));
            }
        }
        Ok(stats)
    }

    /// Parses one series record at `pos`, returning it and the next offset.
    pub(crate) fn parse_series(&self, pos: usize) -> Result<(SeriesRef, usize)> {
        let start = pos;
        let (payload_len, payload_start) = varint::peek_uvarint(&self.mmap, start)?;
        let payload_len = payload_len as usize;
        let payload_end = payload_start
            .checked_add(payload_len)
            .ok_or_else(|| Error::format("series length overflow"))?;
        if payload_end + 4 > self.series_end {
            return Err(Error::format("series record exceeds series section"));
        }
        if self.verify_crc {
            let want = be32(&self.mmap, payload_end)?;
            crate::checksum::verify(
                true,
                want,
                &self.mmap[payload_start..payload_end],
                "index series",
            )?;
        }

        let mut p = payload_start;
        let num_labels = varint::uvarint(&self.mmap, &mut p)?;
        let mut labels = Vec::with_capacity(num_labels.min(64) as usize);
        for _ in 0..num_labels {
            let name = varint::uvarint32(&self.mmap, &mut p)?;
            let value = varint::uvarint32(&self.mmap, &mut p)?;
            labels.push((
                self.symbols.lookup(&self.mmap, name)?,
                self.symbols.lookup(&self.mmap, value)?,
            ));
        }

        let num_chunks = varint::uvarint(&self.mmap, &mut p)?;
        let mut chunks = Vec::with_capacity(num_chunks.min(1024) as usize);
        if num_chunks > 0 {
            let mint = varint::varint(&self.mmap, &mut p)?;
            let maxt = mint
                .checked_add(varint::uvarint(&self.mmap, &mut p)? as i64)
                .ok_or_else(|| Error::format("chunk maxt overflow"))?;
            let reference = varint::uvarint(&self.mmap, &mut p)?;
            let mut prev_maxt = maxt;
            let mut prev_ref = reference as i64;
            chunks.push(ChunkMeta {
                reference,
                min_time: mint,
                max_time: maxt,
            });
            for _ in 1..num_chunks {
                let mint = prev_maxt
                    .checked_add(varint::uvarint(&self.mmap, &mut p)? as i64)
                    .ok_or_else(|| Error::format("chunk mint overflow"))?;
                let maxt = mint
                    .checked_add(varint::uvarint(&self.mmap, &mut p)? as i64)
                    .ok_or_else(|| Error::format("chunk maxt overflow"))?;
                let delta = varint::varint(&self.mmap, &mut p)?;
                let reference = prev_ref
                    .checked_add(delta)
                    .ok_or_else(|| Error::format("chunk ref overflow"))?
                    as u64;
                prev_maxt = maxt;
                prev_ref = reference as i64;
                chunks.push(ChunkMeta {
                    reference,
                    min_time: mint,
                    max_time: maxt,
                });
            }
        }
        if p > payload_end {
            return Err(Error::format("series payload truncated"));
        }

        let next = align_up(payload_end + 4, self.align());
        let id = if self.version == 1 {
            start as u64
        } else {
            (start / SERIES_ALIGN) as u64
        };
        Ok((
            SeriesRef {
                id,
                offset: start as u64,
                labels,
                chunks,
            },
            next,
        ))
    }
}

#[inline]
pub(crate) fn align_up(v: usize, align: usize) -> usize {
    if align <= 1 {
        v
    } else {
        (v + align - 1) & !(align - 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alignment() {
        assert_eq!(align_up(0, 16), 0);
        assert_eq!(align_up(1, 16), 16);
        assert_eq!(align_up(16, 16), 16);
        assert_eq!(align_up(17, 16), 32);
        assert_eq!(align_up(17, 1), 17);
    }

    #[test]
    fn series_id_uses_offset_div_16() {
        assert_eq!((160usize / SERIES_ALIGN) as u64, 10);
    }

    #[test]
    fn be_helpers_reject_short_buffers() {
        assert!(be32(&[0, 0], 0).is_err());
        assert!(toc::be64(&[0, 0, 0, 0], 0).is_err());
    }
}
