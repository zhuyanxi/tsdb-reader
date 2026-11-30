#![doc = include_str!("../README.md")]
#![deny(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]

pub mod block;
mod checksum;
pub mod chunkenc;
pub mod chunks;
pub mod error;
pub mod index;
pub mod meta;
pub mod sample_iter;
mod storage;
pub mod time_range;
pub mod tombstones;
pub mod validation;
pub mod varint;

pub use block::{BlockReader, ReaderOptions};
pub use chunkenc::{
    CounterResetHint, FloatHistogramSample, HistogramKind, IntHistogramSample, SampleSink, Span,
};
pub use chunks::ChunkReader;
pub use chunks::ChunkSlice;
pub use error::{Error, Result};
pub use index::{
    BoxPostings, ChunkMeta, Difference, IndexReader, IndexStats, Intersection, LabelIndexReader,
    LabelMatcher, MatchType, MergedPostings, Postings, PostingsList, PostingsStats, SeriesIter,
    SeriesRef, Union, VecPostings,
};
#[cfg(feature = "meta")]
pub use meta::discover_blocks;
pub use meta::{BlockInfo, BlockMeta, BlockStats};
pub use sample_iter::{Sample, SampleIterOptions, SampleIterator, SampleValue};
pub use time_range::TimeRange;
pub use tombstones::Tombstones;
pub use validation::{Finding, Severity, ValidationReport};
