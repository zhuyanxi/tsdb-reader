//! Fuzz every chunk decoder.
//!
//! The first byte selects the encoding so the whole decoder surface is
//! reachable from one target. Decoding must never panic, hang or allocate
//! without bound: only `Ok` or `Err` are acceptable outcomes.

#![no_main]

use libfuzzer_sys::fuzz_target;
use tsdb_reader::chunkenc::{self, FloatHistogramSample, IntHistogramSample, SampleSink};

struct CountingSink {
    samples: u64,
}

impl SampleSink for CountingSink {
    fn push_float(&mut self, _ts: i64, _value: f64) {
        self.samples += 1;
    }
    fn push_int_histogram(&mut self, _h: &IntHistogramSample<'_>) {
        self.samples += 1;
    }
    fn push_float_histogram(&mut self, _h: &FloatHistogramSample<'_>) {
        self.samples += 1;
    }
}

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }
    let encoding = data[0] % 8;
    let body = &data[1..];
    let mut sink = CountingSink { samples: 0 };
    // Default limits apply: the decoder must reject oversized payloads rather
    // than trusting the declared counts.
    let _ = chunkenc::decode(encoding, body, &mut sink);
});
