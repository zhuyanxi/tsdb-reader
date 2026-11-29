//! Histogram / float histogram decoders, ported from
//! `tsdb/chunkenc/histogram.go`, `float_histogram.go` and
//! `histogram_meta.go`.
//!
//! Integer histograms are decoded with exact `u64`/`i64` arithmetic: the
//! observation counts and bucket counts are never routed through `f64`, which
//! would silently round everything above 2^53. Deltas are accumulated with
//! wrapping arithmetic because that is what Prometheus' `int64` code does; a
//! corrupt chunk can therefore never panic a debug build.

use crate::error::{Error, Result};

use super::bstream::BitReader;
use super::varbit::{read_varbit_int, read_varbit_uint};
use super::xor::xor_read;
use super::{
    CounterResetHint, FloatHistogramSample, HistogramKind, IntHistogramSample, SampleSink, Span,
    STALE_NAN_BITS,
};

const CHUNK_HEADER_SIZE: usize = 3;
const CUSTOM_BUCKETS_SCHEMA: i32 = -53;
/// Highest schema Prometheus reserves for future (higher resolution) sources.
const SCHEMA_MAX_RESERVED: i32 = 52;
const SCHEMA_MIN: i32 = -4;
/// Guard against a corrupt span table making the decoder allocate unbounded.
const MAX_BUCKETS: usize = 16_000_000;

struct Layout {
    schema: i32,
    zero_threshold: f64,
    pos_spans: Vec<Span>,
    neg_spans: Vec<Span>,
    custom_values: Vec<f64>,
}

fn is_known_schema(schema: i32) -> bool {
    (SCHEMA_MIN..=SCHEMA_MAX_RESERVED).contains(&schema) || schema == CUSTOM_BUCKETS_SCHEMA
}

fn read_zero_threshold(br: &mut BitReader<'_>) -> Result<f64> {
    let b = br.read_byte()?;
    match b {
        0 => Ok(0.0),
        255 => Ok(f64::from_bits(br.read_bits(64)?)),
        other => Ok(0.5 * 2f64.powi(other as i32 - 243)),
    }
}

fn read_spans(br: &mut BitReader<'_>) -> Result<Vec<Span>> {
    let num = read_varbit_uint(br)?;
    if num > 1_000_000 {
        return Err(Error::decode(format!("unreasonable span count {num}")));
    }
    let mut spans = Vec::with_capacity(num as usize);
    for _ in 0..num {
        let length = read_varbit_uint(br)?;
        let offset = read_varbit_int(br)?;
        spans.push(Span {
            offset: offset as i32,
            length: length as u32,
        });
    }
    Ok(spans)
}

fn read_custom_values(br: &mut BitReader<'_>) -> Result<Vec<f64>> {
    let num = read_varbit_uint(br)?;
    if num > 1_000_000 {
        return Err(Error::decode(format!(
            "unreasonable custom value count {num}"
        )));
    }
    let mut out = Vec::with_capacity(num as usize);
    for _ in 0..num {
        let v = read_varbit_uint(br)?;
        if v == 0 {
            out.push(f64::from_bits(br.read_bits(64)?));
        } else {
            out.push((v - 1) as f64 / 1000.0);
        }
    }
    Ok(out)
}

fn read_layout(br: &mut BitReader<'_>) -> Result<Layout> {
    let zero_threshold = read_zero_threshold(br)?;
    let schema = read_varbit_int(br)? as i32;
    if !is_known_schema(schema) {
        return Err(Error::decode(format!("unknown histogram schema {schema}")));
    }
    let pos_spans = read_spans(br)?;
    let neg_spans = read_spans(br)?;
    let custom_values = if schema == CUSTOM_BUCKETS_SCHEMA {
        read_custom_values(br)?
    } else {
        Vec::new()
    };
    Ok(Layout {
        schema,
        zero_threshold,
        pos_spans,
        neg_spans,
        custom_values,
    })
}

fn count_buckets(spans: &[Span]) -> usize {
    spans.iter().map(|s| s.length as usize).sum()
}

struct Header {
    total: u64,
    /// Raw 2-bit counter-reset header.
    reset_hint: CounterResetHint,
    st_known: bool,
    st_change_on: u8,
}

fn header(data: &[u8], st_encoding: bool) -> Result<Header> {
    if data.len() < CHUNK_HEADER_SIZE {
        return Err(Error::decode("histogram chunk shorter than header"));
    }
    let raw_count = u16::from_be_bytes([data[0], data[1]]);
    let (total, reset_hint, st_known, st_change_on) = if st_encoding {
        (
            (raw_count & 0x3fff) as u64,
            CounterResetHint::from_header_bits((data[0] & 0xc0) >> 6),
            data[2] & 0x80 != 0,
            data[2] & 0x7f,
        )
    } else {
        (
            raw_count as u64,
            CounterResetHint::from_header_bits((data[2] & 0xc0) >> 6),
            false,
            0,
        )
    };
    Ok(Header {
        total,
        reset_hint,
        st_known,
        st_change_on,
    })
}

/// Decodes ST data appended after a histogram sample.
///
/// `num_read` is 1-based and already includes the current sample, matching
/// Go's `stDecoder.decode(br, it.numRead, ...)`.
#[allow(clippy::too_many_arguments)]
fn decode_st(
    br: &mut BitReader<'_>,
    st_known: bool,
    change_on: u8,
    num_read: u64,
    cur_t: i64,
    prev_t: i64,
    st: &mut i64,
    st_diff: &mut i64,
) -> Result<()> {
    if !st_known && change_on == 0 {
        return Ok(());
    }
    match num_read {
        1 => {
            if st_known {
                let diff = br.read_varint()?;
                *st_diff = diff;
                *st = cur_t - diff;
            }
        }
        2 => {
            if change_on == 1 {
                let sdod = read_varbit_int(br)?;
                *st_diff = sdod;
                *st = prev_t - sdod;
            }
        }
        n => {
            if change_on > 0 && n > change_on as u64 {
                let sdod = read_varbit_int(br)?;
                if n - 1 == change_on as u64 {
                    *st_diff = sdod;
                } else {
                    *st_diff = st_diff.wrapping_add(sdod);
                }
                *st = prev_t.wrapping_sub(*st_diff);
            }
        }
    }
    Ok(())
}

struct IntState {
    t: i64,
    t_delta: i64,
    count: u64,
    count_delta: i64,
    zero_count: u64,
    zero_delta: i64,
    sum: f64,
    leading: u8,
    trailing: u8,
    st: i64,
    st_diff: i64,
    /// First-order bucket deltas (Prometheus `pBuckets`, `nBuckets`).
    pos_delta: Vec<i64>,
    neg_delta: Vec<i64>,
    /// Second-order deltas (Prometheus `pBucketsDelta`, `nBucketsDelta`).
    pos_dod: Vec<i64>,
    neg_dod: Vec<i64>,
    /// Absolute bucket counts, accumulated in int64 to stay exact.
    pos_counts: Vec<i64>,
    neg_counts: Vec<i64>,
}

/// Decodes an integer histogram chunk (optionally with ST).
pub fn decode_int<S: SampleSink>(data: &[u8], st_encoding: bool, sink: &mut S) -> Result<u64> {
    let hdr = header(data, st_encoding)?;
    if hdr.total == 0 {
        return Ok(0);
    }
    let mut br = BitReader::new(&data[CHUNK_HEADER_SIZE..]);

    let layout = read_layout(&mut br)?;
    let np = count_buckets(&layout.pos_spans);
    let nn = count_buckets(&layout.neg_spans);
    if np.saturating_add(nn) > MAX_BUCKETS {
        return Err(Error::decode("histogram has too many buckets"));
    }

    let mut st = IntState {
        t: read_varbit_int(&mut br)?,
        t_delta: 0,
        count: read_varbit_uint(&mut br)?,
        count_delta: 0,
        zero_count: read_varbit_uint(&mut br)?,
        zero_delta: 0,
        sum: f64::from_bits(br.read_bits(64)?),
        leading: 0,
        trailing: 0,
        st: 0,
        st_diff: 0,
        pos_delta: vec![0; np],
        neg_delta: vec![0; nn],
        pos_dod: vec![0; np],
        neg_dod: vec![0; nn],
        pos_counts: vec![0; np],
        neg_counts: vec![0; nn],
    };

    accumulate_first_sample(&mut st, &mut br)?;

    let mut num_read = 1u64;
    decode_st(
        &mut br,
        hdr.st_known,
        hdr.st_change_on,
        num_read,
        st.t,
        st.t,
        &mut st.st,
        &mut st.st_diff,
    )?;
    push_int(sink, &layout, &st, hdr.reset_hint, num_read);

    while num_read < hdr.total {
        let prev_t = st.t;
        let t_dod = read_varbit_int(&mut br)?;
        st.t_delta = st.t_delta.wrapping_add(t_dod);
        st.t = st.t.wrapping_add(st.t_delta);

        let count_dod = read_varbit_int(&mut br)?;
        st.count_delta = st.count_delta.wrapping_add(count_dod);
        st.count = (st.count as i64).wrapping_add(st.count_delta) as u64;

        let zero_dod = read_varbit_int(&mut br)?;
        st.zero_delta = st.zero_delta.wrapping_add(zero_dod);
        st.zero_count = (st.zero_count as i64).wrapping_add(st.zero_delta) as u64;

        xor_read(&mut br, &mut st.sum, &mut st.leading, &mut st.trailing)?;
        let stale = st.sum.to_bits() == STALE_NAN_BITS;

        if !stale {
            accumulate_buckets(&mut st, &mut br)?;
        }

        num_read += 1;
        decode_st(
            &mut br,
            hdr.st_known,
            hdr.st_change_on,
            num_read,
            st.t,
            prev_t,
            &mut st.st,
            &mut st.st_diff,
        )?;

        if stale {
            push_stale(sink, HistogramKind::Int, st.t, st.st, st.sum);
        } else {
            push_int(sink, &layout, &st, hdr.reset_hint, num_read);
        }
    }

    Ok(hdr.total)
}

/// Reads the raw (non-delta) first sample of an integer histogram chunk.
fn accumulate_first_sample(st: &mut IntState, br: &mut BitReader<'_>) -> Result<()> {
    let mut current: i64 = 0;
    for i in 0..st.pos_delta.len() {
        let v = read_varbit_int(br)?;
        st.pos_delta[i] = v;
        current = current.wrapping_add(v);
        st.pos_counts[i] = current;
    }
    current = 0;
    for i in 0..st.neg_delta.len() {
        let v = read_varbit_int(br)?;
        st.neg_delta[i] = v;
        current = current.wrapping_add(v);
        st.neg_counts[i] = current;
    }
    Ok(())
}

/// Advances every bucket by one sample using first- and second-order deltas.
fn accumulate_buckets(st: &mut IntState, br: &mut BitReader<'_>) -> Result<()> {
    let mut current: i64 = 0;
    for i in 0..st.pos_delta.len() {
        st.pos_dod[i] = st.pos_dod[i].wrapping_add(read_varbit_int(br)?);
        st.pos_delta[i] = st.pos_delta[i].wrapping_add(st.pos_dod[i]);
        current = current.wrapping_add(st.pos_delta[i]);
        st.pos_counts[i] = current;
    }
    current = 0;
    for i in 0..st.neg_delta.len() {
        st.neg_dod[i] = st.neg_dod[i].wrapping_add(read_varbit_int(br)?);
        st.neg_delta[i] = st.neg_delta[i].wrapping_add(st.neg_dod[i]);
        current = current.wrapping_add(st.neg_delta[i]);
        st.neg_counts[i] = current;
    }
    Ok(())
}

fn push_int<S: SampleSink>(
    sink: &mut S,
    layout: &Layout,
    st: &IntState,
    chunk_hint: CounterResetHint,
    num_read: u64,
) {
    let sample = IntHistogramSample {
        ts: st.t,
        st: st.st,
        count: st.count,
        zero_count: st.zero_count,
        sum: st.sum,
        schema: layout.schema,
        zero_threshold: layout.zero_threshold,
        pos_spans: &layout.pos_spans,
        neg_spans: &layout.neg_spans,
        pos_counts: &st.pos_counts,
        neg_counts: &st.neg_counts,
        pos_deltas: &st.pos_delta,
        neg_deltas: &st.neg_delta,
        custom_values: &layout.custom_values,
        chunk_reset_hint: chunk_hint,
        counter_reset_hint: CounterResetHint::for_sample(chunk_hint, num_read),
    };
    sink.push_int_histogram(&sample);
}

/// Emits a stale marker.
///
/// Prometheus' `AtHistogram`/`AtFloatHistogram` return a histogram whose only
/// populated field is `Sum` for a stale sample: schema, layout and counts are
/// zeroed there too, so this mirrors it instead of leaking the previous
/// sample's layout.
fn push_stale<S: SampleSink>(sink: &mut S, kind: HistogramKind, ts: i64, st: i64, sum: f64) {
    match kind {
        HistogramKind::Int => {
            let sample = IntHistogramSample {
                ts,
                st,
                count: 0,
                zero_count: 0,
                sum,
                schema: 0,
                zero_threshold: 0.0,
                pos_spans: &[],
                neg_spans: &[],
                pos_counts: &[],
                neg_counts: &[],
                pos_deltas: &[],
                neg_deltas: &[],
                custom_values: &[],
                chunk_reset_hint: CounterResetHint::Unknown,
                counter_reset_hint: CounterResetHint::Unknown,
            };
            sink.push_int_histogram(&sample);
        }
        HistogramKind::Float => {
            let sample = FloatHistogramSample {
                ts,
                st,
                count: 0.0,
                zero_count: 0.0,
                sum,
                schema: 0,
                zero_threshold: 0.0,
                pos_spans: &[],
                neg_spans: &[],
                pos_buckets: &[],
                neg_buckets: &[],
                custom_values: &[],
                chunk_reset_hint: CounterResetHint::Unknown,
                counter_reset_hint: CounterResetHint::Unknown,
            };
            sink.push_float_histogram(&sample);
        }
    }
}

struct FloatState {
    t: i64,
    t_delta: i64,
    count: f64,
    count_leading: u8,
    count_trailing: u8,
    zero_count: f64,
    zero_leading: u8,
    zero_trailing: u8,
    sum: f64,
    leading: u8,
    trailing: u8,
    st: i64,
    st_diff: i64,
    pos_buckets: Vec<f64>,
    neg_buckets: Vec<f64>,
    pos_leading: Vec<u8>,
    pos_trailing: Vec<u8>,
    neg_leading: Vec<u8>,
    neg_trailing: Vec<u8>,
}

/// Decodes a float histogram chunk (optionally with ST).
pub fn decode_float<S: SampleSink>(data: &[u8], st_encoding: bool, sink: &mut S) -> Result<u64> {
    let hdr = header(data, st_encoding)?;
    if hdr.total == 0 {
        return Ok(0);
    }
    let mut br = BitReader::new(&data[CHUNK_HEADER_SIZE..]);

    let layout = read_layout(&mut br)?;
    let np = count_buckets(&layout.pos_spans);
    let nn = count_buckets(&layout.neg_spans);
    if np.saturating_add(nn) > MAX_BUCKETS {
        return Err(Error::decode("histogram has too many buckets"));
    }

    let mut st = FloatState {
        t: read_varbit_int(&mut br)?,
        t_delta: 0,
        count: f64::from_bits(br.read_bits(64)?),
        count_leading: 0,
        count_trailing: 0,
        zero_count: f64::from_bits(br.read_bits(64)?),
        zero_leading: 0,
        zero_trailing: 0,
        sum: f64::from_bits(br.read_bits(64)?),
        leading: 0,
        trailing: 0,
        st: 0,
        st_diff: 0,
        pos_buckets: vec![0.0; np],
        neg_buckets: vec![0.0; nn],
        pos_leading: vec![0; np],
        pos_trailing: vec![0; np],
        neg_leading: vec![0; nn],
        neg_trailing: vec![0; nn],
    };

    for i in 0..np {
        st.pos_buckets[i] = f64::from_bits(br.read_bits(64)?);
    }
    for i in 0..nn {
        st.neg_buckets[i] = f64::from_bits(br.read_bits(64)?);
    }

    let mut num_read = 1u64;
    decode_st(
        &mut br,
        hdr.st_known,
        hdr.st_change_on,
        num_read,
        st.t,
        st.t,
        &mut st.st,
        &mut st.st_diff,
    )?;
    push_float(sink, &layout, &st, hdr.reset_hint, num_read);

    while num_read < hdr.total {
        let prev_t = st.t;
        let t_dod = read_varbit_int(&mut br)?;
        st.t_delta = st.t_delta.wrapping_add(t_dod);
        st.t = st.t.wrapping_add(st.t_delta);

        xor_read(
            &mut br,
            &mut st.count,
            &mut st.count_leading,
            &mut st.count_trailing,
        )?;
        xor_read(
            &mut br,
            &mut st.zero_count,
            &mut st.zero_leading,
            &mut st.zero_trailing,
        )?;
        xor_read(&mut br, &mut st.sum, &mut st.leading, &mut st.trailing)?;
        let stale = st.sum.to_bits() == STALE_NAN_BITS;

        if !stale {
            for i in 0..np {
                xor_read(
                    &mut br,
                    &mut st.pos_buckets[i],
                    &mut st.pos_leading[i],
                    &mut st.pos_trailing[i],
                )?;
            }
            for i in 0..nn {
                xor_read(
                    &mut br,
                    &mut st.neg_buckets[i],
                    &mut st.neg_leading[i],
                    &mut st.neg_trailing[i],
                )?;
            }
        }

        num_read += 1;
        decode_st(
            &mut br,
            hdr.st_known,
            hdr.st_change_on,
            num_read,
            st.t,
            prev_t,
            &mut st.st,
            &mut st.st_diff,
        )?;

        if stale {
            push_stale(sink, HistogramKind::Float, st.t, st.st, st.sum);
        } else {
            push_float(sink, &layout, &st, hdr.reset_hint, num_read);
        }
    }

    Ok(hdr.total)
}

fn push_float<S: SampleSink>(
    sink: &mut S,
    layout: &Layout,
    st: &FloatState,
    chunk_hint: CounterResetHint,
    num_read: u64,
) {
    let sample = FloatHistogramSample {
        ts: st.t,
        st: st.st,
        count: st.count,
        zero_count: st.zero_count,
        sum: st.sum,
        schema: layout.schema,
        zero_threshold: layout.zero_threshold,
        pos_spans: &layout.pos_spans,
        neg_spans: &layout.neg_spans,
        pos_buckets: &st.pos_buckets,
        neg_buckets: &st.neg_buckets,
        custom_values: &layout.custom_values,
        chunk_reset_hint: chunk_hint,
        counter_reset_hint: CounterResetHint::for_sample(chunk_hint, num_read),
    };
    sink.push_float_histogram(&sample);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_range_matches_prometheus() {
        assert!(is_known_schema(-4));
        assert!(is_known_schema(8));
        assert!(is_known_schema(52), "reserved high-resolution schemas");
        assert!(is_known_schema(CUSTOM_BUCKETS_SCHEMA));
        assert!(!is_known_schema(-5));
        assert!(!is_known_schema(53));
        assert!(!is_known_schema(-52));
    }

    #[test]
    fn bucket_accumulation_is_exact_above_f64_precision() {
        // 2^60 + 3 observations cannot be represented as f64; the int64 path
        // must keep every bit.
        let mut st = IntState {
            t: 0,
            t_delta: 0,
            count: (1u64 << 60) + 3,
            count_delta: 0,
            zero_count: 0,
            zero_delta: 0,
            sum: 0.0,
            leading: 0,
            trailing: 0,
            st: 0,
            st_diff: 0,
            pos_delta: vec![1i64 << 55, 1i64 << 40],
            neg_delta: vec![0],
            pos_dod: vec![0; 2],
            neg_dod: vec![1],
            pos_counts: vec![1i64 << 55, (1i64 << 55) + (1i64 << 40)],
            neg_counts: vec![0],
        };
        let mut br = BitReader::new(&[0u8; 16]);
        accumulate_buckets(&mut st, &mut br).unwrap();
        // Deltas unchanged (dod == 0) and absolute counts stay exact.
        assert_eq!(st.pos_counts[0], 1i64 << 55);
        assert_eq!(st.pos_counts[1], (1i64 << 55) + (1i64 << 40));
        assert_eq!(st.count, (1u64 << 60) + 3);
    }

    #[test]
    fn overflow_wraps_instead_of_panicking() {
        let mut st = IntState {
            t: 0,
            t_delta: 0,
            count: 0,
            count_delta: 0,
            zero_count: 0,
            zero_delta: 0,
            sum: 0.0,
            leading: 0,
            trailing: 0,
            st: 0,
            st_diff: 0,
            pos_delta: vec![i64::MAX],
            neg_delta: Vec::new(),
            pos_dod: vec![i64::MAX],
            neg_dod: Vec::new(),
            pos_counts: vec![i64::MAX],
            neg_counts: Vec::new(),
        };
        let mut br = BitReader::new(&[0u8; 8]);
        // Must not panic in debug: wrapping_add matches Go's int64 semantics.
        accumulate_buckets(&mut st, &mut br).unwrap();
        // MAX + MAX wraps to -2 in two's complement, exactly like Go.
        assert_eq!(st.pos_counts[0], -2);
    }
}
