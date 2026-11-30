# Fixture generator

Generates the golden fixtures under `tests/data` from the upstream Prometheus
implementation, so the Rust tests compare against Go rather than against
hand-written expectations.

| Output | Producer | Consumed by |
|--------|----------|-------------|
| `tests/data/hist_exactness.json` | `chunkenc` encoders | `tests/hist_exactness.rs` |
| `tests/data/diff/` (block + `reference.json`) | `tsdb/chunks`, `tsdb/index`, `tsdb/tombstones` writers and readers | `tests/differential.rs` |
| `tests/data/matcher_semantics.json` | `labels.Matcher` | `tests/matcher_semantics.rs` |

## Regenerate

```sh
cd fixtures/gen
GOFLAGS=-mod=mod go run .
```

The first run needs network access: `prometheus/tsdb` pulls a large module
graph (object storage SDKs), so `go mod tidy` can take several minutes. After
that `GOPROXY=off go run .` works from the module cache.

## What is covered

`hist_exactness.json`

- integer histograms whose counts are above 2^53 (`2^60 + 10k`), which cannot
  round-trip through `f64`,
- an integer histogram chunk ending in a stale marker,
- a float histogram chunk with a stale marker,
- plain float histograms with negative schema and non-trivial buckets.

`diff/`

A block with four series, written through Prometheus' own writers:

- `diff_float_a`: 60 XOR samples over two chunks, one stale marker at sample
  10, plus a real tombstone interval `[10, 13]` (inclusive),
- `diff_float_b`: 60 XOR samples over two chunks,
- `diff_hist_int`: 20 integer histograms with `2^60`-scale counts and a stale
  marker on the last sample,
- `diff_hist_float`: 20 float histograms.

`reference.json` is read back through Prometheus' index, chunk and tombstone
readers and contains every label, series reference, sample (bit-exact for
floats, exact `uint64`/`int64` for integer histograms) and deletion interval.

`meta.json` stats are rewritten from what actually landed in the block, because
the writer may cut or reject samples (a stale marker only accepts stale
follow-ups, for example).

`matcher_semantics.json`

For 15 (operator, value) pairs and a handful of inputs each, the verdict of
Prometheus' `labels.Matcher`. It pins the two details that are easy to get
wrong: `=~`/`!~` compile as `^(?s:expr)$` (anchored *and* dotall), and a missing
label is the empty string. Invalid expressions are included so both sides must
reject them.

## Notes

- Labels use only the portable `Len`/`Range`/`Get` API: Prometheus builds
  `labels.Labels` as a struct by default (`stringlabels`) and as a slice only
  with the `slicelabels` tag.
- Symbols must be added to the index in sorted order and before the first
  series; the generator collects and dedupes them first.
