// Command gen produces golden fixtures for the Rust reader from the upstream
// Prometheus implementation.
//
// It writes tests/data/hist_exactness.json: chunk payloads plus the samples the
// reference implementation decodes from them, including integer histograms
// whose counts exceed 2^53 and therefore cannot round-trip through f64.
//
// Usage (from the repository root):
//
//	cd fixtures/gen && GOFLAGS=-mod=mod go run .
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

type span struct {
	Offset int32  `json:"offset"`
	Length uint32 `json:"length"`
}

type intSample struct {
	T                int64   `json:"t"`
	ST               int64   `json:"st"`
	Count            uint64  `json:"count"`
	ZeroCount        uint64  `json:"zero_count"`
	SumBits          uint64  `json:"sum_bits"`
	Schema           int32   `json:"schema"`
	ZeroThreshold    float64 `json:"zero_threshold"`
	PosSpans         []span  `json:"pos_spans"`
	NegSpans         []span  `json:"neg_spans"`
	PosDeltas        []int64 `json:"pos_deltas"`
	NegDeltas        []int64 `json:"neg_deltas"`
	PosCounts        []int64 `json:"pos_counts"`
	NegCounts        []int64 `json:"neg_counts"`
	ChunkResetHint   uint8   `json:"chunk_reset_hint"`
	CounterResetHint uint8   `json:"counter_reset_hint"`
}

type floatSample struct {
	T                int64    `json:"t"`
	ST               int64    `json:"st"`
	Count            float64  `json:"count"`
	ZeroCount        float64  `json:"zero_count"`
	SumBits          uint64   `json:"sum_bits"`
	Schema           int32    `json:"schema"`
	ZeroThreshold    float64  `json:"zero_threshold"`
	PosSpans         []span   `json:"pos_spans"`
	NegSpans         []span   `json:"neg_spans"`
	PosBuckets       []float64 `json:"pos_buckets"`
	NegBuckets       []float64 `json:"neg_buckets"`
	ChunkResetHint   uint8    `json:"chunk_reset_hint"`
	CounterResetHint uint8    `json:"counter_reset_hint"`
}

type kase struct {
	Name         string        `json:"name"`
	Encoding     string        `json:"encoding"`
	BytesHex     string        `json:"bytes_hex"`
	IntSamples   []intSample   `json:"int_samples"`
	FloatSamples []floatSample `json:"float_samples"`
}

func spans(in []histogram.Span) []span {
	out := make([]span, 0, len(in))
	for _, s := range in {
		out = append(out, span{Offset: s.Offset, Length: s.Length})
	}
	return out
}

// cumulative turns Prometheus' delta-encoded buckets into absolute counts.
func cumulative(deltas []int64) []int64 {
	out := make([]int64, 0, len(deltas))
	var cur int64
	for _, d := range deltas {
		cur += d
		out = append(out, cur)
	}
	return out
}

func (k *kase) collectInt(c *chunkenc.HistogramChunk) error {
	it := c.Iterator(nil)
	for it.Next() == chunkenc.ValHistogram {
		t, h := it.AtHistogram(nil)
		k.IntSamples = append(k.IntSamples, intSample{
			T:                t,
			ST:               0,
			Count:            h.Count,
			ZeroCount:        h.ZeroCount,
			SumBits:          math.Float64bits(h.Sum),
			Schema:           h.Schema,
			ZeroThreshold:    h.ZeroThreshold,
			PosSpans:         spans(h.PositiveSpans),
			NegSpans:         spans(h.NegativeSpans),
			PosDeltas:        append([]int64{}, h.PositiveBuckets...),
			NegDeltas:        append([]int64{}, h.NegativeBuckets...),
			PosCounts:        cumulative(h.PositiveBuckets),
			NegCounts:        cumulative(h.NegativeBuckets),
			ChunkResetHint:   uint8(c.GetCounterResetHeader()) >> 6,
			CounterResetHint: uint8(h.CounterResetHint),
		})
	}
	return it.Err()
}

func (k *kase) collectFloat(c *chunkenc.FloatHistogramChunk) error {
	it := c.Iterator(nil)
	for it.Next() == chunkenc.ValFloatHistogram {
		t, h := it.AtFloatHistogram(nil)
		k.FloatSamples = append(k.FloatSamples, floatSample{
			T:                t,
			ST:               0,
			Count:            h.Count,
			ZeroCount:        h.ZeroCount,
			SumBits:          math.Float64bits(h.Sum),
			Schema:           h.Schema,
			ZeroThreshold:    h.ZeroThreshold,
			PosSpans:         spans(h.PositiveSpans),
			NegSpans:         spans(h.NegativeSpans),
			PosBuckets:       append([]float64{}, h.PositiveBuckets...),
			NegBuckets:       append([]float64{}, h.NegativeBuckets...),
			ChunkResetHint:   uint8(c.GetCounterResetHeader()) >> 6,
			CounterResetHint: uint8(h.CounterResetHint),
		})
	}
	return it.Err()
}

func staleSum() float64 { return math.Float64frombits(value.StaleNaN) }

// largeCounts exercises values that f64 cannot represent: 2^60 + 3, 2^60 + 10.
func largeCounts() (*kase, error) {
	c := chunkenc.NewHistogramChunk()
	a, err := c.Appender()
	if err != nil {
		return nil, err
	}
	base := uint64(1) << 60
	for i, extra := range []uint64{3, 10, 11} {
		h := &histogram.Histogram{
			Schema:        1,
			Count:         base + extra,
			ZeroCount:     uint64(3 + i),
			Sum:           1.5 + float64(i),
			ZeroThreshold: 0.001,
		}
		h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 2}, {Offset: 1, Length: 1}}
		h.PositiveBuckets = []int64{int64(1) << 55, int64(1) << 40, 1 << 20}
		h.NegativeSpans = []histogram.Span{{Offset: 0, Length: 1}}
		h.NegativeBuckets = []int64{1}
		if _, _, _, err := a.AppendHistogram(nil, 1000+int64(i)*1000, h, false); err != nil {
			return nil, err
		}
	}
	k := &kase{Name: "histogram_large_counts", Encoding: "histogram"}
	k.BytesHex = hex.EncodeToString(c.Bytes())
	return k, k.collectInt(c)
}

// staleMarker puts a stale histogram sample behind a real one; Prometheus only
// exports `Sum` for it.
func staleMarker() (*kase, error) {
	c := chunkenc.NewHistogramChunk()
	a, _ := c.Appender()
	h := &histogram.Histogram{Schema: 2, Count: 7, Sum: 4.25}
	h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 2}}
	h.PositiveBuckets = []int64{3, 4}
	if _, _, _, err := a.AppendHistogram(nil, 1000, h, false); err != nil {
		return nil, err
	}
	stale := &histogram.Histogram{Sum: staleSum()}
	if _, _, _, err := a.AppendHistogram(nil, 2000, stale, false); err != nil {
		return nil, err
	}
	k := &kase{Name: "histogram_stale", Encoding: "histogram"}
	k.BytesHex = hex.EncodeToString(c.Bytes())
	return k, k.collectInt(c)
}

func floatStale() (*kase, error) {
	c := chunkenc.NewFloatHistogramChunk()
	a, _ := c.Appender()
	h := &histogram.FloatHistogram{Schema: 3, Count: 9, Sum: 12.5, ZeroCount: 2}
	h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 3}}
	h.PositiveBuckets = []float64{1.5, 2.5, 3}
	if _, _, _, err := a.AppendFloatHistogram(nil, 1000, h, false); err != nil {
		return nil, err
	}
	stale := &histogram.FloatHistogram{Sum: staleSum()}
	if _, _, _, err := a.AppendFloatHistogram(nil, 3000, stale, false); err != nil {
		return nil, err
	}
	k := &kase{Name: "floathistogram_stale", Encoding: "floathistogram"}
	k.BytesHex = hex.EncodeToString(c.Bytes())
	return k, k.collectFloat(c)
}

func floatValues() (*kase, error) {
	c := chunkenc.NewFloatHistogramChunk()
	a, _ := c.Appender()
	for i := 0; i < 3; i++ {
		h := &histogram.FloatHistogram{
			Schema:        -1,
			Count:         float64(10 + i),
			ZeroCount:     float64(i),
			Sum:           100.5 + float64(i),
			ZeroThreshold: 0.5,
		}
		h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 2}}
		h.PositiveBuckets = []float64{float64(2 + i), float64(3.5 + float64(i))}
		if _, _, _, err := a.AppendFloatHistogram(nil, 5000+int64(i)*500, h, false); err != nil {
			return nil, err
		}
	}
	k := &kase{Name: "floathistogram_values", Encoding: "floathistogram"}
	k.BytesHex = hex.EncodeToString(c.Bytes())
	return k, k.collectFloat(c)
}

func main() {
	builders := []func() (*kase, error){largeCounts, staleMarker, floatStale, floatValues}
	var cases []kase
	for _, b := range builders {
		k, err := b()
		if err != nil {
			fmt.Fprintf(os.Stderr, "build fixture: %v\n", err)
			os.Exit(1)
		}
		// Keep empty sample lists as `[]` so the Rust side can use plain
		// serde defaults instead of special-casing JSON null.
		if k.IntSamples == nil {
			k.IntSamples = []intSample{}
		}
		if k.FloatSamples == nil {
			k.FloatSamples = []floatSample{}
		}
		cases = append(cases, *k)
	}

	root, err := filepath.Abs("../..")
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve path: %v\n", err)
		os.Exit(1)
	}
	out := filepath.Join(root, "tests", "data", "hist_exactness.json")
	body, err := json.MarshalIndent(map[string]any{"cases": cases}, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal: %v\n", err)
		os.Exit(1)
	}
	if err := os.WriteFile(out, append(body, '\n'), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "write: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("wrote %s (%d cases)\n", out, len(cases))

	if err := writeBlockFixture(filepath.Join(root, "tests", "data", "diff")); err != nil {
		fmt.Fprintf(os.Stderr, "block fixture: %v\n", err)
		os.Exit(1)
	}

	if err := writeMatcherSemantics(root); err != nil {
		fmt.Fprintf(os.Stderr, "matcher fixture: %v\n", err)
		os.Exit(1)
	}
}
