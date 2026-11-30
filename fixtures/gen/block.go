// Block fixture: a block written with Prometheus' chunk, index and tombstone
// writers, plus a full reference dump read back through Prometheus' own
// readers. The Rust side compares its series/samples/tombstones against this
// dump, so the fixture is a differential test rather than a hand-written
// expectation.
//
// Only the lower-level packages are used (chunks, index, tombstones) so the
// generator does not pull in the whole TSDB stack and its object-store
// dependencies.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

const fixtureULID = "01M70C8VV61N5H5VWXB17HQQ1S"

// Reference dump written next to the block.
type refBlock struct {
	ULID      string      `json:"ulid"`
	MinTime   int64       `json:"min_time"`
	MaxTime   int64       `json:"max_time"`
	NumSeries uint64      `json:"num_series"`
	NumChunks uint64      `json:"num_chunks"`
	NumFloats uint64      `json:"num_float_samples"`
	NumHists  uint64      `json:"num_histogram_samples"`
	Series    []refSeries `json:"series"`
	Index     refIndex    `json:"index"`
}

// refIndex is the label-space view of the same block, read through Prometheus'
// postings API.
type refIndex struct {
	Names    []string          `json:"names"`
	Values   map[string][]string `json:"values"`
	Postings []refPostings     `json:"postings"`
	All      []uint64          `json:"all_postings"`
}

type refPostings struct {
	Name  string   `json:"name"`
	Value string   `json:"value"`
	Refs  []uint64 `json:"refs"`
}

type refSeries struct {
	Key        string        `json:"key"`
	Labels     [][2]string   `json:"labels"`
	SeriesID   uint64        `json:"series_id"`
	Floats     []refFloat    `json:"floats"`
	IntHists   []intSample   `json:"int_hists"`
	FloatHists []floatSample `json:"float_hists"`
	Tombstones [][2]int64    `json:"tombstones"`
}

type refFloat struct {
	T    int64  `json:"t"`
	Bits uint64 `json:"bits"`
}

// seriesSpec is the input for one series.
type seriesSpec struct {
	labels     labels.Labels
	floats     []point
	intHists   []ipoint
	floatHists []fpoint
}

type point struct {
	t int64
	v float64
}

type ipoint struct {
	t int64
	h *histogram.Histogram
}

type fpoint struct {
	t int64
	h *histogram.FloatHistogram
}

const (
	baseTime = int64(1700000000000)
	stepMS   = int64(15000)
)

// specs builds the fixture series in lexicographic label order, as the index
// writer requires.
func specs() []seriesSpec {
	all := []seriesSpec{
		{labels: labels.FromStrings("__name__", "diff_float_a", "job", "diff")},
		{labels: labels.FromStrings("__name__", "diff_float_b", "job", "diff")},
		{labels: labels.FromStrings("__name__", "diff_hist_float", "job", "diff")},
		{labels: labels.FromStrings("__name__", "diff_hist_int", "job", "diff")},
	}
	sort.Slice(all, func(i, j int) bool { return labels.Compare(all[i].labels, all[j].labels) < 0 })

	for i := range all {
		switch all[i].labels.Get("__name__") {
		case "diff_float_a", "diff_float_b":
			for k := int64(0); k < 60; k++ {
				v := float64(k) * 0.5
				if k == 10 && all[i].labels.Get("__name__") == "diff_float_a" {
					v = math.Float64frombits(value.StaleNaN)
				}
				all[i].floats = append(all[i].floats, point{t: baseTime + k*stepMS, v: v})
			}
		case "diff_hist_int":
			base := uint64(1) << 60
			for k := int64(0); k < 20; k++ {
				// The stale marker goes last: Prometheus only accepts stale
				// after stale, so a marker in the middle would make the writer
				// cut (and effectively drop) the rest of the series.
				if k == 19 {
					all[i].intHists = append(all[i].intHists, ipoint{
						t: baseTime + k*stepMS,
						h: &histogram.Histogram{Sum: math.Float64frombits(value.StaleNaN)},
					})
					continue
				}
				h := &histogram.Histogram{
					Schema: 1,
					// Counts climb by a constant so the encoded deltas stay
					// realistic; every value is above 2^53.
					Count:         base + uint64(10*k),
					ZeroCount:     uint64(k),
					Sum:           10.5 + float64(k),
					ZeroThreshold: 0.001,
				}
				h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 2}, {Offset: 1, Length: 1}}
				h.PositiveBuckets = []int64{int64(1)<<55 + k, int64(1)<<40 + k, 3 + k}
				h.NegativeSpans = []histogram.Span{{Offset: 0, Length: 1}}
				h.NegativeBuckets = []int64{1 + k}
				all[i].intHists = append(all[i].intHists, ipoint{t: baseTime + k*stepMS, h: h})
			}
		case "diff_hist_float":
			for k := int64(0); k < 20; k++ {
				fh := &histogram.FloatHistogram{
					Schema:        2,
					Count:         float64(100 + k),
					ZeroCount:     1.5,
					Sum:           250.25 + float64(k),
					ZeroThreshold: 0.01,
				}
				fh.PositiveSpans = []histogram.Span{{Offset: 0, Length: 3}}
				fh.PositiveBuckets = []float64{2.5, 3.5, 4.5}
				all[i].floatHists = append(all[i].floatHists, fpoint{t: baseTime + k*stepMS, h: fh})
			}
		}
	}
	return all
}

func logDiscard() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// refKey renders a label set the way the Rust tests build theirs.
//
// Labels is a struct in the default (stringlabels) build, so only the portable
// Len/Range/Get API is used here.
func refKey(ls labels.Labels) string {
	var b strings.Builder
	first := true
	ls.Range(func(l labels.Label) {
		if !first {
			b.WriteByte(0)
		}
		first = false
		b.WriteString(l.Name)
		b.WriteByte(0)
		b.WriteString(l.Value)
	})
	b.WriteByte(0)
	return b.String()
}

// writeBlockFixture writes the block and the reference dump under dest.
func writeBlockFixture(dest string) error {
	ctx := context.Background()
	if err := os.RemoveAll(dest); err != nil {
		return err
	}
	blockDir := filepath.Join(dest, fixtureULID)
	if err := os.MkdirAll(filepath.Join(blockDir, "chunks"), 0o755); err != nil {
		return err
	}

	all := specs()
	metasBySeries, err := writeChunks(blockDir, all)
	if err != nil {
		return err
	}
	if err := writeIndex(ctx, blockDir, all, metasBySeries); err != nil {
		return err
	}
	if err := writeMeta(blockDir, all, metasBySeries); err != nil {
		return err
	}

	// The tombstone file references the series ids the index exposes, so read
	// them back the same way a reader would.
	ids, err := seriesIDs(ctx, blockDir)
	if err != nil {
		return err
	}
	if err := writeTombstones(blockDir, ids); err != nil {
		return err
	}

	dump, err := dumpBlock(ctx, blockDir)
	if err != nil {
		return err
	}
	// The writer is allowed to reject or reshape samples (chunk cuts, stale
	// handling), so the stats in meta.json are taken from what actually landed
	// in the block rather than from the input.
	if err := rewriteStats(blockDir, dump); err != nil {
		return err
	}
	body, err := json.MarshalIndent(dump, "", "  ")
	if err != nil {
		return err
	}
	out := filepath.Join(dest, "reference.json")
	if err := os.WriteFile(out, append(body, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Printf("wrote %s (%d series, %d floats, %d histograms)\n",
		out, len(dump.Series), dump.NumFloats, dump.NumHists)
	return nil
}

// writeChunks writes every series' chunks and returns their metadata.
func writeChunks(blockDir string, all []seriesSpec) ([][]chunks.Meta, error) {
	cw, err := chunks.NewWriter(filepath.Join(blockDir, "chunks"))
	if err != nil {
		return nil, fmt.Errorf("chunk writer: %w", err)
	}
	out := make([][]chunks.Meta, len(all))
	for i, s := range all {
		metas, err := buildChunks(s)
		if err != nil {
			return nil, err
		}
		// WriteChunks fills in Ref on the very slice we pass, in place.
		if err := cw.WriteChunks(metas...); err != nil {
			return nil, fmt.Errorf("write chunks for %s: %w", s.labels, err)
		}
		out[i] = metas
	}
	if err := cw.Close(); err != nil {
		return nil, fmt.Errorf("close chunk writer: %w", err)
	}
	return out, nil
}

// buildChunks encodes one series' samples, two chunks for the float series so
// cross-chunk iteration is covered.
func buildChunks(s seriesSpec) ([]chunks.Meta, error) {
	if len(s.floats) > 0 {
		var out []chunks.Meta
		for start := 0; start < len(s.floats); start += 30 {
			end := start + 30
			if end > len(s.floats) {
				end = len(s.floats)
			}
			chk := chunkenc.NewXORChunk()
			app, err := chk.Appender()
			if err != nil {
				return nil, err
			}
			for _, p := range s.floats[start:end] {
				app.Append(p.t, p.v)
			}
			out = append(out, chunks.Meta{
				MinTime: s.floats[start].t,
				MaxTime: s.floats[end-1].t,
				Chunk:   chk,
			})
		}
		return out, nil
	}
	if len(s.intHists) > 0 {
		chk := chunkenc.NewHistogramChunk()
		app, err := chk.Appender()
		if err != nil {
			return nil, err
		}
		for _, p := range s.intHists {
			if _, _, _, err := app.AppendHistogram(nil, p.t, p.h, false); err != nil {
				return nil, fmt.Errorf("append int histogram: %w", err)
			}
		}
		return []chunks.Meta{{
			MinTime: s.intHists[0].t,
			MaxTime: s.intHists[len(s.intHists)-1].t,
			Chunk:   chk,
		}}, nil
	}
	if len(s.floatHists) > 0 {
		chk := chunkenc.NewFloatHistogramChunk()
		app, err := chk.Appender()
		if err != nil {
			return nil, err
		}
		for _, p := range s.floatHists {
			if _, _, _, err := app.AppendFloatHistogram(nil, p.t, p.h, false); err != nil {
				return nil, fmt.Errorf("append float histogram: %w", err)
			}
		}
		return []chunks.Meta{{
			MinTime: s.floatHists[0].t,
			MaxTime: s.floatHists[len(s.floatHists)-1].t,
			Chunk:   chk,
		}}, nil
	}
	return nil, fmt.Errorf("series %s has no samples", s.labels)
}

func writeIndex(ctx context.Context, blockDir string, all []seriesSpec, metas [][]chunks.Meta) error {
	iw, err := index.NewWriter(ctx, filepath.Join(blockDir, "index"))
	if err != nil {
		return fmt.Errorf("index writer: %w", err)
	}
	// Symbols must be added before the first series and in sorted order, so
	// collect them across all series first.
	var syms []string
	for _, s := range all {
		s.labels.Range(func(l labels.Label) {
			syms = append(syms, l.Name, l.Value)
		})
	}
	sort.Strings(syms)
	syms = slices.Compact(syms)
	for _, sym := range syms {
		if err := iw.AddSymbol(sym); err != nil {
			return fmt.Errorf("add symbol %q: %w", sym, err)
		}
	}
	for i, s := range all {
		ref := storage.SeriesRef(i + 1)
		if err := iw.AddSeries(ref, s.labels, metas[i]...); err != nil {
			return fmt.Errorf("add series %s: %w", s.labels, err)
		}
	}
	if err := iw.Close(); err != nil {
		return fmt.Errorf("close index writer: %w", err)
	}
	return nil
}

type statsJSON struct {
	NumSamples          uint64 `json:"numSamples"`
	NumFloatSamples     uint64 `json:"numFloatSamples"`
	NumHistogramSamples uint64 `json:"numHistogramSamples"`
	NumSeries           uint64 `json:"numSeries"`
	NumChunks           uint64 `json:"numChunks"`
	NumTombstones       uint64 `json:"numTombstones"`
}

type metaJSON struct {
	ULID       string         `json:"ulid"`
	MinTime    int64          `json:"minTime"`
	MaxTime    int64          `json:"maxTime"`
	Stats      statsJSON      `json:"stats"`
	Compaction map[string]any `json:"compaction"`
	Version    int            `json:"version"`
}

func writeMeta(blockDir string, all []seriesSpec, metas [][]chunks.Meta) error {
	meta := metaJSON{
		ULID:       fixtureULID,
		MinTime:    baseTime,
		MaxTime:    baseTime + 60*stepMS,
		Compaction: map[string]any{"level": 1, "sources": []string{fixtureULID}},
		// Prometheus hardcodes the meta format version; the index version
		// lives in the index header.
		Version: 1,
	}
	for i, s := range all {
		meta.Stats.NumSeries++
		meta.Stats.NumChunks += uint64(len(metas[i]))
		meta.Stats.NumFloatSamples += uint64(len(s.floats))
		meta.Stats.NumHistogramSamples += uint64(len(s.intHists) + len(s.floatHists))
	}
	meta.Stats.NumSamples = meta.Stats.NumFloatSamples + meta.Stats.NumHistogramSamples
	body, err := json.MarshalIndent(meta, "", "\t")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(blockDir, "meta.json"), body, 0o644)
}

// seriesIDs maps series key to the reference the index exposes.
func seriesIDs(ctx context.Context, blockDir string) (map[string]storage.SeriesRef, error) {
	ir, err := index.NewFileReader(filepath.Join(blockDir, "index"), index.DecodePostingsRaw)
	if err != nil {
		return nil, fmt.Errorf("read index: %w", err)
	}
	defer ir.Close()
	name, val := index.AllPostingsKey()
	p, err := ir.Postings(ctx, name, val)
	if err != nil {
		return nil, err
	}
	out := map[string]storage.SeriesRef{}
	for p.Next() {
		ref := p.At()
		var builder labels.ScratchBuilder
		if err := ir.Series(ref, &builder, nil); err != nil {
			return nil, fmt.Errorf("series %d: %w", ref, err)
		}
		out[refKey(builder.Labels())] = ref
	}
	return out, p.Err()
}

// dumpIndex reads the label space back through the public postings API.
func dumpIndex(ctx context.Context, ir *index.Reader, out *refBlock) error {
	names, err := ir.LabelNames(ctx)
	if err != nil {
		return fmt.Errorf("label names: %w", err)
	}
	out.Index.Names = names
	for _, name := range names {
		values, err := ir.LabelValues(ctx, name, nil)
		if err != nil {
			return fmt.Errorf("label values %q: %w", name, err)
		}
		if values == nil {
			values = []string{}
		}
		// Prometheus returns label values that alias the mmap'd index file, and
		// the reader is closed before the dump is marshalled, so copy them.
		for i, v := range values {
			values[i] = strings.Clone(v)
		}
		out.Index.Values[name] = values
		for _, value := range values {
			refs, err := collectPostings(ctx, ir, name, value)
			if err != nil {
				return err
			}
			out.Index.Postings = append(out.Index.Postings, refPostings{
				Name:  name,
				Value: value,
				Refs:  refs,
			})
		}
	}
	all, err := collectPostings(ctx, ir, "", "")
	if err != nil {
		return err
	}
	out.Index.All = all
	return nil
}

func collectPostings(ctx context.Context, ir *index.Reader, name, value string) ([]uint64, error) {
	p, err := ir.Postings(ctx, name, value)
	if err != nil {
		return nil, fmt.Errorf("postings %q=%q: %w", name, value, err)
	}
	refs := []uint64{}
	for p.Next() {
		refs = append(refs, uint64(p.At()))
	}
	if err := p.Err(); err != nil {
		return nil, fmt.Errorf("iterate postings %q=%q: %w", name, value, err)
	}
	return refs, nil
}

func writeTombstones(blockDir string, ids map[string]storage.SeriesRef) error {
	key := refKey(labels.FromStrings("__name__", "diff_float_a", "job", "diff"))
	ref, ok := ids[key]
	if !ok {
		return fmt.Errorf("series %q not found while writing tombstones", key)
	}
	mem := tombstones.NewMemTombstones()
	// Delete timestamps 10..13 (inclusive), i.e. a contiguous window that also
	// crosses the chunk boundary at sample 30 is avoided on purpose so both
	// chunks stay non-trivial.
	mem.AddInterval(ref, tombstones.Interval{
		Mint: baseTime + 10*stepMS,
		Maxt: baseTime + 13*stepMS,
	})
	if _, err := tombstones.WriteFile(logDiscard(), blockDir, mem); err != nil {
		return fmt.Errorf("write tombstones: %w", err)
	}
	return nil
}

// rewriteStats rewrites meta.json with the counts read back from the block.
func rewriteStats(blockDir string, dump *refBlock) error {
	path := filepath.Join(blockDir, "meta.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var meta metaJSON
	if err := json.Unmarshal(raw, &meta); err != nil {
		return err
	}
	meta.Stats.NumSeries = dump.NumSeries
	meta.Stats.NumChunks = dump.NumChunks
	meta.Stats.NumFloatSamples = dump.NumFloats
	meta.Stats.NumHistogramSamples = dump.NumHists
	meta.Stats.NumSamples = dump.NumFloats + dump.NumHists
	body, err := json.MarshalIndent(meta, "", "\t")
	if err != nil {
		return err
	}
	return os.WriteFile(path, body, 0o644)
}

func dumpBlock(ctx context.Context, blockDir string) (*refBlock, error) {
	// Block bounds and identity come from meta.json; the sample and series
	// counts below are derived by actually reading the block, so the Rust side
	// cross-checks the metadata against the data.
	var meta metaJSON
	raw, err := os.ReadFile(filepath.Join(blockDir, "meta.json"))
	if err != nil {
		return nil, fmt.Errorf("read meta.json: %w", err)
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, fmt.Errorf("parse meta.json: %w", err)
	}
	out := &refBlock{
		ULID:    meta.ULID,
		MinTime: meta.MinTime,
		MaxTime: meta.MaxTime,
		Index: refIndex{
			Values:   map[string][]string{},
			Postings: []refPostings{},
			All:      []uint64{},
		},
	}

	ir, err := index.NewFileReader(filepath.Join(blockDir, "index"), index.DecodePostingsRaw)
	if err != nil {
		return nil, fmt.Errorf("read index: %w", err)
	}
	defer ir.Close()
	cr, err := chunks.NewDirReader(filepath.Join(blockDir, "chunks"), chunkenc.NewPool())
	if err != nil {
		return nil, fmt.Errorf("read chunks: %w", err)
	}
	defer cr.Close()
	tr, _, err := tombstones.ReadTombstones(blockDir)
	if err != nil {
		return nil, fmt.Errorf("read tombstones: %w", err)
	}

	name, val := index.AllPostingsKey()
	p, err := ir.Postings(ctx, name, val)
	if err != nil {
		return nil, err
	}

	for p.Next() {
		ref := p.At()
		var builder labels.ScratchBuilder
		var chks []chunks.Meta
		if err := ir.Series(ref, &builder, &chks); err != nil {
			return nil, fmt.Errorf("series %d: %w", ref, err)
		}
		lset := builder.Labels()
		entry := refSeries{
			Key:        refKey(lset),
			SeriesID:   uint64(ref),
			Floats:     []refFloat{},
			IntHists:   []intSample{},
			FloatHists: []floatSample{},
			Tombstones: [][2]int64{},
		}
		lset.Range(func(l labels.Label) {
			entry.Labels = append(entry.Labels, [2]string{l.Name, l.Value})
		})

		for _, cm := range chks {
			chk, iterable, err := cr.ChunkOrIterable(cm)
			if err != nil {
				return nil, fmt.Errorf("chunk %d: %w", cm.Ref, err)
			}
			var it chunkenc.Iterator
			if iterable != nil {
				it = iterable.Iterator(nil)
			} else {
				it = chk.Iterator(nil)
			}
			// The reset header lives on the concrete chunk types.
			var header uint8
			switch c := chk.(type) {
			case *chunkenc.HistogramChunk:
				header = uint8(c.GetCounterResetHeader()) >> 6
			case *chunkenc.FloatHistogramChunk:
				header = uint8(c.GetCounterResetHeader()) >> 6
			}

			for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
				switch typ {
				case chunkenc.ValFloat:
					t, v := it.At()
					entry.Floats = append(entry.Floats, refFloat{T: t, Bits: math.Float64bits(v)})
					out.NumFloats++
				case chunkenc.ValHistogram:
					t, h := it.AtHistogram(nil)
					entry.IntHists = append(entry.IntHists, intSample{
						T:                t,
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
						ChunkResetHint:   header,
						CounterResetHint: uint8(h.CounterResetHint),
					})
					out.NumHists++
				case chunkenc.ValFloatHistogram:
					t, fh := it.AtFloatHistogram(nil)
					entry.FloatHists = append(entry.FloatHists, floatSample{
						T:                t,
						Count:            fh.Count,
						ZeroCount:        fh.ZeroCount,
						SumBits:          math.Float64bits(fh.Sum),
						Schema:           fh.Schema,
						ZeroThreshold:    fh.ZeroThreshold,
						PosSpans:         spans(fh.PositiveSpans),
						NegSpans:         spans(fh.NegativeSpans),
						PosBuckets:       append([]float64{}, fh.PositiveBuckets...),
						NegBuckets:       append([]float64{}, fh.NegativeBuckets...),
						ChunkResetHint:   header,
						CounterResetHint: uint8(fh.CounterResetHint),
					})
					out.NumHists++
				default:
					return nil, fmt.Errorf("unexpected value type %v", typ)
				}
			}
			if err := it.Err(); err != nil {
				return nil, fmt.Errorf("iterate chunk %d: %w", cm.Ref, err)
			}
		}

		intervals, err := tr.Get(ref)
		if err != nil {
			return nil, fmt.Errorf("tombstones for %d: %w", ref, err)
		}
		for _, iv := range intervals {
			entry.Tombstones = append(entry.Tombstones, [2]int64{iv.Mint, iv.Maxt})
		}

		out.NumSeries++
		out.NumChunks += uint64(len(chks))
		out.Series = append(out.Series, entry)
	}
	if err := p.Err(); err != nil {
		return nil, err
	}
	if err := dumpIndex(ctx, ir, out); err != nil {
		return nil, err
	}
	return out, nil
}
