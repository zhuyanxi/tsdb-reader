// Matcher semantics fixture: how Prometheus' labels.Matcher evaluates a set of
// (operator, value, input) triples. The Rust matcher must agree, especially on
// the two easy-to-get-wrong points: `=~` is fully anchored, and a missing label
// is the empty string.

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/prometheus/prometheus/model/labels"
)

type matcherCase struct {
	Type    string `json:"type"`
	Value   string `json:"value"`
	Input   string `json:"input"`
	Matches bool   `json:"matches"`
	Invalid bool   `json:"invalid"`
}

type matcherSpec struct {
	typ    labels.MatchType
	value  string
	inputs []string
}

func writeMatcherSemantics(root string) error {
	specs := []matcherSpec{
		{labels.MatchEqual, "", []string{"", "x"}},
		{labels.MatchEqual, "abc", []string{"abc", "abcd", "", "ABC"}},
		{labels.MatchNotEqual, "abc", []string{"abc", "abcd", ""}},
		{labels.MatchRegexp, "a|b", []string{"", "a", "b", "ab", "ba", "x"}},
		{labels.MatchRegexp, ".*", []string{"", "x", "a\nb"}},
		{labels.MatchRegexp, ".+", []string{"", "x"}},
		{labels.MatchRegexp, "a.*", []string{"a", "abc", "ba", ""}},
		{labels.MatchRegexp, "host-0[0-9]", []string{"host-01", "host-0a", "xhost-01", ""}},
		{labels.MatchRegexp, "(?i)ABC", []string{"abc", "ABC", "x"}},
		{labels.MatchRegexp, "^a$", []string{"a", "ba", ""}},
		{labels.MatchRegexp, "a|", []string{"", "a", "b"}},
		{labels.MatchNotRegexp, "a|b", []string{"", "a", "c", "ab"}},
		{labels.MatchNotRegexp, ".+", []string{"", "x"}},
		// Invalid expressions must be rejected by both implementations.
		{labels.MatchRegexp, "a[", nil},
		{labels.MatchNotRegexp, "(", nil},
	}

	var cases []matcherCase
	for _, spec := range specs {
		m, err := labels.NewMatcher(spec.typ, "", spec.value)
		if err != nil {
			cases = append(cases, matcherCase{
				Type:    spec.typ.String(),
				Value:   spec.value,
				Invalid: true,
			})
			continue
		}
		for _, in := range spec.inputs {
			cases = append(cases, matcherCase{
				Type:    spec.typ.String(),
				Value:   spec.value,
				Input:   in,
				Matches: m.Matches(in),
			})
		}
	}

	out := filepath.Join(root, "tests", "data", "matcher_semantics.json")
	body, err := json.MarshalIndent(map[string]any{"cases": cases}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(out, append(body, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Printf("wrote %s (%d cases)\n", out, len(cases))
	return nil
}
