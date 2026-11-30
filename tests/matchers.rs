//! Matcher planning against brute force.
//!
//! The plans are exercised with regex matchers, so the whole file needs the
//! `regex` feature.
#![cfg(feature = "regex")]
//!
//! For every matcher list the expected result is computed directly from the
//! series' labels: a series matches when every matcher accepts its value (with
//! a missing label treated as `""`). That is the semantic model Prometheus
//! documents, so it makes an independent oracle for the postings plan.

use std::path::PathBuf;

use tsdb_reader::{BlockReader, LabelMatcher, Postings, ReaderOptions};

const ULID: &str = "01M70C8VV61N5H5VWXB17HQQ1R";

fn block() -> BlockReader {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/block")
        .join(ULID);
    BlockReader::open(&dir, ReaderOptions::default()).unwrap()
}

struct Series {
    id: u64,
    labels: Vec<(String, String)>,
}

fn all_series(block: &BlockReader) -> Vec<Series> {
    block
        .series(0)
        .map(|s| {
            let s = s.unwrap();
            Series {
                id: s.id,
                labels: s
                    .labels
                    .iter()
                    .map(|(n, v)| (n.to_string(), v.to_string()))
                    .collect(),
            }
        })
        .collect()
}

impl Series {
    fn value(&self, name: &str) -> &str {
        self.labels
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    }
}

/// Brute-force evaluation of a matcher list.
fn expected(series: &[Series], matchers: &[LabelMatcher]) -> Vec<u64> {
    let mut out: Vec<u64> = series
        .iter()
        .filter(|s| {
            matchers
                .iter()
                .all(|m| m.matches(s.value(&m.name)).unwrap())
        })
        .map(|s| s.id)
        .collect();
    out.sort_unstable();
    out
}

fn plan(block: &BlockReader, matchers: &[LabelMatcher]) -> Vec<u64> {
    let mut p = block.index().postings_for_matchers(matchers).unwrap();
    let mut out = p.collect_refs().unwrap();
    out.sort_unstable();
    out
}

fn check(block: &BlockReader, series: &[Series], matchers: Vec<LabelMatcher>) {
    let want = expected(series, &matchers);
    let got = plan(block, &matchers);
    let rendered: Vec<String> = matchers.iter().map(|m| m.to_string()).collect();
    assert_eq!(got, want, "plan for {{{}}}", rendered.join(", "));
}

#[test]
fn matcher_plans_match_brute_force() {
    let block = block();
    let series = all_series(&block);

    let cases: Vec<Vec<LabelMatcher>> = vec![
        // Equality.
        vec![LabelMatcher::equal("job", "fixture")],
        vec![LabelMatcher::equal("job", "nope")],
        vec![LabelMatcher::equal("__name__", "fixture_metric_00")],
        // Negated equality: a missing label is "".
        vec![LabelMatcher::not_equal("job", "fixture")],
        vec![LabelMatcher::not_equal("job", "other")],
        vec![LabelMatcher::not_equal("instance", "")],
        vec![LabelMatcher::equal("instance", "")],
        // Regex, fully anchored.
        vec![LabelMatcher::regex("instance", "host-0[0-2]")],
        vec![LabelMatcher::regex("instance", "host-0")],
        vec![LabelMatcher::not_regex("instance", "host-0[0-2]")],
        vec![LabelMatcher::regex("__name__", "fixture_hist_..")],
        // The two special regexes.
        vec![LabelMatcher::regex("shard", ".*")],
        vec![LabelMatcher::not_regex("shard", ".*")],
        vec![LabelMatcher::regex("shard", ".+")],
        vec![LabelMatcher::not_regex("shard", ".+")],
        // Absent labels.
        vec![LabelMatcher::equal("missing", "")],
        vec![LabelMatcher::not_equal("missing", "")],
        vec![LabelMatcher::equal("missing", "x")],
        // Combinations.
        vec![
            LabelMatcher::equal("job", "fixture"),
            LabelMatcher::regex("instance", "host-0[0-1]"),
        ],
        vec![
            LabelMatcher::regex("__name__", "fixture_metric_.*"),
            LabelMatcher::equal("shard", "0"),
        ],
        vec![
            LabelMatcher::equal("job", "fixture"),
            LabelMatcher::not_equal("shard", "0"),
            LabelMatcher::regex("instance", ".+"),
        ],
        vec![
            LabelMatcher::not_equal("instance", "host-00"),
            LabelMatcher::not_regex("__name__", "fixture_hist_.*"),
        ],
        // Degenerate inputs.
        Vec::new(),
        vec![LabelMatcher::equal("", "")],
    ];

    for matchers in cases {
        check(&block, &series, matchers);
    }
}

#[test]
fn absent_label_semantics_are_preserved() {
    let block = block();
    let series = all_series(&block);

    let without_instance: Vec<u64> = series
        .iter()
        .filter(|s| s.labels.iter().all(|(n, _)| n != "instance"))
        .map(|s| s.id)
        .collect();
    assert!(
        !without_instance.is_empty(),
        "fixture needs series without the instance label"
    );

    // `instance=""` selects exactly the series that do not have the label.
    let mut got = plan(&block, &[LabelMatcher::equal("instance", "")]);
    got.sort_unstable();
    assert_eq!(got, without_instance);

    // `instance!=""` selects exactly the ones that do.
    let mut got = plan(&block, &[LabelMatcher::not_equal("instance", "")]);
    got.sort_unstable();
    let mut with_instance: Vec<u64> = series
        .iter()
        .filter(|s| {
            s.labels
                .iter()
                .any(|(n, v)| n == "instance" && !v.is_empty())
        })
        .map(|s| s.id)
        .collect();
    with_instance.sort_unstable();
    assert_eq!(got, with_instance);
    assert_eq!(with_instance.len() + without_instance.len(), series.len());
}

#[test]
fn an_invalid_regex_fails_before_reading_postings() {
    let block = block();
    let error = match block
        .index()
        .postings_for_matchers(&[LabelMatcher::regex("instance", "host-0[")])
    {
        Err(e) => e,
        Ok(_) => panic!("an invalid regex must not produce a plan"),
    };
    assert!(
        error.to_string().contains("invalid regular expression"),
        "{error}"
    );
}

#[test]
fn the_all_postings_matcher_selects_every_series() {
    let block = block();
    let all = plan(&block, &[LabelMatcher::equal("", "")]);
    assert_eq!(all.len(), 42);
    let mut scanned: Vec<u64> = all_series(&block).iter().map(|s| s.id).collect();
    scanned.sort_unstable();
    assert_eq!(all, scanned);
}

#[test]
fn seek_on_a_plan_stays_inside_the_result() {
    let block = block();
    let matchers = vec![
        LabelMatcher::regex("instance", "host-0[0-2]"),
        LabelMatcher::not_equal("shard", "1"),
    ];
    let want = expected(&all_series(&block), &matchers);

    let mut p = block.index().postings_for_matchers(&matchers).unwrap();
    let mut got = Vec::new();
    let mut target = 0u64;
    while let Some(v) = p.seek(target).unwrap() {
        got.push(v);
        target = v + 1;
    }
    assert_eq!(got, want);
}
