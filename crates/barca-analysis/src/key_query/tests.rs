use super::*;

/// `day` (4 values) × `region` (2): cell = day * 2 + region.
///
/// ```text
///        emea apac
///   d1    c    f(0)
///   d2    f(1) f(0)
///   d3    b    n
///   d4    s    -
/// ```
fn grid() -> PartitionGrid {
    PartitionGrid {
        id: "p.py:events".into(),
        chain: vec!["p.py:raw".into(), "p.py:events".into()],
        known: true,
        dimensions: vec![
            GridDimension {
                name: "day".into(),
                values: vec!["d1".into(), "d2".into(), "d3".into(), "d4".into()],
            },
            GridDimension {
                name: "region".into(),
                values: vec!["emea".into(), "apac".into()],
            },
        ],
        states: "cfffbns-".into(),
        counts: GridCounts {
            fresh: 1,
            failed: 3,
            blocked: 1,
            never_run: 1,
            stale: 1,
            ..Default::default()
        },
        attempted_base: 1_700_000_000,
        attempted_at: vec![
            Some(0),
            Some(50),
            Some(40),
            Some(60),
            None,
            None,
            Some(10),
            None,
        ],
        elapsed_ms: vec![
            Some(1500),
            Some(20),
            Some(900),
            Some(30),
            None,
            None,
            Some(10),
            None,
        ],
        size_bytes: vec![Some(2048), None, None, None, None, None, Some(10), None],
        rows: vec![Some(3), None, None, None, None, None, Some(7), None],
        run: vec![
            Some(0),
            Some(1),
            Some(1),
            Some(1),
            None,
            None,
            Some(0),
            None,
        ],
        error: [(1, 0), (2, 1), (3, 0)].into_iter().collect(),
        errors: vec![
            PartitionErrorGroup {
                error: "ValueError: no rows for <region>".into(),
                keys: 2,
            },
            PartitionErrorGroup {
                error: "KeyError: 'price'".into(),
                keys: 1,
            },
        ],
        runs: vec!["run-a".into(), "run-b".into()],
    }
}

#[test]
fn empty_keys_match_recorded_zero_rows_not_unknown_counts() {
    let mut grid = grid();
    grid.rows[0] = Some(0);
    grid.rows[6] = Some(0); // stale, but its last attempt succeeded with no rows
    let query = KeyQuery {
        empty: true,
        limit: Some(1),
        ..Default::default()
    };
    let page = grid.keys_page(&query).unwrap();
    assert_eq!(page.total, 2);
    assert_eq!(page.keys.len(), 1);
    assert_eq!(page.keys[0].rows, Some(0));
    assert!(query.filters());
    let page = grid
        .keys_page(&KeyQuery {
            empty: true,
            states: vec![state::FAILED],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.total, 0);
}

fn query<'a>(change: impl FnOnce(&mut KeyQueryArgs<'a>)) -> KeyQuery {
    let mut args = KeyQueryArgs::default();
    change(&mut args);
    KeyQuery::parse(&args).unwrap()
}

fn keys(page: &KeysPage) -> Vec<&str> {
    page.keys.iter().map(|r| r.key.as_str()).collect()
}

#[test]
fn every_key_is_listed_in_key_order_and_a_gap_is_not_a_key() {
    let page = grid().keys_page(&KeyQuery::default()).unwrap();
    assert_eq!(page.total, 7);
    assert_eq!(page.needs_run, 6);
    assert!(!page.truncated && page.hint.is_none());
    assert_eq!(keys(&page)[0], "day=d1,region=emea");
    assert_eq!(keys(&page)[6], "day=d4,region=emea");
    assert_eq!(page.keys[0].values, ["d1", "emea"]);
    assert_eq!(page.keys[0].state, "fresh");
    assert_eq!(
        page.keys[0].attempted_at.as_deref(),
        Some("2023-11-14T22:13:20Z")
    );
    assert_eq!(page.keys[1].run_id.as_deref(), Some("run-b"));
    assert_eq!(page.dimensions, ["day", "region"]);
}

#[test]
fn a_state_a_value_a_range_an_error_and_text_each_narrow_and_all_must_hold() {
    let g = grid();
    let states = ["failed".to_string(), "never_run".to_string()];
    let by_state = g.keys_page(&query(|a| a.states = &states)).unwrap();
    assert_eq!(by_state.total, 4);
    let apac = ["region=apac".to_string()];
    let by_value = g.keys_page(&query(|a| a.values = &apac)).unwrap();
    assert_eq!(
        keys(&by_value),
        [
            "day=d1,region=apac",
            "day=d2,region=apac",
            "day=d3,region=apac"
        ]
    );
    // A range reads either way round, both ends included.
    let by_range = g
        .keys_page(&query(|a| a.range = Some("day=d3..d2")))
        .unwrap();
    assert_eq!(by_range.total, 4);
    let by_error = g.keys_page(&query(|a| a.error = Some(0))).unwrap();
    assert_eq!(
        keys(&by_error),
        ["day=d1,region=apac", "day=d2,region=apac"]
    );
    let by_text = g.keys_page(&query(|a| a.text = Some("D2"))).unwrap();
    assert_eq!(keys(&by_text), ["day=d2,region=emea", "day=d2,region=apac"]);
    let needing = g.keys_page(&query(|a| a.needs_run = true)).unwrap();
    assert_eq!((needing.total, needing.needs_run), (6, 6));
    let all = g
        .keys_page(&query(|a| {
            a.states = &states;
            a.values = &apac;
            a.range = Some("day=d2..d4");
            a.text = Some("apac");
        }))
        .unwrap();
    assert_eq!(keys(&all), ["day=d2,region=apac", "day=d3,region=apac"]);
    // `counts` is every key, whatever the query.
    assert_eq!(all.counts.failed, 3);
}

#[test]
fn a_page_says_where_it_is_and_whether_more_follow() {
    let g = grid();
    let first = g.keys_page(&query(|a| a.limit = Some(3))).unwrap();
    assert_eq!(
        (first.keys.len(), first.total, first.truncated),
        (3, 7, true)
    );
    assert!(
        first
            .hint
            .as_deref()
            .unwrap()
            .contains("--all for all 7 keys")
    );
    let mut second = g
        .keys_page(&query(|a| {
            a.limit = Some(3);
            a.offset = 3;
        }))
        .unwrap();
    assert_eq!(second.offset, 3);
    assert!(second.truncated);
    assert!(second.hint.as_deref().unwrap().contains("--offset 6"));
    let last = g
        .keys_page(&query(|a| {
            a.limit = Some(3);
            a.offset = 6;
        }))
        .unwrap();
    assert_eq!((last.keys.len(), last.truncated), (1, false));
    // A client that reads every page prints what one unbounded read prints.
    let mut whole = first;
    second.keys.truncate(3);
    whole.extend(second);
    whole.extend(last);
    assert_eq!(
        keys(&whole),
        keys(&g.keys_page(&KeyQuery::default()).unwrap())
    );
    assert!(!whole.truncated && whole.hint.is_none());
    let past = g.keys_page(&query(|a| a.offset = 50)).unwrap();
    assert!(past.keys.is_empty() && !past.truncated && past.total == 7);
}

#[test]
fn each_order_puts_the_most_first_and_keys_without_a_value_last() {
    let g = grid();
    let order = |name: &'static str| -> Vec<String> {
        g.keys_page(&query(|a| a.sort = Some(name)))
            .unwrap()
            .keys
            .into_iter()
            .map(|r| r.key)
            .collect()
    };
    let by_state = order("state");
    assert_eq!(by_state[0], "day=d1,region=apac");
    assert_eq!(by_state[3], "day=d3,region=emea");
    assert_eq!(by_state[6], "day=d1,region=emea");
    assert_eq!(order("attempted")[0], "day=d2,region=apac");
    assert_eq!(order("attempted")[6], "day=d3,region=apac");
    assert_eq!(order("elapsed")[0], "day=d1,region=emea");
    assert_eq!(order("size")[1], "day=d4,region=emea");
    assert_eq!(order("rows")[0], "day=d4,region=emea");
    let err = KeySort::parse("newest").unwrap_err();
    assert!(err.contains("unknown key order 'newest'") && err.contains("attempted"));
}

#[test]
fn a_query_that_does_not_fit_the_node_says_what_the_node_has() {
    let g = grid();
    let zone = ["zone=a".to_string()];
    let err = g.keys_page(&query(|a| a.values = &zone)).unwrap_err();
    assert!(
        err.contains("no dimension 'zone'") && err.contains("day, region"),
        "{err}"
    );
    let err = g
        .keys_page(&query(|a| a.range = Some("day=d1..d9")))
        .unwrap_err();
    assert!(err.contains("no day 'd9'"), "{err}");
    let err = g.keys_page(&query(|a| a.error = Some(2))).unwrap_err();
    assert!(err.contains("--error takes 0 to 1"), "{err}");
    // A value the dimension does not have matches nothing: values come and go.
    let gone = ["region=latam".to_string()];
    assert_eq!(g.keys_page(&query(|a| a.values = &gone)).unwrap().total, 0);
    for bad in ["region", "=apac", "region="] {
        let spec = [bad.to_string()];
        let args = KeyQueryArgs {
            values: &spec,
            ..Default::default()
        };
        assert!(
            KeyQuery::parse(&args)
                .unwrap_err()
                .contains("DIMENSION=VALUE")
        );
    }
    let args = KeyQueryArgs {
        range: Some("day=d1"),
        ..Default::default()
    };
    assert!(
        KeyQuery::parse(&args)
            .unwrap_err()
            .contains("DIMENSION=FROM..TO")
    );
    let cached = ["cached".to_string()];
    let args = KeyQueryArgs {
        states: &cached,
        ..Default::default()
    };
    let err = KeyQuery::parse(&args).unwrap_err();
    assert!(err.contains("unknown key state 'cached'") && err.contains("never_run"));
}

#[test]
fn a_selection_is_a_rectangle_when_the_keys_are_one_and_each_key_otherwise() {
    let g = grid();
    // d1 and d2 of apac: every combination of their values.
    let page = g.keys_page(&query(|a| a.error = Some(0))).unwrap();
    assert_eq!(
        page.selection.as_deref(),
        Some(r#"{"day":["d1","d2"],"region":["apac"]}"#)
    );
    // Scattered keys are named one by one, never widened to their cross-product.
    let failed = ["failed".to_string()];
    let page = g.keys_page(&query(|a| a.states = &failed)).unwrap();
    assert_eq!(
        page.selection.as_deref(),
        Some(
            r#"[{"day":"d1","region":"apac"},{"day":"d2","region":"emea"},{"day":"d2","region":"apac"}]"#
        )
    );
    let none = ["pinned".to_string()];
    assert!(
        g.keys_page(&query(|a| a.states = &none))
            .unwrap()
            .selection
            .is_none()
    );
}

#[test]
fn too_many_scattered_keys_to_run_are_named_by_the_filters_rectangle_or_not_at_all() {
    // 120 × 100 keys, every other one never ran: 6,000 scattered keys, past what a
    // selection spells key by key.
    let (a, b) = (120, 100);
    let g = PartitionGrid {
        dimensions: vec![
            GridDimension {
                name: "a".into(),
                values: (0..a).map(|i| format!("a{i:03}")).collect(),
            },
            GridDimension {
                name: "b".into(),
                values: (0..b).map(|i| format!("b{i:03}")).collect(),
            },
        ],
        states: (0..a * b)
            .map(|cell| {
                if (cell / b + cell % b) % 2 == 0 {
                    'n'
                } else {
                    'c'
                }
            })
            .collect(),
        error: Default::default(),
        errors: vec![],
        ..grid()
    };
    // The keys a run computes, unfiltered: every key, named by the shorter dimension.
    let all = g.keys_page(&query(|q| q.needs_run = true)).unwrap();
    assert_eq!(all.total, 6_000);
    let selection: serde_json::Value =
        serde_json::from_str(all.selection.as_deref().unwrap()).unwrap();
    assert_eq!(selection["b"].as_array().unwrap().len(), 100);
    assert!(selection.get("a").is_none());
    // Narrowed by a dimension: that dimension's values, every value of the other.
    let range = g
        .keys_page(&query(|q| {
            q.needs_run = true;
            q.range = Some("a=a010..a119");
        }))
        .unwrap();
    assert_eq!(range.total, 5_500);
    let selection: serde_json::Value =
        serde_json::from_str(range.selection.as_deref().unwrap()).unwrap();
    assert_eq!(selection["a"].as_array().unwrap().len(), 110);
    assert_eq!(selection["a"][0], "a010");
    // A state filter keeps some of what a run of the rectangle would compute: no selection
    // rather than one that computes more than was asked for.
    let never = ["never_run".to_string()];
    assert!(
        g.keys_page(&query(|q| q.states = &never))
            .unwrap()
            .selection
            .is_none()
    );
    assert!(
        g.keys_page(&query(|q| {
            q.needs_run = true;
            q.text = Some("=b0");
        }))
        .unwrap()
        .selection
        .is_none()
    );
    // Few enough keys are still spelled one by one, whatever the query.
    let few = g
        .keys_page(&query(|q| {
            q.needs_run = true;
            q.range = Some("a=a000..a001");
        }))
        .unwrap();
    assert!(few.selection.as_deref().unwrap().starts_with("[{"));
}

#[test]
fn issues_group_failed_keys_by_error_then_the_states_and_say_where_each_sits() {
    let issues = grid().issues();
    let seen: Vec<(&str, Option<usize>, usize)> = issues
        .iter()
        .map(|i| (i.state.as_str(), i.error, i.keys))
        .collect();
    assert_eq!(
        seen,
        [
            ("failed", Some(0), 2),
            ("failed", Some(1), 1),
            ("blocked", None, 1),
            ("stale", None, 1),
            ("never_run", None, 1),
        ]
    );
    assert_eq!(issues[0].title, "ValueError: no rows for <region>");
    assert_eq!(
        issues[0].places,
        [
            IssuePlace {
                dimension: "day".into(),
                words: "d1, d2".into()
            },
            IssuePlace {
                dimension: "region".into(),
                words: "apac".into()
            },
        ]
    );
    assert_eq!(
        issues[2].title,
        "Waiting on the same keys of an input that failed"
    );
    assert_eq!(
        issues[2].selection.as_deref(),
        Some(r#"{"day":["d3"],"region":["emea"]}"#)
    );
}

#[test]
fn a_long_stretch_reads_as_its_ends_and_scattered_values_as_a_count() {
    let n = 12;
    let mut g = PartitionGrid {
        dimensions: vec![GridDimension {
            name: "day".into(),
            values: (0..n).map(|i| format!("v{i:02}")).collect(),
        }],
        states: "cffffcccfcfc".into(),
        error: Default::default(),
        errors: vec![],
        ..grid()
    };
    assert_eq!(g.issues()[0].places[0].words, "6 values, v01 … v10");
    g.states = "cffffccccccc".into();
    assert_eq!(g.issues()[0].places[0].words, "v01 → v04");
    assert_eq!(grouped(1_234_567), "1,234,567");
}

#[test]
fn the_overview_has_the_rows_the_grid_prints_and_bounds_them() {
    let g = grid();
    let overview = g.overview(None);
    assert_eq!(overview.along.as_deref(), Some("day"));
    assert_eq!(overview.needs_run, 6);
    let rows: Vec<(&str, &str)> = overview
        .rows
        .iter()
        .map(|r| (r.label.as_str(), r.states.as_str()))
        .collect();
    assert_eq!(rows, [("region=emea", "cfbs"), ("region=apac", "ffn-")]);
    assert_eq!(overview.rows[1].values, ["apac"]);
    assert_eq!(
        overview.last_attempt_at.as_deref(),
        Some("2023-11-14T22:14:20Z")
    );
    assert!(!overview.truncated && overview.hint.is_none());
    let one = g.overview(Some(1));
    assert_eq!(
        (one.rows.len(), one.rows_total, one.truncated),
        (1, 2, true)
    );
    assert!(one.hint.as_deref().unwrap().contains("all 2 rows"));
}

#[test]
fn keys_that_are_not_known_yet_match_nothing_whatever_is_asked() {
    let g = PartitionGrid {
        known: false,
        dimensions: vec![],
        states: String::new(),
        counts: GridCounts::default(),
        error: Default::default(),
        errors: vec![],
        ..grid()
    };
    let zone = ["zone=a".to_string()];
    let page = g.keys_page(&query(|a| a.values = &zone)).unwrap();
    assert!(!page.known && page.total == 0 && page.selection.is_none());
    assert!(g.overview(None).along.is_none());
}
