// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors
//! Inputs adapted from Lance ce20ef9e5b27, changed to run on lake-terms. FTS5 decides what is right,
//! not Lance: tokenizer and scores differ. Each test names its source.
use super::{Rows, check, insert, phrases, updates::merge};
use crate::lake;
use anyhow::Result;
use lake_terms::Query;

// python/python/tests/test_scalar_index.py: test_fts_combining_marks and
// test_code_analyzer_unicode_identifier_boundaries, rows and queries together.
#[test]
fn combining_marks_and_scripts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let texts = [
        "naïve_parser",
        "nai\u{308}ve_parser",
        "नमस्ते",
        "ते",
        "தமிழ்",
        "தமிழ",
        "",
        "日本語Variable",
        "x²",
        "ｕｔｆ８",
        "8 utf",
    ];
    let mut rows = Rows::new();
    for (i, text) in texts.iter().enumerate() {
        rows.insert(i as i64, text.to_string());
    }
    insert(&mut db, &rows)?;
    let more = Rows::from([(50, "nai\u{308}ve_parser".into()), (51, "ｕｔｆ８".into())]);
    insert(&mut db, &more)?;
    rows.extend(more);
    let mut queries = phrases(&texts);
    queries.extend(phrases(&[
        "naive",
        "naive parser",
        "日本語",
        "utf8",
        "variable",
    ]));
    for prefix in ["nai", "nai\u{308}", "त", "日本", "ｕ"] {
        queries.push((Query::Prefix(prefix.into()), format!("\"{prefix}\"*")));
    }
    check(&db, &rows, &queries)
}

// rust/lance-index/src/scalar/inverted/wand/tests: phrase.rs test_phrase_with_repeated_terms,
// posting_reuse.rs aba_phrase_build, wide_window.rs wide_window_repeated_phrase_queries.
#[test]
fn phrases_with_repeated_words() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    // Lance lists positions; `_` positions here get a filler word.
    let text = |words: &[(&str, &[usize])]| {
        let mut out = ["z"; 12];
        for (word, positions) in words {
            for p in *positions {
                out[*p] = word;
            }
        }
        out.join(" ")
    };
    let mut rows = Rows::from([(0, text(&[("a", &[1, 3, 10]), ("b", &[2, 11])]))]);
    for doc in 1..=512 {
        let last = if doc % 2 == 0 { 3 } else { 4 };
        rows.insert(doc, text(&[("a", &[1, last]), ("b", &[2])]));
        let to: &[usize] = if doc % 4 == 0 { &[0, 1, 2] } else { &[0, 2] };
        let be: &[usize] = if doc % 2 == 0 { &[3] } else { &[5] };
        rows.insert(1000 + doc, text(&[("to", to), ("be", be)]));
    }
    insert(&mut db, &rows)?;
    let mut queries = phrases(&[
        "a b a", "b a b", "a b a b", "a a", "to to be", "be to to", "to to", "to to to", "to be",
    ]);
    queries.push((Query::Prefix("a b a".into()), "\"a b a\"*".into()));
    queries.push((Query::Prefix("to t".into()), "\"to t\"*".into()));
    queries.push((Query::Prefix("to to b".into()), "\"to to b\"*".into()));
    check(&db, &rows, &queries)
}

// wand/tests/phrase.rs: exact_phrase_scan_jumps_to_a_late_match. Two words cannot share a position
// in text, so the long run of `a` ends where `b` starts.
#[test]
fn late_match_in_a_long_document() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let (a, b) = ("a ".repeat(4096), "b ".repeat(2048));
    let rows = Rows::from([
        (1, format!("{a}{b}")),
        (2, format!("{b}{a}")),
        (3, "a b ".repeat(2048)),
        (4, format!("{a}x {b}")),
        (5, "c".into()),
    ]);
    insert(&mut db, &rows)?;
    check(
        &db,
        &rows,
        &phrases(&["a b", "a a b b", "b a", "a x b", "a c"]),
    )
}

// rust/lance/src/index/append.rs: test_optimize_fts_consolidates_single_row_appends.
#[test]
fn merge_after_every_single_row() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let mut rows = Rows::new();
    let queries = phrases(&["common", "common text"]);
    for step in 0..6 {
        let row = Rows::from([(step, "common text".into())]);
        insert(&mut db, &row)?;
        rows.extend(row);
        if step == 3 {
            db.execute_batch("CREATE OR REPLACE TEMP VIEW live AS FROM l.docs WHERE source<>1")?;
            rows.remove(&1);
        }
        if step > 0 {
            assert!(merge(&db)?);
        }
        check(&db, &rows, &queries)?;
        let files: i64 = db.query_row(
            "SELECT count(*) FROM ducklake_list_files('l','body_posting')",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(files, 1, "step {step}");
    }
    Ok(())
}

const WORDS: [&str; 6] = ["a", "b", "ab", "abc", "c", "running"];

// compound.rs: random_staged_plan. Boost and best-of clauses do not exist here; the rest maps to
// AND, OR and NOT, leaves to words, phrases and prefixes.
fn random_query(roll: &mut impl FnMut(usize) -> usize, depth: usize) -> (Query, String) {
    if depth == 0 || roll(100) < 35 {
        let count = 1 + roll(3);
        let text = (0..count)
            .map(|_| WORDS[roll(WORDS.len())])
            .collect::<Vec<_>>()
            .join(" ");
        return if roll(4) == 0 {
            let expr = format!("\"{text}\"*");
            (Query::Prefix(text), expr)
        } else {
            let expr = format!("\"{text}\"");
            (Query::Phrase(text), expr)
        };
    }
    let (a, left) = random_query(roll, depth - 1);
    let (b, right) = random_query(roll, depth - 1);
    let (a, b) = (Box::new(a), Box::new(b));
    let (query, op) = match roll(3) {
        0 => (Query::And(a, b), "AND"),
        1 => (Query::Or(a, b), "OR"),
        _ => (Query::Not(a, b), "NOT"),
    };
    (query, format!("({left} {op} {right})"))
}

// compound.rs: randomized_staged_plan_bounds_and_generator_cover_exact_matches, 64 plans, depth 3,
// 128 documents. Lance compares with an exhaustive scan, this with FTS5.
#[test]
fn random_nested_queries() -> Result<()> {
    let mut seed = 0u64;
    let mut roll = |bound: usize| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 32) as usize % bound
    };
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let mut rows = Rows::new();
    for batch in 0..4 {
        let new: Rows = (0..32)
            .map(|i| {
                let words = (0..roll(9)).map(|_| WORDS[roll(WORDS.len())]);
                (batch * 32 + i, words.collect::<Vec<_>>().join(" "))
            })
            .collect();
        insert(&mut db, &new)?;
        rows.extend(new);
    }
    let queries: Vec<_> = (0..64).map(|_| random_query(&mut roll, 3)).collect();
    check(&db, &rows, &queries)
}
