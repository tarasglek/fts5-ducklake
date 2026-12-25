//! Independent oracle: re-index only the currently visible source rows, not lake IDs.
use super::{append, index, lake};
use anyhow::Result;
use duckdb::{Connection, params};
use lake_terms::Query;
use std::collections::BTreeMap;
mod lance;
mod updates;

pub type Rows = BTreeMap<i64, String>;

pub fn insert(db: &mut Connection, rows: &Rows) -> Result<()> {
    let tx = db.transaction()?;
    {
        let mut app = tx.appender("fresh")?;
        for (id, text) in rows {
            app.append_row(params![id, text])?;
        }
        app.flush()?;
    }
    append(&tx)?;
    Ok(tx.commit()?)
}

fn oracle(rows: &Rows) -> Result<rusqlite::Connection> {
    let mut fts = rusqlite::Connection::open_in_memory()?;
    fts.execute_batch(
        "CREATE VIRTUAL TABLE word USING fts5(t, tokenize='porter unicode61');
        CREATE VIRTUAL TABLE vocab USING fts5vocab(word,'instance')",
    )?;
    let tx = fts.transaction()?;
    for (id, text) in rows {
        tx.execute(
            "INSERT INTO word(rowid,t) VALUES(?,?)",
            (id, text.replace('\0', " ")),
        )?;
    }
    tx.commit()?;
    Ok(fts)
}

fn same_hits(db: &Connection, fts: &rusqlite::Connection, query: &Query, expr: &str) -> Result<()> {
    index()?.score(db, query, "hits")?;
    let mut q =
        fts.prepare("SELECT rowid,-bm25(word) FROM word WHERE word MATCH ? ORDER BY rowid")?;
    let want = q
        .query_map([expr], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, f64>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut q =
        db.prepare("SELECT source,bm25 FROM hits LEFT JOIN live USING(doc) ORDER BY source")?;
    let got = q
        .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, f64>(1)?)))?
        .collect::<duckdb::Result<Vec<_>>>()?;
    assert_eq!(got.len(), want.len(), "{expr}");
    for ((id, score), (key, value)) in got.iter().zip(&want) {
        assert_eq!(id, key, "{expr}");
        assert!(
            (score - value).abs() <= 1e-12 + 1e-12 * value.abs(),
            "{expr} source {key}: got {score}, expected {value}"
        );
    }
    Ok(())
}

/// Only hits and scores: SQLite's own vocabulary is not text for a word cut inside a character.
pub fn check_hits(db: &Connection, rows: &Rows, query: &Query, expr: &str) -> Result<()> {
    same_hits(db, &oracle(rows)?, query, expr)
}

pub fn check(db: &Connection, rows: &Rows, queries: &[(Query, String)]) -> Result<()> {
    let fts = oracle(rows)?;
    let mut q = fts.prepare("SELECT doc,term,offset FROM vocab ORDER BY doc,term,offset")?;
    let expected = q
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i32>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut lengths: BTreeMap<i64, i64> = rows.keys().map(|k| (*k, 0)).collect();
    for (id, _, _) in &expected {
        *lengths.get_mut(id).unwrap() += 1;
    }
    let mut q = db.prepare("SELECT source,len FROM live ORDER BY source")?;
    let got = q
        .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))?
        .collect::<duckdb::Result<Vec<_>>>()?;
    assert_eq!(got, lengths.into_iter().collect::<Vec<_>>());
    let invalid: i64 = db.query_row(
        "SELECT count(*) FROM l.body_posting WHERE tf IS DISTINCT FROM len(pos) OR tf <= 0",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(invalid, 0);
    let mut q = db.prepare(
        "SELECT source,term,unnest(pos),generate_subscripts(pos,1)
         FROM l.body_posting JOIN live USING(doc) ORDER BY 1,2,4",
    )?;
    let mut tokens = q.query([])?;
    let mut actual = vec![];
    let mut offset = 0;
    while let Some(r) = tokens.next()? {
        if r.get::<_, i64>(3)? == 1 {
            offset = 0;
        }
        offset += r.get::<_, i32>(2)?;
        actual.push((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, offset));
    }
    assert_eq!(actual, expected);
    for (query, expr) in queries {
        same_hits(db, &fts, query, expr)?;
    }
    Ok(())
}

pub fn phrases(texts: &[&str]) -> Vec<(Query, String)> {
    texts
        .iter()
        .map(|s| (Query::Phrase(s.to_string()), format!("\"{s}\"")))
        .collect()
}

#[test]
fn words_phrases_and_overlaps() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let queries = phrases(&[
        "x",
        "x x",
        "x x x",
        "y x",
        "café",
        "sshd_config.d",
        "run",
        "notfound",
        "!!!",
    ]);
    check(&db, &Rows::new(), &queries)?;
    let rows: Rows = [
        "x x x x",
        "x",
        "y x y x",
        "!!!",
        "CAFE\0runs",
        "sshd/config.d",
        "sshd d config",
        "x y ",
        "café running",
    ]
    .into_iter()
    .enumerate()
    .map(|(i, t)| (i as i64 + 100, t.into()))
    .collect();
    insert(&mut db, &rows)?;
    check(&db, &rows, &queries)?;
    let other = lake_terms::Index::new("body", "l.docs", "live", 999)?;
    assert!(other.score(&db, &queries[0].0, "hits").is_err());
    Ok(())
}

#[test]
fn boolean_scores_and_prefixes() -> Result<()> {
    use Query::*;
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let rows: Rows = [
        "alpha beta beta",
        "alpha gamma",
        "alpha",
        "beta",
        "beta gamma",
        "gamma",
        "alpha bet betty better",
        "beta bet bet",
        "xyz",
        "xyz",
        "xyz",
        "xyz",
        "!!!",
    ]
    .into_iter()
    .enumerate()
    .map(|(i, s)| (i as i64 + 11, s.into()))
    .collect();
    insert(&mut db, &rows)?;
    let p = |s: &str| Box::new(Phrase(s.into()));
    let ab = || And(p("alpha"), p("beta"));
    check(
        &db,
        &rows,
        &[
            (ab(), "alpha AND beta".into()),
            (And(p("alpha"), p("alpha")), "alpha alpha".into()),
            (Or(p("alpha"), p("beta")), "alpha OR beta".into()),
            (Not(p("alpha"), p("beta")), "alpha NOT beta".into()),
            (
                Or(Box::new(ab()), p("gamma")),
                "(alpha AND beta) OR gamma".into(),
            ),
            (
                Or(Box::new(Not(p("alpha"), p("beta"))), p("beta")),
                "(alpha NOT beta) OR beta".into(),
            ),
            (Prefix("bet".into()), "bet*".into()),
            (Prefix("alpha bet".into()), "\"alpha bet\"*".into()),
            (Prefix("bet be".into()), "\"bet be\"*".into()),
            (
                And(p("alpha beta"), Box::new(Prefix("be".into()))),
                "\"alpha beta\" AND be*".into(),
            ),
        ],
    )
}

#[test]
fn sqlite_rank_and_phrase_examples() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let mut rows: Rows = ["a x x x x", "x x a a a", "x a a x x"]
        .into_iter()
        .enumerate()
        .map(|(i, t)| (i as i64 + 1, t.into()))
        .collect();
    insert(&mut db, &rows)?;
    check(&db, &rows, &phrases(&["a"]))?;
    let order: String = db.query_row(
        "SELECT list(source ORDER BY bm25 DESC)::VARCHAR FROM hits JOIN live USING(doc)",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(order, "[2, 3, 1]");
    let mut more: Rows = include_str!("../data/phrase.tsv")
        .lines()
        .flat_map(|s| s.split('\t'))
        .enumerate()
        .map(|(i, t)| (i as i64 + 4, t.into()))
        .collect();
    assert_eq!(more.len(), 150);
    more.insert(999, "x y ".repeat(500));
    insert(&mut db, &more)?;
    rows.extend(more);
    check(
        &db,
        &rows,
        &phrases(&["c c", "b h", "i e", "f f", "x y x", "x"]),
    )
}
