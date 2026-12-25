//! Full-size checks against plain FTS5. Prints numbers and line numbers, never text.
//!
//! scale build DIR SQL_FILE [BATCH]  index rows of `(slot BIGINT, text VARCHAR)`, build DIR/fts.db
//! scale append DIR N [commit]       re-append the first N texts, print time; rolls back without `commit`
//! scale query DIR KIND TEXT...      one search, as a new process would do it
//! scale compare DIR FILE            each `KIND<tab>TEXT...` line: same hits and scores as FTS5
//! scale sample DIR N OUT            N words and N phrases from the data, for `compare`
//! scale trec DIR DATA               nDCG@10 and recall@100 of both engines, AND and OR
//!
//! KIND is phrase, prefix, and, or. Setup SQL goes in SCALE_SETUP, trusted.
//! DIR and OUT hold readable text of the data. Delete them afterwards.
use anyhow::{Context, Result, bail, ensure};
use duckdb::{Connection, params};
use lake_terms::{Index, Query};
use std::{fs, io::Write, os::unix::fs::OpenOptionsExt, path::Path, time::Instant};

fn index() -> Result<Index> {
    Index::new("body", "l.docs", "live", 1)
}

fn lake(dir: &str, new: bool) -> Result<Connection> {
    ensure!(!dir.contains('\''), "quote in path");
    ensure!(
        new != Path::new(dir).join("catalog.db").exists(),
        "{dir}: build once, in a new directory"
    );
    let db = Connection::open_in_memory()?;
    db.execute_batch(&format!(
        "SET autoinstall_known_extensions=false; SET memory_limit='2GB'; SET temp_directory='{dir}/spill';
        LOAD ducklake; LOAD sqlite;
        ATTACH 'ducklake:sqlite:{dir}/catalog.db' AS l (DATA_PATH '{dir}/data/', DATA_INLINING_ROW_LIMIT 0);
        "
    ))?;
    if let Ok(sql) = std::env::var("SCALE_SETUP") {
        db.execute_batch(&sql)?;
    }
    if new {
        db.execute_batch("CREATE TABLE l.docs(doc BIGINT, len BIGINT, source BIGINT)")?;
        // Lake-wide: DuckLake refuses table options in the transaction that creates the table.
        for (option, value) in [
            ("compression", "zstd"),
            ("version", "2"),
            ("row_group_size", "32768"),
        ] {
            db.execute_batch(&format!("CALL l.set_option('parquet_{option}','{value}')"))?;
        }
    }
    db.execute_batch("CREATE TEMP VIEW live AS FROM l.docs")?;
    Ok(db)
}

fn peak_mb() -> Result<u64> {
    let s = fs::read_to_string("/proc/self/status")?;
    let line = s
        .lines()
        .find(|l| l.starts_with("VmHWM"))
        .context("VmHWM")?;
    Ok(line
        .split_whitespace()
        .nth(1)
        .context("VmHWM")?
        .parse::<u64>()?
        / 1024)
}

fn parse(parts: &[String]) -> Result<(Query, String)> {
    let (kind, texts) = parts.split_first().context("no query")?;
    ensure!(!texts.is_empty(), "no text");
    ensure!(
        texts.len() == 1 || matches!(kind.as_str(), "and" | "or"),
        "{kind} takes one text"
    );
    let quote = |s: &String| format!("\"{}\"", s.replace('"', "\"\""));
    let leaves = || texts.iter().map(|s| Query::Phrase(s.clone()));
    let two = |join: fn(Box<Query>, Box<Query>) -> Query| {
        leaves()
            .reduce(|a, b| join(Box::new(a), Box::new(b)))
            .unwrap()
    };
    let all = |sep: &str| texts.iter().map(quote).collect::<Vec<_>>().join(sep);
    Ok(match kind.as_str() {
        "phrase" => (Query::Phrase(texts[0].clone()), quote(&texts[0])),
        "prefix" => (Query::Prefix(texts[0].clone()), quote(&texts[0]) + "*"),
        "and" => (two(Query::And), all(" AND ")),
        "or" => (two(Query::Or), all(" OR ")),
        _ => bail!("unknown kind {kind}"),
    })
}

fn build(dir: &str, sql: &str, batch: i64) -> Result<()> {
    ensure!(batch > 0, "batch must be positive");
    ensure!(fs::read_dir(dir)?.next().is_none(), "{dir}: not empty");
    let mut db = lake(dir, true)?;
    let tx = db.transaction()?;
    index()?.init(&tx)?;
    tx.commit()?;
    let start = Instant::now();
    db.execute_batch(&format!(
        "COPY ({sql}) TO '{dir}/texts.parquet' (COMPRESSION zstd)"
    ))?;
    println!("stage {:.1}s", start.elapsed().as_secs_f64());
    let (last, dense): (i64, bool) = db.query_row(
        &format!("SELECT count(*), count(*)>0 AND count(DISTINCT slot)=count(*) AND min(slot)=1 AND max(slot)=count(*) FROM '{dir}/texts.parquet'"),
        [], |r| Ok((r.get(0)?, r.get(1)?)))?;
    ensure!(dense, "slots must be 1, 2, 3 and so on");
    let start = Instant::now();
    let mut low = 0;
    while low < last {
        let tx = db.transaction()?;
        tx.execute_batch(&format!(
            "CREATE OR REPLACE TEMP TABLE fresh AS SELECT slot,text FROM '{dir}/texts.parquet'
             WHERE slot>{low} AND slot<={}",
            low + batch
        ))?;
        index()?.append(&tx, "fresh", "mapped")?;
        tx.execute_batch("INSERT INTO l.docs SELECT doc,len,slot FROM mapped")?;
        tx.commit()?;
        low += batch;
    }
    println!(
        "index {:.1}s peak {} MB",
        start.elapsed().as_secs_f64(),
        peak_mb()?
    );
    let start = Instant::now();
    db.execute_batch("CALL ducklake_merge_adjacent_files('l','docs'); CALL ducklake_merge_adjacent_files('l','body_posting')")?;
    println!(
        "merge {:.1}s peak {} MB",
        start.elapsed().as_secs_f64(),
        peak_mb()?
    );
    for t in ["docs", "body_posting"] {
        let (files, mb): (i64, f64) = db.query_row(
            &format!(
                "SELECT count(*), sum(data_file_size_bytes)/1e6 FROM ducklake_list_files('l','{t}')"
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        println!("{t}: {files} files {mb:.1} MB");
    }
    let start = Instant::now();
    let mut fts = rusqlite::Connection::open(Path::new(dir).join("fts.db"))?;
    fts.execute_batch(
        "PRAGMA journal_mode=off; PRAGMA synchronous=off;
        CREATE VIRTUAL TABLE word USING fts5(t, content='', tokenize='porter unicode61')",
    )?;
    let tx = fts.transaction()?;
    {
        let mut put = tx.prepare("INSERT INTO word(rowid,t) VALUES(?,?)")?;
        let mut q = db.prepare(&format!("SELECT slot,text FROM '{dir}/texts.parquet'"))?;
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            put.execute((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?.replace('\0', " "),
            ))?;
        }
    }
    tx.commit()?;
    let docs: i64 = db.query_row("SELECT count(DISTINCT source) FROM l.docs", [], |r| {
        r.get(0)
    })?;
    let words: i64 = fts.query_row("SELECT count(*) FROM word_docsize", [], |r| r.get(0))?;
    ensure!(
        docs == last && words == last,
        "{last} rows, {docs} in the lake, {words} in FTS5"
    );
    println!("fts5 {:.1}s, {last} rows", start.elapsed().as_secs_f64());
    Ok(())
}

fn compare(dir: &str, file: &str) -> Result<()> {
    let db = lake(dir, false)?;
    let fts = rusqlite::Connection::open(Path::new(dir).join("fts.db"))?;
    let (mut hits, mut worst, mut queries, mut empty) = (0, 0f64, 0, 0);
    for (line, text) in fs::read_to_string(file)?.lines().enumerate() {
        let line = line + 1;
        let before = hits;
        let parts: Vec<_> = text.split('\t').map(str::to_string).collect();
        let (query, expr) = parse(&parts)?;
        index()?.score(&db, &query, "hits")?;
        let mut q = fts.prepare_cached(
            "SELECT rowid,-bm25(word) FROM word WHERE word MATCH ? ORDER BY rowid",
        )?;
        let mut want = q.query([expr])?;
        let mut q =
            db.prepare("SELECT source,bm25 FROM hits LEFT JOIN live USING(doc) ORDER BY source")?;
        let mut got = q.query([])?;
        loop {
            match (got.next()?, want.next()?) {
                (None, None) => break,
                (Some(a), Some(b)) => {
                    let (id, s) = (a.get::<_, i64>(0)?, a.get::<_, f64>(1)?);
                    let (key, v) = (b.get::<_, i64>(0)?, b.get::<_, f64>(1)?);
                    ensure!(id == key, "line {line}: hit {id}, FTS5 has {key}");
                    ensure!(
                        (s - v).abs() <= 1e-12 + 1e-12 * v.abs(),
                        "line {line}: score {s}, FTS5 {v}"
                    );
                    worst = worst.max((s - v).abs());
                    hits += 1;
                }
                _ => bail!("line {line}: different number of hits"),
            }
        }
        queries += 1;
        empty += (hits == before) as i32;
    }
    ensure!(hits > 0, "nothing compared");
    println!(
        "{queries} queries, {empty} without hits, {hits} hits, same as FTS5, worst difference {worst:.1e}"
    );
    Ok(())
}

fn query(dir: &str, parts: &[String]) -> Result<()> {
    let start = Instant::now();
    let db = lake(dir, false)?;
    let open = start.elapsed().as_secs_f64();
    index()?.score(&db, &parse(parts)?.0, "hits")?;
    let n: i64 = db.query_row(
        "SELECT count(*) FROM (SELECT doc FROM hits ORDER BY bm25 DESC LIMIT 10), (SELECT 1)",
        [],
        |r| r.get(0),
    )?;
    let all: i64 = db.query_row("SELECT count(*) FROM hits", [], |r| r.get(0))?;
    let total = start.elapsed().as_secs_f64();
    println!(
        "total {total:.2}s (open {open:.2}) peak {} MB, {all} hits, top {n}",
        peak_mb()?
    );
    Ok(())
}

fn sample(dir: &str, n: i64, out: &str) -> Result<()> {
    let db = lake(dir, false)?;
    let mut out = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(out)?;
    // Raw words, not index terms: a stem gets stemmed again.
    let mut q = db.prepare(&format!(
        "WITH w AS (SELECT slot, regexp_extract_all(text[:2000], '[A-Za-z0-9_./-]*[A-Za-z0-9]') AS w FROM '{dir}/texts.parquet'),
        long AS (SELECT slot, w, (1 + hash(slot) % 20)::BIGINT AS i FROM w WHERE len(w) > 24)
        (SELECT 'phrase' || chr(9) || w[i] FROM long ORDER BY hash(slot, 1) LIMIT {n})
        UNION ALL
        (SELECT 'phrase' || chr(9) || array_to_string(w[i : i + 1 + slot % 3], ' ') FROM long ORDER BY hash(slot, 2) LIMIT {n})"
    ))?;
    for line in q.query_map([], |r| r.get::<_, String>(0))? {
        writeln!(out, "{}", line?)?;
    }
    Ok(())
}

fn append(dir: &str, n: i64, commit: bool) -> Result<()> {
    let mut db = lake(dir, false)?;
    db.execute_batch(&format!(
        "CREATE TEMP TABLE fresh AS SELECT slot,text FROM '{dir}/texts.parquet' WHERE slot<={n}"
    ))?;
    let start = Instant::now();
    let tx = db.transaction()?;
    index()?.append(&tx, "fresh", "mapped")?;
    tx.execute_batch("INSERT INTO l.docs SELECT doc,len,slot FROM mapped")?;
    if commit {
        tx.commit()?;
    } else {
        tx.rollback()?;
    }
    println!(
        "append {n}, {}: {:.2}s peak {} MB",
        if commit { "committed" } else { "rolled back" },
        start.elapsed().as_secs_f64(),
        peak_mb()?
    );
    Ok(())
}

/// DATA has corpus.jsonl, queries.jsonl and qrels/test.tsv. `slot` is the corpus row number.
fn trec(dir: &str, data: &str) -> Result<()> {
    ensure!(!data.contains('\''), "quote in path");
    let db = lake(dir, false)?;
    db.execute_batch(&format!("LOAD json;
        CREATE TEMP TABLE ids AS SELECT row_number() OVER () AS slot, _id AS id, title || ' ' || text AS text
            FROM read_json('{data}/corpus.jsonl', columns={{_id:'VARCHAR', title:'VARCHAR', text:'VARCHAR'}});
        CREATE TEMP TABLE rel AS SELECT \"query-id\"::VARCHAR AS q, \"corpus-id\"::VARCHAR AS id, greatest(score,0) AS g
            FROM read_csv('{data}/qrels/test.tsv', delim='\t', header=true, all_varchar=false);
        CREATE TEMP TABLE ranked(q VARCHAR, slot BIGINT, rank BIGINT)"))?;
    // The pinned files, indexed in file order. Otherwise both engines could be equally wrong.
    let known: bool = db.query_row(&format!("
        SELECT (SELECT count(*) = 171332 AND count(DISTINCT id) = 171332 FROM ids) AND (SELECT count(*) = 66336 AND count(DISTINCT (q,id)) = 66336 FROM rel)
        AND (SELECT count(*) = 171332 FROM ids JOIN '{dir}/texts.parquet' t USING(slot) WHERE t.text = ids.text)"),
        [], |r| r.get(0))?;
    ensure!(known, "not TREC-COVID, or not indexed in its order");
    let fts = rusqlite::Connection::open(Path::new(dir).join("fts.db"))?;
    let topics = db
        .prepare(&format!("SELECT _id, metadata.query FROM read_json('{data}/queries.jsonl', columns={{_id:'VARCHAR', metadata:'STRUCT(query VARCHAR)'}}) ORDER BY _id"))?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<duckdb::Result<Vec<_>>>()?;
    ensure!(
        topics.len() == 50,
        "expected 50 topics, got {}",
        topics.len()
    );
    for (kind, expected) in [("and", (0.575186, 0.092143)), ("or", (0.591748, 0.111188))] {
        let mut orders = vec![];
        for ours in [false, true] {
            let mut took = vec![];
            db.execute_batch("DELETE FROM ranked")?;
            for (id, text) in &topics {
                let mut parts = vec![kind.to_string()];
                parts.extend(
                    text.split_whitespace()
                        .filter(|w| w.chars().any(char::is_alphanumeric))
                        .map(str::to_string),
                );
                let (query, expr) = parse(&parts)?;
                let start = Instant::now();
                if ours {
                    index()?.score(&db, &query, "hits")?;
                    db.execute("INSERT INTO ranked SELECT ?, source, row_number() OVER (ORDER BY bm25 DESC, source) AS r
                        FROM hits JOIN live USING(doc) QUALIFY r <= 100", [id])?;
                    took.push(start.elapsed().as_millis());
                } else {
                    let mut q = fts.prepare_cached("SELECT rowid FROM word WHERE word MATCH ? ORDER BY bm25(word), rowid LIMIT 100")?;
                    let found = q
                        .query_map([expr], |r| r.get::<_, i64>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    took.push(start.elapsed().as_millis());
                    for (i, slot) in found.into_iter().enumerate() {
                        db.execute(
                            "INSERT INTO ranked VALUES (?,?,?)",
                            params![id, slot, i as i64 + 1],
                        )?;
                    }
                }
            }
            took.sort();
            let (ndcg, recall): (f64, f64) = db.query_row("
                WITH ideal AS (SELECT q, sum(g/log2(r+1)) FILTER (r<=10) AS best, count(*) FILTER (g>0) AS good
                    FROM (SELECT *, row_number() OVER (PARTITION BY q ORDER BY g DESC) AS r FROM rel) GROUP BY q),
                got AS (SELECT q, sum(g/log2(rank+1)) FILTER (rank<=10) AS gain, count(*) FILTER (g>0) AS found
                    FROM ranked JOIN ids USING(slot) JOIN rel USING(q,id) GROUP BY q)
                SELECT avg(coalesce(gain,0)/best), avg(coalesce(found,0)/good) FROM ideal LEFT JOIN got USING(q)",
                [], |r| Ok((r.get(0)?, r.get(1)?)))?;
            println!(
                "{kind} {} nDCG@10 {ndcg:.6} recall@100 {recall:.6} median {} ms, max {} ms",
                if ours { "lake-terms" } else { "FTS5" },
                took[took.len() / 2],
                took[took.len() - 1]
            );
            ensure!(
                (ndcg - expected.0).abs() < 1e-6 && (recall - expected.1).abs() < 1e-6,
                "expected {expected:?}, SQLite 3.54.1 alone"
            );
            orders.push(db.query_row("SELECT count(*), count(DISTINCT (q,slot)), md5(string_agg(q||':'||slot, ',' ORDER BY q, rank)) FROM ranked",
                [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?)))?);
        }
        ensure!(orders[0].0 == orders[0].1, "{kind}: duplicate hits");
        ensure!(orders[0] == orders[1], "{kind}: top 100 differ from FTS5");
        println!("{kind}: {} ranked hits, same order", orders[0].0);
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["build", dir, sql] => build(dir, &fs::read_to_string(sql)?, 20000),
        ["build", dir, sql, batch] => build(dir, &fs::read_to_string(sql)?, batch.parse()?),
        ["append", dir, n] => append(dir, n.parse()?, false),
        ["append", dir, n, "commit"] => append(dir, n.parse()?, true),
        ["query", dir, ..] => query(dir, &args[2..]),
        ["compare", dir, file] => compare(dir, file),
        ["sample", dir, n, out] => sample(dir, n.parse()?, out),
        ["trec", dir, data] => trec(dir, data),
        _ => bail!("see the top of examples/scale.rs"),
    }
}
