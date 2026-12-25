mod gate;

use anyhow::Result;
use duckdb::{Connection, Transaction};
use lake_terms::Index;

fn index() -> Result<Index> {
    Index::new("body", "l.docs", "live", 1)
}

fn lake(dir: &tempfile::TempDir) -> Result<Connection> {
    let db = Connection::open_in_memory()?;
    let path = dir.path().display().to_string().replace('\'', "''");
    db.execute_batch(&format!("
        SET autoinstall_known_extensions=false; SET threads=2;
        LOAD ducklake; LOAD sqlite;
        ATTACH 'ducklake:sqlite:{path}/catalog.db' AS l (DATA_PATH '{path}/data/', DATA_INLINING_ROW_LIMIT 0);
        CREATE TABLE IF NOT EXISTS l.docs(doc BIGINT, len BIGINT, source BIGINT);
        CREATE TEMP VIEW live AS FROM l.docs;
        CREATE TEMP TABLE fresh(slot BIGINT, text VARCHAR);"))?;
    let tx = db.unchecked_transaction()?;
    index()?.init(&tx)?;
    tx.commit()?;
    Ok(db)
}

fn append(tx: &Transaction<'_>) -> Result<()> {
    index()?.append(tx, "fresh", "mapped")?;
    tx.execute_batch("INSERT INTO l.docs SELECT doc, len, slot FROM mapped; DELETE FROM fresh")?;
    Ok(())
}

#[test]
fn sequential_ids_and_positions_survive_reopen_not_rollback() -> Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let mut db = lake(&dir)?;
        let tx = db.transaction()?;
        tx.execute_batch("INSERT INTO fresh VALUES(3,'!!!'),(2,'Café runs runs')")?;
        append(&tx)?;
        tx.commit()?;
        let tx = db.transaction()?;
        tx.execute_batch("INSERT INTO fresh VALUES(4,'rolled back')")?;
        append(&tx)?;
        tx.rollback()?;
    }
    let mut db = lake(&dir)?;
    let tx = db.transaction()?;
    tx.execute_batch("INSERT INTO fresh VALUES(5,'run')")?;
    append(&tx)?;
    tx.commit()?;
    let rows: String = db.query_row(
        "SELECT list((doc,len,source) ORDER BY doc)::VARCHAR FROM l.docs",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(rows, "[(1, 3, 2), (2, 0, 3), (3, 1, 5)]");
    let words: String = db.query_row("SELECT string_agg(term||':'||doc||':'||tf||':'||pos::VARCHAR, ';' ORDER BY term,doc) FROM l.body_posting",[],|r|r.get(0))?;
    assert_eq!(words, "cafe:1:1:[0];run:1:2:[1, 1];run:3:1:[0]");
    Ok(())
}

#[test]
fn sqlite_porter_and_unicode() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let tx = db.transaction()?;
    let mut expected = vec![];
    {
        let mut app = tx.appender("fresh")?;
        for line in include_str!("data/porter.tsv").lines() {
            let (word, stem) = line.split_once('\t').unwrap();
            expected.push(stem);
            app.append_row(duckdb::params![expected.len() as i64, word])?;
        }
        assert_eq!(expected.len(), 23561);
        app.append_row(duckdb::params![23562_i64, "ÀÈÌ"])?;
        expected.push("aei");
        app.flush()?;
    }
    append(&tx)?;
    let mut q = tx.prepare("SELECT term FROM l.body_posting ORDER BY doc")?;
    let actual = q
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<duckdb::Result<Vec<_>>>()?;
    assert_eq!(actual.len(), expected.len());
    for (got, want) in actual.iter().zip(expected) {
        assert_eq!(got, want);
    }
    Ok(())
}

#[test]
fn reject_bad_names_projection_drift_and_duplicate_slots() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    assert!(Index::new("bad;", "l.docs", "live", 1).is_err());
    let x = lake_terms::Query::Phrase("x".into());
    assert!(index()?.score(&db, &x, "_LT_out").is_err());
    let tx = db.transaction()?;
    let other = Index::new("body", "l.docs", "live", 2)?;
    assert!(other.init(&tx).is_err());
    assert!(other.append(&tx, "fresh", "mapped").is_err());
    tx.execute_batch("INSERT INTO fresh VALUES(1,'a'),(1,'b')")?;
    assert!(append(&tx).is_err());
    Ok(())
}

// FTS5 cuts a word at 32768 bytes, here inside a three-byte character.
#[test]
fn huge_word_cut_inside_a_character() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let long = "漢".repeat(10923);
    let other = format!("{}漣", "漢".repeat(10922));
    let rows = [(1, &long), (2, &other), (3, &"漢字".to_string())]
        .map(|(i, s)| (i, s.clone()))
        .into();
    gate::insert(&mut db, &rows)?;
    // 濁 differs from 漢 in the bytes that stay, 漣 only in the byte that goes.
    let third = format!("{}濁", "漢".repeat(10922));
    let mut queries = gate::phrases(&[&long, &other, &third, "漢字"]);
    queries.push((lake_terms::Query::Prefix("漢".into()), "\"漢\"*".into()));
    queries.push((
        lake_terms::Query::Prefix(long.clone()),
        format!("\"{long}\"*"),
    ));
    for (query, expr) in &queries {
        gate::check_hits(&db, &rows, query, expr)?;
    }
    Ok(())
}

// Forgetting to store the mapped docs would give the next batch the same IDs.
#[test]
fn append_requires_the_last_batch_in_docs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let tx = db.transaction()?;
    tx.execute_batch("INSERT INTO fresh VALUES(1,'walrus')")?;
    index()?.append(&tx, "fresh", "mapped")?;
    let error = index()?.append(&tx, "fresh", "mapped").unwrap_err();
    assert!(error.to_string().contains("not in"), "{error}");
    tx.rollback()?;
    // One of the two stored twice is not both stored.
    let tx = db.transaction()?;
    tx.execute_batch("INSERT INTO fresh VALUES(1,'walrus'),(2,'penguin')")?;
    index()?.append(&tx, "fresh", "mapped")?;
    tx.execute_batch("INSERT INTO l.docs SELECT m.doc,len,slot FROM (SELECT min(doc) AS doc FROM mapped) m, mapped")?;
    assert!(index()?.append(&tx, "fresh", "mapped").is_err());
    tx.rollback()?;
    // A rollback forgets the batch too.
    let tx = db.transaction()?;
    tx.execute_batch("INSERT INTO fresh VALUES(1,'walrus')")?;
    append(&tx)?;
    tx.execute_batch("INSERT INTO fresh VALUES(2,'penguin')")?;
    append(&tx)?;
    tx.commit()?;
    for (input, output) in [
        ("fresh", "fresh"),
        ("fresh", "_lt_batch"),
        ("_lt_x", "mapped"),
        ("fresh", "FRESH"),
        ("fresh", "_LT_BATCH"),
    ] {
        let tx = db.transaction()?;
        assert!(index()?.append(&tx, input, output).is_err());
        tx.rollback()?;
    }
    Ok(())
}

#[test]
fn catalog_may_be_attached_under_another_name() -> Result<()> {
    let dir = tempfile::tempdir()?;
    drop(lake(&dir)?);
    let db = lake(&tempfile::tempdir()?)?;
    let path = dir.path().display();
    db.execute_batch(&format!(
        "ATTACH 'ducklake:sqlite:{path}/catalog.db' AS other;
        CREATE TEMP VIEW live2 AS FROM other.docs"
    ))?;
    let index = Index::new("body", "other.docs", "live2", 1)?;
    index.score(&db, &lake_terms::Query::Phrase("x".into()), "hits")
}

// DuckLake lets two appends commit at once. Both must not get the same IDs.
#[test]
fn two_writers_never_share_ids() -> Result<()> {
    // Rows in files, then rows kept in the catalog.
    two_writers(0)?;
    two_writers(1000)
}

fn two_writers(inline: u32) -> Result<()> {
    let dir = tempfile::tempdir()?;
    // SQLite's file lock would hide the race. A DuckDB catalog allows both transactions.
    let mut a = Connection::open_in_memory()?;
    let path = dir.path().display();
    a.execute_batch(&format!(
        "SET autoinstall_known_extensions=false; LOAD ducklake;
        ATTACH 'ducklake:{path}/catalog.duckdb' AS l (DATA_PATH '{path}/data/', DATA_INLINING_ROW_LIMIT {inline});
        CREATE TABLE l.docs(doc BIGINT, len BIGINT, source BIGINT)"
    ))?;
    let mut b = a.try_clone()?;
    for db in [&a, &b] {
        db.execute_batch(
            "CREATE TEMP VIEW live AS FROM l.docs; CREATE TEMP TABLE fresh(slot BIGINT, text VARCHAR)",
        )?;
    }
    let tx = a.transaction()?;
    index()?.init(&tx)?;
    tx.commit()?;
    let first = a.transaction()?;
    let second = b.transaction()?;
    first.execute_batch("INSERT INTO fresh VALUES(1,'walrus')")?;
    second.execute_batch("INSERT INTO fresh VALUES(2,'penguin')")?;
    append(&first)?;
    append(&second)?;
    first.commit()?;
    let error = second.commit().unwrap_err().to_string();
    assert!(error.to_lowercase().contains("conflict"), "{error}");
    // The loser starts over, its input too, and gets the next ID.
    let retry = b.transaction()?;
    retry.execute_batch("INSERT INTO fresh VALUES(2,'penguin')")?;
    append(&retry)?;
    retry.commit()?;
    for (word, source) in [("walrus", 1), ("penguin", 2)] {
        index()?.score(&a, &lake_terms::Query::Phrase(word.into()), "hits")?;
        let found: String = a.query_row(
            "SELECT list((source,doc))::VARCHAR FROM hits JOIN live USING(doc)",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(found, format!("[({source}, {source})]"), "{word}");
    }
    // Four threads, each retrying until its five rows are in.
    let workers = (0..4)
        .map(|w| Ok((w, a.try_clone()?)))
        .collect::<Result<Vec<_>>>()?;
    let retries = std::thread::scope(|scope| {
        let threads: Vec<_> = workers
            .into_iter()
            .map(|(w, mut db)| scope.spawn(move || race(&mut db, w)))
            .collect();
        threads
            .into_iter()
            .map(|t| t.join().unwrap())
            .sum::<Result<i32>>()
    })?;
    eprintln!("inline {inline}: {retries} retries");
    index()?.score(&a, &lake_terms::Query::Phrase("racer".into()), "hits")?;
    let found: String = a.query_row(
        "SELECT (count(*), count(DISTINCT doc), count(DISTINCT source))::VARCHAR FROM hits JOIN live USING(doc)",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(found, "(20, 20, 20)");
    Ok(())
}

// The I/O around `lake_commit`: everything it decides is tested there, in every order.
fn race(db: &mut Connection, worker: i32) -> Result<i32> {
    use lake_commit::{Commit, Event, Limits, Step};
    db.execute_batch(
        "CREATE TEMP VIEW live AS FROM l.docs; CREATE TEMP TABLE fresh(slot BIGINT, text VARCHAR)",
    )?;
    let mut retries = 0;
    for row in 0..5 {
        let source = 100 + worker * 10 + row;
        let limits = Limits {
            writes: 50,
            ..Limits::default()
        };
        let mut commit = Commit::new(limits, source as u64);
        // Every second commit loses its reply.
        let mut lose = row % 2 == 1;
        loop {
            let event = match commit.step() {
                Step::Write { wait } => {
                    std::thread::sleep(wait);
                    write(db, source, &mut lose)?
                }
                Step::Stored => break,
                step => anyhow::bail!("{step:?}"),
            };
            retries += (event == Event::Conflict) as i32;
            commit.handle(event);
        }
    }
    Ok(retries)
}

fn write(db: &mut Connection, source: i32, lose: &mut bool) -> Result<lake_commit::Event> {
    use lake_commit::Event;
    let tx = db.transaction()?;
    // Here one row is a batch, so its source is the batch ID.
    if tx.query_row(
        "SELECT count(*)>0 FROM l.docs WHERE source=?",
        [source],
        |r| r.get(0),
    )? {
        return Ok(Event::Found);
    }
    tx.execute_batch(&format!("INSERT INTO fresh VALUES({source},'racer')"))?;
    append(&tx)?;
    match tx.commit() {
        Ok(()) if std::mem::take(lose) => Ok(Event::Lost),
        Ok(()) => Ok(Event::Committed),
        Err(e) if e.to_string().to_lowercase().contains("conflict") => Ok(Event::Conflict),
        Err(e) => Err(e.into()),
    }
}
