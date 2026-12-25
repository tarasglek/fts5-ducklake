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
    let tx = db.transaction()?;
    let other = Index::new("body", "l.docs", "live", 2)?;
    assert!(other.init(&tx).is_err());
    assert!(other.append(&tx, "fresh", "mapped").is_err());
    tx.execute_batch("INSERT INTO fresh VALUES(1,'a'),(1,'b')")?;
    assert!(append(&tx).is_err());
    Ok(())
}
