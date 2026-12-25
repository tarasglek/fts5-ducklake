//! Index, search, add a row, search again. Uses a new temporary lake.
use anyhow::Result;
use duckdb::Connection;
use lake_terms::{Index, Query};

fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().display();
    let mut db = Connection::open_in_memory()?;
    db.execute_batch(&format!(
        "LOAD ducklake; LOAD sqlite;
        ATTACH 'ducklake:sqlite:{path}/catalog.db' AS lake (DATA_PATH '{path}/data/');
        CREATE TABLE lake.notes(doc BIGINT, len BIGINT, text VARCHAR);
        CREATE TEMP VIEW live AS FROM lake.notes;
        CREATE TEMP TABLE fresh(slot BIGINT, text VARCHAR)"
    ))?;
    let index = Index::new("notes", "lake.notes", "live", 1)?;
    let tx = db.transaction()?;
    index.init(&tx)?;
    tx.commit()?;

    add(&mut db, &index, "The penguin runs to the café")?;
    add(&mut db, &index, "A walrus sleeps")?;
    search(&db, &index, "running")?;

    add(&mut db, &index, "Run, walrus, run!")?;
    search(&db, &index, "running")?;
    search(&db, &index, "to the cafe")
}

// The text and its index commit together. Older rows are not indexed again.
fn add(db: &mut Connection, index: &Index, text: &str) -> Result<()> {
    let tx = db.transaction()?;
    tx.execute_batch("DELETE FROM fresh")?;
    tx.execute("INSERT INTO fresh VALUES (1, ?)", [text])?;
    index.append(&tx, "fresh", "mapped")?;
    tx.execute_batch(
        "INSERT INTO lake.notes SELECT doc, len, text FROM mapped JOIN fresh USING (slot)",
    )?;
    Ok(tx.commit()?)
}

fn search(db: &Connection, index: &Index, words: &str) -> Result<()> {
    index.score(db, &Query::Phrase(words.into()), "hits")?;
    println!("{words:?}");
    let mut found =
        db.prepare("SELECT text FROM hits JOIN live USING (doc) ORDER BY bm25 DESC, doc")?;
    for text in found.query_map([], |r| r.get::<_, String>(0))? {
        println!("  {}", text?);
    }
    Ok(())
}
