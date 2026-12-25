use super::{Rows, check, insert, phrases};
use crate::{append, lake};
use anyhow::Result;
use duckdb::{Connection, params};
use lake_terms::Query;

fn merge(db: &Connection) -> Result<()> {
    for table in ["docs", "body_posting"] {
        let count = || {
            db.query_row(
                &format!("SELECT count(*) FROM ducklake_list_files('l','{table}')"),
                [],
                |r| r.get::<_, i64>(0),
            )
        };
        let before = count()?;
        db.execute_batch(&format!(
            "CALL ducklake_merge_adjacent_files('l','{table}',max_file_size=>67108864)"
        ))?;
        assert!(
            before > 1 && count()? < before,
            "no files merged for {table}, started with {before}"
        );
    }
    Ok(())
}

// Adapt fts5merge 1.7: two segments with varying position counts, including empty rows.
#[test]
fn sqlite_merge() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let mut rows = Rows::new();
    let queries = phrases(&["x", "x y", "y x y"]);
    for offset in [0, 100] {
        let batch: Rows = (1..=100)
            .map(|i| (offset + i, "x y ".repeat((i % 16) as usize)))
            .collect();
        insert(&mut db, &batch)?;
        rows.extend(batch);
        check(&db, &rows, &queries)?;
    }
    merge(&db)?;
    check(&db, &rows, &queries)
}

// Adapt fts5delete 1: hide even source IDs, append one new row per odd ID.
// No DELETE from docs or posting. The oracle sees only current rows.
#[test]
fn sqlite_delete() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    let mut rows: Rows = (1..=5000).map(|i| (i, ((i / 2) * 2).to_string())).collect();
    let queries = phrases(&["0", "2", "3", "4999", "5000"]);
    insert(&mut db, &rows)?;
    check(&db, &rows, &queries)?;
    let batch: Rows = (1..=5000)
        .step_by(2)
        .enumerate()
        .map(|(j, i)| (5001 + j as i64, i.to_string()))
        .collect();
    insert(&mut db, &batch)?;
    db.execute_batch(
        "CREATE OR REPLACE TEMP VIEW live AS FROM l.docs WHERE source>5000 OR source%2=1",
    )?;
    rows.retain(|id, _| id % 2 == 1);
    rows.extend(batch);
    check(&db, &rows, &queries)?;
    merge(&db)?;
    check(&db, &rows, &queries)
}

// Test consumer. Source IDs are independent of doc IDs, which are assigned on append.
fn generations(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS l.blocks(source BIGINT, file INTEGER, gen INTEGER);
        CREATE TABLE IF NOT EXISTS l.session(file INTEGER, gen INTEGER);
        CREATE OR REPLACE TEMP VIEW live AS SELECT d.* FROM l.docs d JOIN l.blocks USING(source)
        JOIN (SELECT file,max(gen) AS gen FROM l.session GROUP BY file) USING(file,gen)",
    )?;
    Ok(())
}

#[test]
fn mixed_generations() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = lake(&dir)?;
    generations(&db)?;
    let mut seed = 0x808dec25_u64;
    let mut roll = |bound| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 32) as usize % bound
    };
    let mut files: [Rows; 4] = Default::default();
    let mut gens = [0; 4];
    let mut source = 100;
    let samples = [
        "x x x",
        "café",
        "alpha beta",
        "!!!",
        "Alpha\0alpha",
        "beta bet",
        "sshd_config.d",
        "run running",
        "x y x y x",
    ];
    let mut queries = phrases(&["walrus", "penguin", "x x", "alpha", "sshd_config.d"]);
    queries.push((Query::Prefix("be".into()), "be*".into()));
    for step in 0..32 {
        let file = if step < 4 { 0 } else { roll(files.len()) };
        let rewrite = step == 1 || step == 2 || (step >= 4 && roll(3) == 0);
        let count = match step {
            0 | 1 | 3 => 1,
            2 => 0,
            _ => 1 + roll(3),
        };
        let tx = db.transaction()?;
        if rewrite || gens[file] == 0 {
            files[file].clear();
            gens[file] += 1;
            tx.execute(
                "INSERT INTO l.session VALUES(?,?)",
                params![file as i32, gens[file]],
            )?;
        }
        for _ in 0..count {
            let text = match step {
                0 => "walrus",
                1 => "penguin",
                _ => samples[roll(samples.len())],
            };
            source += 3;
            files[file].insert(source, text.to_string());
            tx.execute("INSERT INTO fresh VALUES(?,?)", params![source, text])?;
        }
        tx.execute(
            "INSERT INTO l.blocks SELECT slot,?,? FROM fresh",
            params![file as i32, gens[file]],
        )?;
        append(&tx)?;
        tx.commit()?;
        let expected = files.iter().flat_map(|f| f.clone()).collect();
        check(&db, &expected, &queries)?;
        if step % 8 == 7 {
            merge(&db)?;
            drop(db);
            db = lake(&dir)?;
            generations(&db)?;
            check(&db, &expected, &queries)?;
        }
    }
    Ok(())
}
