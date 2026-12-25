//! Positional search for append-only DuckLake tables. Callers own transactions,
//! source identity and visibility. See `tests/local.rs` for a complete setup.
use anyhow::{Result, ensure};
use duckdb::{Connection, Transaction, params};
use rusqlite::Connection as Sqlite;

// Increment on changes to normalization, tokenizer or position encoding.
const FORMAT: i32 = 1;

fn ident(s: &str) -> Result<String> {
    ensure!(
        !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "invalid SQL identifier: {s:?}"
    );
    Ok(format!("\"{s}\""))
}

fn tokenizer() -> Result<Sqlite> {
    let db = Sqlite::open_in_memory()?;
    db.execute_batch(
        "PRAGMA temp_store=memory;
        CREATE VIRTUAL TABLE word USING fts5(text, tokenize='porter unicode61',content='');
        CREATE VIRTUAL TABLE vocab USING fts5vocab(word,'instance')",
    )?;
    Ok(db)
}

/// One index in an attached lake's main schema. Use one connection per operation.
pub struct Index {
    docs: String,
    live: String,
    posting: String,
    format: String,
    projection: u32,
}

mod score;
pub use score::Query;

impl Index {
    /// `all_docs` is `catalog.table` with unique `doc BIGINT` and `len BIGINT`.
    /// `live` is a temp view exposing the same columns for searchable rows only.
    /// Bump `projection` whenever the rules for selecting source text change.
    pub fn new(name: &str, all_docs: &str, live: &str, projection: u32) -> Result<Self> {
        let (catalog, table) = all_docs
            .split_once('.')
            .ok_or_else(|| anyhow::anyhow!("expected catalog.table"))?;
        ident(name)?;
        let catalog = ident(catalog)?;
        Ok(Self {
            docs: format!("{catalog}.{}", ident(table)?),
            live: format!("temp.main.{}", ident(live)?),
            posting: format!("{catalog}.\"{name}_posting\""),
            format: format!("{catalog}.\"{name}_format\""),
            projection,
        })
    }

    fn validate(&self, db: &Connection) -> Result<()> {
        let sql = format!(
            "SELECT count(*)=1 AND bool_and(version=? AND projection=? AND docs=?) FROM {}",
            self.format
        );
        ensure!(
            db.query_row(&sql, params![FORMAT, self.projection, &self.docs], |r| r
                .get::<_, bool>(
                0
            ))?,
            "index format or projection changed; rebuild required"
        );
        Ok(())
    }

    /// Create an empty index or check compatibility. Never silently upgrade.
    pub fn init(&self, tx: &Transaction<'_>) -> Result<()> {
        let (format, posting, docs) = (&self.format, &self.posting, &self.docs);
        tx.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {format}(version INTEGER, projection BIGINT, docs VARCHAR)"
        ))?;
        if tx.query_row(&format!("SELECT count(*)=0 FROM {format}"), [], |r| {
            r.get::<_, bool>(0)
        })? {
            ensure!(
                tx.query_row(&format!("SELECT NOT EXISTS(FROM {docs})"), [], |r| r
                    .get::<_, bool>(0))?,
                "cannot initialize over existing documents"
            );
            tx.execute_batch(&format!(
                "CREATE TABLE {posting}(term VARCHAR, doc BIGINT, tf INTEGER, pos INTEGER[]);
                ALTER TABLE {posting} SET SORTED BY (term ASC, doc ASC)"
            ))?;
            tx.execute(
                &format!("INSERT INTO {format} VALUES (?,?,?)"),
                params![FORMAT, self.projection, &self.docs],
            )?;
        }
        tx.prepare(&format!("SELECT doc,len FROM {} LIMIT 0", self.live))?;
        self.validate(tx)
    }

    /// Read temp `(slot BIGINT, text VARCHAR)`, producing temp `(slot, doc, len)`.
    /// Insert all mapped rows in `all_docs` before the next append or commit.
    /// Roll back the caller's transaction on any error. Never delete old IDs.
    pub fn append(&self, tx: &Transaction<'_>, texts: &str, mapped: &str) -> Result<()> {
        self.validate(tx)?;
        let input = format!("temp.main.{}", ident(texts)?);
        let output = ident(mapped)?;
        let (docs, posting) = (&self.docs, &self.posting);
        ensure!(
            tx.query_row(
                &format!("SELECT count(*)=count(DISTINCT slot) FROM {input}"),
                [],
                |r| r.get::<_, bool>(0)
            )?,
            "slots must be unique and non-null"
        );
        tx.execute_batch(&format!("
            CREATE TEMP TABLE _lt_batch AS SELECT slot,
                (SELECT coalesce(max(doc),0) FROM {docs}) + row_number() OVER (ORDER BY slot) AS doc FROM {input};
            CREATE TEMP TABLE _lt_tokens(term VARCHAR, doc BIGINT, p INTEGER)"))?;
        let mut fts = tokenizer()?;
        {
            let batch = fts.transaction()?;
            let mut insert = batch.prepare("INSERT INTO word(rowid,text) VALUES(?,?)")?;
            let mut q = tx.prepare(&format!(
                "SELECT doc,text FROM _lt_batch JOIN {input} USING(slot)"
            ))?;
            let mut rows = q.query([])?;
            while let Some(r) = rows.next()? {
                insert.execute((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?.replace('\0', " "),
                ))?;
            }
            drop(insert);
            batch.commit()?;
        }
        {
            let mut out = tx.appender("_lt_tokens")?;
            let mut q = fts.prepare("SELECT term,doc,offset FROM vocab")?;
            let mut rows = q.query([])?;
            while let Some(r) = rows.next()? {
                out.append_row(params![
                    r.get_ref(0)?.as_str()?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i32>(2)?
                ])?;
            }
            out.flush()?;
        }
        tx.execute_batch(&format!("
            INSERT INTO {posting}
            SELECT term,doc,count(*),list(delta ORDER BY p) FROM (
                SELECT *,p-lag(p,1,0) OVER(PARTITION BY term,doc ORDER BY p) AS delta FROM _lt_tokens
            ) GROUP BY term,doc ORDER BY term,doc;
            CREATE OR REPLACE TEMP TABLE {output} AS
                SELECT slot,doc,count(p) AS len FROM _lt_batch LEFT JOIN _lt_tokens USING(doc) GROUP BY slot,doc;
            DROP TABLE _lt_tokens; DROP TABLE _lt_batch"))?;
        Ok(())
    }
}
