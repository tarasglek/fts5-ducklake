//! Positional search for append-only DuckLake tables. Callers own transactions,
//! source identity and visibility. See `tests/local.rs` for a complete setup.
use anyhow::{Result, ensure};
use duckdb::{Connection, Transaction, params};
use rusqlite::Connection as Sqlite;
use std::borrow::Cow;

// Increment on changes to tables, normalization, tokenizer or position encoding.
const FORMAT: i32 = 2;

fn ident(s: &str) -> Result<String> {
    ensure!(
        !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "invalid SQL identifier: {s:?}"
    );
    Ok(format!("\"{s}\""))
}

/// DuckDB ignores the case of names, quoted or not.
fn temp_name(s: &str) -> Result<String> {
    let ours = s.to_ascii_lowercase().starts_with("_lt_");
    ensure!(!ours, "names starting with _lt_ are reserved: {s:?}");
    ident(s)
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

/// FTS5 cuts a word at 32768 bytes, maybe inside a character, and DuckDB stores only valid text.
/// Keep the rest as hex after U+FFFD, which never occurs in a word, so equality and prefixes still hold.
fn term(bytes: &[u8]) -> Cow<'_, str> {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.into(),
        Err(e) => {
            let (text, cut) = bytes.split_at(e.valid_up_to());
            let hex: String = cut.iter().map(|b| format!("{b:02x}")).collect();
            format!("{}\u{fffd}{hex}", String::from_utf8_lossy(text)).into()
        }
    }
}

/// One index in an attached lake's main schema. Use one connection per operation.
pub struct Index {
    docs: String,
    live: String,
    posting: String,
    format: String,
    /// Without the catalog, which may be attached under another name.
    docs_name: String,
    /// Temp table with the IDs of this connection's last batch.
    last: String,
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
        let last = format!("\"_lt_last_{catalog}.{name}\"");
        let (catalog, docs_name) = (ident(catalog)?, ident(table)?);
        Ok(Self {
            docs: format!("{catalog}.{docs_name}"),
            live: format!("temp.main.{}", ident(live)?),
            posting: format!("{catalog}.\"{name}_posting\""),
            format: format!("{catalog}.\"{name}_format\""),
            docs_name,
            last,
            projection,
        })
    }

    fn validate(&self, db: &Connection) -> Result<()> {
        let sql = format!(
            "SELECT count(*)=1 AND bool_and(version=? AND projection=? AND docs=?) FROM {}",
            self.format
        );
        ensure!(
            db.query_row(
                &sql,
                params![FORMAT, self.projection, &self.docs_name],
                |r| r.get::<_, bool>(0)
            )?,
            "index format or projection changed; rebuild required"
        );
        Ok(())
    }

    /// Create an empty index or check compatibility. Never silently upgrade.
    pub fn init(&self, tx: &Transaction<'_>) -> Result<()> {
        let (format, posting, docs) = (&self.format, &self.posting, &self.docs);
        tx.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {format}(version INTEGER, projection BIGINT, docs VARCHAR, next BIGINT)"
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
                &format!("INSERT INTO {format} VALUES (?,?,?,1)"),
                params![FORMAT, self.projection, &self.docs_name],
            )?;
        }
        tx.prepare(&format!("SELECT doc,len FROM {} LIMIT 0", self.live))?;
        self.validate(tx)
    }

    /// Read temp `(slot BIGINT, text VARCHAR)`, producing temp `(slot, doc, len)`.
    /// Insert all mapped rows in `all_docs` before the next append or commit; append checks the
    /// last batch of this connection. Table names starting with `_lt_` are reserved.
    /// Roll back the caller's transaction on any error, commit included, then redo the whole batch.
    /// Of two transactions appending at once, only one can commit. Never delete old IDs.
    pub fn append(&self, tx: &Transaction<'_>, texts: &str, mapped: &str) -> Result<()> {
        self.validate(tx)?;
        ensure!(
            !texts.eq_ignore_ascii_case(mapped),
            "input and output are both {texts:?}"
        );
        let input = format!("temp.main.{}", temp_name(texts)?);
        let output = temp_name(mapped)?;
        let (docs, posting, last, format) = (&self.docs, &self.posting, &self.last, &self.format);
        tx.execute_batch(&format!(
            "CREATE TEMP TABLE IF NOT EXISTS {last}(low BIGINT, high BIGINT)"
        ))?;
        // Unstored IDs would be given out again, and old words would find the new text.
        ensure!(
            tx.query_row(
                &format!("SELECT coalesce(bool_and((SELECT count(*)=high-low+1 AND count(DISTINCT d.doc)=count(*) FROM {docs} d WHERE d.doc BETWEEN b.low AND b.high)), true) FROM {last} b"),
                [],
                |r| r.get::<_, bool>(0)
            )?,
            "last batch is not in {docs}; roll back"
        );
        ensure!(
            tx.query_row(
                &format!("SELECT count(*)=count(DISTINCT slot) FROM {input}"),
                [],
                |r| r.get::<_, bool>(0)
            )?,
            "slots must be unique and non-null"
        );
        // DuckLake commits parallel inserts, but not two updates of one row. Taking IDs by update
        // makes the second writer fail; max(doc)+1 would give both the same IDs.
        tx.execute_batch(&format!("
            CREATE TEMP TABLE _lt_batch AS SELECT slot,
                (SELECT next-1 FROM {format}) + row_number() OVER (ORDER BY slot) AS doc FROM {input};
            UPDATE {format} SET next = next + (SELECT count(*) FROM _lt_batch);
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
                    term(r.get_ref(0)?.as_bytes()?),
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
            CREATE OR REPLACE TEMP TABLE {last} AS SELECT min(doc) AS low, max(doc) AS high FROM _lt_batch;
            DROP TABLE _lt_tokens; DROP TABLE _lt_batch"))?;
        Ok(())
    }
}
