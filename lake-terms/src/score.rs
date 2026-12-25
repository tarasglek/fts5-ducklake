use super::{Index, ident, tokenizer};
use anyhow::Result;
use duckdb::{Connection, params_from_iter};

/// Literal text, not an FTS expression. Punctuation separates adjacent words.
pub enum Query {
    Phrase(String),
}

impl Index {
    /// Replace temp `out(doc, bm25)` with every hit. Higher scores are better.
    /// No limit: consumers apply their own weights before picking winners.
    pub fn score(&self, db: &Connection, query: &Query, out: &str) -> Result<()> {
        self.validate(db)?;
        let out = ident(out)?;
        let mut terms = Vec::new();
        let Query::Phrase(text) = query;
        let scored = self.phrase(text, &mut terms)?;
        let live = &self.live;
        let sql = format!(
            "CREATE OR REPLACE TEMP TABLE {out} AS
            WITH visible AS MATERIALIZED (SELECT doc,len FROM {live}),
            corpus AS (SELECT count(*) AS n, avg(len) AS mean_len FROM visible)
            {scored}"
        );
        db.execute(&sql, params_from_iter(terms.iter()))?;
        Ok(())
    }

    // Each phrase gets its own document frequency before clauses combine.
    fn phrase(&self, text: &str, terms: &mut Vec<String>) -> Result<String> {
        let fts = tokenizer()?;
        fts.execute(
            "INSERT INTO word(text) VALUES(?)",
            [text.replace('\0', " ")],
        )?;
        let mut q = fts.prepare("SELECT term FROM vocab ORDER BY offset")?;
        let mut slots = Vec::new();
        for token in q.query_map([], |r| r.get::<_, String>(0))? {
            terms.push(token?);
            slots.push(format!("${}", terms.len()));
        }
        let posting = &self.posting;
        let matches = match slots.as_slice() {
            [] => return Ok("SELECT doc,0::DOUBLE AS bm25 FROM visible WHERE false".into()),
            [term] => format!("SELECT doc,tf FROM {posting} WHERE term={term}"),
            _ => {
                // Decode each delta list once. A phrase starts where all slots
                // agree, even if the same word occupies multiple slots.
                let words = slots.join(",");
                let positions = slots
                    .iter()
                    .enumerate()
                    .map(|(i, t)| format!("({t},{i})"))
                    .collect::<Vec<_>>()
                    .join(",");
                let count = slots.len();
                format!("WITH deltas AS (
                    SELECT doc,term,unnest(pos) AS delta,generate_subscripts(pos,1) AS seq
                    FROM {posting} WHERE term IN ({words})
                ), decoded AS (
                    SELECT doc,term,sum(delta) OVER(PARTITION BY doc,term ORDER BY seq) AS p FROM deltas
                ), starts AS (
                    SELECT doc,p-slot AS first_pos FROM decoded JOIN (VALUES {positions}) AS q(term,slot) USING(term)
                    GROUP BY doc,first_pos HAVING count(*)={count}
                ) SELECT doc,count(*) AS tf FROM starts GROUP BY doc")
            }
        };
        // FTS5 substitutes 1e-6 only for non-positive IDF. Corpus size and
        // average length include documents without tokens or matching terms.
        Ok(format!(
            "SELECT doc,
            (CASE WHEN n-df<=df THEN 1e-6 ELSE ln((n-df+0.5)/(df+0.5)) END)
            * (tf*2.2 / (tf+1.2*(0.25+0.75*len/mean_len))) AS bm25
            FROM (SELECT doc,tf,len,count(*) OVER() AS df
                  FROM ({matches}) AS matched JOIN visible USING(doc)) AS stats
            CROSS JOIN corpus"
        ))
    }
}
