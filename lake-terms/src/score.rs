use super::{Index, temp_name, term, tokenizer};
use anyhow::Result;
use duckdb::{Connection, params_from_iter};

/// Parsed by the caller. Leaves are literals, not FTS expressions.
#[derive(Debug, Clone)]
pub enum Query {
    /// Punctuation separates adjacent words.
    Phrase(String),
    /// Like `Phrase`, but only the last token is a prefix.
    Prefix(String),
    And(Box<Query>, Box<Query>),
    Or(Box<Query>, Box<Query>),
    /// Keep left hits not matched by the right side.
    Not(Box<Query>, Box<Query>),
}

impl Index {
    /// Replace temp `out(doc, bm25)` with every hit. Higher scores are better.
    /// No limit: consumers apply their own weights before picking winners.
    pub fn score(&self, db: &Connection, query: &Query, out: &str) -> Result<()> {
        self.validate(db)?;
        let out = temp_name(out)?;
        let mut terms = Vec::new();
        let scored = self.compile(query, &mut terms)?;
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

    // Filter each subtree before adding scores. In (a AND b) OR c, an
    // a-only hit cannot boost c unless the full left branch also matched.
    fn compile(&self, query: &Query, terms: &mut Vec<String>) -> Result<String> {
        use Query::*;
        let (left, right, join, score) = match query {
            Phrase(s) => return self.phrase(s, false, terms),
            Prefix(s) => return self.phrase(s, true, terms),
            And(a, b) => (a, b, "INNER", "a.bm25+b.bm25"),
            Or(a, b) => (a, b, "FULL OUTER", "coalesce(a.bm25,0)+coalesce(b.bm25,0)"),
            Not(a, b) => (a, b, "ANTI", "a.bm25"),
        };
        let a = self.compile(left, terms)?;
        let b = self.compile(right, terms)?;
        Ok(format!(
            "SELECT doc,{score} AS bm25 FROM ({a}) a {join} JOIN ({b}) b USING(doc)"
        ))
    }

    // Each phrase gets its own document frequency before clauses combine.
    fn phrase(&self, text: &str, prefix: bool, terms: &mut Vec<String>) -> Result<String> {
        let fts = tokenizer()?;
        fts.execute(
            "INSERT INTO word(text) VALUES(?)",
            [text.replace('\0', " ")],
        )?;
        let mut q = fts.prepare("SELECT term FROM vocab ORDER BY offset")?;
        let mut slots = Vec::new();
        for token in q.query_map([], |r| Ok(term(r.get_ref(0)?.as_bytes()?).into_owned()))? {
            terms.push(token?);
            slots.push(format!("${}", terms.len()));
        }
        let posting = &self.posting;
        let matches = match slots.as_slice() {
            [] => return Ok("SELECT doc,0::DOUBLE AS bm25 FROM visible WHERE false".into()),
            [term] if prefix => format!(
                "SELECT doc,sum(tf)::BIGINT AS tf FROM {posting} WHERE starts_with(term,{term}) GROUP BY doc"
            ),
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
                let mut filter = format!("term IN ({words})");
                let mut join = "decoded.term=q.term".to_string();
                if prefix {
                    filter += &format!(" OR starts_with(term,{})", slots[count - 1]);
                    join += &format!(
                        " OR (slot={} AND starts_with(decoded.term,q.term))",
                        count - 1
                    );
                }
                format!("WITH deltas AS (
                    SELECT doc,term,unnest(pos) AS delta,generate_subscripts(pos,1) AS seq
                    FROM {posting} WHERE {filter}
                ), decoded AS (
                    SELECT doc,term,sum(delta) OVER(PARTITION BY doc,term ORDER BY seq) AS p FROM deltas
                ), starts AS (
                    SELECT doc,p-slot AS first_pos FROM decoded JOIN (VALUES {positions}) AS q(term,slot) ON {join}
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
