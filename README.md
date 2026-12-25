# fts5-ducklake

**SQLite FTS5 search for DuckLake, with an index that grows as you add rows.**

The index is ordinary DuckLake tables: Parquet files plus a catalog, local or on S3. Adding rows indexes only those rows. Text and index commit in one transaction, so they never disagree. There is no search server and no second database to sync.

- **Same results as FTS5:** same words, stems, phrases and BM25 scores, checked on 9.2 million hits.
- **Small updates stay small:** adding 300 texts to an index of 733,863 took 0.11 s, before commit. Building that index took 101 s.
- **Compact:** 245 MB for those 733,863 texts, including word positions for phrase search.

DuckDB 2.0.1 has its own [search extension](https://duckdb.org/docs/2.0/core_extensions/full_text_search.html), but its incremental mode fails on DuckLake tables: `DuckLake does not support indexes`. Without that mode, you rebuild the index after changes.

## See it work

Add a text and its index together:

```rust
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
```

[quickstart.rs](lake-terms/examples/quickstart.rs) adds two texts, searches, adds `Run, walrus, run!` and searches again:

```text
"running"
  The penguin runs to the café
"running"
  Run, walrus, run!
  The penguin runs to the café
"to the cafe"
  The penguin runs to the café
```

The new row shows up at once and ranks first. `running` finds `runs` and `run`; `cafe` finds `café`.

## What’s ported

[`lake-terms`](lake-terms/README.md) is a Rust library. It uses SQLite FTS5 **in memory** to tokenize documents and queries with `porter unicode61`. It stores terms, counts and positions in DuckLake. DuckDB SQL matches phrases and computes FTS5’s BM25 over the currently visible documents. Scores have the opposite sign to SQLite’s `bm25()`: higher is better.

This ports search behavior, not FTS5’s C implementation or on-disk format. You pass a query tree of words, phrases, prefixes, AND, OR and binary NOT. There’s no `MATCH` parser, `NEAR`, column filtering or snippet generator.

[`lake-commit`](lake-commit/README.md) is an optional Rust state machine for racing writers and lost commit replies. It tells the caller when to retry a batch or check its ID. It does no I/O.

## How close is it to FTS5?

- On a [local index of 733,863 text blocks](DESIGN.md#evidence-and-limits-m-2026-12-25), 413 queries returned the same 9,173,559 hits as FTS5. Scores agreed within 4 × 10⁻¹⁵ after flipping the sign.
- On [BEIR TREC-COVID](DESIGN.md#before-release-or-ranking-changes-are-the-top-results-useful), both returned the same documents in the same order, up to 100 per query. This held for all 50 topics with both AND and OR.

## Compared with DuckDB’s search and Lance

TREC-COVID: 171,332 papers, 50 topics graded by people, one local machine. Ranking is nDCG@10; 1.0 is perfect. DuckDB 2.0.1 and Lance 15.0.0 are set to index the same kind of words as FTS5: stemmed, with digits and common words.

| | lake-terms | DuckDB `fts` | Lance |
|---|---:|---:|---:|
| Ranking, all words (AND) | 0.575 | 0.576 | 0.576 |
| Ranking, any word (OR) | 0.592 | 0.603 | 0.602–0.607 |
| Index size with phrase search | 66 MB | no phrase search | 75 MB |
| Index size without | 25 MB (not offered) | 72 MB; 28 MB as Parquet | 38 MB |
| Grows with new rows in DuckLake | yes | no | own table format |

**Ranking is a tie.** No difference is statistically significant (paired tests, p ≥ 0.2), though 50 topics can’t rule out small ones. Lance’s OR score changed a little with each index build.

By default, DuckDB skips digits and common words: `covid-19` becomes `covid`. That makes its index smaller (42 MB, or 19 MB as Parquet) and ranks as well here: 0.581 AND, 0.603 OR. But you can’t search for numbers.

DuckDB’s and Lance’s sizes are for their own files. “As Parquet” is our export of DuckDB’s index tables, for a fair comparison. Rerun it with [engines.py](bench/engines.py); `lake-terms` times come from [scale.rs](lake-terms/examples/scale.rs).

Speed on a local disk, top 100, one process, run back to back on a machine that was also doing other work. Treat small gaps as noise:

| | lake-terms | DuckDB `fts` | Lance | SQLite FTS5 |
|---|---:|---:|---:|---:|
| Median search, AND | 82–101 ms | 62 ms | 4 ms | 3–4 ms |
| Median search, OR | 102–107 ms | 76 ms | 3 ms | 26–38 ms |
| Add 300 papers, with commit | 0.2–0.5 s | 0.35 s | 0.07 s | not timed |
| Build the index | 31 s + 5 s merge | 20–22 s | 4–6 s | 8–10 s |

**Lance is much faster locally.** On R2 the order flips for a first search in a new process: 1.0–1.6 s here (catalog local), 1.6–2.3 s for Lance. Repeated searches in one Lance process on R2 took 0.06–0.08 s.

## What’s been tested remotely?

On Cloudflare R2 in Eastern Europe, cold search medians ranged from **1.03–1.63 s** for encrypted DuckLake data and **1.12–1.69 s** for plaintext. This was public TREC-COVID text, six queries, five fresh processes per query. The **catalog was local**. [Experiment notes](PLAN.md#learned) include request counts and separate catalog fetch timings.

The `pilake` integration isn’t built. A Durable Object catalog hasn’t been tested. The [S3 catalog commit design](DESIGN.md) is [on hold](PLAN.md).

## Run locally (Linux)

Install Rust with edition 2024 support, a C compiler and the DuckDB 2.0.1 shared library. In DuckDB 2.0.1 run `INSTALL ducklake; INSTALL sqlite;` once. Adjust the library path below. The tests use temporary local lakes, not S3.

```sh
export DUCKDB_LIB_DIR="$HOME/.local/lib/duckdb-2.0.1"
export LD_LIBRARY_PATH="$DUCKDB_LIB_DIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
cargo run --locked -p lake-terms --example quickstart
cargo test --locked -p lake-terms --test local sqlite_merge
cargo test --locked
```

[`sqlite_merge`](lake-terms/tests/gate/updates.rs) appends two batches. After each commit and again after merging Parquet files, it compares terms, positions, lengths, hits and scores with a fresh SQLite FTS5 index. Only the reference index gets rebuilt. See the [local transaction examples](lake-terms/tests/local.rs) and [fixture sources and full-size checks](lake-terms/README.md#tests-and-fixtures).

## License

[0BSD](LICENSE): do anything, no credit needed. Close in spirit to SQLite’s public domain. One test file, [lance.rs](lake-terms/tests/gate/lance.rs), is adapted from Lance and stays under [Apache-2.0](lake-terms/tests/gate/LICENSE-lance).
