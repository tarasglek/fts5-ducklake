# fts5-ducklake

`lake-terms` indexes text in an existing DuckLake. The caller owns the database, transactions, live document view and final ranking. See [the design](DESIGN.md), [checklist](PLAN.md) and [local example](lake-terms/tests/local.rs).

`lake-commit` decides when to retry a commit, check it or give up, so a batch is stored once. It does no I/O: the caller acts on each step and reports back. The caller must store a batch ID with the rows; see [its contract](lake-commit/src/lib.rs) and [an example with DuckLake](lake-terms/tests/local.rs) (`race`).

## Scoring

Scores equal SQLite FTS5's BM25 (k1 1.2, b 0.75), with the sign flipped: higher is better. Tests check this. As in FTS5, a word found in half the documents or more counts for almost nothing.

Lance 15.0.0 gives such words some weight. nDCG@10 on TREC-COVID (50 topics, 1.0 is perfect):

| Query | lake-terms = FTS5 | Lance |
|---|---|---|
| all words (AND) | 0.5752 | 0.5754 |
| any word (OR) | 0.5917 | 0.6068 |

The OR gap may be noise: no significance test yet. The word weight is the likely cause, but untested; Lance also splits and stems words differently. Changing the weight would break the match with FTS5, so make it an option and measure it first.

## Local tests (Linux)

Requires Rust (2024 edition), a C compiler, DuckDB 2.0.1 shared library, and that version's `ducklake` and `sqlite` extensions already installed. To provision the extensions once, run `INSTALL ducklake; INSTALL sqlite;` with DuckDB 2.0.1. Tests load them without installing or accessing S3.

```sh
export DUCKDB_LIB_DIR="$HOME/.local/lib/duckdb-2.0.1"
export LD_LIBRARY_PATH="$DUCKDB_LIB_DIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
cargo test --locked
```

Fixture source: [SQLite 3.50.4](https://www.sqlite.org/2025/sqlite-src-3500400.zip), `ext/fts5/test/` (selected files disclaim copyright). `porter.tsv` is the `test_vocab` word/stem pairs from `fts5porter.test` then `fts5porter2.test`, in source order. `phrase.tsv` holds the three text columns from `fts5phrase.test` case 1.0. Rank examples follow `fts5rank.test` cases 1 and 2. The live-set changes and two-batch position fixture adapt `fts5delete.test` 1 and `fts5merge.test` 1.7. No Tcl needed. [lance.rs](lake-terms/tests/gate/lance.rs) adapts inputs from [Lance](https://github.com/lance-format/lance) under [Apache-2.0](lake-terms/tests/gate/LICENSE-lance); FTS5 still decides the right answer. No private data or TREC corpus belongs here.

## Full-size checks

- Many random edit histories (about 15 minutes): `cargo test --release --locked -- --include-ignored`
- TREC-COVID, or your own data: `cargo run --release --example scale`. The top of [scale.rs](lake-terms/examples/scale.rs) lists the commands. For TREC-COVID, unzip the pinned archive from the design, `build` from its `corpus.jsonl` (`title || ' ' || text`, `slot` is the row number), then `trec`.

Work happens in full-text copies of your data. Delete the directory afterwards.
