# lake-terms

Incremental positional index for an attached DuckLake. Rust API, caller-owned DuckDB connection and transactions. No background worker. See [local.rs](tests/local.rs) for setup, rollback and writer races.

## Storage contract

`Index::new(name, all_docs, live, projection)` binds an index to the lake’s main schema. `init(&tx)` creates it over an empty document table or checks the existing format. Change `projection` when the rules for selecting text change. A format or projection mismatch requires an explicit rebuild.

| Relation | Owner | Contents |
|---|---|---|
| `all_docs` | Caller | `catalog.table` with unique `doc BIGINT`, `len BIGINT` and your source keys or text |
| `live` | Caller | Temporary view exposing `doc, len` once per searchable document |
| `<name>_posting` | Index | One row per term and document: `term, doc, tf, pos` (delta-encoded token positions), sorted by term and document |
| `<name>_format` | Index | One row: format version, projection, document table name and next document ID |

## Append a batch

1. Stage only new text in a temporary table `(slot BIGINT, text VARCHAR)`. Slots must be unique and non-null within the batch. Reserve `_lt_` names for the library.
2. `append(&tx, input, mapped)` reserves IDs, tokenizes the batch and inserts postings. It replaces the temporary output table with `(slot, doc, len)`. Length counts tokens, including zero for punctuation-only text.
3. Join by `slot`. Insert **every mapped document exactly once** into `all_docs` before another append or commit. Commit your data, visibility changes and index together. The last-batch check is connection-local, not a persistent constraint.

On error, roll back. Each append updates the same counter row. The catalog must reject concurrent updates to that row. On conflict, restart the whole transaction, including input staging. Discard the failed attempt’s IDs. For ambiguous commit outcomes, see [lake-commit](../lake-commit/README.md).

Never reuse or delete document IDs. To replace text, append a new document and hide the old one in `live`. To remove it, just hide it. Hidden rows no longer affect hits or BM25. Their postings still take space after file merges.

## Query

`score(&db, &query, out)` replaces a temporary `(doc, bm25)` table with **all** hits. Join on `doc`, apply any weights, sort descending with a stable tie-breaker, then limit. Use a single snapshot for scoring and reading results.

[`Query`](src/score.rs) takes literal `Phrase` or `Prefix` leaves and binary `And`, `Or`, `Not` nodes. A single word is a phrase. Prefix matching applies only to the last token. `Not(a, b)` removes hits for `b` from `a`.

Both paths replace NUL with space and use in-memory FTS5 `porter unicode61`. DuckDB SQL counts overlapping phrase occurrences. BM25 uses all live lengths, `k1 = 1.2`, `b = 0.75` and `1e-6` for nonpositive IDF. The reference is single-column FTS5 with the score sign flipped.

## Cost

[Local run](../DESIGN.md#evidence-and-limits-m-2026-12-25): 733,863 blocks, 12 cores, warm disk. Indexing in batches of 20,000 took 101 s, then 41 s to merge. Peak memory was 2.3 GB. Postings took 245 MB with Parquet v2, zstd and 32,768 rows per group. A 300-block append took 0.11 s **excluding commit**. Many hidden generations and long query trees remain unmeasured.

## Tests and fixtures

See [Linux setup](../README.md#run-locally-linux). `cargo test --release --locked -- --include-ignored` adds long random edit histories. [scale.rs](examples/scale.rs) lists full-size commands. For [TREC-COVID](../DESIGN.md#before-release-or-ranking-changes-are-the-top-results-useful), unpack the pinned archive locally. Use `build` with the input row number as `slot` and title, space and body as `text`, then `trec`. Scratch files contain readable text. Delete them afterward. Don’t redistribute the corpus.

Fixtures from [SQLite 3.50.4](https://www.sqlite.org/2025/sqlite-src-3500400.zip), `ext/fts5/test/` (selected files disclaim copyright): `porter.tsv` uses `test_vocab` from `fts5porter.test` then `fts5porter2.test` in source order. `phrase.tsv` uses the three text columns of `fts5phrase.test` 1.0. Rank, visibility and position tests adapt `fts5rank.test` 1–2, `fts5delete.test` 1 and `fts5merge.test` 1.7. No Tcl required.

[lance.rs](tests/gate/lance.rs) adapts [Lance](https://github.com/lance-format/lance) inputs under [Apache-2.0](tests/gate/LICENSE-lance). [SQLite FTS5](tests/gate/mod.rs) supplies the expected results.
