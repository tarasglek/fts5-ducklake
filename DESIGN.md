# One S3 commit for sessions and search

Live design for `fts5-ducklake`. See [PLAN.md](PLAN.md) for verified progress. **M** = measured in a prototype or small test. **S** = checked in
source or its docs. **R** = reasoned design, including all unmarked instructions and choices.

**R — Keep DuckLake.** Append the text and its index to the same lake. Publish both by replacing
one encrypted catalog. Keep SQLite FTS5 for splitting words and making snippets, not for storage.
No `search.db`, sync server or required local replica. Several machines can sync hourly.

Only auth and a disposable cache stay on each machine. Offline: no search or sync. Pi still writes
`~/.pi/agent/sessions`; pilake never deletes those files. Deletion before sync can lose a session.
**The index is rebuildable. Sessions deleted from Pi exist only in the lake and are lost if the lake is lost.**

## Why not Turso?

**S — Turso 0.9.0-pre.10, `c1021ad`, read 2026-12-25, not run.**

- It **does** update search on insert, update and delete. Experimental `USING fts` uses Tantivy,
  not FTS5. Its docs list BM25, phrases, prefixes and `fts_highlight`, not `snippet()`
  (`docs/manual.md`, `docs/sql-reference/functions/fts.mdx`).
- One backing B-tree stores segment chunks. A cold cursor assembles every visible segment before
  searching. Streaming hits doesn't avoid that. The 192 MiB limit is for reuse **after** a statement,
  not peak memory (`core/index_method/fts/{format,mod}.rs`, `LoadChunks`, `BuildIndex`).
- No direct S3 sync backend found. The included server (`cli/sync_server.rs`) handles
  `/v2/pipeline` and `/pull-updates`. Logical pushes replay SQL, including upserts, and save
  the client's change ID before COMMIT.
  Local replica encryption requires full V1 sync, not partial sync (`sync/engine/src/`:
  `database_sync_operations.rs`, `database_replay_generator.rs`, `database_sync_engine.rs`).

**R — Borrow patterns, not code.** A plain bucket can't serve that protocol. Implementing Turso's
`DatabaseStorage` page I/O ourselves still wouldn't give selective cold reads or FTS5 parity. Resident bytes
are **not** a measured network cost. Reconsider if both direct bucket commits and selective reads exist.

**S → R — Three things to copy:** Turso preserves a document identity across merges even when
segment positions change (`fts/format.rs`); use stable IDs below. Like its change ID, save evidence
of a successful write with the data. Like `testing/stress/fts.rs` and `testing/simulator`, compare
indexed results against an independent scan during random updates and inject crashes.

## What lives where

```
s3://bucket/pilake2/
  cat.db.age                 current SQLite catalog, encrypted to the recipients
  catalogs/DATE.age          daily snapshots, keep 7 days
  data/main/{entry,block,session,doc,body_posting,body_format}/   immutable encrypted Parquet, fresh names
~/.config/pilake/            machine key, recipients, bucket settings and auth
~/.cache/pilake/             encrypted catalog cache and s3/ range cache, mode 700
$XDG_RUNTIME_DIR/pilake/     local writer lock and private per-command work.db on tmpfs
```

The catalog holds the file keys. Same-bucket snapshots let us undo a bad catalog update; an offline
recovery recipient lets us open an intact lake after losing all machines. Neither saves a lost bucket.
Require private memory-backed scratch, including SQLite journals
and temporary FTS tables. Refuse unsafe scratch. Use in-memory S3 secrets. For large DuckDB spills
use `temp_file_encryption` and a private per-run directory; remove abandoned scratch on next start.

## Incremental index

**S — Today** `lake.rs` stores complete lines as `entry` plus `block`. `search.rs::NEW` scans above
`max(n)` per generation. Its SQLite `gone` trigger deletes words when a doc disappears. `seen.size`
is a stat taken before reading; the hash covers only bytes through the last newline.

**R — Index the batch, not a second scan of the lake.**

1. Keep stat hints separate. In catalog `seen` record `(host,file,gen,committed_bytes,lines,hash)`
   for the verified prefix. Backfill from stored bytes. For `one\ntw`, hash **4** bytes, not 6.
   If that prefix still matches, number complete new lines from `lines+1`. A shorter or changed
   prefix starts a new generation. Ignore missing or empty files as today. Stat equality alone
   can't detect a same-size rewrite with preserved mtime; hash to guarantee detection.
2. Stage every searchable, nonempty block from the new lines with a unique batch slot. Never
   split a line across commits: `max(n)` alone misses a second block of the same line. Record each
   new generation even if **none** of its blocks is searchable.
3. Replace NUL with space. Use in-memory SQLite `porter unicode61` and `fts5vocab(...,'instance')`
   for term and position. Group by term and doc; store sorted positions as deltas. Keep zero-token
   docs (`!!!`, length 0) even though the vocabulary has no row for them.

```sql
-- entry and block keep their schemas. These three tables only grow between rebuilds.
CREATE TABLE l.session(host VARCHAR, file VARCHAR, gen INTEGER);
CREATE TABLE l.doc(doc BIGINT, host VARCHAR, file VARCHAR, gen INTEGER, n BIGINT, i INTEGER,
                   id VARCHAR, ts TIMESTAMP, who VARCHAR, weight TINYINT, len BIGINT);
-- lake-terms creates these for index name body. One format row, not merged daily.
CREATE TABLE l.body_format(version INTEGER, projection BIGINT, docs VARCHAR, next BIGINT);
CREATE TABLE l.body_posting(term VARCHAR, doc BIGINT, tf INTEGER, pos INTEGER[]);
ALTER TABLE l.body_posting SET SORTED BY (term ASC, doc ASC);
CREATE TEMP VIEW live AS SELECT d.* FROM l.doc d JOIN
  (SELECT host,file,max(gen) AS gen FROM l.session GROUP BY host,file) USING (host,file,gen);
```

**M — Failure and fix.** DuckLake 2.0.1: delete highest doc 2 (`walrus`), leave postings, allocate
`max(doc)+1` to `penguin`. Searching `walrus` returns `penguin`. In a DuckDB test with the view
above, the rewrite returned only `penguin`; another generation with no docs returned neither.

**M — Two writers.** DuckLake lets parallel inserts both commit. With `max(doc)+1` two writers got
the same ID (reproduced, DuckDB catalog). `body_format.next` now holds the next ID and each append
updates it: DuckLake rejects the second update, and the loser redoes its whole batch.

**R — Allocate from `next`, never from `live`.** Reserve consecutive IDs in the current attempt. Never delete or renumber docs during merges. Discard IDs on a lost race.
Old postings cost space; merging won't reclaim them. No routine pruning. If needed, rebuild from
latest generations, replacing docs, postings and versions together. Never mix old and new IDs.
Reject mismatched tokenizer, position format or searchable-field versions on read and write;
only an explicit rebuild changes versions. Pin DuckDB and extensions across machines.

## Search one catalog snapshot

- Tokenize as for writes. Preserve `search.rs::words`: unquoted words are ANDed; a path such as
  `sshd_config.d` is one phrase. Read matching terms; skip `pos` for single words. Decode deltas,
  subtract each token's phrase offset, intersect starts. Count overlaps and repeated query slots.
- Compute document count and average length over **all live docs**. Count matching docs per phrase
  before combining clauses; count its starts per doc. Use positive `-bm25` semantics: k1 1.2,
  b 0.75, IDF `ln((N-df+0.5)/(df+0.5))`, substitute `1e-6` when nonpositive.
- Apply Pi weight (1/3/10) and age exactly as `search.rs::BEST`, including minute timestamps.
  Pick best per `(host,file)`, then deduplicate copied entries by ID with session fallback. Use two
  window passes with stable ties, **then** limit. Fetch winning blocks by `(host,file,gen,n,i)`
  and use FTS5 `snippet()`. `-s` scans live text for a case-insensitive substring instead.
- `--fts` is a compatibility decision, not free with FTS5 tokenization. Proposed subset: AND, OR,
  NOT, quotes and `ba*`; explicitly reject unsupported syntax including NEAR. Confirm before cutover.
  Pi parses syntax; pass a query tree to the scorer, not a flattened word list.

## Reusable pieces

`fts5-ducklake` owns two independent Rust libraries in one Cargo workspace. `pilake` stays in its
own repo and consumes them by path. References to `lake.rs`, `search.rs`, `pack.rs` and `remote.rs`
below or above refer to that consumer. Share a DuckDB transaction and named SQL relations,
not application structs. Validate and quote names.

| Owner | Responsibility |
|---|---|
| `bucket-lake` | S3, age, attach, cache, transactions, retries, receipts, physical merge and cleanup. No search or Pi schema. |
| `lake-terms` | Posting table, format/tokenizer versions, ID allocation, phrase matching and BM25. No S3, source keys, weights or limit. |
| `pilake` | Table names, `pack.rs`, `seen`, sessions, projection version, doc payload, live view, query syntax, ranking, snippets and retention policy. |

```rust
// Sketch: Tx = duckdb::Transaction, Db = duckdb::Connection
impl Lake {
    fn read<T>(&self, f: impl FnOnce(&Db) -> Result<T>) -> Result<T>;
    fn commit<T>(&self, apply: impl Fn(&Tx) -> Result<T>, verify: impl Fn(&Db, &T) -> Result<()>,
                 record: impl Fn(&Tx, &T) -> Result<()>) -> Result<T>;
    fn maintain(&self, tables: &[Table], policy: &Retention) -> Result<Report>;
}
impl Index {
    fn new(name: &str, all_docs: &str, live: &str, projection: u32) -> Result<Self>;
    fn init(&self, tx: &Tx) -> Result<()>;
    fn append(&self, tx: &Tx, texts: &str, mapped: &str) -> Result<()>;
    fn score(&self, db: &Db, query: &Query, out: &str) -> Result<()>;
}
```

`append` maps `(slot,text)` to `(slot,doc,len)`. Caller joins its payload by slot and inserts all
mapped docs in that transaction. `score` writes **all** `(doc,bm25)` hits. A mail importer could
use a local transaction, stage message bodies, join mailbox and UID, then group hits by thread.
Wait for another user before publishing crates, building an extension or adding pluggable backends.

## Commit and retry

**M** DuckDB 2.0.1 rejected writes to `l` and `__ducklake_metadata_l` in one transaction.
**R** Use two private transactions and one public commit. Replace `shared`, `rebase`, `base` and
full file transfers. Reuse `remote.rs` conditional PUT and age, and `lake.rs` byte reconstruction.

1. Lock the local writer. Freeze a batch of complete bytes in memory (target 128 MB) across up to
   four tries. Don't reread paths on retry: Pi may remove them. Require distinct source host IDs.
2. GET `cat.db.age` with `If-None-Match`. Cache ciphertext, ETag, bucket/prefix and checksum as
   **one** atomically replaced file. Old bytes with a new tag could overwrite another writer's work.
   On doubt GET unconditionally. Missing catalog is fatal; only `init` may create with `If-None-Match: *`.
3. Decrypt privately. `apply` recomputes the delta on this head, writes all lake rows via `httpfs`
   to fresh S3 paths and commits privately. `verify` reads back uncached and compares bytes.
   `record` writes `seen` in the metadata transaction; the library adds a random commit ID to
   `commits` there. Checkpoint and close before encrypting. No callback may publish external effects.
4. PUT `cat.db.age` with `If-Match` on that head. Success publishes everything. On a lost reply,
   GET fresh: our ID means success even if another commit followed. If the head hasn't changed,
   retry the **same** conditional PUT. On conflict check the ID before replaying. Changed head
   without our ID: discard private work and retry from the winner. If unresolved, report unknown,
   not success. Keep receipts across later commits; don't trim while retries are possible.

A crash loses the RAM batch. Next sync compares surviving sources to committed prefixes. Abandoned
Parquet files are harmless until cleanup. No external operation ID or exactly-once promise across restarts.

## Cache, merge and deletion

- Optional `cache_httpfs` 0.15.1, `cache_httpfs_cache_directory=~/.cache/pilake/s3`. Immutable
  names allow reuse. Trim oldest pieces after sync to `PILAKE_CACHE_MB` (default 1 GB). Warn and
  bypass on failure. Use `cache_httpfs_type='noop'` for verification. Test corruption,
  concurrent processes and eviction; disable caching if damaged bytes can silently change results.
- One machine merges files up to 64 MB daily across **five** tables, or sync merges at 100 small
  files. Publish by the same protocol. Weekly, reconstruct and hash every generation uncached.
- **First release: report candidates only.** Abort unfinished multipart uploads after 7 days.
  **M** A stale catalog's `ducklake_delete_orphaned_files` dry run with an advanced cutoff named
  a newer catalog's live file. A partial row delete also produced a separate `delete_file`.
- **R — Before enabling deletes:** track 7 days from confirmed non-use, not object creation. Bound
  reader lifetime below grace. Protect files needed by retained snapshots and daily catalogs.
  List candidates **before** fetching a fresh head; exclude every referenced data and delete file.
  Publish snapshot expiry and a new catalog generation by conditional PUT even if no merge ran.
  On conflict discard the list. Only after success delete from that exact list. A paused writer
  with already uploaded files must now lose its old conditional PUT. A timeout alone can't ensure
  this. Never reattach retired paths. No blind cleanup calls or `cleanup_all`.

## Evidence and limits (M, 2026-12-25)

Separate experiments. **SQLite parity:** 731,110 blocks in 37 batches, 119,746,581 words, same
as `search.db`. 300 word queries, 4.67M matching rows identical, scores within 3e-16. 100 phrases
matched the same rows with text verification, not a score comparison or proof of the position
code. Reindex about a minute. Not a mixed rewrite test.

**Real size, real code (M):** `lake-terms` with FTS5 words, local copy, 733,863 blocks, 12 cores, warm disk.
Postings 245 MB (Parquet v2, zstd, 32768 rows/group; about 296 MB with v1), docs 4 MB without source keys.
(v1 and an earlier 96 s index, 17 s merge: separate runs, logs not kept.)
Index 101 s in batches of 20,000, then merge 41 s; peak 2.3 GB, so smaller batches on small machines.
Append 300 blocks 0.11 s, not committed. `bucket-lake` sets the Parquet options: DuckLake refuses table
options in the transaction that creates the table. 413 queries, 9,173,559 hits: same rows as FTS5,
scores within 4e-15. Not measured: many hidden old generations, long query trees.

| New process, score only, no snippets, 15 cases | Time | Peak memory |
|---|---|---|
| Opening the lake (part of every row below) | 0.13–0.29 s | |
| Rare word, common word, path | 0.33–0.61 s | 180–390 MB |
| `"of the"`, `"in the"`, `"to be able to"` | 0.46–0.73 s | 340–440 MB |
| `a*`, `"of th"*` | 0.29, 0.60 s | 280, 540 MB |

**S3 prototype:** real lake copy, local versitygw, 40 ms/request, unlimited bandwidth, DuckDB
tokenizer, not final Rust/FTS5 code. Catalog 1.2 MB. `entry` 27 MB, `block` 592 MB (620 at 2048
rows/group; snippet reads 23 → 12 MB). `posting` with positions 216 MB, `doc` 6 MB: **222 MB**
vs 390 MB today. About 850 MB total. Target 32768 rows/group for postings. Remeasure new schema.

| Fresh process | Time | Download |
|---|---|---|
| Words, cold | 0.9–1.1 s | 23–28 MB; about 11 MB less with smaller block groups (R) |
| `sshd_config.d`, cold | 1.0 s | 30 MB |
| Five-word path, cold | 1.25 s | 27 MB |
| `-s`, cold | 0.8 s | 149 MB |
| Words or phrase, warm | 0.4–0.9 s | 0 data bytes |

- Python disk cache, 512 KB pieces: first search 79 MB, other new searches 9–37 MB. Try 128/256 KB on R2.
- Append 300 blocks: 0.15–0.2 s, 0.1–2.8 MB up. Rank with 24 small files: 0.68 s; merged: 0.46 s.
  Sorted merge: 0.85 s, 8 MB down, 9 MB up. Manual catalog race exercised; not a crash test.

## Search tests: two different questions

### Every change: does it match SQLite?

**S** [SQLite 3.50.4 source](https://www.sqlite.org/2025/sqlite-src-3500400.zip), `ext/fts5/test/`:
selected files disclaim copyright; Tcl with SQL and literal examples. **M** 14.4 MB zip, 142 `.test` files.
**R** Port selected data and operations, not Tcl, custom functions or SQLite page-layout assertions.

- `fts5porter{,2}` and `fts5unicode`: check stems, accents and separators. `fts5phrase`: treat
  each column as a separate block, never match across blocks. `fts5rank`: check term frequency
  and long position lists. Replay `fts5delete` and `fts5merge` workloads as live-set changes and
  DuckLake merges. Compare visible results, not segment counts.
- **M** Plain SQLite 3.54.1 passed 23,561 stem pairs, `ÀÈÌ` → `aei`, phrase `"f f"` in column A
  (rows 31, 50), rank 2.1 (2, 3, 1) and adapted delete/merge probes. Not a run of the entire suite.
- **R — Gate:** feed the same rows to `Index::append` and fresh one-column FTS5 (`porter unicode61`).
  Compare live `(source,term,offset)` against `fts5vocab(instance)`, lengths including zeros, all
  hit IDs and `Index::score` against `-bm25` (absolute error ≤ 1e-12 + 1e-12 × |reference|).
  No missing, extra or duplicate hits. Use source order for ties. The consumer tests snippets and rejected syntax.
- **M** Local DuckLake 2.0.1: `cargo test --locked` passed 32 mixed steps, including a rewrite to
  no searchable blocks and four physical merge/reopen cycles. The `max(gen)`-from-blocks variant
  failed by retaining the previous hit. The session-based view passed.
- **R** Run a fixed seed on every change; nightly run many seeds, hundreds of appends, rewrites and merges.
  Rebuild the reference after each step. Include repeated and overlapping phrases, empty generations,
  forks, partial lines and retries. Freeze time. Public suites don't test Pi's generations or ranking.

### Before release or ranking changes: are the top results useful?

**S** [BEIR TREC-COVID](https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/trec-covid.zip)
uses [human relevance grades](https://ir.nist.gov/covidSubmit/index.html). Fetch separately for local
[text/data mining only](https://github.com/allenai/cord19/blob/master/LICENSE); don't redistribute.
**M** 73.9 MB zip, 171,332 JSONL docs, 50 topics, 66,336 TSV grades. Use its own `qrels/test.tsv`:
348 shared topic/document pairs differ from NIST Complete. Pin the zip by SHA-256:
`120f42a7864d2214234537733c0d2c6684e42fdfafff2c5eacf98afca6656aa0`.

**R** Index `title + space + text` as one block per `_id`, tie by input row, no Pi weights. Quote
whitespace words in `metadata.query` as Pi does. Run AND and OR separately. Average over all topics,
including empty results. nDCG@10 rewards high grades near the top (linear 0/1/2, log2 discount,
unjudged or -1 = 0); recall@100 counts the fraction of known positives found. Require both metrics
no worse than same-run FTS5 within 1e-6. Inspect per-topic changes; don't tune on the test set.

**M** FTS5 and `lake-terms`, all topics, same hits in the same order, up to 100 each: AND **0.575186 / 0.092143**, OR **0.591748 / 0.111188**
(nDCG / recall). These short-topic runs aren't leaderboard scores or evidence to change Pi defaults.
**R** Before cutover replay real Pi queries against both versions and compare final session order.
For changes to weights or age, judge a small private set of Pi queries by hand; paper relevance
can't tell us whether a recent answer should outrank an older tool result.

## Build, prove, move (R)

1. Start locally with `lake-terms` and the SQLite gate above.
2. Test `bucket-lake` on isolated S3: race two and three machines, kill at every step, lose PUT reply
   then commit again elsewhere, delete source mid-retry, corrupt/erase cache, deny auth, stall cleanup.
   Verify no readable scratch survives restart. Test real R2 latency, cache and spill. Independent
   review before deployment and again before physical deletion.
3. Stop timers everywhere; final old sync and check. Copy into `pilake2/` (old `clean` knows only
   `entry` and `block`, **S**). Backfill cursors and sessions, build index, compare. Keep old prefix isolated.
4. Configure the recovery recipient on every writer and re-encrypt the new catalog. On an empty
   machine with recovery access, restore all generations byte for byte and rebuild a missing index.
5. Deploy, restart timers. Rollback must export new-only generations first; Pi may no longer have them.
   Keep old local state and prefix unused for at least two weeks. Remove **only with approval**.
