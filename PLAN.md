# Lake search

[Design](DESIGN.md) lives here. Test first. Tick after proof. Same commit: work + tick + lesson.

## 1 · lake-terms — local DuckLake

- [x] Append blocks. SQLite stems, positions, lengths match. Rollback clean. Wrong version refused.
- [x] Score words + phrases. Same IDs and BM25 as FTS5. Count overlaps, repeats, zero-token docs.
- [x] Combine queries. AND, OR, NOT, prefix match FTS5, including scores.
- [x] Rewrite + merge. Fixed seed, fresh FTS5 after each step. No stale hits. Run `cargo test --locked` every change.

## 2 · Prove search at scale

- [x] Nightly: 8 seeds × 404 edits. Same rows and scores after reopen and merge. 14 min.
- [x] Before release: fetch TREC-COVID locally. Never commit corpus. 50 topics, up to 100 hits each = FTS5, same order.
- [x] Real lake copy, 733,863 blocks. 413 queries, 9.2M hits, all same as FTS5. Slowest timed search 0.73 s.
- [x] Two writers at once: never the same ID, on any catalog. Loser fails and redoes batch.
- [ ] Speed with many old hidden generations + long queries. Profile before fixing.

## 2b · Lance instead? Decide before bucket-lake

- [ ] User: is R2's own encryption enough, or must files be encrypted before upload?
- [x] Lance on real lake copy: size, search, bytes read. Paths work; prefix has no direct query in pylance 15.
- [x] Both on a throwaway R2 bucket, public text only. See Learned.
- [ ] Astra review: Lance or DuckLake + lake-terms.

## 3 · bucket-lake — ON HOLD

Other session may run the DuckLake catalog in a Cloudflare Durable Object. It then orders commits, so no catalog CAS here. Keep decisions free of I/O (sans-IO): functions take state and events, return next action; thin shell does network. Whichever catalog, still needed:

- [ ] Durable Object: does a second update of one row fail, as in DuckLake locally? `lake-terms` IDs depend on it. Run `two_writers_never_share_ids` against it.
- [x] `lake-commit`: retry decisions without I/O. All 361 failure orders of a small model (3 writes, 2 looks) checked: never stored twice, never a wrong "stored" or "not stored".
- [ ] Lost replies: pilake stores a batch ID with each batch and follows `lake-commit`.
- [ ] Catalog holds file keys: Cloudflare could read data. OK for user?
- [ ] Catalog export + tested restore. Pi-deleted sessions exist only in lake.
- [ ] Round trips per search, catalog remote.

If bucket-lake returns:

- [ ] Before publish: every posting has its doc, every doc once. Refuse commit otherwise.
- [ ] First slice: catalog only. Two fresh clients, synthetic SQLite catalog, age recipients, explicit init/read/replace. No DuckLake, cache, merge or delete yet.
- [ ] Pin local **versitygw** (same as prototype), disposable loopback bucket behind fault proxy. Prove real simultaneous `If-None-Match: *` and same-ETag `If-Match` PUTs: exactly one winner, stale write rejected, GET returns winner bytes + tag. Repeat. Reject backend if it ignores conditions; no HEAD-then-PUT fallback.
- [ ] Force missing head, denied access, missing ETag, wrong recipient, truncated ciphertext, network down. Fail closed; no implicit init or plaintext leftovers. Initialize only by explicit command.
- [ ] Add receipt + bounded replay. Drop request before PUT; drop response after successful PUT; let B commit above A before A checks. Same head → retry identical PUT; receipt → success once; loser → rebuild on winner; unresolved → unknown. Force 409/412, 5xx and retry exhaustion.
- [ ] Copy Lance's commit cases (`rust/lance/src/io/commit/tests.rs`, `AmbiguousCommitHandler`) beyond the line above: first create lands but reports conflict → success; landed commit briefly reads as missing → retry the check; check itself fails → unknown, delete nothing; same batch sent twice at once → stored once; needed history gone → refuse, no blind retry. 10 writers at once → every row once (`s3_test.rs`).
- [ ] Attach encrypted DuckLake via httpfs. One table + metadata row, separate private transactions. Fresh uncached readback before publish. Kill after data upload, each private commit, checkpoint and PUT. Reader sees old or whole new state, never half. Scan objects/scratch for sentinel.
- [ ] Race three writers with frozen input and lake-terms. Remove source mid-retry. Verify exact rows once, unique IDs, FTS5 parity. Corrupt/evict optional cache, mismatch ETag and bytes, restart after spill. Same answer or loud failure.
- [ ] Merge by same CAS. Pause writer/cleaner across grace, skew clocks, keep old reader. Dry-run only; protect retained catalogs and delete files. Independent review and real R2 conditional-write check before rollout.

## 4 · pilake — separate repo

- [ ] Wire batches + generations. Partial lines, retries, disappeared sources, all bytes restored.
- [ ] Confirm `--fts` scope. Replay real queries at fixed time. Same order, forks, errors, snippets.
- [ ] Check real R2 latency and bytes. Independent commit/cleanup review before rollout.
- [ ] Stop timers. Final check. Copy to new prefix. Backfill, rebuild, compare every generation.
- [ ] Prove recovery from empty machine. Rehearse rollback preserving new-only generations.
- [ ] Deploy. Restart timers. Verify hourly sync + weekly checks. Keep old copies ≥ 2 weeks; ask before removal.

## Learned

- 2026-12-25 — Speed, TREC-COVID, local, warm, median of 50 topics AND/OR: ours 82–101/102–107 ms, DuckDB `fts` 62/76, Lance 4/3, FTS5 3–4/26–38. Add 300 with commit: ours 0.2–0.5 s, DuckDB 0.35, Lance 0.07. Machine busy (load 7–12); DuckDB and Lance near their quiet times.
- 2026-12-25 — DuckDB `fts` vs Lance vs ours, TREC-COVID (`bench/engines.py`). nDCG@10 AND/OR: ours 0.575/0.592, DuckDB 0.576/0.603 (defaults 0.581/0.603), Lance 0.576/0.602 (0.602–0.607 across builds). All p ≥ 0.2: tie. Size: ours 66 MB, 25 without positions; Lance 75/38; DuckDB 72, 28 as Parquet, no positions so no phrases. Positions are 60% of our index. Adding 300 rows with commit: DuckDB 0.3–0.5 s, Lance 0.05 s; ours not timed with commit.
- 2026-12-25 — DuckDB 2.0.1's own `fts` has `incremental=1`. Works on DuckDB tables. On DuckLake: "DuckLake does not support indexes". Plain mode works there, needs rebuild after changes.
- 2026-12-25 — Two DuckLake appends commit at once, both got ID 1 from `max(doc)+1`. SQLite catalog hides it (file lock). Now one-row counter, updated per append; format version 2.
- 2026-12-25 — Lance test inputs, FTS5 as judge: Unicode marks, repeated words in phrases, late match, merge per row, 64 random nested queries. No bug found; 40 more seeds (2,560 queries) also same as FTS5. Planted bugs were caught.
- 2026-12-25 — Real R2, TREC-COVID, bucket in Eastern Europe, 6 queries × 5, new process each. Cold median: lake-terms encrypted 1.03–1.63 s, plain 1.12–1.69 s, Lance top 100 1.61–2.26 s. Requests: 5–24, 7–31, 26–63. lake-terms used local catalog; fetching 150 KB takes 0.15–0.37 s more. Lance repeat in same process 0.06–0.08 s; lake-terms repeat in new process with cache_httpfs 0.28–0.61 s.
- 2026-12-25 — DuckLake encryption costs nothing seen: postings 65.3 MB (plain 65.9), not slower.
- 2026-12-25 — R2 conditional PUT: 30 creates + 30 replaces, 8 at once: always one winner, stale write 412. 150 KB PUT median 0.17 s.
- 2026-12-25 — Lance on R2: 3 writers × 10 appends, no errors, median 1.33 s, max 11.13 s.
- 2026-12-25 — Lance, real lake: index 276 MB with 256-doc blocks, 284 with 128 (ours 245); without positions 120–135. Needs text too: 329 MB in Lance, 154 in Parquet zstd. Cold at 40 ms delay about 1 s, 15–20 MB, mostly fixed cost.
- 2026-12-25 — Lance 15.0.0 has own BM25 index on S3. TREC-COVID, local versitygw: index 75 MB with positions (ours 66), build 5 s, cold search 3–6 MB in 23–59 reads. nDCG@10 AND 0.5754, OR 0.6068 (FTS5 0.5752, 0.5917). Rewrite leaves no stale hit. 3 writers × 20 appends, 60 rows, 0 errors. No encryption before upload found; `BackendWrapper` may be the place for it. Not tested: real data, R2, prefix.
- 2026-12-25 — Real postings 245 MB. Tried grouping (277), DuckDB file (462), Vortex (411): all bigger. Positions = 60%, near their limit.
- 2026-12-25 — Review found: word cut at 32768 bytes inside a character blocked whole batch. Keep rest as hex. Test was red, now green.
- 2026-12-25 — Review found: forget to store docs, or store one twice → IDs reused. Append refuses on same connection only; after reopen, not seen. Catalog may change name.
- 2026-12-25 — Review found: relevance check passed on wrong data (0 = 0). Now checks data, expected numbers, order.
- 2026-12-25 — Feared phrases of common words slow. Measured: "of the" 0.73 s, 405 MB RAM. No fix needed.
- 2026-12-25 — Parquet v2: postings 296 → 245 MB. DuckLake refuses table options in creating transaction, so bucket-lake sets them.
- 2026-12-25 — Stress seed 1 went red: test demanded merge when batches had only `!!!`, no postings file. Test wrong, search right.
- 2026-12-25 — Astra plan + review. Opus build.
- 2026-12-25 — Pick latest generation from blocks: stale hit after empty rewrite. Use session rows. Passed 32 steps, four merges + reopens.
- 2026-12-25 — Local DuckLake: format row and postings commit together. Rollback and reopen pass. All 23,561 SQLite stems match.
- 2026-12-25 — Phrase BM25 matches fresh FTS5 on SQLite examples and overlap cases. Not yet real sessions.
- 2026-12-25 — Delete highest doc, reuse ID: old words hit new text. Allocate above all docs, never live view.
- 2026-12-25 — FTS rebuilds from lake. Lost lake loses Pi-deleted sessions. One bucket by choice.
