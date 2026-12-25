# Lake search

[Design](DESIGN.md) lives here. Test first. Tick after proof. Same commit: work + tick + lesson.

## 1 · lake-terms — local DuckLake

- [x] Append blocks. SQLite stems, positions, lengths match. Rollback clean. Wrong version refused.
- [x] Score words + phrases. Same IDs and BM25 as FTS5. Count overlaps, repeats, zero-token docs.
- [x] Combine queries. AND, OR, NOT, prefix match FTS5, including scores.
- [x] Rewrite + merge. Fixed seed, fresh FTS5 after each step. No stale hits. Run `cargo test --locked` every change.

## 2 · Prove search at scale

- [ ] Nightly: many seeds × hundreds of edits. Same rows and scores after reopen and merge.
- [ ] Before release: fetch TREC-COVID locally. Never commit corpus. Both metrics ≥ FTS5 within 1e-6.

## 3 · bucket-lake

- [ ] Attach encrypted isolated lake. Read back exact bytes. Wrong recipient sees nothing.
- [ ] Publish by ETag. Race three writers, drop replies, kill mid-write. All committed batches once.
- [ ] Cache optional. Erase, corrupt, race, restart. Same results or loud failure. No cleartext spill.
- [ ] Merge and list garbage only. Stale writer + sleeping cleaner test. Review before deletes.

## 4 · pilake — separate repo

- [ ] Wire batches + generations. Partial lines, retries, disappeared sources, all bytes restored.
- [ ] Confirm `--fts` scope. Replay real queries at fixed time. Same order, forks, errors, snippets.
- [ ] Check real R2 latency and bytes. Independent commit/cleanup review before rollout.
- [ ] Stop timers. Final check. Copy to new prefix. Backfill, rebuild, compare every generation.
- [ ] Prove recovery from empty machine. Rehearse rollback preserving new-only generations.
- [ ] Deploy. Restart timers. Verify hourly sync + weekly checks. Keep old copies ≥ 2 weeks; ask before removal.

## Learned

- 2026-12-25 — Pick latest generation from blocks: stale hit after empty rewrite. Use session rows. Passed 32 steps, four merges + reopens.
- 2026-12-25 — Local DuckLake: format row and postings commit together. Rollback and reopen pass. All 23,561 SQLite stems match.
- 2026-12-25 — Phrase BM25 matches fresh FTS5 on SQLite examples and overlap cases. Not yet real sessions.
- 2026-12-25 — Delete highest doc, reuse ID: old words hit new text. Allocate above all docs, never live view.
- 2026-12-25 — FTS rebuilds from lake. Lost lake loses Pi-deleted sessions. One bucket by choice.
