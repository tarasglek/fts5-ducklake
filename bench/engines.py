# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==2.0.1", "pylance==15.0.0", "pyarrow", "numpy"]
# ///
"""Index size and ranking on TREC-COVID: SQLite FTS5 (= lake-terms), DuckDB fts, Lance.

uv run bench/engines.py DATA NEW_DIR [LAKE]
DATA has corpus.jsonl, queries.jsonl, qrels/test.tsv. LAKE is a `scale build` directory.
NEW_DIR gets readable copies of the text. Delete it afterwards.
"""
import csv, glob, json, os, sqlite3, sys, time
from collections import defaultdict
import duckdb, lance, numpy as np, pyarrow as pa
from lance.query import FullTextOperator, MatchQuery

data, out = sys.argv[1:3]
os.makedirs(out)
docs = [json.loads(l) for l in open(f"{data}/corpus.jsonl")]
ids = [d["_id"] for d in docs]
texts = [d["title"] + " " + d["text"] for d in docs]
topics = sorted((q["_id"], q["metadata"]["query"]) for q in map(json.loads, open(f"{data}/queries.jsonl")))
rel = defaultdict(dict)
for r in csv.DictReader(open(f"{data}/qrels/test.tsv"), delimiter="\t"):
    rel[r["query-id"]][r["corpus-id"]] = max(int(r["score"]), 0)
assert (len(docs), len(topics), sum(map(len, rel.values()))) == (171332, 50, 66336)
table = pa.table({"slot": pa.array(range(1, len(docs) + 1), pa.int64()), "text": texts})
extra = pa.table({"slot": pa.array(range(10**6, 10**6 + 300), pa.int64()), "text": texts[:300]})
size = lambda path: sum(os.path.getsize(f) for f in glob.glob(f"{path}/**", recursive=True) if os.path.isfile(f)) / 1e6

def timed(what, f):
    t = time.time(); f(); print(f"  {what}: {time.time() - t:.2f} s", flush=True)

scores = {}
def judge(name, search):
    for mode in ("AND", "OR"):
        ndcg, recall, judged, took = [], [], [], []
        for q, text in topics:
            t = time.time(); found = [ids[s - 1] for s in search(text, mode)]; took.append(time.time() - t)
            assert len(found) == len(set(found)) <= 100
            gain = lambda gs: sum(g / np.log2(i + 2) for i, g in enumerate(gs[:10]))
            ndcg.append(gain([rel[q].get(d, 0) for d in found]) / gain(sorted(rel[q].values(), reverse=True)))
            recall.append(sum(rel[q].get(d, 0) > 0 for d in found) / sum(g > 0 for g in rel[q].values()))
            judged.append(np.mean([d in rel[q] for d in found[:10]]) if found else 1)
        scores[name, mode] = np.array(ndcg)
        print(f"  {mode}: nDCG@10 {np.mean(ndcg):.4f}  recall@100 {np.mean(recall):.4f}  judged@10 {np.mean(judged):.2f}  median {np.median(took)*1e3:.0f} ms", flush=True)

print("FTS5", sqlite3.sqlite_version)
fts = sqlite3.connect(":memory:")
fts.execute("CREATE VIRTUAL TABLE w USING fts5(text, tokenize='porter unicode61', content='')")
fts.executemany("INSERT INTO w(rowid, text) VALUES (?,?)", enumerate(texts, 1))
def fts5(text, mode):
    words = ['"' + w.replace('"', '""') + '"' for w in text.split() if any(c.isalnum() for c in w)]
    return [r[0] for r in fts.execute("SELECT rowid FROM w WHERE w MATCH ? ORDER BY bm25(w), rowid LIMIT 100", [f" {mode} ".join(words)])]
judge("FTS5", fts5)
fts.close()

def duck(name, options):
    print("DuckDB fts,", name)
    path = f"{out}/{name}.duckdb"
    db = duckdb.connect(path)
    db.execute("LOAD fts; SET memory_limit='3GB'; CREATE TABLE n(slot BIGINT NOT NULL, text VARCHAR)")
    db.register("t", table); db.register("x", extra)
    db.execute("INSERT INTO n FROM t; CHECKPOINT")
    before = os.path.getsize(path)
    timed("index", lambda: db.execute(f"PRAGMA create_fts_index('n','slot','text',incremental=1{options})"))
    db.close(); db = duckdb.connect(path); db.execute("LOAD fts; CHECKPOINT")
    used = lambda: db.execute("SELECT (used_blocks*block_size)/1e6 FROM pragma_database_size()").fetchone()[0]
    print(f"  index in DuckDB file {used() - before/1e6:.1f} MB (text alone {before/1e6:.1f})")
    for tbl, order in (("terms", "termid, docid"), ("dict", "termid"), ("docs", "docid")):
        db.execute(f"COPY (FROM fts_main_n.{tbl} ORDER BY {order}) TO '{out}/{name}-{tbl}.parquet' (COMPRESSION zstd, PARQUET_VERSION v2, ROW_GROUP_SIZE 32768)")
    print("  same tables as Parquet:", {t: round(os.path.getsize(f"{out}/{name}-{t}.parquet") / 1e6, 1) for t in ("terms", "dict", "docs")})
    print("  '19', 'the', '2020':", db.execute("SELECT count(*) FROM fts_main_n.dict WHERE term IN ('19','the','2020')").fetchone()[0], "of 3 indexed")
    judge("DuckDB " + name, lambda text, mode: [r[0] for r in db.execute(
        "SELECT slot FROM (SELECT slot, fts_main_n.match_bm25(slot, ?, conjunctive := ?) AS s FROM n) WHERE s IS NOT NULL ORDER BY s DESC, slot LIMIT 100",
        [text, int(mode == "AND")]).fetchall()])
    db.register("x", extra)
    timed("add 300, with commit", lambda: db.execute("INSERT INTO n FROM x"))
    db.close()
duck("default", "")
duck("like-FTS5", r", stopwords='none', ignore='[^a-z0-9]+'")

def lance_index(name, **change):
    print("Lance", lance.__version__, name)
    ds = lance.write_dataset(table, f"{out}/{name}.lance")
    options = dict(base_tokenizer="simple", language="English", stem=True, remove_stop_words=False, ascii_folding=True,
                   lower_case=True, max_token_length=None, with_position=True) | change
    timed("index", lambda: ds.create_scalar_index("text", "INVERTED", **options))
    print(f"  index {size(f'{out}/{name}.lance/_indices'):.1f} MB (text alone {size(f'{out}/{name}.lance/data'):.1f})")
    judge("Lance " + name, lambda text, mode: ds.to_table(columns=["slot", "_score"], limit=100,
        full_text_query=MatchQuery(text, "text", operator=FullTextOperator[mode]))["slot"].to_pylist())
    def add():
        new = lance.write_dataset(extra, f"{out}/{name}.lance", mode="append")
        new.optimize.optimize_indices(num_indices_to_merge=0)
    timed("add 300, with commit", add)
lance_index("like-FTS5")
lance_index("no-positions", with_position=False)
lance_index("no-stop-words", remove_stop_words=True)

if len(sys.argv) > 3:
    lake = sys.argv[3]
    # Live files only: DuckLake keeps merged ones for older snapshots.
    live = {os.path.basename(p) for (p,) in sqlite3.connect(f"{lake}/catalog.db").execute(
        "SELECT path FROM ducklake_data_file WHERE end_snapshot IS NULL")}
    files = [f for f in glob.glob(f"{lake}/data/**/body_posting/*.parquet", recursive=True) if os.path.basename(f) in live]
    print(f"lake-terms\n  postings {sum(map(os.path.getsize, files))/1e6:.1f} MB in {len(files)} file(s)")
    duckdb.execute(f"COPY (SELECT term, doc, tf FROM read_parquet({files}) ORDER BY term, doc) TO '{out}/nopos.parquet' (COMPRESSION zstd, PARQUET_VERSION v2, ROW_GROUP_SIZE 32768)")
    print(f"  without positions {os.path.getsize(f'{out}/nopos.parquet')/1e6:.1f} MB")

print("Paired difference in nDCG@10, 95% bootstrap range, sign-flip p (100,000 rounds)")
rng = np.random.default_rng(1)
pairs = [("DuckDB default", "FTS5"), ("DuckDB like-FTS5", "FTS5"), ("Lance like-FTS5", "FTS5"),
         ("DuckDB default", "Lance like-FTS5"), ("DuckDB like-FTS5", "Lance like-FTS5"), ("DuckDB default", "Lance no-stop-words")]
for mode in ("AND", "OR"):
    for a, b in pairs:
        d = scores[a, mode] - scores[b, mode]
        boot = np.concatenate([d[rng.integers(0, 50, (10000, 50))].mean(1) for _ in range(10)])
        flips = np.concatenate([(rng.choice([-1, 1], (10000, 50)) * d).mean(1) for _ in range(10)])
        p = (np.sum(abs(flips) >= abs(d.mean()) - 1e-12) + 1) / (len(flips) + 1)
        print(f"  {mode} {a} - {b}: {d.mean():+.4f} [{np.quantile(boot, .025):+.4f}, {np.quantile(boot, .975):+.4f}] p={p:.3f}; better {np.sum(d > 1e-9)}, worse {np.sum(d < -1e-9)}")
