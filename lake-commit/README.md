# lake-commit

Retry policy for one transactional batch. A lost reply doesn’t tell you whether the commit landed. Even a conflict can mean a lower layer retried a successful commit. This state machine decides when to write, check or stop. It does no I/O and has no dependencies.

## Caller contract

- Give the batch a stable, unique ID. Keep the same input and ID across retries. Store the ID in the same transaction as the rows. Never delete it.
- Check for that ID **inside every write transaction**, before appending. Use a fresh transaction for each attempt or check.
- Ensure at most one overlapping writer can commit. Plain concurrent inserts don’t suffice. [lake-terms](../lake-terms/README.md) updates a shared counter row so DuckLake detects the conflict.

## Drive the state machine

Create `Commit::new(limits, seed)` with a different seed per writer. Start with `step()`. For each nonterminal step, wait the specified duration, do the work, then use `handle(event)` to get the next step. Invalid transitions panic.

| Step | Action | Report |
|---|---|---|
| `Write` | If the ID exists, stop the attempt. Otherwise reload input, append, record the ID and commit. | `Found`, `Committed`, `Conflict`, `NotSent` or `Lost` |
| `Look` | Read the ID only. | `Found`, `Missing` or `LookFailed` |

Use `NotSent` only if the commit definitely wasn’t sent. Use `Lost` if the outcome is uncertain. A missing ID after `Lost` is inconclusive: the write may still arrive.

| Final step | Meaning |
|---|---|
| `Stored` | The batch is present once. |
| `NotStored` | No attempt from this run can still land. Safe to retry. |
| `Unknown` | The batch may be present or in flight. Delete nothing. Retry with the same ID. |

Defaults: up to 10 write attempts, then up to 3 read-only checks. The first write is immediate. Backoff doubles from 50 ms to a 5 s cap, with up to half subtracted as jitter. The caller controls I/O timeouts and persists any state needed across restarts.

## Tests

`cargo test --locked -p lake-commit` needs no database. [The model](tests/every_order.rs) explores 361 failure orders with three writes and two checks, including delayed delivery. It checks for duplicates and false terminal claims. [The DuckLake integration test](../lake-terms/tests/local.rs) races four writers and simulates lost replies. See the [API contract](src/lib.rs).
