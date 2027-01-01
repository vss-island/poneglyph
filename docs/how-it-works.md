# How it works

Poneglyph keeps its design deliberately small and explicit: each shard is a single-threaded state machine that owns its
rows, its append-only log, and a derived LSM store, while thin fast paths eliminate mailbox overhead whenever shards
are idle or local.

![Internal node topology showing the Postgres protocol layer, SQL planner, fast-path and actor execution layers, pure shard engine, LSM store, WAL, Raft replication, and cluster link](diagrams/system-topology.excalidraw)

::: cards
- [Log format](log-format.md) Chained frames, `JOURNAL` bundles, CRC-32 rules, crash recovery, and Raft sidecars.
- [Store format](store-format.md) Derived LSM tree (`MANIFEST`, `.run` files, 8 KiB blocks, blocked Bloom filters).
- [Network format](network-format.md) Mutual TLS 1.3 peer links, `NODE` v3 epochs, chunked postcard framing, and Raft.
- [Backup format](backup-format.md) Live incremental log backups and point-in-time restore with fresh database ids.
- [Comparison with Postgres](benchmarks.md) Measured throughput across client counts, CPUs, and workloads.
- [SQLite-inspired testing](testing.md) Crash simulation, fault injection, and Postgres differential tests.
:::

## Shard actors and execution fast paths

Each shard is an actor. It owns its rows and its own log, and handles one message at a time, so nobody else
changes them. Messages that arrive while the disk is syncing are handled together with the next sync (up to
`MAX_BATCH = 4,096` messages in `src/actor.rs`).

> [!TIP]
> The core state machine in `src/shard.rs` has no threads, locks, clocks, or file handles. All I/O, mailboxes, and
> cluster routing live in `src/actor.rs`, `src/storage.rs`, and `src/replica/`, which keeps the rules testable under
> deterministic simulation.

Poneglyph picks the cheapest commit path that preserves atomicity:

- **Single shard, no copies:** the shard logs its change as `Applied` with one disk sync.
- **Several idle shards on one node:** the client's thread performs all of their steps itself (`src/together.rs`) and
  syncs one [journal](log-format.md#the-journal) bundle instead of each shard log separately. If nothing is in the way,
  every shard logs `Applied` at the exact same timestamp in one step.
- **Busy cross-shard traffic on one node:** one thread (`Combiner` in `src/actor/combine.rs`) batches several clients'
  transactions into a single `JOURNAL` sync. Hysteresis prevents thrashing: it switches on when the smoothed
  cross-shard share exceeds $5/8$ and off below $3/8$.
- **Cross-node or replicated transactions:** shards coordinate with holds over messages (`src/shard.rs`), described below.

## Consistent snapshot reads and leader leases

A `SELECT` doesn't need a mailbox message if all of its shards are on the same node and rest. The thread that runs it
takes a brief read lock on each shard and observes all of them at the exact same moment. It never waits for more than
a short look; if a shard is busy or holds something that the `SELECT` would have to wait for, it falls back to sending
a message after a few tries. When a question arrives from another node, the receiving thread tries the same fast path
first.

When a shard has Raft copies (`--copies 3` or `5`), the leading copy must be sure that no other copy has taken over,
or a read could be stale:

- Followers wait `PATIENCE = 10` ticks (`TICK = 100 ms`, so 1 second) after hearing from the leader before starting an
  election.
- The leader counts a lease of `LEASE = 500 ms` from before it last asked them (`src/replica/mod.rs`).
- While that half-second lease holds, any thread on the node can look directly at the leading copy (`Front::look` in
  `src/replica/front.rs`). If a batch is still waiting for the other copies, readers see what was committed before it.

> [!NOTE]
> Only reads rely on clock rate for the 500 ms lease — never commits. If a machine's clock drifts badly, a transaction
> can read a slightly older snapshot, as if sent earlier, but every shard still appears at one consistent instant, and
> commit-time checks (`SERIALIZABLE` read sets, or modified rows under other levels) catch anything that changed since.

### Follower hints for open-transaction updates

Followers can trail the leader, so clients never read query results from them. However, an `UPDATE` by primary key in
an open transaction only needs to know whether the row exists, because the shard recomputes the new values at commit
time. So the node checks its local follower (`Front::look_behind` in `src/replica/front.rs`) if that copy already has
every change made to the row by this node's clients (`src/recent.rs`). If the row is missing, fails a `CHECK`, has
extra conditions, or uses `RETURNING`, it asks the leader instead. If another client deletes the row meanwhile, the
commit fails with `40001`. Before a later statement could inspect the row, the leader is consulted and the change is
replayed against its answer (`src/sql/session/guesses.rs`).

## Cross-shard transactions and conflict handling

If a transaction touches rows on several shards, one of them coordinates it. Any participant can coordinate, so the node
picks one that it leads itself (`Places::coordinator` in `src/actor.rs`) to save a network round trip. If another
transaction is already touching one of its rows, it hands the transaction over to the shard of the first row, which
coordinates all transactions touching that path for the next 5 seconds (`CROWDED` in `src/actor.rs`) so clients on
different nodes take turns cleanly.

1. The coordinator checks its part, logs `Staged`, and sends `Prepare` to every other participant in parallel.
2. Each participant checks its part, logs `Held`, and votes yes — or logs nothing and votes no.
3. Once `Staged` and every participant's `Held` are on disk, **the transaction is final** and the client gets its
   answer. No extra commit record is required for durability; its posting time is one nanosecond past the latest hold.
4. The coordinator logs `Posted` (or `Released` if aborted) and notifies participants with `Resolve`. If the
   coordinator restarts before deciding, it queries participants and logs `Refused` on any participant that lacks a hold.

> [!IMPORTANT]
> A `COMMIT` waits for only one replicated round trip (plus a brief hop if the coordinator is led by another node).
> If two transactions contend across shards and bounce each other back, a coordinator backs off after `MAX_TRIES = 8`
> retries (`src/shard.rs`) so competing work can finish.

A read sees every transaction confirmed before it was sent. A `SELECT` across all shards captures them at one instant
and excludes writes that begin while it runs — without requiring synchronized shard clocks (`src/shard.rs`).

An `UPDATE` or `DELETE` first reads its rows along with the posting time of each, and the shards verify at commit time
that those rows have not changed. If an `UPDATE` names complete primary keys and nobody reads the rows before `COMMIT`,
it skips the pre-read and checks existence at commit time instead (re-running with a read if needed). For recently
started `SELECT`s, each shard keeps replaced rows in memory (`src/old_rows.rs`).

## Log, LSM store, and SQL execution

The append-only log is the single source of truth. Each shard pairs it with a derived log-structured merge (LSM) tree:
new entries collect in memory, flush to immutable sorted `.run` files, and merge into larger files in small background
steps (`Store::work`). Opening a database replays only the tail of each log past the store's `MANIFEST` checkpoint; if
a store is lost, it is rebuilt entirely from the log.

All shards on a node share a single clock-FIFO block cache capped at an eighth of available memory (minimum 16 MiB,
defaulting to 128 MiB if memory limits cannot be read, `src/store/cache.rs`).

A SQL connection buffers its transaction's writes until `COMMIT` and sends them all at once, so shards never wait for a
thinking client. For a `SELECT`, each shard filters, aggregates, and sorts its own rows, and the receiving node merges
the partial results. Covering indexes satisfy queries without reading row entries. Long scans yield between short
steps (`MAX_READING_TIME = 2 ms` in `src/actor.rs`) so commits stay responsive while keeping a single snapshot time.
Joins execute on the node that received the query; when predicates fix the sharding columns, only that shard is asked.

::: details Source module map
| File | Contents |
| --- | --- |
| `src/connection.rs` | SQL for Rust programs |
| `src/question.rs` | What can be asked of a shard, with the type of each answer |
| `src/ledger.rs` | The shards of a node, and the files on disk |
| `src/actor.rs` | Mailboxes, threads, and looks at a shard without a message |
| `src/actor/combine.rs` | One commit for the transactions of several clients |
| `src/actor/later.rs` | Small changes go before large ones that came earlier |
| `src/cluster/` | The connections to other nodes, and the files that describe a cluster, described in [docs/network-format.md](network-format.md) |
| `src/shard.rs`, `src/shard/` | One shard's rules and the cross-shard protocol, without threads or files |
| `src/state.rs` | What a shard knows: undecided transactions in memory, the rest in its store |
| `src/indexes.rs` | What is in an index. Each shard makes those of its own rows |
| `src/backup.rs` | Backups and restoring them, described in [docs/backup-format.md](backup-format.md) |
| `src/store/`, `src/entry.rs` | The store and what is in it, described in [docs/store-format.md](store-format.md) |
| `src/log.rs`, `src/record.rs` | The log, described in [docs/log-format.md](log-format.md) |
| `src/together.rs`, `src/journal.rs` | Transactions across shards that one thread has to itself, and the file that it syncs instead of their logs |
| `src/replica/` | One of several copies of a shard, which agree through Raft. `src/actor/copy.rs` runs it on a node |
| `src/types.rs`, `src/numbers.rs` | What all of these share. A time, a position in the log or the number of a table is a type of its own, so that the compiler notices when they are mixed up |
| `src/sql/` | SQL: `plan.rs`, `plan/` and `bind.rs` resolve names and types, `session.rs` runs statements, and `templates.rs` keeps the plans of those that differ only in their values |
| `src/server.rs`, `src/main.rs` | The Postgres protocol and the server program |
| `src/sim.rs`, `src/sim/` | Crash tests on a simulated disk, and on a bad network |
:::
