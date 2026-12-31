# How it works

Each shard is an actor. It owns its rows and its own log, and handles one message at a time, so nobody else
changes them. Messages that arrive while the disk is syncing are handled together with the next sync. If a
transaction writes to more than one shard, they send each other messages, and each holds its part until one
of them logs the decision. `src/shard.rs` describes that protocol. If all of these shards are on one node and rest, the thread of the client
does all of their steps itself, and syncs one [journal](log-format.md#the-journal) instead of each log (`src/together.rs`).
If nothing is in the way, there is only one step: each shard logs its part as made, at the same time. While many
transactions go across shards, one thread does that for several clients with one sync (`src/actor/combine.rs`).

A `SELECT` doesn't need a message if all of its shards are on the same node and rest. Then the thread that runs it looks
at them itself, at all of them at the same moment. Each shard has a lock for that, and holds it alone while it changes something.
It never waits for more than a short look. If a shard is busy, or holds something that the `SELECT` would
have to wait for, it gets a message after a few tries. When a question of another node arrives, the thread that receives it tries the same
first.

If a shard has several copies, the one that leads must be sure that no other one has taken over, or a read could be too old. For half a
second after most of the copies have confirmed something, none of them elects another leader, so reads need nothing from them. After that,
the next read asks them. This is only right if the clocks of the machines go at about the same speed, whatever time they show. Only
reads count on it, never a commit. If the clocks are
wrong, what a transaction writes can come from a read that was too old, as if it had been sent a bit earlier. But such a read still
sees all shards at one instant, and nothing can be confirmed before that any more. So the checks at the commit find what has changed since:
with `SERIALIZABLE`, everything that the transaction has read, and otherwise the rows that it changes.

While that half second lasts, any thread of the node can look at the leading copy, as at a shard without copies. If a batch still
waits for the other copies, it sees what was there before the batch (`src/replica/front.rs`).

The copies that don't lead can be a bit behind, so nothing that a client gets to see comes from them. But an `UPDATE` by key in an open
transaction only has to know whether its row is there, because the shard works out the new values at the commit, from the row that is
there then. So it asks the copy on its own node, if that has all changes of the row that clients of this node have made
(`src/recent.rs`). If the row is missing there or a value doesn't meet a `CHECK`, or if the statement has other conditions or returns
something, it asks the leader. And if somebody else has just deleted the row, the commit is refused with `40001`.
Before a later statement of the transaction could look at the row, the leader is asked after all, and the change is made again with what
it says (`src/sql/session/guesses.rs`). So clients of different nodes that take turns don't disturb each other.

If a transaction has rows on several shards, one of these shards coordinates it. That can be any of them, so a node takes one that it leads
itself, if there is one (`Places::coordinator` in `src/actor.rs`). It saves a way to another node and back.
If somebody else is changing one of its rows at that moment, it hands the transaction over to the shard of the first row, which then coordinates
all transactions for the next five seconds. So clients of several nodes that change the same rows in the same order take turns.

All of these shards log what they are about to change at the same time. Once all have, the transaction is final and the client gets its answer.
So with copies, a `COMMIT` waits only once until other nodes have the data, or a bit more than that if a shard is led by another node. If
the coordinating shard fails before it has noted the outcome, it asks the others what they have. See `src/shard.rs`.

A read sees every transaction that was confirmed before the read was sent. A `SELECT` that looks at every
shard sees all of them at the same instant, and leaves out what is written while it runs. The clocks of the shards
don't have to agree for that, and `src/shard.rs` describes how it works.

An `UPDATE` or `DELETE` first reads its rows, with the time at which each was written. The shards check
at the commit that these are still the rows that are there. If the condition of an `UPDATE` names the complete
keys, and nobody looks at the rows before the commit, they aren't read first. The answer then says that all of them were there, and the commit
checks that. If it wasn't so, the statement runs again and reads them. For a `SELECT` that has just begun, a shard
keeps the rows that were replaced last in memory (`src/old_rows.rs`).

The log is the truth, and each shard also has a store, which is a small log-structured merge tree.
New rows collect in memory, go to disk as sorted files when there are enough, and are merged into bigger files
bit by bit. Opening a database replays only the end of each log. `src/store/mod.rs` describes how that
survives crashes.
If a store is lost, it is made again from the log. The blocks of these files that were read last stay in memory. All shards
of a node together use up to an eighth of the memory for that (`src/store/cache.rs`).

A SQL connection keeps the writes of its transaction until `COMMIT` and then sends them all at once,
so nobody waits for a client that is thinking. For a `SELECT`, each shard filters, sums and sorts its
own rows, and the results are merged. If an index has all columns that a `SELECT` of the present needs,
the rows aren't read. If a `SELECT` takes long, the shard does it in short steps and goes on
with other work in between, but the result is still as of one time. The tables of a join are put together
on the node that got the query. If the conditions name the columns that decide the shard, only that shard is asked.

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
