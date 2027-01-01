# Poneglyph

A SQL database written in Rust. It speaks the protocol of Postgres, spreads its tables over several machines, and is made
to be good at ledgers.

```sh
git clone https://github.com/vss-island/poneglyph && cd poneglyph
cargo run --release -- /tmp/ledger     # serves the database in this folder
psql -h 127.0.0.1                      # in another terminal
```

> [!WARNING]
> **Status:** it runs on one or several machines, with backups and with copies of the data on other machines. But the
> format on disk may still change, so don't keep real money in it.

![Poneglyph at a glance: Postgres-protocol clients connect to any node, which routes SQL to actor-based shards backed by LSM stores, append-only logs, Raft copies, and online backups](diagrams/how-it-works.excalidraw)

## What it guarantees

- **Transactions are whole.** One can change many rows of several tables, on any shards. All of it happens at the
  same moment or none of it does, even if the machine loses power halfway.
- **An answer is final.** Once `COMMIT` has succeeded, everything is synced to disk.
- **A `SELECT` sees one instant,** on all shards and in all of its tables. It sees every transaction
  that was confirmed before it was sent. So if payments only move money, the sum of all balances never changes, no
  matter how many payments are being made.
- **Changes don't get lost.** If two transactions change the same row, the second one changes what the first
  one has made of it, or fails.
- **A primary key is there once** in the whole database, so a request with an id of its own can't
  happen twice.
- **Damaged data is refused, never used.** If there are other copies, it is replaced by theirs.

[Transactions and retries](guides/transactions.md) says what your application has to do for its part.

## SQLite-inspired testing

The tests are inspired by [those of SQLite](https://www.sqlite.org/testing.html): the same code runs again and again with other inputs,
in other setups and with things going wrong. Simulated machines lose power in the middle of a write, disks fail and networks lose
messages. Nearly 10,000 SQL statements have to give the answers of a real Postgres. [How Poneglyph is tested](testing.md) has the
details, and says what is still missing.

## Find your way

::: cards
- [Install and start](start/install.md) Try it for ten minutes, then build [Your first ledger](start/first-ledger.md).
- [Connect your application](start/connect.md) Use Poneglyph from Python, Node.js, Go, Java, or Rust.
- [What is supported](sql/support.md) See whether your SQL runs and which Postgres features differ.
- [Design your tables](guides/design-tables.md) Choose primary keys, shard placement, and indexes that stay fast.
- [Transactions and retries](guides/transactions.md) Learn the retry loop, isolation levels, and idempotency pattern.
- [Error codes](sql/errors.md) Look up SQLSTATE codes and how applications should handle each.
- [Several machines](run/cluster.md) Survive node loss with Raft copies across 3 or 5 machines.
- [Backups](run/backups.md) Take live incremental backups and restore to an earlier instant.
- [How it works](how-it-works.md) Dive into shard actors, the LSM store, WAL format, Raft, and testing.
:::

## When to use something else

- **You need every feature of Postgres.** There are no triggers or stored functions.
  What isn't supported is always an error and never ignored.
- **You have few clients.** Poneglyph is made for many. If they are on other CPUs than the server, both are about as fast with up to 8
  clients. With 32, Poneglyph does 10% to 40% more, and with 90 almost twice as many payments and searches by the primary key. If
  clients and server share all CPUs of one machine, Postgres makes up to 1.3 times as many payments with one client, and up to 1.7
  times as many with 8 to 16 that send each statement on its own.
  Batches of 100 payments are 1.3 times as fast in Postgres with one client, and 1.1 times with 32.
- **You mostly read, and clients and server share all CPUs.** Then Postgres finds rows by an index about 1.2 times as fast with one
  client, and 1.6 to 2.5 times with 4 to 32. By the primary key it is 5% to 35% faster. A
  query that reads a whole table takes about as long in both if it is alone, but Poneglyph needs all CPUs for that.

  [All numbers](benchmarks.md) are from one machine with 4 CPUs, and repeated runs differed by up to about 30%. You can measure the payments on yours with `cargo bench`.
