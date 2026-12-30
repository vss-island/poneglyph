<div class="hero">
<img src="images/symbol.svg" alt="" width="168" height="168">
<div>

# Poneglyph

A SQL database written in Rust. It speaks the protocol of Postgres, spreads its tables over several machines, and is made
to be good at ledgers.

<p class="actions"><a class="primary" href="start/first-ledger.html">Build your first ledger</a> <a href="sql/support.html">See what SQL works</a></p>

</div>
</div>

```sh
git clone https://github.com/vss-island/poneglyph && cd poneglyph
cargo run --release -- /tmp/ledger     # serves the database in this folder
psql -h 127.0.0.1                      # in another terminal
```

> **Status:** it runs on one or several machines, with backups and with copies of the data on other machines. But the
> format on disk may still change, so don't keep real money in it.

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

| You want to | Read |
| --- | --- |
| Try it for ten minutes | [Install and start](start/install.md), then [Your first ledger](start/first-ledger.md) |
| Use it from Python, Node.js, Go, Java or Rust | [Connect your application](start/connect.md) |
| Know whether your SQL will run | [What is supported](sql/support.md) |
| Choose primary keys and indexes that stay fast | [Design your tables](guides/design-tables.md) |
| Handle an error code | [Error codes](sql/errors.md) |
| Survive the loss of a machine | [Several machines](run/cluster.md) |
| Undo a mistake from this morning | [Backups](run/backups.md) |
| Know why you could trust it | [SQLite-inspired testing](testing.md) |
| Know how fast it is | [Comparison with Postgres](benchmarks.md) |

## When to use something else

- **You need every feature of Postgres.** There are no triggers or stored functions.
  What isn't supported is always an error and never ignored.
- **You have few clients on one machine.** With a single client, Postgres makes 1.1 to 1.5 times as many payments per second. With 32
  clients, Poneglyph makes about 20% more if all payments stay on one shard, and up to 20% fewer if all go across shards. With
  128 clients it makes 5% to 45% more. If most payments change the same few accounts, it makes 2 to 7 times as many with 32
  clients or more. Clients that send each statement of a payment on its own make 15% to 30% fewer than with Postgres.
  For batches of 100 payments, Postgres is 35% to 50% faster with up to 32 clients, and about as fast with 128.
- **You read much more than you write.** Postgres finds rows by an index about 1.4 times as fast with one client, and up to three times
  with 32. By the primary key it is up to 25% faster with few clients, and almost twice as fast with 32. A
  query that reads a whole table takes about as long in both if it is alone, but Poneglyph needs all CPUs for that.

  [All numbers](benchmarks.md) are from one machine with 4 CPUs, and repeated runs differed by up to about 30%. You can measure the payments on yours with `cargo bench`.
- **Some users may do less than others.** There are users and passwords, but no `GRANT`: everybody who can connect can do everything.
