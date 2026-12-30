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

> **Status:** it runs on one or several machines, with backups and with copies of the data on other machines. But there are
> no passwords yet, and the format on disk may still change. Don't keep real money in it.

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

- **You need every feature of Postgres.** There are no views, triggers, stored functions, `jsonb` or floating
  point numbers. What isn't supported is always an error and never ignored.
- **You have few clients, or large batches, on one machine.** With many clients, Poneglyph makes about as many payments per second as
  Postgres, and several times as many if most of them change the same few accounts. But with a single client Postgres makes two to four
  times as many, about twice as many in batches of 100, and it finds rows by a key or an index
  up to twice as fast. [The numbers](benchmarks.md) are measured with a program that you can run yourself.
- **Your clients are on other machines.** The server only accepts connections from its own machine until there are passwords.
