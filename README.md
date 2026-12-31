<p align="center"><img src="docs/images/symbol.svg" alt="The symbol of Poneglyph, a stone cube with carved faces" width="140"></p>

# Poneglyph

[![Documentation](https://img.shields.io/badge/docs-vsslog.dev-blue)](https://vsslog.dev/poneglyph/)
[![CI status](https://github.com/vss-island/poneglyph/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/vss-island/poneglyph/actions/workflows/ci.yml?query=branch%3Amain)
[![Language: Rust](https://img.shields.io/badge/language-Rust-b7410e?logo=rust&logoColor=white)](https://www.rust-lang.org)
[![License](https://img.shields.io/github/license/vss-island/poneglyph)](https://github.com/vss-island/poneglyph/blob/main/LICENSE)

A SQL database written in Rust, which speaks the protocol of Postgres and can shard across machines. It is a
general one, whose tables are all your own, and it is made to be good at ledgers: transactions across shards that
never happen in part, sums that every reader sees as of one instant, and an append-only log of everything.

**Status:** it runs on one or several machines, as a server for Postgres clients or as an embedded Rust
library. There are backups, copies of the shards on other machines, passwords and TLS. But the on-disk format may still
change, so don't keep real money in it.

**[Read the documentation](https://vss-island.github.io/poneglyph/)**, or the same pages [in this repository](docs/SUMMARY.md).

## Start it

```sh
cargo run --release -- /tmp/ledger
psql -h 127.0.0.1
```

A ledger can be three tables:

```sql
CREATE TABLE accounts (
    id uuid PRIMARY KEY, name text NOT NULL, balance bigint NOT NULL DEFAULT 0 CHECK (balance >= 0)
);
CREATE TABLE payments (id uuid PRIMARY KEY, effective_at timestamptz NOT NULL, note text);
CREATE TABLE entries (
    account uuid, effective_at timestamptz, payment uuid, amount bigint NOT NULL,
    PRIMARY KEY (account, effective_at, payment)
);

INSERT INTO accounts VALUES
    ('0194d3c0-0000-7000-8000-00000000000a', 'the shop', 0),
    ('0194d3c0-0000-7000-8000-00000000000b', 'Alice', 2500);
-- What Alice starts with is an entry too.
INSERT INTO entries VALUES
    ('0194d3c0-0000-7000-8000-00000000000b', now(), '0194d3c0-0000-7000-8000-0000000000fe', 2500);
```

A payment changes both balances and has an entry on each side, all in one transaction:

```sql
BEGIN;
INSERT INTO payments VALUES ('0194d3c0-0000-7000-8000-0000000000ff', now(), 'coffee');
UPDATE accounts SET balance = balance - 950 WHERE id = '0194d3c0-0000-7000-8000-00000000000b';
UPDATE accounts SET balance = balance + 950 WHERE id = '0194d3c0-0000-7000-8000-00000000000a';
INSERT INTO entries VALUES
    ('0194d3c0-0000-7000-8000-00000000000b', now(), '0194d3c0-0000-7000-8000-0000000000ff', -950),
    ('0194d3c0-0000-7000-8000-00000000000a', now(), '0194d3c0-0000-7000-8000-0000000000ff', 950);
COMMIT;
```

- **If the first `UPDATE` fails with 23514, Alice has too little.** Then send `ROLLBACK`. The `CHECK` also holds at
  the `COMMIT`, because it is made there again. A `SELECT` before the payment doesn't give you that. For a limit
  that only some payments have, add it to the `UPDATE`, such as `AND balance >= 950`, and look whether it has changed a row.
- **If `COMMIT` fails with 40001,** another payment has just spent Alice's money. Send the whole transaction again,
  and the `UPDATE` will tell you. Payments that only meet at the same account don't fail.
- **The id of the payment comes from your application.** After a lost connection, look for it in `payments` to
  know whether the payment was made. If you send it all again anyway, it can't be made twice, because `COMMIT` fails
  with 23505. Or the `UPDATE` fails with 23514, if the first attempt has left too little for a second one.
- **`effective_at` can be in the past.** It is a column like any other, and a balance at some date is the sum of the
  entries up to then.

[Your first ledger](docs/start/first-ledger.md) goes through this step by step.

## Documentation

| | |
| --- | --- |
| Start | [Install](docs/start/install.md), [your first ledger](docs/start/first-ledger.md), [connect your application](docs/start/connect.md) |
| Guides | [Design your tables](docs/guides/design-tables.md), [transactions and retries](docs/guides/transactions.md), [ledger template](docs/guides/ledger-template.md), [ledger recipes](docs/guides/ledger-recipes.md), [change tables in use](docs/guides/change-tables.md) |
| SQL | [What is supported](docs/sql/support.md), [types](docs/sql/types.md), [functions](docs/sql/functions.md), [queries](docs/sql/queries.md), [changes](docs/sql/changes.md), [constraints](docs/sql/constraints.md), [indexes](docs/sql/indexes.md), [errors](docs/sql/errors.md), [limits](docs/sql/limits.md) |
| Run it | [Command line](docs/run/command-line.md), [passwords and encryption](docs/run/passwords.md), [several machines](docs/run/cluster.md), [backups](docs/run/backups.md), [when something goes wrong](docs/run/troubleshooting.md) |
| In Rust | [The library](docs/rust.md) |
| Internals | [What it guarantees](docs/index.md#what-it-guarantees), [how it works](docs/how-it-works.md), [comparison with Postgres](docs/benchmarks.md), [SQLite-inspired testing](docs/testing.md), and the formats of the [log](docs/log-format.md), the [store](docs/store-format.md), the [network](docs/network-format.md) and [backups](docs/backup-format.md) |

## SQLite-inspired testing

The tests are inspired by [those of SQLite](https://www.sqlite.org/testing.html): the same code runs again and again with other
inputs, in other setups and with things going wrong, such as power cuts, failing disks, damaged files and lost messages. Nearly
10,000 SQL statements have to give the answers of a real Postgres. [How Poneglyph is tested](docs/testing.md) has the details.

## Work on it

`cargo test` runs most tests, `tests/long.sh` runs those that take long, and [docs/testing.md](docs/testing.md) describes
all of them. Whoever changes what users see also changes the pages in `docs/`. Their SQL examples are tests too:
`cargo test --test docs` runs them and compares the answers.

[Kozuki](https://github.com/vss-island/kozuki) makes a website of the documentation: `kozuki build` writes it to `target/docs`,
and `kozuki check` only looks for broken links. Every change on `main` publishes it at
<https://vss-island.github.io/poneglyph/>.
