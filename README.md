# Poneglyph

A database for ledgers, written in Rust. The goal is a SQL-compatible database that is optimized for
moving money between accounts and can shard across machines.

**Status:** it runs on one machine, as a server for Postgres clients or as an embedded Rust library.
There are no passwords, no encryption and no replication yet, and the on-disk format may still
change. Don't keep real money in it.

## Start it

```sh
cargo run --release -- /tmp/ledger
psql -h 127.0.0.1
```

Two tables are always there: `accounts` and `transfers`.

```sql
INSERT INTO accounts (id, ledger, balance_limit) VALUES
    ('0194d3c0-0000-7000-8000-00000000000a', 978, 'none'),                   -- the bank
    ('0194d3c0-0000-7000-8000-00000000000b', 978, 'debits_within_credits');  -- Alice

INSERT INTO transfers (id, debit_account, credit_account, amount) VALUES
    (uuidv7(), '0194d3c0-0000-7000-8000-00000000000a', '0194d3c0-0000-7000-8000-00000000000b', 2500);

SELECT id, balance FROM accounts ORDER BY balance;
```

Your own tables can change in the same transaction as the money:

```sql
CREATE TABLE orders (id uuid PRIMARY KEY DEFAULT uuidv7(), transfer uuid NOT NULL, note text);

BEGIN;
INSERT INTO transfers VALUES
    ('0194d3c0-0000-7000-8000-0000000000ff', '0194d3c0-0000-7000-8000-00000000000b',
     '0194d3c0-0000-7000-8000-00000000000a', 950);
INSERT INTO orders (transfer, note) VALUES ('0194d3c0-0000-7000-8000-0000000000ff', 'coffee');
COMMIT;
```

## What the core guarantees

- **Debits equal credits.** A transfer changes both of its accounts or neither, even if they are on
  different shards and the machine loses power halfway.
- **Transactions are whole.** One can open accounts and post many transfers, on any shards. All of it
  happens at the same moment or none of it does.
- **Retries are safe.** Each transfer has an id that you choose, ideally a UUIDv7. It belongs to that
  transfer in the whole database. Sending it again never posts it twice, and returns the original
  posting time.
- **An answer is final.** `Ok` means that the transfer is synced to disk.
- **History can't be edited.** The log is append-only and there is no call to change or delete a
  transfer. You correct a mistake with a new transfer. Damaged history is refused when it is opened.
- **Limits hold.** An account can be barred from spending more than it has received.

## SQL

| | |
| --- | --- |
| Statements | `CREATE TABLE`, `INSERT` with `RETURNING` and `ON CONFLICT DO NOTHING`, `SELECT` from one table with `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY` and `LIMIT`, `BEGIN`, `COMMIT`, `ROLLBACK` |
| Types | `boolean`, `smallint`, `integer`, `bigint`, `numeric`, `text`, `varchar`, `uuid`, `timestamptz` |
| Functions | `count`, `sum`, `avg`, `min`, `max`, `uuidv7`, `uuidv7_beside`, `gen_random_uuid`, `now`, `coalesce`, `abs`, `lower`, `upper`, `length` |

`accounts` has `id`, `ledger` (accounts can only trade within the same one, normally a currency) and
`balance_limit`, which is `none`, `debits_within_credits` or `credits_within_debits`. The database
adds `balance` (credits minus debits), `debits_posted`, `credits_posted`, `debits_pending`,
`credits_pending` and `opened_at`. `transfers` has `id`, `debit_account`, `credit_account`, `amount`
and `posted_at`. Amounts are whole numbers in the smallest unit, such as cents.

- **Make the id of a transfer in your application**, and use `ON CONFLICT DO NOTHING`. Then you can
  send it again after a lost connection and it posts once. If the id belongs to a different transfer,
  you get an error anyway.
- **Writes reach the ledger at `COMMIT`.** So an overdrawn account, a missing account or a duplicate
  key inside `BEGIN` shows up as an error of `COMMIT`. `ON CONFLICT DO NOTHING` counts its rows before
  it knows which ones will be skipped.
- **A transaction can't read a table that it has written to**, and can't use a table that it has
  created. Both are errors.
- `UPDATE`, `DELETE` and `TRUNCATE` are refused. For accounts and transfers that is for good.
- Anything else that isn't supported is an error too, and never ignored.

`uuidv7_beside(id)` makes an id on the same shard as another one. A row whose primary key is one
`uuid` is stored by the same rule, so an order can live beside its account.

## Rust

```rust
use poneglyph::{
    Account, AccountId, BalanceLimit, Ledger, LedgerCode, Transaction, Transfer, TransferId,
};

# let dir = tempfile::tempdir()?;
# let path = dir.path();
let ledger = Ledger::create(path, 16)?;

// The id decides the shard. A new UUIDv7 lands on a random one.
let bank = AccountId::now_v7();
let alice = AccountId::now_v7();
for (id, limit) in [(bank, BalanceLimit::None), (alice, BalanceLimit::DebitsWithinCredits)] {
    ledger.open_account(Account { id, ledger: LedgerCode(978), limit })?;
}

let deposit = Transfer { id: TransferId::now_v7(), debit: bank, credit: alice, amount: 25_00 };
let receipt = ledger.transfer(deposit)?;
assert!(!receipt.duplicate);
assert!(ledger.transfer(deposit)?.duplicate);

// Opens a shop's account and pays it, or does neither.
let shop = AccountId::now_v7();
let mut purchase = Transaction::new();
purchase
    .open_account(Account { id: shop, ledger: LedgerCode(978), limit: BalanceLimit::None })
    .transfer(Transfer { id: TransferId::now_v7(), debit: alice, credit: shop, amount: 9_50 });
ledger.commit(purchase)?;
assert_eq!(ledger.account(shop)?.unwrap().credits_posted, 9_50);
# Ok::<(), Box<dyn std::error::Error>>(())
```

## How it works

Each shard is an actor. It owns its accounts, its balances and its own log, and handles one message
at a time, so there are no locks. Messages that arrive while the disk is syncing are handled
together with the next sync. A transaction involves the shards of its accounts, and the shard that
each transfer id belongs to, which keeps that id unique. If that is more than one shard, they send
each other messages, and each holds its part until one of them logs the decision. `src/shard.rs`
describes that protocol.

A read sees every transaction that was confirmed before the read was sent.

A SQL connection keeps the writes of its transaction until `COMMIT` and then sends them all at once,
so nobody waits for a client that is thinking. For a `SELECT`, each shard filters, sums and sorts its
own rows, and the results are merged. A condition such as `id = …` or `debit_account = …` asks only
the shard that has the answer.

| File | Contents |
| --- | --- |
| `src/ledger.rs` | The public API and the files on disk |
| `src/actor.rs` | Mailboxes and threads |
| `src/shard.rs` | One shard's rules and the cross-shard protocol, without threads or files |
| `src/state.rs` | Balances, holds and posted transfers in memory |
| `src/log.rs`, `src/record.rs` | The log, described in [docs/log-format.md](docs/log-format.md) |
| `src/sql/` | SQL: `plan.rs` and `bind.rs` resolve names and types, `session.rs` runs statements |
| `src/server.rs`, `src/main.rs` | The Postgres protocol and the server program |
| `src/sim.rs` | Crash tests on a simulated disk |

## Current limits

- All rows, accounts and transfers are kept in memory, and opening a database reads its whole log.
- The server only listens on addresses of its own machine, because there are no passwords yet.
- Joins, subqueries, indexes, savepoints and `REPEATABLE READ` don't exist yet. Neither do the system
  tables of Postgres, so `\d` in psql and tools such as SQLAlchemy don't work.
  `information_schema.tables` and `information_schema.columns` do.
- A search without `id = …` or an account in its condition looks at every row, and the shard does
  nothing else meanwhile. The whole result is built in memory.
- Text is sorted by its bytes.
- Several statements in one message are one transaction, as in Postgres, except that a
  `CREATE TABLE` at the start takes effect at once. Statements that a driver sends in a pipeline
  without `BEGIN` commit one by one.
- A transaction within one shard is faster, but new ids land on random shards. Use
  `AccountId::beside` to put accounts that often trade together on the same one, and
  `TransferId::beside` to put a transfer's id on the shard of its account.
- The number of shards is fixed when a ledger is created.
- A transaction across shards needs three disk syncs, one after another, before the caller gets its
  answer. Within a shard it needs one.
- A transaction can write 768 KiB, which is about 12,000 transfers.
- Reads on different shards don't look at the same instant, so sums over many accounts are only exact
  while nothing is being posted.
- A transfer can be refused for lack of money that another client has already seen arrive, if the
  account's shard hasn't heard of it yet. Sending it again is safe. Inside one process, the client
  that sent the money never sees this, because the shards hear before it gets its answer.
- If a shard's disk fails, that shard stops until the ledger is reopened. The others carry on.
- If the last frame of a log is damaged, it looks the same as a write that a crash cut short, so it
  is dropped. Keeping copies on other machines is the planned answer.

## Tests

`cargo test` runs everything. The simulation in `src/sim.rs` stops the shards inside random disk
operations and then loses or damages whatever was not synced. `tests/kill.rs` kills a real process
with `SIGKILL` over and over. Both compare every balance with the transfers that were sent.
`tests/sql.rs` uses the server through an ordinary Postgres driver.
