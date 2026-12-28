# Poneglyph

A database for ledgers, written in Rust. The goal is a SQL-compatible database that is optimized for
moving money between accounts and can shard across machines.

**Status:** it runs on one or several machines, as a server for Postgres clients or as an embedded Rust
library. There are backups and copies of the shards on other machines, but no passwords yet, and the on-disk format may
still change. Don't keep real money in it.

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

## Several machines

The shards of one database can be on several machines, which are called nodes. Each node has its own
shards and can answer every query.

```sh
poneglyph --new-cluster cluster.txt --nodes db1:5433,db2:5433,db3:5433 --shards 24 --copies 3
```

With `--copies 3`, every shard is on three nodes, and any one of them can be lost without losing a confirmed
payment. Without it, each shard is only on one.

Copy that file to every machine, and start each node there with its own number:

```sh
poneglyph --cluster cluster.txt --node 1 --create /var/lib/poneglyph   # on db1, the first time
poneglyph --cluster cluster.txt --node 1 /var/lib/poneglyph            # on db1, from then on
```

Shards without copies can move while the database runs, for example to a machine that was added:

```sh
poneglyph --cluster cluster.txt --show-shards
poneglyph --cluster cluster.txt --move-shard 5 --to 3
```

To add a machine, add a line such as `node 4 db4:5433` to the file on every machine, restart the nodes one
after another, and start the new one with `--create`. It has no shards until you move some there.

- **Keep the file secret.** It has the private key that protects the connections between the nodes.
  Whoever has it can read and change everything. Clients still connect without passwords, so each node
  accepts them only from its own machine.
- **Without `--create`, a node never starts empty.** If its disk wasn't mounted, that would look like a
  new node, and its money would seem to be gone.
- **Never run a node twice.** The other nodes remember the newest start of each node, and refuse older
  copies and nodes that were created a second time. Those then stop, and can't be started again. But a copy that can't reach any
  other node doesn't find out, and still answers clients on its own machine.
- **Let only the nodes reach the port for nodes,** for example with a firewall. Strangers can't read or
  change anything there, but they can keep nodes from connecting again.
- **Moving a shard** copies it while it is in use, and stops it only for the last part. That is about a
  MiB, or more if new data arrives faster than it can be copied. Transactions that it is working on at
  that moment may be reported with an unknown outcome. If a machine fails before the shard has stopped,
  the shard stays where it was, and you have to ask for the move again. After that, the move goes on by
  itself when both machines are back.
- **Copies** (`--copies 3` or `5`) agree through Raft. One of them leads and does the work, and a
  transaction is confirmed once more than half of them have it on disk. If the leader is lost, another copy
  takes over, usually within two seconds, and has everything that was confirmed. A node that comes back catches
  up by itself. While half of the copies or more can't be reached, the shard doesn't answer at all.
- **A lost node can't be replaced yet.** The others go on without it, but with three copies they stop if
  a second one is lost before that. Nor can copies move to other nodes or be added to an existing
  database, except by restoring a backup into a new one with `--copies 3`.
- **Without copies,** the shards of a node are away while it is. Transactions and queries on
  other shards carry on, but a query over all shards fails.
- **When a node is lost**, with or without copies, a transaction that was running may be
  reported with an unknown outcome (`08007`). Send it again with the same ids. If it had an `UPDATE` or
  `DELETE`, look first whether it was made, because those would do their work a second time. A transfer
  or a row with an id of its own in the same transaction tells you.
- **The clocks of the machines** must not differ by more than ten seconds, or the nodes won't talk to
  each other. Use NTP.
- **The list of tables** is on shard 0, so a node waits until it can reach that shard when it starts.

## Backups

`BACKUP TO` copies the whole database into a folder of the server, while it is in use:

```sh
psql -h 127.0.0.1 -c "BACKUP TO '/backups/ledger'"
```

It has everything that was confirmed before, on all shards and nodes, and no transaction only in part. The
same statement again brings the backup up to date and copies only what is new. If that fails, the backup from
before is still good. So run it as often as you like, for example with cron.

Restoring makes a new database, with as many shards as before:

```sh
poneglyph --restore /backups/ledger /var/lib/new
poneglyph --restore /backups/ledger --until '2026-12-28 13:30:00+00' /var/lib/before-the-mistake
```

The second one leaves out everything after that time, which can be any time up to that of the backup. The
answer of `BACKUP` has that time. Start the new database as usual afterwards.

A backup of one machine can become a database on several, or the other way round. Make a cluster file from the
backup, copy it to every machine, and restore each node there before it starts:

```sh
poneglyph --restore /backups/ledger --new-cluster new.txt --nodes db4:5433,db5:5433
poneglyph --restore /backups/ledger --cluster new.txt --node 1 /var/lib/poneglyph    # on db4
```

- **Keep it on another disk or machine.** `BACKUP TO` writes to the machine whose node gets the statement.
  Mount a network drive there, or copy the folder elsewhere when the statement is done.
- **Restore it now and then**, to be sure that it works. That checks every byte, except for what comes
  after the time given with `--until`. Bringing a backup up to date doesn't check what is already in the
  folder, so also begin a new folder from time to time.
- **It isn't encrypted**, and only the server's user can read it. Everybody who can connect can make one,
  because there are no passwords yet.
- **It needs all shards.** If one is away for more than 10 seconds, `BACKUP` fails and you have to run it
  again.
- **Stop the old database** before clients use the new one. They are two separate databases from then on.

On one machine with 4 CPUs, a backup of 2 million transfers (496 MiB) took one second, and restoring 3.8
million took 14 seconds. While full backups ran one after another, a third fewer transfers were posted.

## Speed

On one machine with 4 CPUs and 128 clients, it posts two to three times as many transfers per second as
Postgres 16 with the same durability, and about ten times as many if a few accounts are in most transfers.
With a single client Postgres is faster. [docs/benchmarks.md](docs/benchmarks.md) has the numbers, and
`cargo bench` measures them again.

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
  transfer. You correct a mistake with a new transfer. Damaged data is refused, never used.
- **The past is one lookup.** `totals_at` returns what an account had received and spent at any time,
  however long its history is.
- **Limits hold.** An account can be barred from spending more than it has received.

## SQL

| | |
| --- | --- |
| Statements | `CREATE TABLE`, `INSERT` with `RETURNING` and `ON CONFLICT DO NOTHING`, `UPDATE` and `DELETE` with `WHERE` and `RETURNING`, `SELECT` with `JOIN`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY` and `LIMIT`, `BEGIN`, `COMMIT`, `ROLLBACK`, `BACKUP TO` |
| Types | `boolean`, `smallint`, `integer`, `bigint`, `numeric`, `text`, `varchar`, `uuid`, `timestamptz` |
| Functions | `count`, `sum`, `avg`, `min`, `max`, `uuidv7`, `uuidv7_beside`, `gen_random_uuid`, `now`, `coalesce`, `abs`, `lower`, `upper`, `length` |

The primary key decides how fast a table can be searched:

```sql
CREATE TABLE entries (
    account uuid, effective_at timestamptz, transfer uuid, amount bigint NOT NULL,
    PRIMARY KEY (account, effective_at, transfer)
);
SELECT sum(amount) FROM entries WHERE account = $1 AND effective_at <= '2026-06-30';
SELECT amount FROM entries WHERE account = $1 ORDER BY effective_at DESC LIMIT 1;
```

- **Rows are kept in the order of the primary key**, and those with the same first column are together on one
  shard. So both queries go to one shard. The first reads only the entries that it adds up, and the
  second only one.
- **What helps** are conditions on the first columns of the key: `=` and `IN` on any number of them, and then
  `<`, `<=`, `>`, `>=` or `BETWEEN` on the next one. Other searches look at every row.
- **`PARTITION BY HASH (…)`** after the columns chooses others from the primary key to decide the shard. Use it
  if the first column has few different values, such as a country, because all rows of one country would be on
  the same shard: `CREATE TABLE … (…) PARTITION BY HASH (country, id)`. A search for one country
  then asks all shards, and still reads only the rows of that country. There are no `PARTITION OF` tables.
- Tables from before this order existed keep working, but only a complete key is looked up there. Copy the rows
  into a new table to change that.

`accounts` has `id`, `ledger` (accounts can only trade within the same one, normally a currency) and
`balance_limit`, which is `none`, `debits_within_credits` or `credits_within_debits`. The database
adds `balance` (credits minus debits), `debits_posted`, `credits_posted`, `debits_pending`,
`credits_pending` and `opened_at`. `transfers` has `id`, `debit_account`, `credit_account`, `amount`
and `posted_at`. Amounts are whole numbers in the smallest unit, such as cents.

`accounts_at(time)` is used like a table and has the accounts as they were at that time:

```sql
SELECT id, balance FROM accounts_at('2026-11-30 23:59:59.999999+00') ORDER BY balance;
```

- It counts all transfers with a `posted_at` up to that time. The answer for a time in the past never
  changes, and all balances of a ledger in it add up to zero.
- With `WHERE id = …` it is one lookup, however long the account's history is.
- Accounts that weren't open yet are missing, and so are the columns with pending amounts, because
  those of the past aren't kept.
- A time in the future gives the balances of now. That needs all shards even for one account, because
  their clocks can differ a little.

- **Make the id of a transfer in your application**, and use `ON CONFLICT DO NOTHING`. Then you can
  send it again after a lost connection and it posts once. If the id belongs to a different transfer,
  you get an error anyway.
- **Writes reach the ledger at `COMMIT`.** So an overdrawn account, a missing account or a duplicate
  key inside `BEGIN` shows up as an error of `COMMIT`. `ON CONFLICT DO NOTHING` counts its rows before
  it knows which ones will be skipped.
- **Joins** can be inner, left, right, full or cross joins, with `ON`, `USING` or commas. All tables are
  read as of the same instant. If a join asks for the first columns of a primary key, or for `debit_account`
  or `credit_account`, only the rows with those values are read. So follow ids where you can:
  `orders JOIN transfers ON transfers.id = orders.transfer WHERE orders.id = 7` reads two rows.
- **`UPDATE` and `DELETE` work on your own tables**, and never on `accounts` and `transfers`. Correct a
  mistake there with a transfer in the other direction. `UPDATE … FROM` and `DELETE … USING` don't exist
  yet.
- **A changed row can make `COMMIT` fail.** If somebody else changes a row after your transaction has
  updated or deleted it and before its `COMMIT`, then `COMMIT` fails with the error 40001 and writes
  nothing. Run the whole transaction again. In Postgres the second transaction would have waited
  instead. An `UPDATE` or `DELETE` without `BEGIN` tries again by itself, for up to 10 seconds.
- **A transaction sees its own changes** in ordinary tables, but not in `accounts` and `transfers`.
  Reading those after writing to them is an error. So is reading a table after `ON CONFLICT DO NOTHING`
  in the same transaction, or using a table that the transaction has created.
- Anything else that isn't supported is an error too, and never ignored.

`uuidv7_beside(id)` makes an id on the same shard as another one. A row whose shard is
decided by one `uuid` is stored by the same rule, so an order can live beside its account.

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

// What Alice had after the deposit, before the purchase.
let then = ledger.totals_at(alice, receipt.posted_at)?.unwrap();
assert_eq!((then.credits_posted, then.debits_posted), (25_00, 0));
# Ok::<(), Box<dyn std::error::Error>>(())
```

## How it works

Each shard is an actor. It owns its accounts, its balances and its own log, and handles one message
at a time, so there are no locks. Messages that arrive while the disk is syncing are handled
together with the next sync. A transaction involves the shards of its accounts, and the shard that
each transfer id belongs to, which keeps that id unique. If that is more than one shard, they send
each other messages, and each holds its part until one of them logs the decision. `src/shard.rs`
describes that protocol.

A read sees every transaction that was confirmed before the read was sent. So does a transfer: money
that any client has seen arrive can be spent at once. Money that another payment holds counts as
spent until that payment is decided.

A `SELECT` that looks at every shard sees all of them at the same instant, so `sum(balance)` over all
accounts of a ledger is always zero. It leaves out transfers that are posted while it runs. The clocks
of the shards don't have to agree for that, and `src/shard.rs` describes how it works. Only the pending
amounts are those of the moment at which each shard answers.

An `UPDATE` or `DELETE` first reads its rows, with the time at which each was written. The shards check
at the commit that these are still the rows that are there. For a `SELECT` that has just begun, a shard
keeps the rows that were replaced last in memory (`src/old_rows.rs`).

The log is the truth, and each shard also has a store, which is a small log-structured merge tree.
New transfers, rows and account history collect in memory, go to disk as sorted files when there are
enough, and are merged into bigger files bit by bit. Opening a database loads the accounts from the
stores and replays only the end of each log. `src/store/mod.rs` describes how that survives crashes.
If a store is lost, it is made again from the log.

A SQL connection keeps the writes of its transaction until `COMMIT` and then sends them all at once,
so nobody waits for a client that is thinking. For a `SELECT`, each shard filters, sums and sorts its
own rows, and the results are merged. If that takes long, the shard does it in short steps and goes on
with transfers in between, but the result is still as of one time. The tables of a join are put together
on the node that got the query. A condition such as `id = …` or `debit_account = …` asks only
the shard that has the answer. The transfers of one account come from its history, so a condition on
`posted_at` and `ORDER BY posted_at DESC LIMIT 50` read only what they need.

| File | Contents |
| --- | --- |
| `src/ledger.rs` | The public API and the files on disk |
| `src/actor.rs` | Mailboxes and threads |
| `src/cluster/` | The connections to other nodes, and the files that describe a cluster, described in [docs/network-format.md](docs/network-format.md) |
| `src/shard.rs` | One shard's rules and the cross-shard protocol, without threads or files |
| `src/state.rs` | What a shard knows: balances and holds in memory, the rest in its store |
| `src/backup.rs` | Backups and restoring them, described in [docs/backup-format.md](docs/backup-format.md) |
| `src/store/`, `src/entry.rs` | The store and what is in it, described in [docs/store-format.md](docs/store-format.md) |
| `src/log.rs`, `src/record.rs` | The log, described in [docs/log-format.md](docs/log-format.md) |
| `src/replica/` | One of several copies of a shard, which agree through Raft. `src/actor/copy.rs` runs it on a node |
| `src/sql/` | SQL: `plan.rs` and `bind.rs` resolve names and types, `session.rs` runs statements |
| `src/server.rs`, `src/main.rs` | The Postgres protocol and the server program |
| `src/sim.rs`, `src/sim/` | Crash tests on a simulated disk, and on a bad network |

## Current limits

- All accounts are kept in memory, at roughly 200 bytes each. So is an index of the stores, which
  grows by a few bytes for every transfer.
- The logs are never shortened, so what was deleted from a table is still in them. Together with the
  stores, a database takes up almost three times the size of its logs.
- Opening a database checks only the part of the log that isn't in the store yet. To check all of it,
  move the `shard-…` directories away while the database is stopped, and open it again.
- Each shard needs up to about 20 open files. With very many shards, raise the limit of the process.
- If a shard stops in the middle of a transaction, the later history of the accounts in that
  transaction stays in memory on the other shards until the database is opened again.
- An account's past goes by posting time. There is no way yet to post a transfer with an earlier
  date and get balances by that date.
- The server only accepts clients from its own machine, because there are no passwords yet.
- A node can't be taken out of the cluster file, but all its shards can move away if they have no copies.
  Shards don't move by themselves.
- Which nodes have the copies of a shard is decided when the database is made. A node that starts again
  doesn't get back the shards that it led.
- Subqueries, `NATURAL JOIN`, joins in parentheses, indexes, savepoints and `REPEATABLE READ` don't exist yet. Neither do the system
  tables of Postgres, so `\d` in psql and tools such as SQLAlchemy don't work.
  `information_schema.tables` and `information_schema.columns` do.
- A search without a condition on the first columns of the primary key, or on an account of a transfer, looks
  at every row. It takes turns with
  transfers, and slows them down meanwhile. The whole result is built in memory.
- A join keeps what it needs of its tables in memory. It is refused if that is more than 5 million rows
  from one table, if it has more rows than that, or if it would compare more than a billion pairs. All
  joins that run on a node can use about 1 GiB together, and one that needs more is refused. A join needs
  all nodes, even if its rows are on one.
- Text is sorted by its bytes.
- Several statements in one message are one transaction, as in Postgres, except that a
  `CREATE TABLE` at the start takes effect at once. Statements that a driver sends in a pipeline
  without `BEGIN` commit one by one.
- A transaction within one shard is faster, but new ids land on random shards. Use
  `AccountId::beside` to put accounts that often trade together on the same one, and
  `TransferId::beside` to put a transfer's id on the shard of its account.
- The number of shards is fixed when a ledger is created.
- A transaction across shards needs two disk syncs, one after another, before the caller gets its
  answer. Within a shard it needs one.
- A transaction can write 768 KiB, which is about 12,000 transfers. That goes for `UPDATE` and `DELETE`
  too, which count the whole new row or the key. So change a big table in parts, such as
  `WHERE id BETWEEN 1 AND 10000`.
- If a shard's disk fails, that shard stops until its node is restarted, or another copy takes over. The
  others carry on. If only
  a query can't read something, that query gets an error and the shard carries on.
- If the last frame of a log is damaged, it looks the same as a write that a crash cut short, so it
  is dropped. That goes for a copy too, which doesn't know then that it may have confirmed the frame. If
  the other node that confirmed it is lost before the copy has caught up, the frame is lost. A damaged frame before the
  last one only stops this copy, which can't be repaired yet.
- A backup is about as large as the logs, and isn't compressed. A new one can't replace parts of an old one,
  so a folder has one backup, which can be restored to any time before it.

## Tests

SQLite is tested by running the same code again and again with other inputs, in other setups and with
things going wrong. The tests here copy that:

| Tests | What they do |
| --- | --- |
| `src/sim.rs` | Stops the shards inside random disk operations, then loses or damages whatever was not synced. Compares balances, histories and stores with the transfers that were sent |
| `src/sim/network.rs` | Also loses, repeats and reorders the messages between shards, and restarts single shards while the others carry on |
| `src/sim/rows.rs` | Moves amounts between rows on such a network, which must keep their sum, also for those who read in the meantime |
| `src/sim/copies.rs` | Keeps three copies of each shard, on machines that crash, get cut off or are lost for good. No confirmed transfer may get lost, and a leader that was replaced must not say anything |
| `src/sim/cuts.rs` | Cuts the logs of these simulations at random times, as restoring a backup does, and compares the result with the past of the original |
| `src/sim/faults.rs` | Makes reads, writes and syncs fail, and fills up the disk, before it cuts the power |
| `tests/kill.rs` | Kills a real process with `SIGKILL`, over and over |
| `tests/cluster.rs` | Runs three servers as one database, kills them, and cuts or stalls the connections between them while clients make payments, shards move and backups are made. The same with three copies of each shard, and one of the machines lost for good |
| `tests/backup.rs` | Makes backups while clients make payments, restores them to different times, and damages them |
| `tests/damage.rs` | Damages, cuts, swaps and extends the files, and fills up the disk |
| `tests/model.rs` | Does random work on a ledger, and compares every answer with a simple model |
| `tests/slt.rs` | Runs the thousands of SQL statements in [tests/slt](tests/slt/README.md) in five setups |
| `tests/random_sql.rs` | Asks random questions in several ways that must agree, such as with and without a lookup by key |
| `tests/postgres/` | Compares random queries, and the answers in the scripts, with a real Postgres |
| `tests/garbage.rs` | Sends broken SQL and broken messages |
| `tests/sql.rs`, `tests/ledger.rs`, `tests/command_line.rs` | Use the server, the library and the program like an application would |

`cargo test` runs all of them except for `tests/postgres/`, which needs a server and says how to give it
one. Random tests always try the same cases, unless these are set:

- `PONEGLYPH_TEST_SCALE=20` tries 20 times as many. CI does that every night, with new seeds.
- `PONEGLYPH_TEST_SEED=123` starts at another seed. A failure prints the seed that repeats it.

New data goes to disk only once a shard has a MiB of it. Half of these setups use
`Ledger::open_with_memory` with 1,000 bytes, so that small tests cover the stores on disk too.

Two tools test the tests. `cargo llvm-cov` shows which lines they never reach. `cargo mutants` puts in
bugs and reports the ones that no test notices. CI runs both every night, `cargo mutants` on a part of the
code.
