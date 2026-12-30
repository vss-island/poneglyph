# Comparison with Postgres

`cargo bench` starts a new Poneglyph and a new Postgres 16 on the same machine, and lets the same clients
post transfers to both. `cargo bench -- --help` lists the options. All lines take about ten minutes.

Each transfer changes the balances of two accounts, and is stored with its two accounts, so that the transfers
of an account can be found by time. All of that is in ordinary tables, in both databases.

## Results

Transfers per second, Postgres / **Poneglyph**. The last column is the time that 99% of the transactions with
128 clients stayed below.

| Workload | 1 client | 32 clients | 128 clients | 99%, 128 clients |
| --- | ---: | ---: | ---: | ---: |
| `one-shard` | 6,500 / **4,000** | 28,900 / **29,700** | 28,400 / **37,300** | 13.66 ms / **8.28 ms** |
| `across-10` | 7,600 / **3,400** | 30,800 / **29,000** | 28,200 / **35,300** | 13.56 ms / **10.95 ms** |
| `across-50` | 7,800 / **2,900** | 30,200 / **24,100** | 28,900 / **30,800** | 13.02 ms / **11.43 ms** |
| `across-100` | 7,400 / **2,300** | 30,600 / **18,400** | 28,800 / **28,000** | 13.76 ms / **9.30 ms** |
| `random-ids` | 7,800 / **1,900** | 29,800 / **16,900** | 26,700 / **23,300** | 14.55 ms / **11.52 ms** |
| `busy-one-shard` | 7,600 / **3,900** | 10,400 / **31,100** | 6,000 / **33,800** | 135.33 ms / **18.28 ms** |
| `busy-random-ids` | 7,600 / **2,300** | 10,500 / **19,900** | 5,900 / **28,700** | 145.98 ms / **8.76 ms** |
| `batch-random-ids` | 43,900 / **16,700** | 103,700 / **41,900** | 74,800 / **35,200** | 835.58 ms / **569.66 ms** |

Measured on 2026-12-30 on a cloud machine with 4 CPUs (Xeon, 2.3 GHz), 16 GB and ext4, with 4 shards and
100,000 accounts, for 4 seconds per number. Repeated runs differed by up to about 30%, so smaller differences
mean nothing.

- **With a few busy accounts and many clients, Poneglyph is two to six times as fast,** because it doesn't matter to it
  that they are busy. A shard can add to a balance for many undecided transfers at once, if there is enough for all of
  them, and sync the disk once. In Postgres, each of them waits until the one before is on disk.
- **With 128 clients it is about 30% faster if a transfer stays on one shard,** and about as fast if it doesn't. With 32 clients
  both are about as fast on one shard, and Postgres posts up to 1.8 times as many transfers across shards.
- **With one client Postgres is faster,** 1.6 to 4 times. A transfer goes from thread to thread in Poneglyph, and one across
  shards syncs the disk twice in a row.
- **Large batches** of 100 transfers almost always share an account with another one. That doesn't hold them up any
  more, so what is left is the work for each transfer. Postgres does about twice as many, and with 32 clients 2.5 times.
- **The disk of this machine syncs in about 0.06 ms,** because it doesn't wait for a real device. On a disk
  that takes longer, transfers across shards lose more time against Postgres with few clients.

The speed of such machines changes from day to day, so numbers from different days say little. To see what a change
does, both versions have to run by turns. With 128 clients that gave these transfers per second, as the middle one
of three runs:

| What a shard does with an `UPDATE` | `random-ids` | `busy-random-ids` | `batch-random-ids` |
| --- | ---: | ---: | ---: |
| It works out the new row, and transactions across shards take turns | 11,000 | 5,300 | 16,900 |
| It adds for many undecided transactions at once | 11,000 | 10,900 | 35,100 |

A `CHECK` on the balances, even one with two columns such as `balance - held >= …`, makes no difference that is larger
than that between two runs.

Before both, an `UPDATE` failed if somebody else had changed the row since it was read, and clients had to send each
transfer of `busy-random-ids` about five times. Now no transfer is sent again.

### Without looking first

An `UPDATE` that names the complete keys of its rows isn't read before the commit any more, and a statement that differs
from an earlier one only in its values isn't planned again. `src/sql/session.rs` and `src/sql/templates.rs` describe
how. Transfers per second with 1 / 32 / 128 clients, by turns, as the middle one of three runs of a second:

| Workload | Before | After |
| --- | ---: | ---: |
| `one-shard` | 2,200 / 12,300 / 12,100 | 3,700 / 32,800 / 38,200 |
| `random-ids` | 1,500 / 8,300 / 10,700 | 2,100 / 17,700 / 25,900 |
| `busy-random-ids` | 1,400 / 7,700 / 8,900 | 2,400 / 20,200 / 28,000 |
| `batch-random-ids` | 13,800 / 31,600 / 33,500 | 17,100 / 43,900 / 39,400 |

A transfer of `one-shard` with 32 clients now takes about 72 µs of CPU time instead of 263 µs.

The numbers in the following sections, up to the workloads, are older than that, except for those while somebody reads.

### Totals that may not be there yet

A payment that is stored, and added to a daily total with `ON CONFLICT DO UPDATE`, sent as four statements by 128 clients of
`pgbench -M prepared` for 3 seconds. This isn't part of `cargo bench`. Payments per second:

| Totals | Postgres | Poneglyph |
| --- | ---: | ---: |
| 4 | 4,200 | **23,400** to **24,100** |
| 100,000 | 21,900 | **23,600** to **24,700** |

It is as fast as an `UPDATE` of totals that are there.

### While somebody reads

One more client runs the same large query again and again. The numbers are transfers per second, and for the
last column how often the query ran per second.

| Workload | 1 client | 32 clients | 128 clients | Queries, 32 clients |
| --- | ---: | ---: | ---: | ---: |
| `report-balances` | 7,500 / **600** | 24,400 / **11,300** | 23,700 / **18,300** | 98.2 / **23.0** |
| `report-transfers` | 6,100 / **900** | 17,200 / **10,800** | 21,900 / **16,800** | 22.7 / **4.7** |

- **A large query takes turns with transfers.** Each shard reads for 0.25 to 2 ms, then handles what has arrived,
  and so on.
- **With one client Postgres is much faster here,** because the query has a CPU of its own there. In Poneglyph
  each step of a transfer can meet a shard that is reading.
- **The queries are four to five times as slow as in Postgres.**

### Foreign keys

The same with a column that has `REFERENCES accounts`, with 64 clients, 20,000 accounts and four shards, for 6 seconds.
Statements or payments per second, as the middle one of three runs, and one run of Postgres:

| | Postgres, without | Postgres, with | Poneglyph, without | Poneglyph, with |
| --- | ---: | ---: | ---: | ---: |
| `INSERT` of a row for a random account | 52,200 | 46,600 | 81,900 | 50,800 |
| The same, and an `UPDATE` of its account | 23,400 | 22,200 | 20,200 | 19,000 |
| Rows for four accounts, and an `UPDATE` of one of four others | 7,600 | 7,200 | 20,600 | 17,900 |

The new row and its account are often on different shards. Then the foreign key turns an `INSERT` on one shard into a
transaction across two.

### With several nodes and copies

Transfers per second of Poneglyph only, with 1 / 32 / 128 clients. The clients are spread over the nodes. These were measured
with an earlier version than the numbers above, so only compare them with each other.

| Workload | One node | 3 nodes, 1 copy | 3 nodes, 3 copies |
| --- | ---: | ---: | ---: |
| `one-shard` | 1,200 / 9,900 / 9,000 | 900 / 7,800 / 9,400 | 700 / 5,200 / 7,300 |
| `across-100` | 800 / 6,400 / 7,400 | 600 / 5,000 / 6,200 | 400 / 2,900 / 4,400 |
| `random-ids` | 900 / 6,400 / 7,700 | 600 / 5,000 / 6,200 | 400 / 2,800 / 4,400 |
| `busy-one-shard` | 1,200 / 9,600 / 8,800 | 800 / 7,900 / 9,000 | 700 / 4,500 / 7,100 |

All nodes and the clients share one machine with 4 CPUs, one disk and no real network. So this shows what the copies cost
in CPU time, but not how nodes on machines of their own would do. There, each commit also waits for
the network, and three nodes have three times the CPUs. Try it with `--nodes 3 --copies 3`.

## Indexes

Statements per second with 1 / 32 clients, on a table with 500,000 rows and an index of its column `ref`. Each statement is
prepared and was run for a second with `pgbench`, on the same machine as above. Both databases were measured by turns, and
the numbers are the middle ones of three runs. Everything is in memory. The two `INSERT` rows are older than the rest.
`cargo bench` doesn't have this.

| Statement | Poneglyph | Postgres |
| --- | ---: | ---: |
| `SELECT … WHERE ref = $1`, which finds one row | 12,700 / 68,300 | 23,200 / 133,900 |
| A condition that no index helps with | 32 / 35 | 101 / 206 |
| `SELECT … WHERE id = $1`, by the primary key | 16,600 / 96,500 | 23,900 / 133,000 |
| `SELECT count(*) … WHERE ref BETWEEN $1 AND $1 + 99`, which counts 100 rows | 9,900 / 42,400 | 14,900 / 69,800 |
| `SELECT … ORDER BY ref DESC LIMIT 10` | 12,300 / 56,700 | 23,300 / 128,200 |
| `INSERT` | 3,700 / 46,900 | 8,200 / 40,900 |
| `INSERT` with the index | 3,600 / 46,000 | 7,700 / 39,300 |

- A search by an index asks all four shards, and that by the primary key only one.
- A `SELECT` doesn't wait for a message to a shard and back, if the shard is on the same node, has nothing to do and has no
  copies on other nodes. The thread of the client reads the store itself. Other `SELECT`s take longer than this table says.
- Both answer the `count(*)` and the `ORDER BY` from the index alone.
- **A query that reads the whole table is three to six times as slow as in Postgres.**
- `CREATE INDEX` on 2 million rows took about one second on an idle database. With 16 clients that insert rows, it took two,
  and in these the inserts went down from 27,000 to about 10,000 per second.

What `UNIQUE` costs, with an empty table whose id is a random UUID, and a text column `ref`:

| Statement | Poneglyph | Postgres |
| --- | ---: | ---: |
| `INSERT` | 4,300 / 51,000 | 9,500 / 45,000 |
| `INSERT` with `ref text UNIQUE` | 2,100 / 28,000 | 8,300 / 40,000 |

- The row and its value of `ref` are usually on two shards, so this is a transaction across shards, with two disk
  syncs in a row instead of one.

## Workloads

| Name | Transfers |
| --- | --- |
| `one-shard` | Both accounts and the transfer's id are on the same shard |
| `across-10`, `-50`, `-100` | So many percent have their accounts on two shards. The id is beside the debit account |
| `random-ids` | Accounts and ids are wherever they fall. That is what an application gets that doesn't use `uuidv7_beside` |
| `busy-…` | One side of each transfer is one of only four accounts |
| `batch-random-ids` | 100 transfers in each transaction |
| `report-balances` | Like `random-ids`, while one more client adds up all balances |
| `report-transfers` | The same with the number and sum of all transfers, of which there are a million at the start |

Shards make no difference to Postgres, so its numbers for the first five differ only by chance.

## What makes it fair

- **Same promise.** Both confirm a transfer only when it is synced to disk. `fsync`,
  `synchronous_commit` and `full_page_writes` are on in Postgres, as they are by default.
- **Same clients.** They use one connection each, need one round trip for a transaction, and wait for each
  answer. They run on the same machine and take CPU time from both servers.
- **Each is used as well as it can be.** Postgres gets a prepared function with binary parameters, which locks accounts
  in the order of their ids and changes balances without touching an index. Its memory and WAL settings are raised
  to what fits the machine. Poneglyph has no functions, so it gets a text with three statements.
- **Transfers of an account by time** come from two indexes in Postgres, and from a table with the account and the
  time in its key in Poneglyph.
- **The results are checked.** At the end, each database must have exactly the confirmed transfers, and
  its balances must add up to zero.

It doesn't cover several machines, databases much larger than memory, or queries other than these two.

## What was tried

These were measured with the built-in transfers of older versions.

- **Two disk syncs in a row instead of three** for a transfer across shards. The coordinating shard no longer
  logs its own part before it asks the others. With one client that made `across-100` and `random-ids`
  about 40% faster. With 128 clients it was at most 15%, because many transfers share each sync.
- **One single-threaded Tokio runtime per CPU** instead of one that shares its work was 7% to 16% faster on
  `one-shard`. But then a `SELECT` with much to sort holds up all other clients of its CPU, so it needs
  queries that don't block first.
- **jemalloc and mimalloc** made up to 10% difference, and mostly less. Neither seemed worth a dependency.
- **compio** (io_uring) was not measured. The library for the Postgres protocol only works with Tokio's
  sockets, so it would have to be replaced first.

These were measured on 2026-12-29 with ordinary tables, 4 shards and `pgbench -M prepared`, which read one row
at a time by its key:

- **Waiting for a shard without blocking the thread** in a `SELECT` that reads one shard. Reads per second, as the
  middle one of three runs: 9,000 before and 9,400 now with one client, 39,300 and 47,200 with 8, and 55,700 and
  71,700 with 64. A `SELECT` that could be much work outside of the shard still gets a thread of its own: without
  this, two `IN` lists of 100 values each held up other clients for up to 25 ms. Doing the same for the reads of an
  `UPDATE` made `one-shard` 10% to 25% slower, so those still block.
- **Other locks instead of `RwLock`**, such as left-right or arc-swap. If four threads do nothing but read, one read
  takes about 350 ns with `RwLock` and 20 to 35 ns with those. But a server that took no lock at all for these reads, which
  is less than any of them can cost, was not measurably faster: 57,300 instead of 57,500 reads per second, and 8,800
  instead of 8,700 transfers of `random-ids`. Besides, the lock around where the shards are also keeps messages in order, and
  left-right would not do that. A machine with many more CPUs may give another answer.
