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
| `one-shard` | 7,300 / **2,100** | 32,800 / **12,500** | 29,500 / **12,500** | 13.18 ms / **19.34 ms** |
| `across-10` | 7,100 / **1,900** | 30,000 / **12,700** | 28,800 / **11,900** | 13.33 ms / **20.75 ms** |
| `across-50` | 7,100 / **1,500** | 28,800 / **9,400** | 27,500 / **9,500** | 13.83 ms / **26.57 ms** |
| `across-100` | 6,800 / **1,200** | 26,600 / **7,600** | 26,000 / **8,900** | 14.80 ms / **23.53 ms** |
| `random-ids` | 7,000 / **1,200** | 28,100 / **6,900** | 26,900 / **8,200** | 14.45 ms / **27.68 ms** |
| `busy-one-shard` | 7,100 / **1,800** | 10,000 / **12,600** | 6,200 / **12,600** | 130.26 ms / **19.68 ms** |
| `busy-random-ids` | 7,600 / **1,400** | 10,800 / **8,100** | 6,100 / **9,900** | 146.41 ms / **21.01 ms** |
| `batch-random-ids` | 42,500 / **14,000** | 101,500 / **34,700** | 67,700 / **31,400** | 1143.25 ms / **715.49 ms** |

Measured on 2026-12-28 on a cloud machine with 4 CPUs (Xeon, 2.3 GHz), 16 GB and ext4, with 4 shards and
100,000 accounts, for 5 seconds per number. Repeated runs differed by up to about 30%, so smaller differences
mean nothing.

- **With a few busy accounts and many clients, Poneglyph is faster,** because it doesn't matter to it that they are
  busy. A shard can add to a balance for many undecided transfers at once, if there is enough for all of
  them, and sync the disk once. In Postgres, each of them waits until the one before is on disk.
- **Postgres is faster almost everywhere else.** With 32 and 128 clients it posts two to four times as many transfers
  of the first five workloads, and with one client three to six times as many.
- **Poneglyph uses about three times as much CPU for each transfer.** It parses and plans three statements each time,
  and each `UPDATE` first reads its rows from the shards, only to say how many there are. In Postgres, a prepared
  function does everything in one step.
- **Large batches** of 100 transfers almost always share an account with another one. That doesn't hold them up any
  more, so what is left is the work for each transfer. Postgres does two to three times as many.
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
| `report-balances` | 7,900 / **300** | 27,900 / **4,900** | 28,900 / **6,900** | 112.6 / **28.6** |
| `report-transfers` | 7,900 / **400** | 18,300 / **4,200** | 21,300 / **6,300** | 23.4 / **4.0** |

- **A large query takes turns with transfers.** Each shard reads for 0.25 to 2 ms, then handles what has arrived,
  and so on.
- **With one client Postgres is much faster here,** because the query has a CPU of its own there. In Poneglyph
  each step of a transfer can meet a shard that is reading.
- **The queries are four to six times as slow as in Postgres.**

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
prepared and was run for a second with `pgbench`, on the same machine as above. Everything is in memory or in the page
cache. `cargo bench` doesn't have this.

| Statement | Poneglyph | Postgres |
| --- | ---: | ---: |
| `SELECT … WHERE ref = $1`, which finds one row | 3,000 / 15,800 | 18,600 / 94,500 |
| The same without the index | 27 / 29 | 64 / 133 |
| `SELECT … WHERE id = $1`, by the primary key | 5,900 / 41,300 | 17,100 / 95,500 |
| `SELECT count(*) … WHERE ref BETWEEN $1 AND $1 + 99`, which counts 100 rows | 1,900 / 4,400 | 11,400 / 52,300 |
| `SELECT … ORDER BY ref DESC LIMIT 10` | 3,300 / 7,800 | 19,200 / 104,900 |
| `INSERT` | 3,700 / 46,900 | 8,200 / 40,900 |
| `INSERT` with the index | 3,600 / 46,000 | 7,700 / 39,300 |

- A search by an index asks all four shards, and that by the primary key only one.
- A shard reads the row for every entry that it finds. Each of these reads a block of 8 KiB from the page cache and
  checks it, because the store has no cache of its own. Postgres has one, and answers the `count(*)` from the index alone.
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
