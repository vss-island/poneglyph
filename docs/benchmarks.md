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
| `one-shard` | 6,800 / **1,700** | 30,700 / **10,700** | 25,300 / **10,200** | 15.63 ms / **25.57 ms** |
| `across-10` | 6,600 / **1,600** | 29,300 / **11,600** | 23,100 / **9,600** | 17.66 ms / **26.83 ms** |
| `across-50` | 6,700 / **1,400** | 27,600 / **9,700** | 21,900 / **9,200** | 18.22 ms / **27.81 ms** |
| `across-100` | 6,800 / **1,100** | 26,700 / **7,700** | 23,000 / **7,800** | 18.10 ms / **33.16 ms** |
| `random-ids` | 6,900 / **1,200** | 27,200 / **8,400** | 22,000 / **9,200** | 17.90 ms / **24.96 ms** |
| `busy-one-shard` | 6,500 / **1,400** | 8,400 / **4,000** | 4,500 / **3,700** | 188.60 ms / **139.05 ms** |
| `busy-random-ids` | 6,000 / **1,100** | 7,500 / **1,400** | 4,500 / **1,200** | 189.58 ms / **557.09 ms** |
| `batch-random-ids` | 35,600 / **12,500** | 81,600 / **7,000** | 58,900 / **2,000** | 1048.03 ms / **5948.34 ms** |

Measured on 2026-12-28 on a cloud machine with 4 CPUs (Xeon, 2.3 GHz), 16 GB and ext4, with 4 shards and
100,000 accounts, for 5 seconds per number. Repeated runs differed by up to about 30%, so smaller differences
mean nothing.

- **Postgres is faster everywhere.** With 32 and 128 clients it posts two to four times as many transfers of the
  first five workloads, and with one client four to six times as many.
- **Poneglyph uses about three times as much CPU for each transfer.** It parses and plans three statements each time,
  and each `UPDATE` first reads its rows from the shards and then writes them. In Postgres, a prepared function
  does everything in one step.
- **Busy accounts are bad for Poneglyph.** If two transactions change the same row at the same time, only one of
  them can win, and the client has to send the other one again. In `busy-random-ids` that happened about five times for
  each transfer. Postgres lets the second one wait instead, which costs it speed too, but less.
- **Large batches are the worst case.** With 100 transfers each, almost every transaction shares an account with
  another one, so most of the work is thrown away.
- **The disk of this machine syncs in about 0.06 ms,** because it doesn't wait for a real device. On a disk
  that takes longer, transfers across shards lose more time against Postgres with few clients.

Older versions had accounts and transfers built in. With 128 clients they were two to three times as fast as
Postgres here, because a shard could add to a balance without reading it first, even while other transfers of
that account were undecided. Every table could have that if a shard worked out an `UPDATE` itself at the commit.

### While somebody reads

One more client runs the same large query again and again. The numbers are transfers per second, and for the
last column how often the query ran per second.

| Workload | 1 client | 32 clients | 128 clients | Queries, 32 clients |
| --- | ---: | ---: | ---: | ---: |
| `report-balances` | 5,500 / **300** | 21,200 / **3,800** | 18,700 / **5,700** | 87.3 / **22.2** |
| `report-transfers` | 5,100 / **400** | 12,500 / **3,200** | 13,000 / **4,600** | 17.1 / **3.0** |

- **A large query takes turns with transfers.** Each shard reads for 0.25 to 2 ms, then handles what has arrived,
  and so on.
- **With one client Postgres is much faster here,** because the query has a CPU of its own there. In Poneglyph
  each step of a transfer can meet a shard that is reading.
- **The queries are four to six times as slow as in Postgres.**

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
