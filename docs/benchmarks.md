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
| `one-shard` | 5,000 / **1,000** | 21,600 / **7,300** | 16,300 / **7,700** | 24.90 ms / **34.67 ms** |
| `across-10` | 5,600 / **1,200** | 22,300 / **8,800** | 18,500 / **7,700** | 20.79 ms / **34.81 ms** |
| `across-50` | 5,900 / **1,100** | 22,500 / **7,700** | 19,000 / **7,200** | 20.21 ms / **35.45 ms** |
| `across-100` | 5,600 / **1,100** | 22,900 / **6,200** | 18,600 / **6,700** | 20.81 ms / **36.51 ms** |
| `random-ids` | 6,000 / **1,000** | 23,400 / **6,300** | 19,800 / **6,800** | 19.60 ms / **36.63 ms** |
| `busy-one-shard` | 5,400 / **1,400** | 8,000 / **8,900** | 4,300 / **7,600** | 206.36 ms / **36.60 ms** |
| `busy-random-ids` | 6,100 / **1,100** | 7,500 / **4,700** | 4,000 / **4,600** | 253.25 ms / **181.63 ms** |
| `batch-random-ids` | 36,900 / **12,000** | 76,400 / **19,900** | 60,900 / **9,300** | 1038.40 ms / **4783.89 ms** |

Measured on 2026-12-28 on a cloud machine with 4 CPUs (Xeon, 2.3 GHz), 16 GB and ext4, with 4 shards and
100,000 accounts, for 5 seconds per number. Repeated runs differed by up to about 30%, so smaller differences
mean nothing.

- **With many clients and a few busy accounts, both are about equally fast.** `busy-one-shard` is even faster in
  Poneglyph with 128 clients. A shard works out an `UPDATE` itself when it commits, from the balance that is there
  then, so it can change one account for many transfers in a row and sync the disk once. In Postgres, each of
  them waits until the one before is on disk.
- **Postgres is faster everywhere else.** With 32 and 128 clients it posts two to four times as many transfers of the
  first five workloads, and with one client five to six times as many.
- **Poneglyph uses about three times as much CPU for each transfer.** It parses and plans three statements each time,
  and each `UPDATE` first reads its rows from the shards, only to say how many there are. In Postgres, a prepared
  function does everything in one step.
- **Large batches are the worst case.** With 100 transfers each, almost every transaction shares an account with
  another one. Across shards, such transactions still have to take turns, and those that meet in a different order on
  different shards start again.
- **The disk of this machine syncs in about 0.06 ms,** because it doesn't wait for a real device. On a disk
  that takes longer, transfers across shards lose more time against Postgres with few clients.

Before shards worked out an `UPDATE` themselves, it failed if somebody else had changed the row since it was
read. With 128 clients, `busy-random-ids` then had 1,200 transfers per second instead of 4,600, and clients had to
send each of them about five times. Now no transfer is sent again.

Older versions had accounts and transfers built in. With 128 clients they were two to three times as fast as
Postgres here. One reason was that a shard could add to a balance even while other transfers of that account were
undecided. Rows can't do that yet.

### While somebody reads

One more client runs the same large query again and again. The numbers are transfers per second, and for the
last column how often the query ran per second.

| Workload | 1 client | 32 clients | 128 clients | Queries, 32 clients |
| --- | ---: | ---: | ---: | ---: |
| `report-balances` | 6,300 / **300** | 20,200 / **4,000** | 17,800 / **5,500** | 80.8 / **24.0** |
| `report-transfers` | 5,500 / **400** | 14,100 / **3,700** | 14,900 / **5,300** | 17.2 / **3.4** |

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
