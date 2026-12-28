# Comparison with Postgres

`cargo bench` starts a new Poneglyph and a new Postgres 16 on the same machine, and lets the same clients
post transfers to both. `cargo bench -- --help` lists the options. All lines take about eight minutes.

## Results

Transfers per second, Postgres / **Poneglyph**. The last column is the time that 99% of the statements with
128 clients stayed below.

| Workload | 1 client | 32 clients | 128 clients | 99%, 128 clients |
| --- | ---: | ---: | ---: | ---: |
| `one-shard` | 4,300 / **3,800** | 20,200 / **43,500** | 18,700 / **61,500** | 22.42 ms / **4.19 ms** |
| `across-10` | 5,200 / **3,500** | 20,600 / **40,100** | 18,300 / **57,000** | 20.39 ms / **5.27 ms** |
| `across-50` | 6,000 / **2,800** | 21,300 / **30,400** | 19,500 / **51,500** | 19.44 ms / **5.80 ms** |
| `across-100` | 5,100 / **1,600** | 21,900 / **23,800** | 19,200 / **42,600** | 20.30 ms / **6.48 ms** |
| `random-ids` | 4,200 / **2,100** | 20,900 / **23,100** | 19,500 / **40,100** | 20.32 ms / **6.79 ms** |
| `busy-one-shard` | 5,600 / **4,000** | 7,500 / **44,900** | 4,100 / **60,000** | 212.48 ms / **4.58 ms** |
| `busy-random-ids` | 4,700 / **1,600** | 7,000 / **20,700** | 3,700 / **36,700** | 233.19 ms / **8.84 ms** |
| `batch-random-ids` | 27,300 / **58,100** | 68,700 / **205,500** | 52,300 / **168,600** | 1122.64 ms / **172.14 ms** |

Measured on 2026-12-28 on a cloud machine with 4 CPUs (Xeon, 2.3 GHz), 16 GB and ext4, with 4 shards and
100,000 accounts, for 5 seconds per number. Repeated runs differed by up to about 30%, so smaller differences
mean nothing.

- **With 128 clients Poneglyph is two to three times as fast,** and with few very busy accounts ten times
  or more. With 32 it is between even and twice as fast, and three to six times with busy accounts. Postgres
  locks a row until its transaction is on disk, so payments of one account wait in line for the disk. A
  shard puts all of them into one sync.
- **Postgres does best with 32 clients.** Poneglyph with 128 is still two to three times as fast as
  that, and five to eight times with busy accounts. A connection pool would keep Postgres there.
- **With one client Postgres is faster,** by up to about three times if the transfers are across shards.
  Those need two disk syncs one after another, on up to three shards. Postgres needs one. Only with 100
  transfers in each transaction is Poneglyph ahead.
- **The disk of this machine syncs in about 0.06 ms,** because it doesn't wait for a real device. On a disk
  that takes longer, transfers across shards lose more time against Postgres with few clients.

### While somebody reads

One more client runs the same large query again and again. The numbers are transfers per second, and for the
last column how often the query ran per second.

| Workload | 1 client | 32 clients | 128 clients | Queries, 32 clients |
| --- | ---: | ---: | ---: | ---: |
| `report-balances` | 5,000 / **600** | 19,700 / **13,000** | 18,800 / **25,200** | 67 / **105** |
| `report-transfers` | 5,100 / **900** | 12,500 / **14,000** | 15,100 / **25,900** | 18 / **5.8** |

- **A large query takes turns with transfers.** Each shard reads for 0.25 to 2 ms, then handles what has arrived,
  and so on. Before, a shard did nothing else until it was done, and `report-transfers` left only 560
  transfers per second with 32 clients and 17 with one.
- **With one client Postgres is much faster here,** because the query has a CPU of its own there. In Poneglyph
  each step of a transfer can meet a shard that is reading.
- **Adding up all transfers is about three times as slow as in Postgres.**

## Workloads

| Name | Transfers |
| --- | --- |
| `one-shard` | Both accounts and the transfer's id are on the same shard |
| `across-10`, `-50`, `-100` | So many percent have their accounts on two shards. The id is beside the debit account |
| `random-ids` | Accounts and ids are wherever they fall. That is what an application gets that doesn't use `uuidv7_beside` |
| `busy-…` | One side of each transfer is one of only four accounts |
| `batch-random-ids` | 100 transfers in each transaction, sent as one statement |
| `report-balances` | Like `random-ids`, while one more client adds up all balances |
| `report-transfers` | The same with the number and sum of all transfers, of which there are a million at the start |

Shards make no difference to Postgres, so its numbers for the first five differ only by chance.

## What makes it fair

- **Same promise.** Both confirm a transfer only when it is synced to disk. `fsync`,
  `synchronous_commit` and `full_page_writes` are on in Postgres, as they are by default.
- **Same clients.** They use one connection each, prepared statements and binary parameters, and wait for
  each answer. They run on the same machine and take CPU time from both servers.
- **Postgres is used well.** A function does everything in one round trip, locks accounts in the order of
  their ids, and changes balances without touching an index. Memory and WAL settings are raised to what
  fits the machine. Amounts are `bigint`, and past balances, which Poneglyph also keeps, are left out.
- **The results are checked.** At the end, each database must have exactly the confirmed transfers, and
  its balances must add up to zero.

It doesn't cover several machines, databases much larger than memory, or queries other than these two.

## What was tried

- **Two disk syncs in a row instead of three** for a transfer across shards. The coordinating shard no longer
  logs its own part before it asks the others. With one client that made `across-100` and `random-ids`
  about 40% faster. With 128 clients it was at most 15%, because many transfers share each sync.
- **One single-threaded Tokio runtime per CPU** instead of one that shares its work was 7% to 16% faster on
  `one-shard`. But then a `SELECT` with much to sort holds up all other clients of its CPU, so it needs
  queries that don't block first.
- **jemalloc and mimalloc** made up to 10% difference, and mostly less. Neither seemed worth a dependency.
- **compio** (io_uring) was not measured. The library for the Postgres protocol only works with Tokio's
  sockets, so it would have to be replaced first.
