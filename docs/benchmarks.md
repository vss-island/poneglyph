# Comparison with Postgres

`cargo bench` starts a new Poneglyph and a new Postgres 16 on the same machine, and lets the same clients
post transfers to both. `cargo bench -- --help` lists the options. All lines take about six minutes.

## Results

Transfers per second, Postgres / **Poneglyph**. The last column is the time that 99% of the statements with
128 clients stayed below.

| Workload | 1 client | 32 clients | 128 clients | 99%, 128 clients |
| --- | ---: | ---: | ---: | ---: |
| `one-shard` | 4,500 / **2,900** | 21,000 / **38,800** | 16,000 / **53,700** | 24.32 ms / **6.34 ms** |
| `across-10` | 5,200 / **3,300** | 20,600 / **38,100** | 16,400 / **56,000** | 24.37 ms / **6.59 ms** |
| `across-50` | 5,600 / **2,200** | 20,500 / **26,200** | 15,900 / **43,400** | 24.44 ms / **8.30 ms** |
| `across-100` | 4,900 / **1,500** | 20,100 / **18,800** | 15,500 / **37,400** | 25.01 ms / **7.45 ms** |
| `random-ids` | 5,300 / **1,700** | 21,600 / **21,700** | 16,400 / **36,600** | 24.31 ms / **8.95 ms** |
| `busy-one-shard` | 5,800 / **4,400** | 8,800 / **46,900** | 4,900 / **70,600** | 197.67 ms / **4.71 ms** |
| `busy-random-ids` | 5,600 / **1,700** | 8,900 / **22,000** | 4,800 / **42,400** | 188.68 ms / **8.73 ms** |
| `batch-random-ids` | 39,300 / **62,200** | 88,100 / **213,700** | 62,700 / **197,500** | 1122.92 ms / **157.61 ms** |

Measured on 2026-12-28 on a cloud machine with 4 CPUs (Xeon, 2.3 GHz), 16 GB and ext4, with 4 shards and
100,000 accounts, for 5 seconds per number. Repeated runs differed by up to about 30%, so smaller differences
mean nothing.

- **With 128 clients Poneglyph is two to three times as fast,** and with few very busy accounts about ten
  times. With 32 it is between even and twice as fast, and two to five times with busy accounts. Postgres
  locks a row until its transaction is on disk, so payments of one account wait in line for the disk. A
  shard puts all of them into one sync.
- **Postgres does best with 32 clients.** Poneglyph with 128 is still about twice as fast as that, or a
  little more, and five to eight times with busy accounts. A connection pool would keep Postgres there.
- **With one client Postgres is faster,** by up to about four times if the transfers are across shards.
  Those need three disk syncs one after another, on up to three shards. Postgres needs one. Only with 100
  transfers in each transaction is Poneglyph ahead.
- **The disk of this machine syncs in about 0.06 ms,** because it doesn't wait for a real device. On a disk
  that takes longer, transfers across shards lose more time against Postgres with few clients.

## Workloads

| Name | Transfers |
| --- | --- |
| `one-shard` | Both accounts and the transfer's id are on the same shard |
| `across-10`, `-50`, `-100` | So many percent have their accounts on two shards. The id is beside the debit account |
| `random-ids` | Accounts and ids are wherever they fall. That is what an application gets that doesn't use `uuidv7_beside` |
| `busy-…` | One side of each transfer is one of only four accounts |
| `batch-random-ids` | 100 transfers in each transaction, sent as one statement |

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

It doesn't cover several machines, databases much larger than memory, or queries.

## What was tried

- **One single-threaded Tokio runtime per CPU** instead of one that shares its work was 7% to 16% faster on
  `one-shard`. But then a `SELECT` with much to sort holds up all other clients of its CPU, so it needs
  queries that don't block first.
- **jemalloc and mimalloc** made up to 10% difference, and mostly less. Neither seemed worth a dependency.
- **compio** (io_uring) was not measured. The library for the Postgres protocol only works with Tokio's
  sockets, so it would have to be replaced first.
