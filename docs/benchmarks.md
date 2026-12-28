# Comparison with Postgres

`cargo bench` starts a new Poneglyph and a new Postgres 16 on the same machine, and lets the same clients
post transfers to both. `cargo bench -- --help` lists the options. All lines take about six minutes.

## Results

Transfers per second, Postgres / **Poneglyph**. The last column is the time that 99% of the statements with
128 clients stayed below.

| Workload | 1 client | 32 clients | 128 clients | 99%, 128 clients |
| --- | ---: | ---: | ---: | ---: |
| `one-shard` | 3,900 / **3,400** | 18,400 / **37,900** | 16,600 / **55,000** | 23.22 ms / **5.28 ms** |
| `across-10` | 3,700 / **2,900** | 18,200 / **38,300** | 18,400 / **53,300** | 20.42 ms / **5.86 ms** |
| `across-50` | 4,700 / **1,800** | 20,400 / **28,000** | 17,100 / **42,300** | 23.28 ms / **8.96 ms** |
| `across-100` | 4,000 / **1,000** | 18,800 / **17,700** | 17,100 / **37,300** | 22.73 ms / **7.45 ms** |
| `random-ids` | 4,000 / **1,200** | 19,100 / **19,000** | 16,900 / **37,000** | 22.83 ms / **7.40 ms** |
| `busy-one-shard` | 4,100 / **3,400** | 7,100 / **41,900** | 4,000 / **62,000** | 226.09 ms / **4.43 ms** |
| `busy-random-ids` | 5,300 / **1,400** | 7,100 / **23,300** | 4,100 / **39,600** | 220.94 ms / **8.71 ms** |
| `batch-random-ids` | 30,700 / **45,600** | 65,800 / **181,400** | 50,100 / **161,800** | 1160.59 ms / **259.72 ms** |

Measured on 2026-12-28 on a cloud machine with 4 CPUs (Xeon, 2.1 GHz), 16 GB and ext4, with 4 shards and
100,000 accounts, for 5 seconds per number. Repeated runs differed by up to about 20%, so smaller differences
mean nothing.

- **With 128 clients Poneglyph is two to three times as fast,** and with few very busy accounts ten times or
  more. With 32 it is between even and twice as fast, and three to six times with busy accounts. Postgres locks a row until its transaction is on disk, so payments of one account wait in line for
  the disk. A shard puts all of them into one sync.
- **With one client Postgres is faster,** by up to four times if the transfers are across shards. Those need
  three disk syncs one after another, on up to three shards. Postgres needs one.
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
