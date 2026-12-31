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
| `one-shard` | 6,500 / **5,800** | 28,800 / **33,100** | 24,600 / **38,500** | 16.12 ms / **9.71 ms** |
| `across-10` | 6,900 / **5,400** | 27,600 / **25,000** | 25,500 / **37,500** | 15.31 ms / **12.29 ms** |
| `across-50` | 6,800 / **5,400** | 27,000 / **25,800** | 25,100 / **30,800** | 15.73 ms / **13.21 ms** |
| `across-100` | 7,500 / **6,300** | 28,200 / **30,600** | 26,900 / **29,700** | 14.59 ms / **14.07 ms** |
| `random-ids` | 6,700 / **6,700** | 28,400 / **31,700** | 27,500 / **31,100** | 16.11 ms / **13.53 ms** |
| `busy-one-shard` | 7,400 / **6,300** | 10,600 / **37,500** | 6,000 / **44,100** | 158.96 ms / **8.38 ms** |
| `busy-random-ids` | 7,200 / **6,100** | 9,700 / **30,600** | 5,300 / **32,000** | 167.74 ms / **13.13 ms** |
| `batch-random-ids` | 39,200 / **30,300** | 94,800 / **86,600** | 68,200 / **86,600** | 898.07 ms / **300.10 ms** |

Measured on 2026-12-30 on a cloud machine with 4 CPUs (Xeon, 2.3 GHz), 16 GB and ext4, with 4 shards and
100,000 accounts, in one run of five seconds for each. Repeated runs
differed by up to about 30%, so smaller differences mean nothing.

- **With a few busy accounts and many clients, Poneglyph is 3 to 7 times as fast,** because it doesn't matter to it
  that they are busy. A shard can add to a balance for many undecided transfers at once, if there is enough for all of
  them, and sync the disk once. In Postgres, each of them waits until the one before is on disk.
- **With 128 clients it is 10% to 55% faster,** and with 32 clients between 10% slower and 15% faster, wherever the accounts are.
- **With one client Postgres is faster,** by up to 30%. Each step of a transfer needs CPU time in all of its shards.
- **Large batches** of 100 transfers are 23% slower than in Postgres with one client, 9% slower with 32, and 27% faster with 128.
- **The disk of this machine syncs in about 0.04 ms,** or 0.08 ms if the file grows, because it doesn't wait for a real device. On a disk
  that takes longer, few clients spend most of their time waiting for it, in both databases.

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

### Clients on other CPUs

Above, clients and server share all four CPUs. Then the system can keep a client and its part of the server on the same CPU, where
one wakes up the other in no time. How often that happens decides much of the result: searches by key with 16 to 40 clients went up and down
between 159,000 and 220,000 per second in Poneglyph. Clients on machines of their own never have that. So here the
server has two of the CPUs, and `pgbench -M prepared` the other two. There still is no real network. Statements or payments per second,
Postgres / **Poneglyph**, by turns, as the middle one of three runs of two seconds, measured on 2026-12-31:

| | 1 client | 4 clients | 8 clients | 32 clients | 90 clients |
| --- | ---: | ---: | ---: | ---: | ---: |
| Payments, sent statement by statement | 3,400 / **3,400** | 8,600 / **8,300** | 10,900 / **10,600** | 10,400 / **14,900** | 9,300 / **16,900** |
| `SELECT … WHERE id = $1`, by the primary key | 23,800 / **24,400** | 70,600 / **73,700** | 81,600 / **94,200** | 74,000 / **105,700** | 59,000 / **112,600** |
| `SELECT … WHERE ref = $1`, by an index | 24,300 / **22,700** | 69,200 / **65,100** | 80,100 / **80,700** | 73,700 / **81,900** | |
| `UPDATE … WHERE id = $1`, of 2,000 rows | 10,300 / **9,800** | 21,900 / **21,600** | 28,400 / **27,000** | 33,300 / **46,900** | |

So up to 8 clients both are about as fast: Postgres is up to 7% ahead in most lines, and Poneglyph by 15% in searches by the primary
key with 8. With 32 clients Poneglyph is 11% to 43% ahead, and with 90, in the two lines that were measured, 82% and 91%. Runs this short
differ from each other, so a few percent mean nothing.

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

A transfer of `one-shard` with 32 clients then took about 72 µs of CPU time instead of 263 µs.

Two more changes came after that, also measured by turns:

- **Batches.** `CASE` and `IN` with eight constants or more look for a value in a hash table, and the sign of a number is part of the
  value that is taken out of a text, so that the plan of a batch can be used again. `batch-random-ids` went
  from 17,400 / 46,100 / 40,400 to 30,500 / 78,000 / 72,700.
- **Another memory allocator,** mimalloc instead of that of glibc. `one-shard` went from 4,300 / 34,100 / 39,700 to 4,300 / 37,400 /
  49,100, and `batch-random-ids` from 31,000 / 82,300 / 73,200 to 35,000 / 95,100 / 92,600.

### Space for the log ahead

While a shard runs, the file of its log has some space at the end, so that a sync doesn't have to write a new length too. See
[the format](log-format.md#space-at-the-end). With 1 / 4 / 32 / 128 clients, by turns, as the middle one of three runs of 1.5 seconds,
and five for the `UPDATE`, which had no 128 clients:

| Workload | Before | After |
| --- | ---: | ---: |
| `one-shard` | 3,900 / 10,100 / 23,800 / 33,100 | 4,900 / 11,900 / 24,900 / 32,300 |
| `random-ids` | 1,500 / 5,200 / 15,600 / 21,300 | 2,000 / 6,300 / 16,800 / 22,300 |
| `UPDATE … WHERE id = $1` | 5,600 / 13,700 / 39,900 | 7,500 / 18,500 / 43,800 |

### Across shards on one thread

If a client's thread may wait for the disk, it now does what all shards of a transaction have to do, one after another, unless one
of them is busy. Before, each step woke up the thread of another shard. And that a participant has made its part is no longer
written on its own, but with whatever the shard writes next. With 1 / 4 / 32 / 128 clients, by turns, as the middle one of three
runs of 3 seconds:

| Workload | Before | After |
| --- | ---: | ---: |
| `random-ids` | 2,000 / 6,800 / 18,000 / 25,200 | 3,100 / 7,700 / 19,100 / 24,300 |

With one client, a transfer takes 0.15 ms of CPU time instead of 0.35 ms.

### One sync for all shards

The thread that does all steps of a transaction across shards now writes them to [one file](log-format.md#the-journal) with one sync,
instead of one sync after another in the log of each shard. And a statement that names the complete key of a row reads it directly, also
before an `UPDATE`. That helps most when clients send a payment statement by statement: `BEGIN`, two `UPDATE`, an
`INSERT` and `COMMIT`, with `pgbench -M prepared`. Payments per second with 1 / 4 / 32 clients, by turns, as the middle of two
runs of 2 seconds:

| | Before | After | Postgres |
| --- | ---: | ---: | ---: |
| As above | 1,500 / 5,300 / 9,400 | 2,500 / 6,100 / 10,700 | 3,100 / 8,600 / 14,500 |
| With a `SELECT` and `RETURNING` | 1,400 / 5,100 / 9,800 | 2,200 / 5,900 / 10,700 | 2,600 / 7,400 / 12,900 |

`random-ids`, where a client sends all of it at once, went from about 3,000 to 4,400 with one client. With 4, 32 and
128 it stayed the same, within the differences between runs.

The first table is from after the next change, all others are older. The oldest are those in the following sections up to the workloads,
except for those while somebody reads.

### One commit for several clients

If many transactions go across shards, clients now put them into a queue, and one thread commits all that are there with one
sync. It has these shards to itself, so it makes each transaction at once, without holds and votes. Transactions per
second, by turns, as the middle of three runs:

| Clients | Workload | Before | After | Postgres |
| ---: | --- | ---: | ---: | ---: |
| 1 | Payment, statement by statement | 2,700 | 3,000 | 3,200 |
| 4 | | 6,700 | 9,700 | 8,900 |
| 32 | | 12,700 | 15,400 | 15,400 |
| 90 | | 14,200 | 17,200 | 16,000 |
| 32 | `random-ids` | 21,600 | 27,900 | |
| 128 | | 26,300 | 33,300 | |

With 8 clients that send statement by statement, Postgres is still ahead: 18,300 instead of 10,700. With 16 it is 14,600 and
12,300.

If most transactions stay on one shard, the shards commit on their own as before, because each of them has a thread, and one
thread for all would be 15% to 20% slower. Changing between both ways all the time is slower than either, by 20% to 25% in
`across-50`. So it begins when five eighths of the last transactions went across shards, and ends below three eighths.
One thread that commits for all could be a limit on a machine with many CPUs. That hasn't been measured, only 4 CPUs have.

### Cheaper rows, and a program optimized as a whole

Noting a changed row now takes fewer copies, and its hash tables reserve their space at once. And a release is compiled as a
whole, together with its libraries (`lto = "fat"` in `Cargo.toml`), which takes about twice as long to compile. Before and
after ran by turns:

| | Clients | Before | After | Postgres |
| --- | ---: | ---: | ---: | ---: |
| Payments, statement by statement | 1 | 3,100 | 3,300 | 3,400 |
| | 4 | 9,200 | 10,400 | 9,400 |
| | 8 | 12,300 | 13,600 | 21,400 |
| | 32 | 12,000 | 14,400 | 16,000 |
| `batch-random-ids`, transfers | 1 | 31,900 | 36,400 | |
| | 4 | 66,100 | 75,300 | |
| | 32 | 76,800 | 88,900 | |
| `COPY` of 100,000 rows | 1 | 242 ms | 195 ms | 86 ms |

Searches by the primary key became 7% to 14% faster, and those by an index stayed the same with 4 clients and lost 5% with 32.

These numbers were taken with a faster hash function for the keys of rows. It was given up again, because a client that finds
out its secrets could choose keys that collide and stall a shard. That costs up to 3% of the batches and of `COPY`.

Two more changes came after that. The old versions of rows, which reads of a moment ago need, are now noted in several small lists
instead of one that no longer fits into the caches of the CPU. By turns, that gave 2% to 4% more payments with 4 to 32 clients. And each
prepared statement began with a copy of 29 KB of memory, now 5 KB. That made no difference that could be measured, but a connection
takes 12 KB for its state instead of 46.

### Many rows at once

A statement that changes 100,000 rows, in Postgres and in Poneglyph before and after, by turns, as the middle one of about 20 runs on
2026-12-31. One client, a table with a `bigint` as its key, or a `uuid` where it says so:

| | Before | After | Postgres |
| --- | ---: | ---: | ---: |
| `COPY` | 214 ms | **77 ms** | 87 ms |
| `INSERT … SELECT` | 237 ms | **106 ms** | 117 ms |
| the same with random UUIDs | 221 ms | **131 ms** | 249 ms |
| `UPDATE` of all rows | 287 ms | **133 ms** | 212 ms |
| `UPDATE` of a tenth of them | 63 ms | **27 ms** | 39 ms |
| `DELETE` | 227 ms | **92 ms** | 27 ms |

- **The shards write their parts side by side.** A large transaction that finds all its shards idle commits on all of them at
  once, each on a CPU of its own, with one sync for all.
- **A statement that only adds rows no longer keeps a second list of them.** It was there to find a key that is given twice. Now the shards
  find it when they commit. That needs a statement by itself, not in a transaction, and a table without `UNIQUE`.
- **Lines of `COPY` without quotes or backslashes are read in a simpler way.**
- **`UPDATE` and `DELETE` note less.** A statement by itself no longer keeps its rows for later ones, if the table has no `UNIQUE`, and
  no foreign key is about what changes. That saved up to 60 ms. Another 40 ms went because the old version of a row, which reads of a moment
  ago need, is now kept in one sorted map instead of two.
- **`DELETE` is still far behind.** Postgres only marks each row, and leaves the work to a later `VACUUM`.
- **`COPY` in a transaction** takes 72 ms and its `COMMIT` 37 ms, 80 ms and 8 ms in Postgres.

Several clients that load at the same time are still faster in Postgres. Rows per second:

| | Before | After | Postgres |
| --- | ---: | ---: | ---: |
| 4 clients, 2,000 rows for each `COPY` | 875,000 | **1,061,000** | 1,480,000 |
| 4 clients, 20,000 rows for each `COPY` | 1,000,000 | **1,260,000** | 1,910,000 |

While they load, one in a hundred `INSERT`s of a fifth client takes longer than 10 ms or 49 ms, in Postgres 5 ms or 8 ms.

Since then, a shard lets small changes go before large ones that wait. A read that finds its shard busy tries to look at it again
after a short while instead of only waiting for its turn. And a shard handles a large change in steps of 500 rows (`src/shard/job.rs`), so others can look at
it or change it in between. Other clients beside four that load 100,000 rows with each `COPY`, middle one / 99%, in milliseconds:

| | At first | Small ones first | In steps | Postgres |
| --- | ---: | ---: | ---: | ---: |
| `SELECT` by key | 30 / 188 | 11 / 62 | **0.4 / 15** | 0.1 / 2 |
| `INSERT` of a row | 41 / 200 | 15 / 88 | **1.3 / 44** | 0.9 / 8 |

The loads themselves are as fast as before, about 1.5 to 1.8 million rows per second. What is left are mostly the syncs of large
changes, which all others wait for, and large transactions that find their shards idle. Those still make their rows in one go.

### Queries

One statement after another from one client, by turns with Postgres, the middle one of about a second of runs on 2026-12-31. There
are 100,000 orders with 300,000 lines, 20,000 customers and 1,000 products, prepared statements, and Postgres has just run
`VACUUM ANALYZE`. Milliseconds:

| | Before | After | Postgres |
| --- | ---: | ---: | ---: |
| `max` of the key | 4.50 | **0.06** | 0.06 |
| `max` of a column with an index | 5.05 | **0.07** | 0.06 |
| An order with its customer | 0.21 | **0.08** | 0.07 |
| The orders of a customer with their lines | 0.25 | **0.09** | 0.08 |
| Sum of all lines for each status of their orders | 101.80 | **29.14** | 42.14 |
| Sum of all lines for each product, the 10 largest | 90.39 | **25.07** | 27.72 |
| Sum of all orders for each country of the customers | 55.61 | **13.40** | 22.56 |
| Sum of all orders for each of 20,000 customers | 59.82 | **28.15** | 27.61 |
| the same, only the 10 largest | 36.98 | **15.15** | 19.18 |
| Sum of all orders for each day | 8.85 | **9.86** | 25.12 |
| Customers without orders, `NOT EXISTS` | 35.44 | **7.27** | 9.75 |
| Customers with an open order, `EXISTS` | 20.84 | **6.93** | 6.69 |
| `IN` with the customers of a country | 2.63 | **2.04** | 1.55 |
| 200 customers, each with a subquery that counts its orders | 1.42 | **0.50** | 0.37 |
| the same for every seventh customer | 1.03 | **0.98** | 0.42 |
| 50 orders after the first 10,000, `OFFSET` | 11.15 | **0.62** | 0.63 |
| 50 orders after a certain one | 0.20 | **0.14** | 0.12 |
| Customers with 99 in their name, `LIKE` without an index | 3.24 | **0.97** | 1.15 |
| Number of all orders | 4.01 | **1.66** | 2.58 |
| Number of different customers in all orders, `count(DISTINCT)` | 10.30 | **4.39** | 5.36 |
| Sum of the orders of a day, by an index | 0.63 | **0.36** | 0.24 |
| Different customers in two queries of 5,000 rows, `UNION` | 4.45 | **3.60** | 3.00 |
| 7,200 rows by an index, most of them on disk | 2.61 | **1.02** | 0.71 |

- **`max` and `min` look at one end** of the key or an index, on each shard.
- **Joins copy no rows.** A joined row is a few numbers, which say where its parts are. The table of keys is made for the smaller side,
  and several threads look things up in it. All queries together get as many of these threads as there are CPUs, less one.
- **Small joins look at the shards directly,** as searches by key do, also as of one time.
- **Groups of all shards come together on several threads,** and finding the group of a row copies nothing.
- **`EXISTS`, `NOT EXISTS` and `IN`** that compare a column with the row around them by `=` are joins that only ask whether
  there is a partner. If there are at most three rows, each still looks for itself, and stops at the first one that it finds. That goes
  for up to 100 rows if an index helps with the other conditions.
- **An index is enough by itself** also in queries of several tables, unless something has changed since the time that they read.
- **`OFFSET` counts the rows that it leaves out** without reading more than their keys, or what the condition and computed values need. That takes the
  shards in the common order of their rows, and lets others have them every 0.2 ms.
- **A page in the order of the key or an index** reads only as many rows as it has, from all shards together.
- **Rows by an index are often near each other.** Then a scan goes from one to the next, and only the others are searched.
- **Several places in an index are read in their order.** Those next to each other become one, such as the customers 7 and 8, and a scan
  goes on to one that is near. If they are further apart, each shard has to search its own index for each, where Postgres has only one index.
- **The first rows for each of many values** are read without the others, such as the latest entries of each account. For 1,000 accounts with 100 entries
  each, a `LATERAL` query of the latest 3 takes 10 ms instead of 60, and a subquery of the latest one 4.3 ms instead of 54. That is
  still more than the 2.6 and 2.0 ms of Postgres, because each of the four shards looks for the first ones of its own.
- **`UNION` puts rows straight from each shard into the set of all,** if a side only reads a table.
- **`count(*)` looks into no row,** and `count(DISTINCT …)` keeps integers in a set of their own.
- **A query of a whole table remembers that it was large.** Before, each one first tried for 1 ms to read it in one go.
- Of 48 kinds of statements, 40 take at most 1.25 times as long as in Postgres. The slowest are adding 100 rows with one statement (2.2
  times), deleting a row by an index (1.5), and ranges in an index and a subquery for each of 200 rows (1.4). That subquery for
  rows further apart, which isn't among the 48, takes 2.3 times as long.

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
| `report-balances` | 6,700 / **600** | 20,600 / **11,100** | 20,000 / **20,500** | 79.2 / **69.9** |
| `report-transfers` | 4,400 / **800** | 13,200 / **9,800** | 16,700 / **17,600** | 17.3 / **13.3** |

- **A large query takes turns with transfers.** Each shard reads for 0.25 to 2 ms, then handles what has arrived,
  and so on.
- **With one client Postgres is much faster here,** because the query has a CPU of its own there. In Poneglyph
  each step of a transfer can meet a shard that is reading.
- **The queries are 10% to 30% slower than in Postgres.**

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

The next table compares three copies with Postgres and two standbys, of which one has to confirm each commit
(`synchronous_standby_names = 'ANY 1 (s2, s3)'`). Here every message between nodes and standbys takes 0.25 ms longer, one way, as it
might between machines in one data center. Statements per second with 1 / 8 / 32 clients, measured with `pgbench` on 2026-12-31. The clients of
Poneglyph are spread over the nodes, and those of Postgres all use the primary. "Before" is how it was when each read asked the other copies,
in a quick build without link-time optimization. The same quick build of what came next had 1,100 / 12,900 / 31,700, 490 / 3,200 / 10,000 and
170 / 900 / 2,300. The last column of Poneglyph is a release, with the changes below.

| Workload | Before | Now | Postgres |
| --- | ---: | ---: | ---: |
| `SELECT` by key | 470 / 4,200 / 13,300 | 1,600 / 13,100 / 40,700 | 24,000 / 264,000 / 213,000 |
| `UPDATE` by key | 440 / 3,300 / 9,300 | 530 / 3,100 / 9,800 | 800 / 6,700 / 19,300 |
| `BEGIN`, two `UPDATE`s, `INSERT`, `COMMIT` | 90 / 670 / 1,900 | 220 / 1,190 / 3,800 | 660 / 5,300 / 9,900 |

Most of what is left are the ways to other nodes. Two of three `SELECT`s are for a shard that another node leads, and each statement of
a transaction goes there on its own. A Postgres primary has everything itself.

Two changes brought the last part of that. Compared with a release from right before them, payments became 27% to 49% faster and reads by key
13% to 26%. Single updates stayed the same.

- The threads of clients look at a leading copy themselves, and the thread that receives a question of another node answers it.
- An `UPDATE` by key in a transaction finds its row in the copy on its own node, if that is recent enough. Not with other conditions, with
  `RETURNING`, or after `FOR UPDATE`: see [how it works](how-it-works.md).

Two more came later. With the same delay, a payment with two `UPDATE`s by one client that uses psycopg took 4.8 to 6.0 ms if one of its rows or both
belonged to a shard that another node leads, and now takes 2.6 to 3.9 ms. With `pgbench`, that is only about 3% more payments.

- A shard on the client's own node coordinates the `COMMIT`, if the transaction has a row there. Before, it was always the shard of the first row.
- Clients such as psycopg send a small number as a `smallint`, also for a `bigint` key. That now takes the same short ways as a `bigint`. On one
  node, an `UPDATE` by key in a transaction from Python so takes 60 µs instead of 85. In Postgres it is 58.

After that, a `COMMIT` across shards came to wait for other copies only once. With one client and the same delay, it takes 2.5 ms instead of 3.4 if one of
the rows belongs to a shard that another node leads, and 2.2 to 3.1 ms instead of 3.3 to 4.2 if both do. If the client's node leads both shards, it
stays at 1.4 ms. With `pgbench`, there are about 7% more payments with 1 or 8 clients and 3% more with 32.

## Indexes

Statements per second with 1 / 4 / 32 clients, on a table with 500,000 rows and an index of its column `ref`. Each statement is
prepared and was run for a second with `pgbench`, on the same machine as above. Both databases were measured by turns, and
the numbers are the middle ones of three runs, or five for the first three. Measured on 2026-12-30, except for the condition without an index. Everything is in memory. `cargo bench` doesn't have this.

| Statement | Poneglyph | Postgres |
| --- | ---: | ---: |
| `SELECT … WHERE id = $1`, by the primary key | 24,200 / 372,400 / 298,700 | 25,500 / 435,100 / 407,500 |
| `SELECT … WHERE ref = $1`, which finds one row | 19,500 / 222,400 / 136,700 | 24,400 / 374,700 / 334,700 |
| `SELECT … WHERE ref = $1 ORDER BY id DESC LIMIT 10` | 20,000 / 230,500 / 180,500 | 23,100 / 350,300 / 291,700 |
| `SELECT count(*) … WHERE ref BETWEEN $1 AND $1 + 99`, which counts 100 rows | 14,100 / 121,400 / 105,000 | 15,200 / 144,700 / 110,100 |
| `SELECT … ORDER BY ref DESC LIMIT 10` | 17,000 / 156,000 / 121,200 | 23,600 / 309,600 / 267,300 |
| A condition that no index helps with | 61 / 74 / 78 | 63 / 98 / 116 |
| `UPDATE … WHERE id = $1`, of 2,000 rows | 9,200 / 22,100 / 50,500 | 10,500 / 24,400 / 51,000 |

- **How many threads the clients have matters a lot.** `pgbench` had one for each client, but at most four (`-j 4`). If each
  of four clients is always on the same CPU as its thread in the server, nobody has to be woken up on another CPU.
  With fewer threads in `pgbench`, Postgres answered only about a fifth as many searches with four clients. Earlier versions of this
  page had such numbers, which made Postgres look slower than it is.
- With four clients the numbers of Poneglyph changed by a factor of up to four from run to run, because the system doesn't always
  keep a client and its thread together.
- A search by an index asks all four shards, and that by the primary key only one. A `SELECT` of columns of the row with a
  complete key reads it directly, without what other queries need. By turns with the version before that, it went from 19,700 / 199,000 /
  110,200 to 21,600 / 240,900 / 126,400.
- A search for a value in an index also has a direct way, if it finds at most 100 rows. It can have an `ORDER BY` of what follows in
  the index, or of the primary key, and a `LIMIT`. By turns with the version before that, the second statement went from 16,600 / 189,800 /
  81,000 to 18,900 / 223,200 / 100,600.
- **With 32 clients on the same machine, Postgres finds rows 1.4 to 2.5 times as fast.** Much of that goes into waking up clients
  on other CPUs, because some clients share a thread of Poneglyph. Up to seven clients for each CPU now have a thread of their own,
  instead of three. By turns, with 32 / 90 clients, searches by the primary key went from 200,500 / 212,400 to 302,300 / 235,200. But updates of
  a row went from 52,800 / 77,700 to 49,500 / 68,500, where Postgres has 49,800 / 49,700. `one-shard` and `random-ids` became 3% to 12% faster with
  32 clients, and 8% to 9% slower with 128.
- The filters of the store also know how the entries of an index begin. So a search for one value reads only the files that
  can have it.
- A `SELECT` doesn't wait for a message to a shard and back, if the shard is on the same node, and isn't just changing
  its rows. If it has copies on other nodes, the one here must also be sure that it leads. The thread of the client reads
  the store itself, also while a commit waits for the disk.
  Other `SELECT`s take longer than this table says.
- In the same way, the thread of a client makes a small change of one shard itself, if it has no other clients and the shard
  has nothing to do.
- Both answer the `count(*)` and the `ORDER BY` from the index alone.
- **A query that reads the whole table takes about as long as in Postgres if it is alone,** but on all four CPUs. With 32 clients
  Postgres answers about 50% more. See below.
- `CREATE INDEX` on 2 million rows took about one second on an idle database. With 16 clients that insert rows, it took two,
  and in these the inserts went down from 27,000 to about 10,000 per second.

Queries that read all 500,000 rows, one at a time, in milliseconds. These are the best of six runs. Until 2026-12-30, Poneglyph copied
every row and read all of its columns:

| Query | Poneglyph before | Poneglyph now | Postgres |
| --- | ---: | ---: | ---: |
| `SELECT count(*)` | 34 | 9 | 9 |
| `SELECT sum(n)` | 43 | 9 | 12 |
| `SELECT count(*) … WHERE n + ref = 5` | 39 | 8 | 11 |
| `SELECT id … WHERE note = 'x'` | 25 | 10 | 11 |
| `SELECT n, count(*), sum(ref) … GROUP BY n` | 41 | 18 | 21 |
| `SELECT * … ORDER BY n, id LIMIT 10` | 48 | 11 | 12 |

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
  `one-shard`. But then a `SELECT` with much to sort holds up all other clients of its CPU. Now each thread has a runtime
  of the kind that can leave its other clients to a new thread, see `OWN_THREADS` in `src/server.rs`. With one such thread for
  each CPU, updates were fastest with 64 clients, and with four for each CPU, searches with 16. So it is a mix, by now of eight.
- **jemalloc and mimalloc** made up to 10% difference then, and mostly less. By now it is more, so the server uses mimalloc.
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
