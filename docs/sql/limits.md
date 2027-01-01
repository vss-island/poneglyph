# Limits

## Sizes

<div class="filterable" data-label="Filter limits">

| What | At most |
| --- | --- |
| What a transaction writes | 24 MiB, which is a few hundred thousand short rows. [`COPY` can commit in parts](../guides/load-data.md#more-than-one-transaction) |
| Rows that one statement changes, deletes, or inserts from a query | 500,000 |
| Rows of one table that a join keeps in memory, and rows in its result | 5 million |
| Pairs of rows that a join compares | 1 billion |
| Memory for all joins, subqueries, window functions and changes of a node together | About 1 GiB |
| Queries in one statement, with all subqueries | 100 |
| Expressions in parentheses that are nested in each other | About 300 |
| Parts of an expression, such as names, values, operators and parentheses | 2,000 |
| Rows from `generate_series` | 10 million |
| An array | 64 MiB |
| A text made with `\|\|` | 16 MiB |
| The texts of a row that a query computes | 256 MiB |
| Time for a subquery that runs again and again | 5 minutes |
| Copies of a shard | 5 |
| Difference between the clocks of the machines | 10 seconds |

</div>

The number of shards is fixed when a database is created.

## Speed

- **A search without a condition on the first columns of the primary key or an index looks at every row.** It takes turns with
  transactions, and slows them down meanwhile. The whole result is built in memory.
- **While a large transaction commits, others wait** if they need the same shards: up to 50 ms for 100,000 rows and 140 ms for 250,000, on
  a machine with 4 CPUs. If a shard has copies, others also wait until most of them have the transaction. At 100 Mbit/s, that is
  2 seconds for 24 MiB. On a much slower network, the copies can choose a new leader meanwhile, and the transaction may never go
  through. So write less at a time there.
- **A transaction across shards can need two disk syncs,** one after another, before the caller gets its answer. It needs one if all
  shards are on one node, have no copies and aren't busy. Within a shard it always needs one.
- **Changes of the same row across shards take turns,** unless they [only add to it](../guides/design-tables.md#keep-busy-rows-cheap).

## Long reads

A `REPEATABLE READ` or `SERIALIZABLE` transaction and `pg_dump` read everything as of one time, that of their first statement that
reads or writes rows. For that, each shard keeps the rows in memory
that others replace or delete meanwhile, up to a fixed amount. If it is too much, the transaction fails with `40001`.

- With up to 16 shards and copies of shards on a node, that is 16 MiB for each. With more, they share 256 MiB, but each has at least 1 MiB.
- While a transaction of the same node needs them, it is up to four times as much, if the machine has at least 8 GiB of memory.
- Other nodes of a cluster don't know of the transaction, so there it stays at the smaller amount.
- If somebody uses `TRUNCATE` for a table meanwhile, or makes one, reading that table fails with `40001` too. In Postgres it would look empty.

## Disk and memory

- An index of the stores is kept in memory. It grows by a few bytes for every row.
- What was read last from disk stays in memory too, up to an eighth of the memory of the machine or container.
- The logs are never shortened, so what was deleted from a table is still in them. Together with the stores, a database takes up
  almost three times the size of its logs.
- A backup is about as large as the logs, and isn't compressed.
- Each shard needs up to about 20 open files. With very many shards, raise the limit of the process.

## Security

- As long as no user has a password, everybody on the same machine can connect as any user, so [rights](roles.md) don't limit anybody.
- A certificate for TLS is only read when the server starts, and clients can't use one instead of a password.
- Somebody without a password can't read or change anything, but can make the server hold a large message for up to a minute. So let only
  networks that you know reach the port, for example with a firewall.
- The connections between nodes are encrypted, with a key that is in the cluster file.
- Files on disk and backups aren't encrypted.

## Several machines

- A node can't be taken out of the cluster file, but all its shards can move away. Shards don't move by themselves, and a node that starts
  again doesn't get back the shards that it led.
- If copies on two machines have lost the same part of their logs, their shard waits, because that part may have been confirmed. It also
  waits if a copy loses its vote file while only one other copy counts, for example because the third one was damaged just before. There is
  no command yet to go on without it.

[What is supported](support.md) lists the SQL that is missing.
