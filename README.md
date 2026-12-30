# Poneglyph

A SQL database written in Rust, which speaks the protocol of Postgres and can shard across machines. It is a
general one, whose tables are all your own, and it is made to be good at ledgers: transactions across shards that
never happen in part, sums that every reader sees as of one instant, and an append-only log of everything.

**Status:** it runs on one or several machines, as a server for Postgres clients or as an embedded Rust
library. There are backups and copies of the shards on other machines, but no passwords yet, and the on-disk format may
still change. Don't keep real money in it.

## Start it

```sh
cargo run --release -- /tmp/ledger
psql -h 127.0.0.1
```

A ledger can be three tables:

```sql
CREATE TABLE accounts (
    id uuid PRIMARY KEY, name text NOT NULL, balance bigint NOT NULL DEFAULT 0 CHECK (balance >= 0)
);
CREATE TABLE payments (id uuid PRIMARY KEY, effective_at timestamptz NOT NULL, note text);
CREATE TABLE entries (
    account uuid, effective_at timestamptz, payment uuid, amount bigint NOT NULL,
    PRIMARY KEY (account, effective_at, payment)
);

INSERT INTO accounts VALUES
    ('0194d3c0-0000-7000-8000-00000000000a', 'the shop', 0),
    ('0194d3c0-0000-7000-8000-00000000000b', 'Alice', 2500);
-- What Alice starts with is an entry too.
INSERT INTO entries VALUES
    ('0194d3c0-0000-7000-8000-00000000000b', now(), '0194d3c0-0000-7000-8000-0000000000fe', 2500);
```

A payment changes both balances and has an entry on each side, all in one transaction:

```sql
BEGIN;
INSERT INTO payments VALUES ('0194d3c0-0000-7000-8000-0000000000ff', now(), 'coffee');
UPDATE accounts SET balance = balance - 950 WHERE id = '0194d3c0-0000-7000-8000-00000000000b';
UPDATE accounts SET balance = balance + 950 WHERE id = '0194d3c0-0000-7000-8000-00000000000a';
INSERT INTO entries VALUES
    ('0194d3c0-0000-7000-8000-00000000000b', now(), '0194d3c0-0000-7000-8000-0000000000ff', -950),
    ('0194d3c0-0000-7000-8000-00000000000a', now(), '0194d3c0-0000-7000-8000-0000000000ff', 950);
COMMIT;
```

- **If the first `UPDATE` fails with 23514, Alice has too little.** Then send `ROLLBACK`. The `CHECK` also holds at
  the `COMMIT`, because it is made there again. A `SELECT` before the payment doesn't give you that. For a limit
  that only some payments have, add it to the `UPDATE`, such as `AND balance >= 950`, and look whether it has changed a row.
- **If `COMMIT` fails with 40001,** another payment has just spent Alice's money. Send the whole transaction again,
  and the `UPDATE` will tell you. Payments that only meet at the same account don't fail.
- **The id of the payment comes from your application.** After a lost connection, look for it in `payments` to
  know whether the payment was made. If you send it all again anyway, it can't be made twice, because `COMMIT` fails
  with 23505.
- **`effective_at` can be in the past.** It is a column like any other, and a balance at some date is the sum of the
  entries up to then.

## Several machines

The shards of one database can be on several machines, which are called nodes. Each node has its own
shards and can answer every query.

```sh
poneglyph --new-cluster cluster.txt --nodes db1:5433,db2:5433,db3:5433 --shards 24
```

Every shard is on three nodes, and any one of them can be lost without losing a confirmed transaction. With
`--copies 5`, that goes for any two of five nodes. With `--copies 1`, or if there are only two nodes, each shard
is only on one.

Copy that file to every machine, and start each node there with its own number:

```sh
poneglyph --cluster cluster.txt --node 1 --create /var/lib/poneglyph   # on db1, the first time
poneglyph --cluster cluster.txt --node 1 /var/lib/poneglyph            # on db1, from then on
```

If a machine is lost, add another one and give it everything that the lost one had. The database stays in use
meanwhile. Add a line such as `node 4 db4:5433` to the file on every machine, restart the nodes one after
another, and start the new one with `--create`. Then:

```sh
poneglyph --cluster cluster.txt --replace-node 1 --with 4
```

Other commands show where the shards are, and change it:

```sh
poneglyph --cluster cluster.txt --show-shards
poneglyph --cluster cluster.txt --move-shard 5 --to 3            # lets node 3 lead shard 5
poneglyph --cluster cluster.txt --move-shard 5 --from 2 --to 4   # moves the copy of node 2
poneglyph --cluster cluster.txt --set-copies 3                   # if there was only one of each shard
```

If one of them fails, for example because a machine is restarted at that moment, run it again.

- **Keep the file secret.** It has the private key that protects the connections between the nodes.
  Whoever has it can read and change everything. Clients still connect without passwords, so each node
  accepts them only from its own machine.
- **Without `--create`, a node never starts empty.** If its disk wasn't mounted, that would look like a
  new node, and its data would seem to be gone.
- **Never run a node twice.** The other nodes remember the newest start of each node, and refuse older
  copies and nodes that were created a second time. Those then stop, and can't be started again. But a copy that can't reach any
  other node doesn't find out, and still answers clients on its own machine.
- **Let only the nodes reach the port for nodes,** for example with a firewall. Strangers can't read or
  change anything there, but they can keep nodes from connecting again.
- **Moving a shard** that only one node can have copies it while it is in use, and stops it only for the last part. That is about a
  MiB, or more if new data arrives faster than it can be copied. Transactions that it is working on at
  that moment may be reported with an unknown outcome. If a machine fails before the shard has stopped,
  the shard stays where it was, and you have to ask for the move again. After that, the move goes on by
  itself when both machines are back.
- **Copies** agree through Raft. One of them leads and does the work, and a
  transaction is confirmed once more than half of them have it on disk. If the leader is lost, another copy
  takes over, usually within two seconds, and has everything that was confirmed. A node that comes back catches
  up by itself. While half of the copies or more can't be reached, the shard doesn't answer at all.
- **Replace a lost node soon.** The others go on without it, but with three copies they stop if a second one is
  lost before that. This doesn't happen by itself. The new node needs a number of its own, because the
  others would refuse an empty node with the old one. The line of the lost node has to stay in the file.
- **Damaged files of a copy repair themselves.** The node keeps what is intact and gets the rest from the leader, and
  meanwhile the copy elects nobody who may lack what it has lost. That needs a leader, or a copy that can
  become one because it has everything. If it is this copy that the others need for that, the shard waits for
  them instead of losing something. What was cut off a log stays next to it as `shard-NNNNN.damaged-…` until the copy
  has it again.
- **Moving a copy** stops nothing. The new one gets the whole log and counts once it has almost
  everything, and only then the old one goes. So a shard never has fewer copies than before.
- **With one copy,** the shards of a node are away while it is. Transactions and queries on
  other shards carry on, but a query over all shards fails.
- **When a node is lost**, however many copies there are, a transaction that was running may be
  reported with an unknown outcome (`08007`). Send it again with the same ids. If it had an `UPDATE` or
  `DELETE`, look first whether it was made, because those would do their work a second time. A new row
  with an id of its own in the same transaction tells you, and stops a second time too.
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

On one machine with 4 CPUs, a backup of 496 MiB took one second.

## Speed

Payments are still slower than in Postgres 16 with the same durability. On one machine with 4 CPUs and 32 or 128
clients, Postgres posts two to four times as many per second, and up to seven times as many in large transactions.
If most payments change the same few accounts, both are about equally fast.
[docs/benchmarks.md](docs/benchmarks.md) has the numbers and the reasons, and `cargo bench` measures them again.

## What it guarantees

- **Transactions are whole.** One can change many rows of several tables, on any shards. All of it happens at the
  same moment or none of it does, even if the machine loses power halfway.
- **An answer is final.** Once `COMMIT` has succeeded, everything is synced to disk.
- **A `SELECT` sees one instant,** on all shards and in all of its tables. It sees every transaction
  that was confirmed before it was sent. So if payments only move money, the sum of all balances never changes, no
  matter how many payments are being made.
- **Changes don't get lost.** If two transactions change the same row, the second one changes what the first
  one has made of it, or fails.
- **A primary key is there once** in the whole database, so a request with an id of its own can't
  happen twice.
- **Damaged data is refused, never used.** If there are other copies, it is replaced by theirs.

`SELECT`s in a transaction aren't checked again at the `COMMIT`. If a change depends on rows that were read, read them
with `FOR UPDATE` at the end of the `SELECT`. Then the `COMMIT` fails if one of them has changed since. For a condition on
the changed row itself, an `UPDATE` that has it in its `WHERE` is faster if many change the same row. Look whether
it changed one. An `UPDATE` without the condition isn't enough, because it reads the row again.

## SQL

| | |
| --- | --- |
| Statements | `CREATE TABLE`, `CREATE INDEX`, `ALTER TABLE`, `ALTER INDEX … RENAME`, `DROP TABLE`, `DROP INDEX`, `INSERT` with `VALUES` or `SELECT`, `RETURNING` and `ON CONFLICT` with `DO NOTHING` or `DO UPDATE`, `UPDATE` and `DELETE` with `WHERE` and `RETURNING`, `SELECT` with `DISTINCT`, `DISTINCT ON`, `JOIN`, `WHERE`, `GROUP BY`, `HAVING`, `WINDOW`, `ORDER BY`, `LIMIT`, `FOR UPDATE` and subqueries, `UNION`, `INTERSECT` and `EXCEPT`, `VALUES` as a query, `WITH` before each of these, `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`, `ROLLBACK TO`, `BACKUP TO` |
| Constraints | `PRIMARY KEY`, which every table needs, `NOT NULL`, `CHECK`, `UNIQUE`, `REFERENCES` |
| Types | `boolean`, `smallint`, `integer`, `bigint`, `numeric`, `text`, `varchar`, `uuid`, `timestamptz`, `date`, and in queries also arrays of these |
| Operators for arrays and patterns | `= ANY`, `<> ALL` and the like with an array or a subquery, `ARRAY[…]`, `ARRAY(SELECT …)`, `[1]`, `\|\|`, `LIKE` and `ILIKE` with `ESCAPE`, `~`, `~*`, `!~`, `!~*` |
| Aggregate functions | `count`, `sum`, `avg`, `min`, `max`, `bool_and`, `bool_or`, `every`, `array_agg` and `string_agg` with `ORDER BY`, each also with `DISTINCT` and `FILTER` |
| Window functions | `row_number`, `rank`, `dense_rank`, `ntile`, `lag`, `lead`, `first_value`, `last_value`, `nth_value`, and the aggregate functions with `OVER` |
| Other functions | `uuidv7`, `uuidv7_beside`, `gen_random_uuid`, `now`, `current_date`, `coalesce`, `abs`, `lower`, `upper`, `length`, `cardinality`, `array_length`, `array_lower`, `array_upper`, `array_to_string`, `json_build_object` with a `text` as its result, `current_setting`, `set_config` |
| Functions that return rows | `unnest`, also of several arrays, `generate_series` of numbers and `generate_subscripts`, in `FROM`, with `WITH ORDINALITY`, or next to other columns in the output |

The primary key and the indexes decide how fast a table can be searched. That of `entries` above begins with the account and the
date:

```sql
SELECT sum(amount) FROM entries WHERE account = $1 AND effective_at <= '2026-06-30';
SELECT amount FROM entries WHERE account = $1 ORDER BY effective_at DESC LIMIT 1;
```

- **Rows are kept in the order of the primary key**, and those with the same first column are together on one
  shard. So both queries go to one shard. The first reads only the entries that it adds up, and the
  second only one.
- **What helps** are conditions on the first columns of the key: `=` and `IN` on any number of them, and then
  `<`, `<=`, `>`, `>=` or `BETWEEN` on the next one. The same goes for the columns of an index. Other searches look
  at every row.
- **`CREATE INDEX ON payments (reference)`** finds rows by other columns than the primary key. It also makes
  `ORDER BY … LIMIT` read only the first rows, in both directions, and speeds up joins, and deletions of rows that others
  refer to.
  - An index is on the same shard as its rows. So a search with it asks all shards, unless it has the columns
    that decide the shard too.
  - It never makes anybody wait. `CREATE INDEX` returns at once, and the shards fill the index beside
    their other work. Until that is done, searches look at every row, as before.
  - If several indexes help, the one that has the most columns with a condition is used, whatever the number of rows
    that it finds. If that is most of the table, it is slower than without an index.
  - Many transactions can't add to a row at once if the column that they change is in an index. So don't index a
    balance.
  - An index always has the order of the bytes. So `varchar_pattern_ops` and `text_pattern_ops` are accepted and change
    nothing.
  - `CREATE UNIQUE INDEX` doesn't exist, see `UNIQUE` below. Indexes with `WHERE`, `INCLUDE`, `DESC` or expressions don't
    exist.
- **`PARTITION BY HASH (…)`** after the columns chooses others from the primary key to decide the shard. Use it
  if the first column has few different values, such as a country, because all rows of one country would be on
  the same shard: `CREATE TABLE … (…) PARTITION BY HASH (country, id)`. A search for one country
  then asks all shards, and still reads only the rows of that country. There are no `PARTITION OF` tables.
- Tables from before this order existed keep working, but only a complete key is looked up there. Copy the rows
  into a new table to change that.

- **Conflicts show up at `COMMIT`.** A duplicate key inside `BEGIN` is an error of `COMMIT`.
  `ON CONFLICT DO NOTHING` counts its rows before it knows which ones will be skipped.
- **`SAVEPOINT`** lets an application go back to a point in a transaction, also after an error. While there is one, each
  `INSERT` and `UPDATE` looks at once whether a key or a `UNIQUE` value is taken and whether the row that a `REFERENCES`
  asks for is there. So an application can catch that error, go back and do something else. The `COMMIT` checks it again,
  because others can be faster.
  - Only the `COMMIT` can tell whether a row is missing that an `INSERT … ON CONFLICT DO NOTHING` from before the first
    savepoint may have made.
  - That is one more read per statement. Each savepoint also makes a list of all rows that the transaction has written
    so far, and together these can have about 70,000 to 100,000 rows. `RELEASE` those that aren't needed any more.
  - So a savepoint for each row gets slow in a long transaction: 1,000 rows take well under a second more, but 10,000
    rows take about half a minute. `COMMIT` now and then, or use `ON CONFLICT` instead.
- **Joins** can be inner, left, right, full or cross joins, with `ON`, `USING` or commas. All tables are
  read as of the same instant. If a join asks for the first columns of a primary key or an index, only the rows with
  those values are read. So follow ids where you can:
  `orders JOIN payments ON payments.id = orders.payment WHERE orders.id = 7` reads two rows.
- **`UPDATE … FROM` and `DELETE … USING`** don't exist yet.
- **A `CHECK`** can be about several columns of a row, such as `CHECK (balance - held >= 0)`, but not about the time or
  about other rows. As in Postgres, a condition that comes out as null is met.
- **`UNIQUE`** can be about one or more columns, as in `reference text UNIQUE` or `UNIQUE (account, number)`. It can
  also be added later with `ALTER TABLE`. As in Postgres, any number of rows can have a null there, and it makes an index.
  - Whether a value is free is checked at the `COMMIT`, which fails with the error 23505 if it isn't. So
    what a transaction has inside doesn't matter, and two rows can swap their values.
  - Which row has a value is on a shard that depends on the value. So a transaction that sets or frees one usually has
    one more shard for each constraint. If what has to be unique can be the primary key, that is faster.
  - `ON CONFLICT` can name the columns of a `UNIQUE` constraint. Without `BEGIN`, it tries again by itself if
    somebody else takes the value first, and otherwise the `COMMIT` fails with the error 40001.
  - `DEFERRABLE`, `NULLS NOT DISTINCT` and foreign keys to a `UNIQUE` constraint don't exist.
- **`REFERENCES`** and `FOREIGN KEY` refer to the primary key of another table, or of the same one. The row that a new row
  refers to can change at the same time, so an entry can refer to a busy account.
  - Whether that row is there is checked at the `COMMIT`, which fails with the error 23503 if it isn't.
    `INSERT … ON CONFLICT DO NOTHING` needs it also for a row that is skipped.
  - A `DELETE` fails at once if there are rows that refer to one of its rows. To find them, it reads the whole
    other table, unless the foreign key is at the start of its primary key or of an index.
  - With `DEFERRABLE INITIALLY DEFERRED`, a `DELETE` and a savepoint don't look at the foreign key either, so the statements
    of a transaction can come in any order. The `COMMIT` checks everything. `SET CONSTRAINTS` changes this for the rest of the
    transaction, and `SET CONSTRAINTS ALL IMMEDIATE` also checks at once what has waited.
  - `ON DELETE CASCADE`, `SET NULL` and `SET DEFAULT` don't exist. Delete the other rows first, or last if the foreign key is
    deferred. That can be in the same transaction.
- **`DROP TABLE`** and `DROP INDEX` happen on all shards at the same moment, and wait for nobody.
  - A transaction that has changed the table and isn't done yet fails at the `COMMIT` with the error 40001. In Postgres,
    the `DROP TABLE` would have waited for it.
  - The disk space of the stores is freed soon after that, but the logs keep everything. So a table that was dropped by
    mistake is still in a backup, even in one that was made later: restore it to the time before.
  - Inside `BEGIN`, a new table can take the place of the old one with the same name.
  - With `CASCADE`, tables that refer to the dropped one stay, and lose their foreign key.
- **`ALTER TABLE`** takes as long for a huge table as for an empty one, except for new constraints, because no row is written again. It waits for nobody, happens on
  all shards at the same moment, and can have several changes, or several of them inside `BEGIN`:
  - `ADD COLUMN`, also with `DEFAULT`, `CHECK` and `REFERENCES`. The rows that are there have the default, and `now()` is the
    time of the `ALTER TABLE` for them. `NOT NULL` needs a default, and `uuidv7()` can only become the default afterwards.
  - `DROP COLUMN`, with the indexes and constraints that it is in. Its values keep their space until a row changes.
  - `RENAME` of a table, a column or a constraint, and `ALTER INDEX … RENAME TO …`.
  - `ALTER COLUMN` with `SET DEFAULT`, `DROP DEFAULT` and `DROP NOT NULL`.
  - `ALTER COLUMN … TYPE` for types that have all values of the old one: from `smallint` to `integer` to `bigint`, a longer
    `varchar` or `text`, and a `numeric` with more digits before the point, or without a limit.
  - `DROP CONSTRAINT`, but not for the primary key.
  - `ADD CONSTRAINT` with `CHECK` or `FOREIGN KEY`, and `SET NOT NULL`. These have to read the whole table, while others go on
    writing. The constraint holds for new rows from the start, and goes away again if an old row breaks it.
    - They need an `ALTER TABLE` without `BEGIN` and without other kinds of changes, unless the transaction has created the
      table. With `NOT VALID`, a constraint is only for new rows, and can be added in a transaction. `VALIDATE CONSTRAINT` checks the
      old rows later.
    - If the server stops in between, the constraint stays as `NOT VALID`. Run `VALIDATE CONSTRAINT`, or `SET NOT NULL` again.
    - For a foreign key, neither table can have more than 5 million rows, the limit for a join. Without a check it can.
    - Transactions that have deleted rows of the table that a new foreign key refers to, and aren't done yet, fail at the
      `COMMIT` with the error 40001. `VALIDATE CONSTRAINT` does the same.
  - `ADD UNIQUE`, also for several columns. The values of the old rows are filled in a bit at a time, about 130,000 rows per
    second in a small trial, while others go on writing. If two rows have the same values, the constraint goes away again.
    - It needs an `ALTER TABLE` without `BEGIN`, unless the transaction has created the table.
    - `ADD COLUMN … UNIQUE` works inside `BEGIN` for every table, but can't have a default.
    - Transactions with `BEGIN` that change the same rows meanwhile can fail at the `COMMIT` with the error 40001.
    - Meanwhile the constraint already holds for new rows and those that have been filled in, but `ON CONFLICT` can't name it
      yet. If the server stops in between, it stays like that. `VALIDATE CONSTRAINT` fills in the rest, which is not so in Postgres.
    - `ADD CONSTRAINT … USING INDEX` doesn't exist.
  - A transaction can't use the rows of a table any more once it has altered it, and can't alter a table whose rows it
    has changed. That doesn't go for a table that it has created itself. Other transactions that have changed rows of
    the table and aren't done yet fail at the `COMMIT` with the error 40001, as with `DROP TABLE`.
- **`ON CONFLICT (…) DO UPDATE`** adds to a total, or makes it if it isn't there. Many transactions can do this
  with the same total at once, and none of them has to try again:

  ```sql
  INSERT INTO totals (account, day, total) VALUES ($1, $2, $3)
  ON CONFLICT (account, day) DO UPDATE SET total = totals.total + excluded.total;
  ```

- **An `UPDATE` or `DELETE` runs twice.** First it tells you how many rows it has found. At the `COMMIT` each of
  these rows is changed again, as it is then. So others can change the same rows in between, and nobody waits.
  `ON CONFLICT DO UPDATE` does the same, and also decides again whether to insert or to change the row.
- **`COMMIT` fails with the error 40001** and writes nothing if that isn't what you were told. Then run the
  whole transaction again. It happens if somebody else has changed a row in between, and
  - the row doesn't match the `WHERE` any more, is gone, or can't be changed like this any more, for example
    because of a `CHECK`,
  - or your transaction has seen the new row, through `RETURNING` or by reading it after the change,
  - or it has changed the primary key of the row, or deleted the row and made a new one with that key,
  - or it has deleted a row, and another transaction has made one that may refer to it,
  - or it has very long or very many `UPDATE`s, with more than 64 KiB for one or 4 MiB of work for all.

  In Postgres the second transaction would have waited instead. An `UPDATE`, `DELETE` or `ON CONFLICT DO UPDATE`
  without `BEGIN` tries again by itself, for up to 10 seconds.
- **Subqueries** can be a value, such as `(SELECT max(day) FROM entries)`, or stand after `IN`, `NOT IN`, `EXISTS` or `FROM`.
  They work in every statement that reads or changes rows.
  - A statement and all of its subqueries see the same instant. A subquery that doesn't use columns of the query around
    it runs once, before that one.
  - A subquery can use these columns, as in `SELECT id, (SELECT sum(amount) FROM entries WHERE account = accounts.id) FROM accounts`
    or `WHERE NOT EXISTS (SELECT 1 FROM entries WHERE account = accounts.id)`. It has one result for each different list
    of the values that it uses. For up to 3 of these, it runs for each. For more, it reads its tables only once, and looks
    up up to 10,000 values by the primary key or an index. That needs memory for what it reads, or only for the sums if all
    it does with the columns around it is to compare them by `=`.
  - It also runs for each of these lists if the primary key or an index finds the rows of each one faster by its order or by
    a condition other than `=`, as for the last price before a day.
  - It still runs for each of these lists if there isn't enough memory for that, if it has another such subquery within
    it, or if a query in its `FROM` or the `ON` of a join in it uses these columns. That can take long if it has to read
    many rows every time. After 5 minutes it fails, but it only looks at the clock between two runs.
  - An `UPDATE` or `DELETE` with such a subquery only fits the version of the row that it has seen. If another
    transaction has changed that row, the `COMMIT` fails with the error 40001.
  - Such a subquery can't stand in `RETURNING`, in `ON CONFLICT`, or in the `ON` of an outer join, and an aggregate function
    in it can't be about columns of the query around it alone. `(SELECT accounts.*)` can't name a table of the query around it.
  - `WHERE id IN (SELECT …)` looks up up to 10,000 values by the primary key or an index. With more, it reads every row.
  - In `SELECT * FROM (SELECT account, sum(amount) FROM entries GROUP BY account) AS totals WHERE account = 7`, only the
    entries of one account are read. That works for columns that the inner query shows as they are, if it has no `LIMIT`.
  - An expression with a subquery in `GROUP BY` has to be written in the same way in the rest of the query, also with the
    same names of tables in front of columns.
  - What a subquery has read isn't checked again at the `COMMIT`. If two clients run
    `UPDATE accounts SET balance = (SELECT sum(amount) FROM entries WHERE …)` while entries are added, the older sum can
    stay. `balance = balance + …` can't get lost in this way.
- **`WITH`** gives names to queries, as in
  `WITH totals AS (SELECT account, sum(amount) AS total FROM entries GROUP BY account) SELECT * FROM totals WHERE account = 7`.
  - A query that is read once does the same as in `FROM`, so this one only reads the entries of one account. One that is
    read more often, or has something random such as `uuidv7()`, runs once, and its rows are kept in memory. With
    `MATERIALIZED` that is always so. `NOT MATERIALIZED` changes nothing.
  - A query that is kept, or that stands in `FROM`, runs as a whole. So a division by zero in one of its rows can also fail a
    statement that wouldn't need that row, for example because of its `LIMIT`. Postgres may stop before that.
  - `WITH RECURSIVE` doesn't exist, and `INSERT`, `UPDATE` and `DELETE` can't stand in the parentheses.
- **`SELECT DISTINCT`** does the same as `GROUP BY` with all columns of the result, so the shards already leave out most
  of the equal rows. With `DISTINCT ON`, each shard only keeps the first row for each value, as in
  `SELECT DISTINCT ON (account) * FROM entries ORDER BY account, id DESC` for the last entry of every account. For
  `count(DISTINCT …)` they send every different value once for each group, so that needs memory for all of them.
- **Window functions** compute something for each row from others, such as a balance after every entry with
  `sum(amount) OVER (PARTITION BY account ORDER BY id)`.
  - All rows that the query reads come to the node that got it, and stay in memory while it sorts them and computes the
    functions. A `LIMIT` doesn't change that. So for the last row of each account, `DISTINCT ON` is faster than `row_number()`.
  - In `SELECT * FROM (SELECT account, id, sum(amount) OVER (PARTITION BY account ORDER BY id) FROM entries) AS x WHERE account = 7`,
    only the entries of one account are read. That works for columns that every function in the inner query has in its
    `PARTITION BY`, except for those of type `numeric`.
  - Frames can be `ROWS`, `GROUPS` or `RANGE`. How far a `RANGE` goes can be given for numbers, but not for dates, because
    there is no `interval`.
  - What the functions need is computed for every row, even where a function doesn't look at it. So
    `lag(amount, 1, 1 / (id - 1))` fails if there is a row 1, although only the first row needs the third value.
  - `percent_rank`, `cume_dist`, `EXCLUDE` and `DISTINCT` in a function with `OVER` don't exist.
- **`UNION`, `INTERSECT` and `EXCEPT`**, each also with `ALL`, read all of their queries at the same instant, but one after
  another.
  - `SELECT … UNION ALL SELECT … ORDER BY day DESC LIMIT 20` reads no more than 20 rows for each of the queries, if an
    index or the primary key has that order. A condition on the result, such as on a `UNION` in `FROM`, goes into each query
    whose columns are shown as they are.
  - Otherwise, all rows of a query are kept in memory while they are put together with the others.
  - The types of the columns are matched for two queries at a time, from the left, as in Postgres. So
    `SELECT NULL UNION SELECT NULL UNION SELECT 1` fails, because the first two make it a text.
- **`INSERT … SELECT`** first runs the whole query, which doesn't see the new rows. `ON CONFLICT` and `RETURNING` work as with
  `VALUES`. What the query has read isn't checked again at the `COMMIT`, as for subqueries. The new rows have to fit into one
  transaction, and the query can't return more than 56,173 rows, also if `ON CONFLICT` would skip them. So copy a large
  table in parts.
- **System tables** such as `pg_class`, `pg_attribute` and `pg_constraint` show the tables like in Postgres, so `\d` and
  most other commands of `psql` for looking around work. `'entries'::regclass`, `to_regclass`, `format_type`, `pg_get_indexdef`
  and `pg_get_constraintdef` work too.
  - Tables that exist only for features that Poneglyph doesn't have, such as `pg_trigger`, are empty. `pg_proc` is empty
    too. Of `information_schema`, there are only `tables` and `columns`.
  - The sizes of tables aren't known, so `\dt+` leaves them out. Names in system tables have the type `text`.
  - `oid` and `regclass` exist only in queries. A column of a table can be a `bigint` instead, and a `CHECK` can't
    look at the system tables.
  - With several nodes, a query such as `SELECT id::regclass FROM t` brings the columns that it needs to the node that got
    it, because the shards can't look up names.
- **SQLAlchemy** works with psycopg2, psycopg and pg8000. It can make tables, read which ones there are, and use nested
  transactions. There are no sequences, so an integer key needs `autoincrement=False` and numbers of your own. A `uuid`
  key works with `default=uuid.uuid4`.
- **Alembic** works too, also if it runs many migrations in one transaction. A constraint for a table that had rows before
  that needs `with op.get_context().autocommit_block():`.
- **Arrays** save round trips: `WHERE id = ANY ($1)` finds many rows with one prepared statement, and uses the primary key
  or an index like `IN`. `INSERT INTO entries SELECT * FROM unnest($1::int[], $2::bigint[], …)` inserts many.
  - asyncpg for Python looks up array types other than `text[]` in the system tables with a `WITH RECURSIVE`, which
    doesn't exist yet. So write `= ANY ($1::text[]::uuid[])` there.
  - They exist only while a query runs, with one dimension and up to 64 MiB. A column of a table can't have an array.
  - `array_agg` and `string_agg` bring all of their values to the node that got the query. They can't have `OVER`.
  - `unnest` and `generate_series` can't use columns of other tables in the same `FROM`. In the output of a query
    they can use its columns, but not each other or window functions. `generate_series` makes up to 10 million numbers.
- **Regular expressions** (`~`) always take a time in proportion to the text, so no pattern can block a shard. What can't work
  that way is refused, which is mainly `\1` and `(?=…)`. Classes such as `\w` and `[[:alpha:]]` have all of Unicode, and
  `\d` has only `0` to `9`, as in Postgres with the locale C.UTF-8.
- **`SELECT … FOR UPDATE`** is for one table, without `GROUP BY`. It makes nobody wait, not even another one for the
  same row. Instead, the `COMMIT` fails with the error 40001 if another transaction has changed or deleted a row that it
  returned. It says nothing about rows that it didn't find, so new ones can appear. `FOR SHARE` does the same.
- **A transaction sees its own changes.** But reading a table after `ON CONFLICT DO NOTHING` in the same
  transaction is an error, unless the transaction has created that table.
- **`CREATE TABLE` in a transaction** makes a table that the transaction can fill, read, alter and drop at once. If somebody else
  has made a table or an index before the `COMMIT`, that fails with the error 40001, but only if the transaction has
  written rows to its new tables.
- **Times and dates are in UTC.** `current_date` and a cast from `timestamptz` to `date` give the day in UTC. A `date` can
  be from the year 1 to 262142. A number of days can be added and subtracted, and the difference of two dates is a
  number of days. There is no `interval`.
- Anything else that isn't supported is an error too, and never ignored.

`uuidv7_beside(id)` makes an id on the same shard as another one. A transaction within one shard needs one disk sync
instead of two, so this makes payments between accounts that often trade with each other faster.

## Rust

The database can also run inside your program. It has the same SQL there:

```rust
use std::sync::Arc;

use poneglyph::{Database, Uuid, Value};

# let dir = tempfile::tempdir()?;
# let path = dir.path();
let database = Arc::new(Database::create(path, 16)?);
let mut connection = database.connect()?;
connection.run("CREATE TABLE accounts (id uuid PRIMARY KEY, balance bigint NOT NULL)")?;

let (alice, shop) = (Uuid::now_v7(), Uuid::now_v7());
let open = "INSERT INTO accounts VALUES ($1, $2)";
connection.query(open, &[Value::Uuid(alice), Value::Int(25_00)])?;
connection.query(open, &[Value::Uuid(shop), Value::Int(0)])?;

connection.run("BEGIN")?;
let take = "UPDATE accounts SET balance = balance - $2 WHERE id = $1 AND balance >= $2";
let taken = connection.query(take, &[Value::Uuid(alice), Value::Int(9_50)])?;
assert_eq!(taken.count, 1);
let give = "UPDATE accounts SET balance = balance + $2 WHERE id = $1";
connection.query(give, &[Value::Uuid(shop), Value::Int(9_50)])?;
connection.run("COMMIT")?;

let result = connection.query("SELECT balance FROM accounts ORDER BY balance", &[])?;
assert_eq!(result.rows, [[Value::Int(9_50)], [Value::Int(15_50)]]);
# Ok::<(), Box<dyn std::error::Error>>(())
```

## How it works

Each shard is an actor. It owns its rows and its own log, and handles one message at a time, so there are no
locks. Messages that arrive while the disk is syncing are handled together with the next sync. If a
transaction writes to more than one shard, they send each other messages, and each holds its part until one
of them logs the decision. `src/shard.rs` describes that protocol.

A read sees every transaction that was confirmed before the read was sent. A `SELECT` that looks at every
shard sees all of them at the same instant, and leaves out what is written while it runs. The clocks of the shards
don't have to agree for that, and `src/shard.rs` describes how it works.

An `UPDATE` or `DELETE` first reads its rows, with the time at which each was written. The shards check
at the commit that these are still the rows that are there. For a `SELECT` that has just begun, a shard
keeps the rows that were replaced last in memory (`src/old_rows.rs`).

The log is the truth, and each shard also has a store, which is a small log-structured merge tree.
New rows collect in memory, go to disk as sorted files when there are enough, and are merged into bigger files
bit by bit. Opening a database replays only the end of each log. `src/store/mod.rs` describes how that
survives crashes.
If a store is lost, it is made again from the log.

A SQL connection keeps the writes of its transaction until `COMMIT` and then sends them all at once,
so nobody waits for a client that is thinking. For a `SELECT`, each shard filters, sums and sorts its
own rows, and the results are merged. If that takes long, the shard does it in short steps and goes on
with other work in between, but the result is still as of one time. The tables of a join are put together
on the node that got the query. If the conditions name the columns that decide the shard, only that shard is asked.

| File | Contents |
| --- | --- |
| `src/connection.rs` | SQL for Rust programs |
| `src/question.rs` | What can be asked of a shard, with the type of each answer |
| `src/ledger.rs` | The shards of a node, and the files on disk |
| `src/actor.rs` | Mailboxes and threads |
| `src/cluster/` | The connections to other nodes, and the files that describe a cluster, described in [docs/network-format.md](docs/network-format.md) |
| `src/shard.rs`, `src/shard/` | One shard's rules and the cross-shard protocol, without threads or files |
| `src/state.rs` | What a shard knows: undecided transactions in memory, the rest in its store |
| `src/indexes.rs` | What is in an index. Each shard makes those of its own rows |
| `src/backup.rs` | Backups and restoring them, described in [docs/backup-format.md](docs/backup-format.md) |
| `src/store/`, `src/entry.rs` | The store and what is in it, described in [docs/store-format.md](docs/store-format.md) |
| `src/log.rs`, `src/record.rs` | The log, described in [docs/log-format.md](docs/log-format.md) |
| `src/replica/` | One of several copies of a shard, which agree through Raft. `src/actor/copy.rs` runs it on a node |
| `src/types.rs`, `src/numbers.rs` | What all of these share. A time, a position in the log or the number of a table is a type of its own, so that the compiler notices when they are mixed up |
| `src/sql/` | SQL: `plan.rs`, `plan/` and `bind.rs` resolve names and types, `session.rs` runs statements |
| `src/server.rs`, `src/main.rs` | The Postgres protocol and the server program |
| `src/sim.rs`, `src/sim/` | Crash tests on a simulated disk, and on a bad network |

## Current limits

- An index of the stores is kept in memory. It grows by a few bytes for every row.
- The logs are never shortened, so what was deleted from a table is still in them. Together with the
  stores, a database takes up almost three times the size of its logs.
- Opening a database checks only the part of the log that isn't in the store yet. To check all of it,
  move the `shard-…` directories away while the database is stopped, and open it again.
- Each shard needs up to about 20 open files. With very many shards, raise the limit of the process.
- The server only accepts clients from its own machine, because there are no passwords yet.
- A node can't be taken out of the cluster file, but all its shards can move away. Shards don't move by
  themselves, and a node that starts again doesn't get back the shards that it led.
- `NATURAL JOIN`, joins in parentheses and `REPEATABLE READ` don't exist yet.
- A search without a condition on the first columns of the primary key or an index looks at every row. It takes turns
  with transactions, and slows them down meanwhile. The whole result is built in memory.
- A join keeps what it needs of its tables in memory. It is refused if that is more than 5 million rows
  from one table, if it has more rows than that, or if it would compare more than a billion pairs. All
  joins, subqueries and window functions that run on a node can use about 1 GiB together, and one that needs more is refused. A join needs
  all nodes, even if its rows are on one.
- Text is sorted by its bytes.
- `||` makes texts of up to 16 MiB, and a row that a query computes can have up to 256 MiB of text.
- Several statements in one message are one transaction, as in Postgres, except that a
  `CREATE TABLE`, `CREATE INDEX`, `ALTER TABLE`, `DROP TABLE` or `DROP INDEX` at the start takes effect at once, and stays if a
  later one fails. With `BEGIN` it doesn't. Statements that a driver sends in a pipeline
  without `BEGIN` commit one by one.
- Many transactions can add to the same row at once, across shards too, if their `UPDATE`s of it look like
  `SET balance = balance - 5, payments = payments + 1 WHERE id = … AND balance >= 5`:
  - each column gets itself plus or minus a value that doesn't depend on other numbers in the row,
  - and the conditions on numbers compare one column with such a value, by `=`, `<`, `<=`, `>`, `>=` or
    `BETWEEN`. For a `numeric` without precision and scale, `<` and `>` don't count.
  - The same goes for each `CHECK` with a column that they change, except that `OR` with a condition on other
    columns is fine too, such as `CHECK (may_be_negative OR balance >= 0)`.
  - If a condition has a second number that the transaction doesn't change, such as `held` in
    `balance - held >= 0`, that number stays as it is until the transaction is decided. So payments don't wait for
    each other, but they take turns with what changes `held`. It must be a whole number or have a fixed scale.

  If there may not be enough for all of them, some wait until others are done. All other changes of a row across
  shards take turns, because each keeps the row until all of its shards have agreed. So `updated_at = now()` in
  the row of a busy account makes it slow.
- The number of shards is fixed when a database is created.
- A transaction across shards needs two disk syncs, one after another, before the caller gets its
  answer. Within a shard it needs one.
- A transaction can write 768 KiB, which is several thousand rows. That goes for `UPDATE` and `DELETE`
  too, which count the whole new row or the key. So change a big table in parts, such as
  `WHERE id BETWEEN 1 AND 10000`.
- If a shard's disk fails, that shard stops until its node is restarted, or another copy takes over. The
  others carry on. If only
  a query can't read something, that query gets an error and the shard carries on.
- If the last frame of a log is damaged, it looks the same as a write that a crash cut short, so it
  is dropped. A copy of a shard knows the difference, except for frames from the last seconds before a power loss.
- Damage in an old part of a log is only noticed when somebody needs that part, for example for a backup or for
  another copy. Nothing looks for it regularly.
- If copies on two machines have lost the same part of their logs, their shard waits, because that part may have been
  confirmed. It also waits if a copy loses its vote file while only one other copy counts, for example because the
  third one was damaged just before. There is no command yet to go on without it.
- If the files of a copy are damaged, it is repaired by itself. If its disk fails with an error, it is not. Then it
  stops until the node is restarted, and the other copies go on.
- A backup is about as large as the logs, and isn't compressed. A new one can't replace parts of an old one,
  so a folder has one backup, which can be restored to any time before it.

## Tests

SQLite is tested by running the same code again and again with other inputs, in other setups and with
things going wrong. The tests here copy that, at every level. Put a new test at the lowest level that can show the
bug, because it is faster there and says more exactly what is wrong.

**Unit tests** are next to the code, in `src/`. They try one part by itself, and take a few seconds together:
`cargo test --lib -- --skip sim::`. Those of `src/sql/` plan statements against tables that exist only in a
catalog (`src/sql/testing.rs`), so most of them need no database.

**Simulations** run the shards on a disk and a network that fail as the test wants:

| Tests | What they do |
| --- | --- |
| `src/sim.rs` | Stops the shards inside random disk operations, then loses or damages whatever was not synced. Compares balances, entries and stores with the payments that were sent |
| `src/sim/attempts.rs`, `src/sim/contention.rs` | Single cases that are hard to hit at random, such as late questions about old attempts, and many transactions that want the same keys |
| `src/sim/network.rs` | Also loses, repeats and reorders the messages between shards, and restarts single shards while the others carry on |
| `src/sim/rows.rs` | Moves amounts between rows on such a network, which must keep their sum, also for those who read in the meantime |
| `src/sim/copies.rs` | Keeps three copies of each shard, on machines that crash, get cut off or are lost for good. No confirmed transaction may get lost, and a leader that was replaced must not say anything. Copies also come and go, on five machines, and files get damaged |
| `src/sim/cuts.rs` | Cuts the logs of these simulations at random times, as restoring a backup does, and compares the result with the past of the original |
| `src/sim/drops.rs` | Drops and alters tables while others write to them, on a bad network with crashes. All shards or none must know of it, and take no more rows for the old ones |
| `src/sim/faults.rs` | Makes reads, writes and syncs fail, and fills up the disk, before it cuts the power |

**Integration tests** use the library, or a server, on real files:

| Tests | What they do |
| --- | --- |
| `tests/kill.rs` | Kills a real process with `SIGKILL`, over and over |
| `tests/cluster.rs` | Runs three servers as one database, kills them, and cuts or stalls the connections between them while clients make payments, shards move and backups are made. The same with three copies of each shard, which also move, with damaged files, and with machines that are lost for good and replaced |
| `tests/backup.rs` | Makes backups while clients make payments, restores them to different times, and damages them |
| `tests/damage.rs` | Damages, cuts, swaps and extends the files, and fills up the disk |
| `tests/model.rs` | Does random work on tables, and compares every answer with a simple model |
| `tests/isolation.rs` | Runs two transactions at the same time in every order that their statements can have, and three in random ones |
| `tests/drops.rs` | Drops tables and indexes and makes others with the same names while clients use them |
| `tests/alters.rs` | Alters tables while clients use them, restarts, and brings a dropped column back from a backup |
| `tests/slt.rs` | Runs the thousands of SQL statements in [tests/slt](tests/slt/README.md) in five setups |
| `tests/random_sql.rs` | Asks random questions in several ways that must agree, such as with and without a lookup by key |
| `tests/postgres/` | Compares random queries, random changes of tables, and the answers in the scripts, with a real Postgres |
| `tests/garbage.rs` | Sends broken SQL and broken messages |
| `tests/sql.rs`, `tests/database.rs`, `tests/command_line.rs` | Use the server, the library and the program like an application would |

**End-to-end tests** in `tests/end_to_end/` start the program like a user and never touch the library. They follow the
first steps above with `psql`, undo a mistake from a backup, move shards, lose nodes, and connect with three
drivers of Python.

`cargo test` runs all of them except for `tests/postgres/` and `tests/end_to_end/`. These need a Postgres server, or
`psql` and Python, and say at their top how to run them. CI does. Random tests always try the same cases, unless these are set:

- `PONEGLYPH_TEST_SCALE=20` tries 20 times as many. CI does that every night, with new seeds.
- `PONEGLYPH_TEST_SEED=123` starts at another seed. A failure prints the seed that repeats it.

New data goes to disk only once a shard has a MiB of it. Half of these setups use
`Database::open_with_memory` with 1,000 bytes, so that small tests cover the stores on disk too.

Two tools test the tests. `cargo llvm-cov` shows which lines they never reach. `cargo mutants` puts in
bugs and reports the ones that no test notices. CI runs both every night, `cargo mutants` on a part of the
code.
