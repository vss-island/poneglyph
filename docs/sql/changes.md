# Insert, update and delete

```sql
CREATE TABLE accounts (id integer PRIMARY KEY, name text NOT NULL UNIQUE, balance bigint NOT NULL DEFAULT 0);
```

## INSERT

```sql
INSERT INTO accounts (id, name) VALUES (1, 'Alice'), (2, 'Bob') RETURNING *;
```

```text
 id | name  | balance
----+-------+---------
  1 | Alice |       0
  2 | Bob   |       0
```

`INSERT … SELECT` first runs the whole query, which doesn't see the new rows. The new rows have to fit into one transaction, and the query
can't return more than 500,000 rows, also if `ON CONFLICT` would skip them. So copy a large table in parts. For many rows from a file or an
application, [`COPY`](../guides/load-data.md) is the fastest way.

## ON CONFLICT

`DO NOTHING` skips rows whose key is taken. `DO UPDATE` changes the row that is there, and `excluded` is the one that you wanted to insert:

```sql
INSERT INTO accounts VALUES (2, 'Bob', 50), (3, 'Carol', 70)
ON CONFLICT (id) DO UPDATE SET balance = accounts.balance + excluded.balance;
SELECT * FROM accounts ORDER BY id;
```

```text
 id | name  | balance
----+-------+---------
  1 | Alice |       0
  2 | Bob   |      50
  3 | Carol |      70
```

It can name the columns of the primary key or of a `UNIQUE` constraint, or the [expressions](indexes.md#expressions) and the condition of a `UNIQUE` index. For the primary key, many transactions can add to the same row at
once, and none has to try again. For a `UNIQUE` constraint, it tries again by itself without `BEGIN` if somebody else takes the value first, and
otherwise the `COMMIT` fails with the error 40001.

## UPDATE and DELETE

```sql
UPDATE accounts SET balance = balance - 20 WHERE id = 3 AND balance >= 20 RETURNING balance;
```

```text
 balance
---------
      50
```

```sql
DELETE FROM accounts WHERE id = 2;
```

- **The new value is worked out twice,** when you send the statement and again at the `COMMIT`, with the row as it is then. So
  `balance = balance - 20` can't lose the change of another transaction. [Transactions and retries](../guides/transactions.md#conflicts-show-up-at-the-commit)
  explains it.
- **A transaction can write 24 MiB,** which is a few hundred thousand short rows. That counts the whole new row for an `UPDATE`, and the key for a `DELETE`.
  So change a big table in parts, such as `WHERE id BETWEEN 1 AND 10000`.

## Changes with other tables

```sql
CREATE TABLE entries (id integer PRIMARY KEY, account_id integer NOT NULL, amount bigint NOT NULL);
INSERT INTO entries VALUES (1, 3, 5), (2, 3, 10);

UPDATE accounts SET balance = balance + e.total
FROM (SELECT account_id, sum(amount) AS total FROM entries GROUP BY account_id) AS e
WHERE e.account_id = accounts.id RETURNING accounts.id, balance, e.total;
```

```text
 id | balance | total
----+---------+-------
  3 |      65 |    15
```

```sql
DELETE FROM entries USING accounts WHERE accounts.id = entries.account_id AND accounts.balance > 60;
```

After `FROM` or `USING` there can be all that a query can have there: several tables, joins, subqueries, `VALUES` and functions such as `unnest`.

- If several rows of the other tables fit one row, it changes once, with one of them. As in Postgres, nothing says which one.
- The new values aren't worked out again at the `COMMIT`. If another transaction has changed the row by then, the `COMMIT` fails with the error
  40001, and you [try again](../guides/transactions.md). Without `BEGIN`, the statement tries again by itself. What it has read in the other
  tables isn't checked again.

## MERGE

`MERGE` compares the rows of a table with those of another one, or of a query, and does for each what the first fitting clause says:

```sql
CREATE TABLE stock (item text PRIMARY KEY, count integer NOT NULL);
CREATE TABLE deliveries (item text, count integer);
INSERT INTO stock VALUES ('apple', 5), ('pear', 2), ('plum', 0);
INSERT INTO deliveries VALUES ('apple', 10), ('fig', 3), ('plum', 0);

MERGE INTO stock USING deliveries AS d ON stock.item = d.item
WHEN MATCHED AND stock.count + d.count = 0 THEN DELETE
WHEN MATCHED THEN UPDATE SET count = stock.count + d.count
WHEN NOT MATCHED THEN INSERT (item, count) VALUES (d.item, d.count);

SELECT * FROM stock ORDER BY item;
```

```text
 item  | count
-------+-------
 apple |    15
 fig   |     3
 pear  |     2
```

- The clauses are `WHEN MATCHED`, `WHEN NOT MATCHED [BY TARGET]`, and `WHEN NOT MATCHED BY SOURCE` as in Postgres 17, for rows of the table that
  nothing fits. Each can have a condition after `AND`. `DO NOTHING` leaves the row as it is.
- If several rows of the source would change the same row, the statement fails with the error 21000.
- All of it reads the tables as they were at one moment. If another transaction changes one of the rows that it changes before the end, the
  statement starts again by itself. After `BEGIN` it can't, so the `COMMIT` fails with the error 40001, and you [try again](../guides/transactions.md).
- If two clients insert the same new row, one of them can fail with the error 23505, as in Postgres. To add one row or change it,
  [`ON CONFLICT`](#on-conflict) is the better choice: it never fails in this way, and it is faster.
- Not supported: `RETURNING`, `INSERT DEFAULT VALUES`, `OVERRIDING`, `MERGE` inside of `WITH`, changes in the `WITH` before it, and a query in
  that `WITH` with the name of the table. If several clauses need a condition, it can't have something that changes every time, such as
  `random()`. A statement can have 100 clauses. Conditions can't name the schema of the source as in `public.deliveries.item`, but an alias
  works.

## New tables from a query

```sql
INSERT INTO entries VALUES (5, 3, 15);
CREATE TABLE totals AS SELECT account_id, sum(amount) AS total FROM entries GROUP BY account_id;
SELECT * FROM totals;
```

```text
 account_id | total
------------+-------
          3 |    15
```

The table has no primary key, no indexes and no constraints, and it is there together with its rows or not at all. The rows can have up to
24 MiB. For more, make the table with `WITH NO DATA`, and fill it in parts.

## Changes in WITH

One statement can make several changes, and use what they return:

```sql
CREATE TABLE old_entries (id integer PRIMARY KEY, account_id integer, amount bigint);
INSERT INTO entries VALUES (3, 1, 7), (4, 1, 8);

WITH moved AS (DELETE FROM entries WHERE account_id = 1 RETURNING *)
INSERT INTO old_entries SELECT * FROM moved RETURNING id, amount;
```

This finds a row, or makes it if it isn't there:

```sql
WITH new AS (INSERT INTO accounts (id, name) VALUES (9, 'Alice') ON CONFLICT (name) DO NOTHING RETURNING id)
SELECT id FROM new UNION ALL SELECT id FROM accounts WHERE name = 'Alice';
```

```text
 id
----
  1
```

- All parts are one transaction. They run in the order in which they are written, also those whose rows nobody reads.
- Each part sees the tables as they were before the statement. Only the rows after `RETURNING` tell what another part has done.
- If two parts want to change the same row, only the first one does. Don't rely on it, because Postgres doesn't say which one it will be.
- `FOR UPDATE` can't follow such a `WITH`.

## Subqueries in changes

```sql
UPDATE accounts SET balance = (SELECT max(balance) FROM accounts) WHERE name = 'Alice';
```

What a subquery or the query of an `INSERT … SELECT` has read isn't checked again at the `COMMIT`. If two clients run
`UPDATE accounts SET balance = (SELECT sum(amount) FROM entries WHERE …)` while entries are added, the older sum can stay.
`balance = balance + …` can't get lost in this way.

If the subquery uses columns of the row, the `COMMIT` also fails with the error 40001 if another transaction has changed that row.
