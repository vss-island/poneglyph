# Queries

```sql
CREATE TABLE accounts (id integer PRIMARY KEY, name text NOT NULL, country text);
CREATE TABLE entries (
    account integer REFERENCES accounts, id integer, amount bigint NOT NULL, PRIMARY KEY (account, id)
);
INSERT INTO accounts VALUES (1, 'Alice', 'JP'), (2, 'Bob', 'JP'), (3, 'Carol', 'IN');
INSERT INTO entries VALUES (1, 1, 500), (1, 2, -120), (2, 3, 75), (1, 4, -30);
```

Every query sees one instant, on all shards and in all of its tables. Each shard filters, sums and sorts its own rows, and the
node that got the query puts the results together. [Design your tables](../guides/design-tables.md) says how to make it read
few rows.

## Page through results

Several columns can be compared at once, with the first ones that are different deciding. That finds the rows that come after the last
one of a page:

```sql
SELECT account, id, amount FROM entries WHERE (account, id) > (1, 1) ORDER BY account, id LIMIT 2;
```

```text
 account | id | amount
---------+----+--------
       1 |  2 |   -120
       1 |  4 |    -30
```

If the primary key or an index begins with these columns in this order, every page is as fast as the first one. An `OFFSET` has to
go past all rows before it instead, and shows a row twice or not at all if others come in between.

`=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`, `IS NULL` and `IS DISTINCT FROM` work with rows, as in `(account, id) IN ((1, 2), (2, 3))`. That
looks up up to 10,000 rows by the primary key or an index. `IN` can also have a query with as many columns.

## Joins

Joins can be inner, left, right, full or cross joins, with `ON`, `USING` or commas:

```sql
SELECT a.name, e.amount FROM accounts a LEFT JOIN entries e ON e.account = a.id ORDER BY a.id, e.id;
```

```text
 name  | amount
-------+--------
 Alice |    500
 Alice |   -120
 Alice |    -30
 Bob   |     75
 Carol |
```

If a join asks for the first columns of a primary key or an index, only the rows with those values are read. So follow ids where
you can: `orders JOIN payments ON payments.id = orders.payment WHERE orders.id = 7` reads two rows.

A join keeps what it needs of its tables in memory. It is refused if that is more than 5 million rows from one table, if it has more
rows than that, or if it would compare more than a billion pairs. It needs all nodes, even if its rows are on one.

## Subqueries

A subquery can be a value, or stand after `IN`, `NOT IN`, `EXISTS` or `FROM`, in every statement that reads or changes rows. It sees the
same instant as the rest of the statement, and can use columns of the query around it:

```sql
SELECT name, (SELECT sum(amount) FROM entries WHERE account = accounts.id) AS balance
FROM accounts
WHERE country IN (SELECT country FROM accounts WHERE name = 'Alice')
ORDER BY name;
```

```text
 name  | balance
-------+---------
 Alice |     350
 Bob   |      75
```

**How fast they are:**

- A subquery that doesn't use columns of the query around it runs once, before that one.
- Another one has one result for each different list of the values that it uses. For up to 3 of these, it runs for each. For more, it
  reads its tables only once, and looks up up to 10,000 values by the primary key or an index. That needs memory for what it reads, or
  only for the sums if all it does with the columns around it is to compare them by `=`.
- With `ORDER BY` and `LIMIT`, or only `LIMIT`, it reads no more than the first rows for each of these lists from each shard. That needs an
  index, or a primary key, on the columns that it compares by `=` and then on those that it sorts by. An example is `(account, id)` for the last
  entries of each account. Other conditions can only be about its own table.
- It also runs for each of these lists if the primary key or an index finds the rows of each one faster by its order or by a condition
  other than `=`, as for the last price before a day.
- It still runs for each of these lists if there isn't enough memory for that, if it has another such subquery within it, or if a query in
  its `FROM` or the `ON` of a join in it uses these columns. That can take long if it has to read many rows every time. After 5
  minutes it fails, but it only looks at the clock between two runs.
- `WHERE id IN (SELECT …)` looks up up to 10,000 values by the primary key or an index. With more, it reads every row.
- In `SELECT * FROM (SELECT account, sum(amount) FROM entries GROUP BY account) AS totals WHERE account = 7`, only the entries of one
  account are read. That works for columns that the inner query shows as they are, if it has no `LIMIT`.

**What they can't do:**

- One that uses columns of the query around it can't stand in `RETURNING`, in `ON CONFLICT`, or in the `ON` of an outer join, and an
  aggregate function in it can't be about columns of the query around it alone.
- An expression with a subquery in `GROUP BY` has to be written in the same way in the rest of the query, also with the same names of
  tables in front of columns.

What a subquery of an `UPDATE` has read isn't checked again at the `COMMIT`, see [Insert, update and delete](changes.md#subqueries-in-changes).

## LATERAL

A query in `FROM` can use the columns of the tables before it if it stands after `LATERAL`. It then has its own rows for each row of these
tables. This finds the last two entries of every account:

```sql
SELECT name, last.id, last.amount
FROM accounts, LATERAL (SELECT id, amount FROM entries WHERE account = accounts.id ORDER BY id DESC LIMIT 2) AS last
ORDER BY name, last.id;
```

```text
 name  | id | amount
-------+----+--------
 Alice |  2 |   -120
 Alice |  4 |    -30
 Bob   |  3 |     75
```

- With a comma or `JOIN`, a row for which the query finds nothing is left out. After `LEFT JOIN LATERAL (…) ON true`, it is there with nulls. Any
  other condition can stand there, too. `RIGHT` and `FULL` are not possible, as in Postgres.
- It is as fast as a [subquery](#subqueries) with the same condition, and runs in the same way. An index on what it compares, and then on what
  it sorts by, helps most.
- The rows that it finds for all rows before it are in memory at the same time.
- Not possible yet: to use columns of another table in a join in parentheses, as in `a LEFT JOIN (b JOIN LATERAL (…) ON true) ON …`.
- A [function that returns rows](functions.md#functions-that-return-rows) can use the tables before it also without `LATERAL`.

## WITH

`WITH` gives names to queries:

```sql
WITH totals AS (SELECT account, sum(amount) AS total FROM entries GROUP BY account)
SELECT name, total FROM totals JOIN accounts ON id = account WHERE total > 100;
```

```text
 name  | total
-------+-------
 Alice |   350
```

- A query that is read once does the same as in `FROM`. One that is read more often, or has something random such as `uuidv7()`, runs once,
  and its rows are kept in memory. With `MATERIALIZED` that is always so. `NOT MATERIALIZED` changes nothing.
- A query that is kept, or that stands in `FROM`, runs as a whole. So a division by zero in one of its rows can also fail a statement that
  wouldn't need that row, for example because of its `LIMIT`. Postgres may stop before that.
- `INSERT`, `UPDATE` and `DELETE` can stand in the parentheses too, see [Changes in WITH](changes.md#changes-in-with).

### WITH RECURSIVE

A query can read its own rows, for example to follow a tree. It begins with the rows before the `UNION ALL`. What comes after it runs
again and again, and sees the rows that came last, until there are no new ones:

```sql
CREATE TABLE folders (id integer PRIMARY KEY, parent integer, name text NOT NULL);
CREATE INDEX folders_by_parent ON folders (parent);
INSERT INTO folders VALUES (1, NULL, 'assets'), (2, 1, 'bank'), (3, 2, 'savings'), (4, NULL, 'debts');

WITH RECURSIVE paths AS (
    SELECT id, name AS path FROM folders WHERE parent IS NULL
    UNION ALL
    SELECT f.id, p.path || '/' || f.name FROM paths p JOIN folders f ON f.parent = p.id
)
SELECT path FROM paths ORDER BY path;
```

```text
        path
---------------------
 assets
 assets/bank
 assets/bank/savings
 debts
```

- **Add an index** for the column that leads to the next rows, here `parent`. Then every step reads only the rows that it needs.
- **`UNION` instead of `UNION ALL` leaves out rows that were there before.** So it also ends in a graph with a circle.
- **It ends after 5 minutes,** or when its rows need too much memory. A `LIMIT` ends it early only if it is a number in the query that
  reads the rows, and that query has no `WHERE`, `ORDER BY`, subquery or anything else.

## DISTINCT

```sql
SELECT DISTINCT ON (account) account, id, amount FROM entries ORDER BY account, id DESC;
```

```text
 account | id | amount
---------+----+--------
       1 |  4 |    -30
       2 |  3 |     75
```

`SELECT DISTINCT` does the same as `GROUP BY` with all columns of the result, so the shards already leave out most of the equal rows. With
`DISTINCT ON`, each shard only keeps the first row for each value.

## Subtotals

`ROLLUP` adds rows with subtotals and a total to what `GROUP BY` returns. This shows the sum of the entries for each name in a country, for each country, and of all:

```sql
SELECT country, name, sum(amount), GROUPING(country, name)
FROM accounts JOIN entries ON entries.account = accounts.id
GROUP BY ROLLUP (country, name) ORDER BY country, name;
```

```text
 country | name  | sum | grouping
---------+-------+-----+----------
 JP      | Alice | 350 |        0
 JP      | Bob   |  75 |        0
 JP      |       | 425 |        1
         |       | 425 |        3
```

- `ROLLUP (a, b)` groups by `a, b`, by `a`, and by nothing. `CUBE (a, b)` groups by every combination: also by `b` alone. `GROUPING SETS ((a, b), b)`
  names the combinations, and can have `ROLLUP` and `CUBE` in it.
- A column is null in the rows of a combination without it. `GROUPING (a, b)` tells these nulls from others: it is a number with a bit for
  each argument, which is set if the row isn't grouped by it.
- All of this reads the tables once. Each shard sums up its own rows for every combination, so many combinations take more time and memory.
- Not possible: `GROUPING SETS` within `GROUPING SETS`, `GROUP BY DISTINCT`, and `GROUPING` in a subquery about the groups around it.

## Window functions

They compute something for each row from others, such as a balance after every entry:

```sql
SELECT account, id, amount, sum(amount) OVER (PARTITION BY account ORDER BY id) AS balance
FROM entries ORDER BY account, id;
```

```text
 account | id | amount | balance
---------+----+--------+---------
       1 |  1 |    500 |     500
       1 |  2 |   -120 |     380
       1 |  4 |    -30 |     350
       2 |  3 |     75 |      75
```

- All rows that the query reads come to the node that got it, and stay in memory while it sorts them and computes the functions. A `LIMIT`
  doesn't change that. So for the last row of each account, `DISTINCT ON` is faster than `row_number()`.
- In `SELECT * FROM (SELECT account, id, sum(amount) OVER (PARTITION BY account ORDER BY id) FROM entries) AS x WHERE account = 7`, only the
  entries of one account are read. That works for columns that every function in the inner query has in its `PARTITION BY`, except for those
  of type `numeric`.
- Frames can be `ROWS`, `GROUPS` or `RANGE`. How far a `RANGE` goes is a number, or an interval such as `RANGE interval '7 days' PRECEDING` for
  dates and times.
- What the functions need is computed for every row, even where a function doesn't look at it. So `lag(amount, 1, 1 / (id - 1))` fails if there
  is a row 1, although only the first row needs the third value.
- `EXCLUDE` and `DISTINCT` in a function with `OVER` don't exist.

## UNION, INTERSECT and EXCEPT

Each also exists with `ALL`. All of their queries read at the same instant, but one after another.

- `SELECT … UNION ALL SELECT … ORDER BY day DESC LIMIT 20` reads no more than 20 rows for each of the queries, if an index or the primary key
  has that order. A condition on the result, such as on a `UNION` in `FROM`, goes into each query whose columns are shown as they are.
- Otherwise, all rows of a query are kept in memory while they are put together with the others.
- The types of the columns are matched for two queries at a time, from the left, as in Postgres. So
  `SELECT NULL UNION SELECT NULL UNION SELECT 1` fails, because the first two make it a text.

## FOR UPDATE

`SELECT … FOR UPDATE` is for one table, without `GROUP BY`. It makes nobody wait. Instead, the `COMMIT` fails with the error 40001 if another
transaction has changed or deleted a row that it returned. `FOR SHARE` does the same.
[Transactions and retries](../guides/transactions.md#read-then-decide) says when you need it.

`FOR NO KEY UPDATE` does the same as `FOR UPDATE`, and `FOR KEY SHARE` the same as `FOR SHARE`.

### Job queues

With `SKIP LOCKED`, a query leaves out the rows that another transaction is working on. So several workers can take jobs from one table, and each
job goes to one of them:

```sql
CREATE TABLE jobs (id bigint PRIMARY KEY, state text NOT NULL DEFAULT 'new');
INSERT INTO jobs VALUES (1), (2), (3);

BEGIN;
SELECT id FROM jobs WHERE state = 'new' ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1;
-- do the work
UPDATE jobs SET state = 'done' WHERE id = 1;  -- the id from above
COMMIT;
```

If the worker goes away, its transaction is rolled back and the job is free again. Or take a job with a single statement:

```sql
UPDATE jobs SET state = 'taken'
WHERE id = (SELECT id FROM jobs WHERE state = 'new' ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1)
RETURNING id;
```

With `NOWAIT`, the query fails with the error 55P03 instead.

- The rows of others are those that they have read with `FOR UPDATE` or `FOR SHARE`, changed or deleted, up to 10,000 changed ones for each transaction. For
  `FOR SHARE`, a row that others have read with `FOR SHARE` counts as free.
- In a cluster, a node only knows the rows that its own clients have. If workers use different nodes, two can get the same job. Then the second `COMMIT`
  fails with 40001, and nothing is done twice in the database. Connect all workers to one node to avoid that.
- `FOR UPDATE` can stand in a subquery, in `WITH` or in `INSERT … SELECT`, if that query doesn't use columns from around it. It then runs once, before the
  rest of the statement.

## Cursors

A cursor gives your application the rows of a query in parts:

```sql
BEGIN;
DECLARE entries_cursor CURSOR FOR SELECT * FROM entries ORDER BY id;
FETCH 100 FROM entries_cursor;
FETCH 100 FROM entries_cursor;
CLOSE entries_cursor;
COMMIT;
```

Drivers do this for you: a cursor with a name in psycopg, or `iterator()` in Django.

- The `DECLARE` runs the whole query, and the server keeps the rows in memory until the cursor is closed. So it saves memory in your application, but
  not on the server. For very large tables, ask for [one page after another](#page-through-results) instead.
- `FETCH` and `MOVE` can also go back, to a row with a number, or to the last one. With `NO SCROLL`, they only go forward.
- A cursor is closed when its transaction ends. `WITH HOLD` keeps it until `CLOSE` or the end of the connection.
- `BINARY` and `WHERE CURRENT OF` aren't supported.

## System tables

`pg_class`, `pg_attribute`, `pg_constraint` and others show the tables like in Postgres, so `\d` and most other commands of `psql` for looking
around work. `'entries'::regclass`, `to_regclass`, `format_type`, `pg_get_indexdef` and `pg_get_constraintdef` work too.

- Tables that exist only for features that Poneglyph doesn't have, such as `pg_trigger`, are empty. `pg_proc` is empty too.
- `information_schema` has what most tools ask for: tables, columns, views, constraints, keys, sequences and schemas. Where Poneglyph has nothing of a kind,
  such as `triggers` and `routines`, the table is empty. A `CHECK` is shown with fewer parentheses than in Postgres.
- `pg_stat_activity` shows [who is connected](settings.md#see-what-others-do), and `pg_locks` the [advisory locks](functions.md#advisory-locks).
- `pg_table_size`, `pg_total_relation_size` and `pg_database_size` are estimates. What was written last is still in memory and counts as it is there,
  and a table that is only a small part of a file can have the size 0.
- Names in system tables have the type `text`.
- A `CHECK` can't look at the system tables.
- With several nodes, a query such as `SELECT id::regclass FROM t` brings the columns that it needs to the node that got it, because the shards
  can't look up names.
