# Indexes

An index finds rows by other columns than the primary key:

```sql
CREATE TABLE payments (id uuid PRIMARY KEY DEFAULT uuidv7(), reference text, day date NOT NULL, amount bigint);
CREATE INDEX ON payments (reference);
CREATE INDEX payments_by_day ON payments (day, amount);
```

It also makes `ORDER BY … LIMIT` read only the first rows, in both directions, and speeds up joins, and deletions of rows that others refer to.

- **Which conditions it helps** works like for the primary key: `=` and `IN` on the first columns, and then a range on the next one. See
  [Design your tables](../guides/design-tables.md#start-with-the-primary-key).
- **It never makes anybody wait.** `CREATE INDEX` returns at once, and the shards fill the index beside their other work. Until that is done,
  searches look at every row, as before.
- **It is on the same shard as its rows.** So a search with it asks all shards, unless it has the columns that decide the shard too.
- **If several indexes help,** the one that has the most columns with a condition is used, whatever the number of rows that it finds. If that is
  most of the table, it is slower than without an index.
- **Don't index a balance.** Many transactions can't add to a row at once if the column that they change is in an index.
- **It always has the order of the bytes.** So `varchar_pattern_ops` and `text_pattern_ops` are accepted and change nothing.
- **`CREATE UNIQUE INDEX`** does the same as a [`UNIQUE` constraint](constraints.md#unique), and takes as long. The word `CONCURRENTLY` only
  means that it can't be in a transaction with `BEGIN`, because no index keeps anybody from writing.
- `INCLUDE`, `DESC` and other kinds than `btree` don't exist.

[The benchmarks](../benchmarks.md#indexes) show what an index costs and saves.

## Expressions

An index can also have what is worked out from the columns of a row. This one finds an email address however it is written, and as it is
`UNIQUE`, nobody can take the same address twice:

```sql
CREATE TABLE users (id bigint PRIMARY KEY, email text NOT NULL, deleted_at timestamptz);
CREATE UNIQUE INDEX users_by_email ON users (lower(email));
INSERT INTO users VALUES (1, 'Alice@example.com');
SELECT id FROM users WHERE lower(email) = 'alice@example.com';
```

```text
 id
----
  1
```

The query must have the same expression. Unless it is only a function, it needs parentheses of its own in `CREATE INDEX`, as in `((amount * count))`.
`ON CONFLICT (lower(email))` names such an index.

## Only some of the rows

With `WHERE`, an index leaves out all rows that don't meet the condition. That makes it small if only a few do, and with `UNIQUE` only these
rows must have different values:

```sql
CREATE TABLE jobs (id bigint PRIMARY KEY, owner bigint, state text NOT NULL);
CREATE INDEX open_jobs ON jobs (id) WHERE state = 'open';
CREATE UNIQUE INDEX one_running_job ON jobs (owner) WHERE state = 'running';
INSERT INTO jobs VALUES (1, 7, 'done'), (2, 7, 'running'), (3, 7, 'open');
SELECT id FROM jobs WHERE state = 'open' ORDER BY id LIMIT 10;
```

```text
 id
----
  3
```

- **A query uses it if its own condition says the same or more.** So `amount > 10` uses an index with `WHERE amount > 5` or `WHERE amount IS NOT NULL`,
  and `state IN ('a', 'b')` one with `WHERE state IN ('a', 'b', 'c')`. It must be written with the same columns and expressions.
- The expressions of an index are only worked out for the rows that it has. So with `CREATE INDEX ON t ((10 / n)) WHERE n <> 0`, a row can have `n = 0`.
- `ON CONFLICT (owner) WHERE state = 'running'` names such an index. If several fit, one of them must have all rows of the others.
- A foreign key can't refer to one, and neither to one with expressions.

Both kinds have these limits:

- The time, random values, subqueries and generated columns can't be in there.
- A column that is used there can't get another type. Drop the index first, and make it again.
- The names of an enum's values can't change while such an index uses a column with it.
- The table can't be used any more in the transaction that makes the index, unless that has made the table too.
- Each expression or condition counts as one of the 1,600 columns that a table can have, also after the index was dropped.
- `INSERT … ON CONFLICT` also works out the expressions for a row that it then leaves out. If one fails, so does the statement.
- Joins look up rows by columns only, and not by expressions. So for `ON lower(a.email) = lower(b.email)`, both tables are read.

## Old tables

Tables from before rows were kept in the order of the primary key keep working, but only a complete key is looked up there. Copy the rows into
a new table to change that.
