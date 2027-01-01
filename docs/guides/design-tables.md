# Design your tables

Three choices decide how fast a table is: the order of its primary key, what decides the shard of a row, and its indexes.

## Start with the primary key

Rows are kept in the order of the primary key, and those with the same first column are together on
one shard. So put first what you search by, and then what you sort by:

```sql
CREATE TABLE entries (
    account integer,
    day date,
    id integer,
    amount bigint NOT NULL,
    PRIMARY KEY (account, day, id)
);
INSERT INTO entries VALUES
    (7, '2026-06-01', 1, 500), (7, '2026-06-20', 2, -120), (7, '2026-07-02', 3, 40), (8, '2026-06-03', 4, 75);
```

Both of these ask one shard. The first reads only the entries that it adds up, and the second reads one row:

```sql
SELECT sum(amount) FROM entries WHERE account = 7 AND day <= '2026-06-30';
```

```text
 sum
-----
 380
```

```sql
SELECT day, amount FROM entries WHERE account = 7 ORDER BY day DESC, id DESC LIMIT 1;
```

```text
    day     | amount
------------+--------
 2026-07-02 |     40
```

What helps are conditions on the *first* columns of the key: `=` and `IN` on any number of them, and then `<`, `<=`, `>`, `>=` or
`BETWEEN` on the next one. Any other search looks at every row of the table. For the table above:

| Condition | What is read |
| --- | --- |
| `account = 7` | The rows of one account |
| `account = 7 AND day > '2026-06-10'` | Part of the rows of one account |
| `account IN (7, 8)` | The rows of two accounts |
| `day = '2026-06-20'` | **Every row,** because `account` comes first |
| `account = 7 AND id = 3` | All rows of one account, because `day` is in between |

## Tables without a primary key

A table can do without one, for example for notes that nobody looks up:

```sql
CREATE TABLE notes (day date, note text);
INSERT INTO notes VALUES ('2026-06-01', 'Closed the books'), ('2026-06-01', 'Closed the books');
```

- Each row gets an id that nobody sees, so equal rows are still different ones. The rows are spread evenly over the shards.
- A search reads every row, unless there is an [index](../sql/indexes.md).
- If you send an `INSERT` again because the connection broke, the row can be there twice. With a primary key that you choose yourself, it
  can't. See [Transactions and retries](transactions.md).
- It can get a primary key later, with `ALTER TABLE notes ADD PRIMARY KEY (…)`, as the dumps of `pg_dump` do. The rows then keep their
  hidden id, and the primary key is an index beside them. So a search by it takes two steps, and writes cost as much as with
  a `UNIQUE` constraint. For a table that has to be fast, name the primary key in `CREATE TABLE`.

## Prefer UUIDv7 for ids

`uuid PRIMARY KEY DEFAULT uuidv7()` is a good default. The ids are unique without asking anybody, spread evenly over the
shards, and sort by the time when they were made.
[Numbered ids](../sql/types.md#numbered-ids) are shorter and work too, but have gaps.

> [!TIP]
> A transaction within one shard needs one disk sync, and one across shards needs one or two, and more CPU time. If two rows are often changed together,
> such as accounts that trade with each other all the time, `uuidv7_beside(id)` makes the id of the second one so that it lands on the
> shard of the first.

## Choose the shard yourself

The first column of the primary key decides the shard. That is bad if it has few different values, such as a country, because all
rows of one country would be on the same shard. Name other columns of the key instead:

```sql
CREATE TABLE customers (
    country text,
    id uuid DEFAULT uuidv7(),
    name text NOT NULL,
    PRIMARY KEY (country, id)
) PARTITION BY HASH (country, id);
```

A search for one country then asks all shards, and still reads only the rows of that country. There are no `PARTITION OF`
tables, because the shards already are the parts.

## Add an index for other searches

```sql
CREATE INDEX ON entries (day);
```

It returns at once and never makes anybody wait. The shards fill the index beside their other work, and use it when it's done.
[Indexes](../sql/indexes.md) has the details. Two things to know before you add many:

- An index is on the same shard as its rows, so a search with it asks all shards.
- **Don't index a balance.** Many transactions can add to one row at the same time, but not if the column that they change is in an
  index.

## Keep busy rows cheap

Every ledger has a few accounts that take part in nearly every payment, such as the one for fees. Many transactions can add to
such a row at once if their `UPDATE` looks like this:

```sql,ignore
UPDATE accounts SET balance = balance - 5, payments = payments + 1 WHERE id = $1 AND balance >= 5;
```

- Each column gets itself plus or minus a value that doesn't depend on other numbers in the row.
- The conditions on numbers compare one column with such a value, by `=`, `<`, `<=`, `>`, `>=` or `BETWEEN`. For a
  `numeric` without precision and scale, `<` and `>` don't count.
- The same goes for each `CHECK` with a column that they change. `OR` with a condition on other columns is fine too, such as
  `CHECK (may_be_negative OR balance >= 0)`.
- A condition can have a second number that the transaction doesn't change, such as `held` in `balance - held >= 0`. Payments
  then don't wait for each other, but take turns with what changes `held`. It must be a whole number or have a fixed scale.

> [!WARNING]
> If there may not be enough for all of them, some wait until others are done. All other changes of a row across shards take turns. So
> **leave `updated_at = now()` out of the row of a busy account.** That one column makes it slow.

## Check your design

[`EXPLAIN`](../sql/explain.md) shows whether a query finds its rows by the primary key or an index, and how many shards it asks. Also measure
with a realistic number of rows. A search that has to look at every row gets slower with each row that you add.
