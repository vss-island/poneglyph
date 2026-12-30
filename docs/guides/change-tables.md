# Change tables in use

You can alter tables while clients use them. No change waits for anybody or locks a table, and all but new constraints take as
long for a huge table as for an empty one, because no row is written again. A change happens on all shards at the same moment.

Transactions that have changed rows of the table and aren't done yet fail at the `COMMIT` with the error 40001. So clients that
[try again](transactions.md) don't notice anything else.

```sql
CREATE TABLE customers (id integer PRIMARY KEY, name varchar(20) NOT NULL, fax text);
CREATE TABLE orders (id integer PRIMARY KEY, customer integer, total bigint);
INSERT INTO customers VALUES (1, 'Alice', NULL), (2, 'Bob', NULL);
INSERT INTO orders VALUES (10, 1, 1200), (11, 2, 300);
```

## Changes that take no time

One `ALTER TABLE` can have several changes, and several of them can be in one transaction:

```sql
BEGIN;
ALTER TABLE customers
    ADD COLUMN country text NOT NULL DEFAULT 'JP',
    ALTER COLUMN name TYPE text,
    DROP COLUMN fax;
ALTER TABLE orders RENAME COLUMN total TO cents;
COMMIT;

SELECT * FROM customers ORDER BY id;
```

```text
 id | name  | country
----+-------+---------
  1 | Alice | JP
  2 | Bob   | JP
```

- **`ADD COLUMN`**, also with `DEFAULT`, `CHECK`, `REFERENCES` and `UNIQUE`. The rows that are there have the default, and `now()` is the
  time of the `ALTER TABLE` for them. `NOT NULL` needs a default, `UNIQUE` can't have one, and `uuidv7()` can only become the
  default afterwards.
- **`DROP COLUMN`**, with the indexes and constraints that it is in. Its values keep their space until a row changes.
- **`RENAME`** of a table, a column or a constraint, and `ALTER INDEX … RENAME TO …`.
- **`ALTER COLUMN`** with `SET DEFAULT`, `DROP DEFAULT` and `DROP NOT NULL`.
- **`ALTER COLUMN … TYPE`** for types that have all values of the old one: from `smallint` to `integer` to `bigint`, a longer
  `varchar` or `text`, and a `numeric` with more digits before the point, or without a limit.
- **`DROP CONSTRAINT`**, but not for the primary key.

A transaction can't use the rows of a table any more once it has altered it, and can't alter a table whose rows it has changed. That
doesn't go for a table that it has created itself.

## Changes that read the whole table

New constraints have to look at the rows that are there. Others go on writing meanwhile, and the constraint holds for new
rows from the start. It goes away again if an old row breaks it.

```sql
ALTER TABLE orders ALTER COLUMN cents SET NOT NULL;
ALTER TABLE orders ADD CONSTRAINT not_free CHECK (cents > 0);
ALTER TABLE orders ADD FOREIGN KEY (customer) REFERENCES customers;
ALTER TABLE customers ADD CONSTRAINT one_name UNIQUE (name);
```

These need an `ALTER TABLE` without `BEGIN` and without other kinds of changes, unless the transaction has created the table.
Only `ADD COLUMN … UNIQUE` works inside `BEGIN` for every table.

- **For a foreign key**, neither table can have more than 5 million rows, the limit for a join. Without a check it can, see below.
  Transactions that have deleted rows of the table that a new foreign key refers to, and aren't done yet, fail at the `COMMIT`
  with the error 40001. `VALIDATE CONSTRAINT` does the same.
- **`ADD UNIQUE`** fills in the values of the old rows a bit at a time, about 130,000 rows per second in a small trial.
  Meanwhile, transactions with `BEGIN` that change the same rows can fail at the `COMMIT` with the error 40001, and `ON CONFLICT`
  can't name the constraint yet. `ADD CONSTRAINT … USING INDEX` doesn't exist.

## Check old rows later

With `NOT VALID`, a `CHECK` or a foreign key is only for new rows at first. That takes no time and can be added in a transaction.
`VALIDATE CONSTRAINT` checks the old rows when it suits you:

```sql
ALTER TABLE orders ADD CONSTRAINT not_huge CHECK (cents < 1000000) NOT VALID;
ALTER TABLE orders VALIDATE CONSTRAINT not_huge;
```

If the server stops while a constraint is being added, it stays as `NOT VALID`. Run `VALIDATE CONSTRAINT`, or `SET NOT NULL` again. A
`UNIQUE` stays half filled in, and `VALIDATE CONSTRAINT` fills in the rest, which is not so in Postgres.

## Drop tables and indexes

```sql
DROP TABLE orders;
```

- A transaction that has changed the table and isn't done yet fails at the `COMMIT` with the error 40001. In Postgres, the
  `DROP TABLE` would have waited for it.
- The disk space of the stores is freed soon after that, but the logs keep everything. So a table that was dropped by
  mistake is still in a backup, even in one that was made later: [restore it to the time before](../run/backups.md).
- With `CASCADE`, tables that refer to the dropped one stay, and lose their foreign key.
- Inside `BEGIN`, a new table can take the place of the old one with the same name.

## Create tables in a transaction

A transaction can fill, read, alter and drop a table that it has created. So a migration either happens as a whole or not at
all. If somebody else has made a table or an index before the `COMMIT`, that fails with the error 40001, but only if the
transaction has written rows to its new tables.

## Change many rows

A transaction can write 768 KiB, which is several thousand rows. So change a big table in parts:

```sql,ignore
UPDATE customers SET country = 'NL' WHERE country = 'Holland' AND id BETWEEN 1 AND 10000;
UPDATE customers SET country = 'NL' WHERE country = 'Holland' AND id BETWEEN 10001 AND 20000;
```
