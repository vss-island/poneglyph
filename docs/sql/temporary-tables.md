# Temporary tables

A temporary table belongs to one connection. Nobody else sees it, and it is gone when the connection ends. It is a good place for rows that a
program loads or works out in steps:

```sql
CREATE TABLE payments (id int PRIMARY KEY, account int NOT NULL, amount numeric(12, 2) NOT NULL CHECK (amount > 0));

CREATE TEMPORARY TABLE incoming (LIKE payments INCLUDING ALL);
INSERT INTO incoming VALUES (1, 7, 20.00), (2, 7, 5.50), (3, 9, 12.00);
DELETE FROM incoming WHERE account = 9;
INSERT INTO payments SELECT * FROM incoming ON CONFLICT DO NOTHING;
SELECT account, sum(amount) FROM payments GROUP BY account;
```

```text
 account |  sum
---------+-------
       7 | 25.50
```

It can do all that an ordinary table can: it has indexes and constraints, takes part in joins and transactions, and `COPY` fills it.
`CREATE TEMPORARY TABLE … AS SELECT …` makes one from a query. There are also temporary views, sequences and types.

## At the end of a transaction

`ON COMMIT` says what happens to the table when a transaction commits:

| | |
| --- | --- |
| `ON COMMIT PRESERVE ROWS` | Nothing. It is the same without it |
| `ON COMMIT DELETE ROWS` | It becomes empty |
| `ON COMMIT DROP` | It is dropped |

If a table becomes empty at each commit, those that refer to it with a foreign key must too. Otherwise, the commit fails (0A000).

```sql
BEGIN;
CREATE TEMPORARY TABLE steps (n int) ON COMMIT DROP;
INSERT INTO steps SELECT generate_series(1, 4);
INSERT INTO payments SELECT 10 + n, 9, n FROM steps;
COMMIT;
SELECT to_regclass('steps') IS NULL AS is_gone, sum(amount) FROM payments;
```

```text
 is_gone |  sum
---------+-------
 t       | 35.50
```

## Names

A temporary table can have the name of an ordinary one, and then the name means the temporary one. With its schema in front, the other one is
still there. `pg_temp` is the [schema](schemas.md) of the temporary tables:

```sql
CREATE TEMPORARY TABLE payments (note text);
INSERT INTO payments VALUES ('only for me');
SELECT count(*) FROM public.payments;
```

```text
 count
-------
     6
```

`DISCARD TEMP` drops all of them. So does `DISCARD ALL`, which connection pools send before they give a connection to the next client.

## What is different from ordinary tables

- They are stored like the others, on all shards. So they can be larger than the memory, but making one takes a few milliseconds.
- A lasting table can't have a foreign key to a temporary one, or the other way round. A view that reads a temporary table is temporary too.
- They work in a read-only transaction, but can't be made there.
- Making one needs the right `TEMPORARY` on the database, which everybody has at first. See [Roles and rights](roles.md).
- After a crash, the server drops what its clients have left behind when it starts again.

## What is missing

- `ALTER … SET SCHEMA` can't make a temporary table lasting, or a lasting one temporary.
- A lasting table can't have a column of a temporary type.
- `ON COMMIT` does its work right after the commit. If a shard fails at that moment, the rows can still be there.
