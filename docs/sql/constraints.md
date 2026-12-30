# Constraints

A constraint belongs to its table, and holds on all shards. You can give it with `CREATE TABLE`, or
[add it later](../guides/change-tables.md#changes-that-read-the-whole-table).

```sql
CREATE TABLE accounts (
    id integer PRIMARY KEY,
    number text NOT NULL UNIQUE,
    balance bigint NOT NULL,
    held bigint NOT NULL DEFAULT 0,
    CONSTRAINT enough_money CHECK (balance - held >= 0)
);
CREATE TABLE entries (
    account integer REFERENCES accounts,
    id integer,
    amount bigint NOT NULL,
    PRIMARY KEY (account, id)
);
INSERT INTO accounts VALUES (1, 'NL-01', 500);
```

## CHECK

It can be about several columns of a row, but not about the time or about other rows. As in Postgres, a condition that comes out as null is
met.

```sql
UPDATE accounts SET held = 600 WHERE id = 1;
```

```text
ERROR:  23514: new row for relation "accounts" violates check constraint "enough_money"
```

## UNIQUE

It can be about one or more columns, as in `reference text UNIQUE` or `UNIQUE (account, number)`. As in Postgres, any number of rows can
have a null there, and it makes an index.

```sql
INSERT INTO accounts VALUES (2, 'NL-01', 0);
```

```text
ERROR:  23505: duplicate key value violates unique constraint "accounts_number_key", because "accounts" (number)=(NL-01) is there already
```

- Whether a value is free is checked at the `COMMIT`. So what a transaction has inside doesn't matter, and two rows can swap their values.
- Which row has a value is on a shard that depends on the value. So a transaction that sets or frees one usually has one more shard for
  each constraint. **If what has to be unique can be the primary key, that is faster.**
- A `UNIQUE` constraint that other tables refer to can only be dropped with `CASCADE`, which drops their foreign keys. Only if another
  unique index has the same columns in the same order, they refer to that one from then on, and nothing else is dropped.
- `DEFERRABLE` and `NULLS NOT DISTINCT` don't exist.

## REFERENCES

`REFERENCES` and `FOREIGN KEY` refer to the primary key of another table, or of the same one. With columns, as in
`REFERENCES accounts (iban)`, that can also be a `UNIQUE` constraint or index. The row that a new row refers to can change at the
same time, so an entry can refer to a busy account.

```sql
INSERT INTO entries VALUES (99, 1, 50);
```

```text
ERROR:  23503: insert or update on table "entries" violates foreign key constraint "entries_account_fkey", because there is no "accounts" (id)=(99)
```

- Whether that row is there is checked at the `COMMIT`. `INSERT … ON CONFLICT DO NOTHING` needs it also for a row that is skipped.
- A `DELETE` fails at once if there are rows that refer to one of its rows. To find them, it reads the whole other table, unless the
  foreign key is at the start of its primary key or of an index.
- With `ON DELETE CASCADE`, the rows that refer to it are deleted too. `ON DELETE SET NULL` and `SET DEFAULT` keep them without the reference.
  `ON UPDATE CASCADE` and the like do the same when a primary key or unique value changes. All of these rows count for the size of the transaction.
- Without that, delete the other rows first, or last if the foreign key is [deferred](#deferred-foreign-keys). That can be in the same transaction.
- The new row and the one that it refers to are often on different shards. Then the foreign key turns an `INSERT` on one shard into a
  transaction across two. [How much that costs](../benchmarks.md#foreign-keys).

### Deferred foreign keys

With `DEFERRABLE INITIALLY DEFERRED`, a `DELETE` and a savepoint don't look at the foreign key either. So the statements of a transaction can
come in any order, and the `COMMIT` checks everything:

```sql
CREATE TABLE cards (
    id integer PRIMARY KEY,
    account integer REFERENCES accounts DEFERRABLE INITIALLY DEFERRED
);
INSERT INTO accounts VALUES (3, 'NL-03', 0);
INSERT INTO cards VALUES (30, 3);

BEGIN;
DELETE FROM accounts WHERE id = 3;
DELETE FROM cards WHERE account = 3;
COMMIT;
```

`SET CONSTRAINTS` changes this for the rest of the transaction, for a foreign key that is `DEFERRABLE`. `SET CONSTRAINTS ALL IMMEDIATE` also checks at
once what has waited.
