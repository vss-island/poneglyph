# Transactions and retries

A transaction never holds a lock while your application thinks. It keeps its writes until `COMMIT`, and sends them all at once. If somebody
else got in its way, the `COMMIT` says so, and you send the transaction again. This page is about doing that right.

![Transaction lifecycle showing buffered writes, single-shard, same-node journal, and cross-node commit paths, conflict detection, retry loop on 40001, and idempotent recovery on 08007](../diagrams/transaction-flow.excalidraw)

## The rule

> [!IMPORTANT]
> Run each transaction in a loop. If any statement, including `COMMIT`, fails with **40001**, send `ROLLBACK` and run the whole
> transaction again, with new reads.

[Connect your application](../start/connect.md#python) has that loop in Python. A single statement without `BEGIN` doesn't need it.
It tries again by itself, for up to 10 seconds.

## What each error asks you to do

| Code | What has happened | What to do |
| --- | --- | --- |
| `40001` | Another transaction has changed what yours was based on. Nothing was written. | Run it all again |
| `23505` | A key or a `UNIQUE` value is taken. | If it is the id of your own request, that was already done. Otherwise tell the user |
| `23514` | A `CHECK` would be broken, such as `balance >= 0`. | Tell the user that there is too little, unless an earlier attempt was made, see below |
| `23503` | A row that a `REFERENCES` asks for isn't there, or others still refer to the row that you delete. | Fix the order or the data |
| `08007` | A node was lost during the `COMMIT`, and the outcome is unknown. | Look whether it was made, see below |
| Lost connection | The same | The same |

## Make requests safe to repeat

After a lost connection you can't know whether the `COMMIT` arrived. So let the application choose an id for the request *before*
it sends anything, and insert a row with that id in the same transaction:

```sql
CREATE TABLE payments (id uuid PRIMARY KEY, note text);
CREATE TABLE accounts (id integer PRIMARY KEY, balance bigint NOT NULL CHECK (balance >= 0));
INSERT INTO accounts VALUES (1, 1000), (2, 0);

BEGIN;
INSERT INTO payments VALUES ('0194d3c0-0000-7000-8000-000000000001', 'rent');
UPDATE accounts SET balance = balance - 700 WHERE id = 1;
UPDATE accounts SET balance = balance + 700 WHERE id = 2;
COMMIT;
```

Sending it a second time changes nothing, because the `COMMIT` fails:

```sql
BEGIN;
INSERT INTO payments VALUES ('0194d3c0-0000-7000-8000-000000000001', 'rent');
UPDATE accounts SET balance = balance + 700 WHERE id = 2;
COMMIT;
```

```text
ERROR:  23505: duplicate key value violates the primary key of "payments" (id)=(0194d3c0-0000-7000-8000-000000000001)
```

If the first attempt has left too little for a second one, that fails with 23514 already at the `UPDATE`. So before you tell anybody that
there is too little, look for the id in `payments`.

An `UPDATE` alone has no such protection. It would do its work a second time.

## Conflicts show up at the COMMIT

An error that depends on other transactions comes from the `COMMIT`, not from the statement:

- **A duplicate key** inside `BEGIN` is an error of the `COMMIT`. `ON CONFLICT DO NOTHING` looks at once, and tells you how many rows
  it has inserted. If somebody else inserts one of them before the `COMMIT`, that fails with 40001.
- **An `UPDATE` or `DELETE` runs twice.** First it tells you how many rows it has found. At the `COMMIT`, each of these rows is
  changed again, as it is then. So others can change the same rows in between, and nobody waits. `ON CONFLICT DO UPDATE` does the
  same, and also decides again whether to insert or to change the row.

The `COMMIT` fails with 40001 if the second time isn't what you were told. That happens if somebody else has changed a row in
between, and

- the row doesn't match the `WHERE` any more, is gone, or can't be changed like this any more, for example because of a `CHECK`,
- or your transaction has seen the new row, through `RETURNING` or by reading it after the change,
- or it has changed the row with an `UPDATE … FROM` or `DELETE … USING`,
- or it has changed the row with a function that looks for the places of a regular expression, such as `regexp_replace`, or the table has one
  in a `CHECK`,
- or it has changed the primary key of the row, or deleted the row and made a new one with that key,
- or it has deleted a row, and another transaction has made one that may refer to it,
- or it has very long or very many `UPDATE`s, with more than 64 KiB for one or 4 MiB of work for all.

In Postgres the second transaction would have waited instead.

## Read, then decide

Without [`SERIALIZABLE`](#as-if-they-ran-one-after-the-other), a `SELECT` in a transaction isn't checked again at the `COMMIT`. This is wrong, because somebody may spend the money in between:

```sql,ignore
BEGIN;
SELECT balance FROM accounts WHERE id = 1;      -- 300, so the application thinks that this is fine
UPDATE accounts SET balance = 0 WHERE id = 1;   -- and overwrites what has happened meanwhile
COMMIT;
```

There are four ways to do it right. Take the first one that fits:

1. **Let a `CHECK` decide.** `UPDATE accounts SET balance = balance - 300 WHERE id = 1` fails with 23514 if there is too
   little. The `CHECK` holds at the `COMMIT` too.
2. **Put the condition into the `UPDATE`,** if only some payments have it. Then look whether it has changed a row:

   ```sql
   UPDATE accounts SET balance = balance - 300 WHERE id = 1 AND balance >= 300 RETURNING balance;
   ```

   ```text
    balance
   ---------
          0
   ```

   With many payments from one account at once, leave out `RETURNING` and look at the number of rows instead.
3. **Read with `FOR UPDATE`,** if the decision depends on several rows, or is made in your application:

   ```sql
   BEGIN;
   SELECT balance FROM accounts WHERE id = 1 FOR UPDATE;
   UPDATE accounts SET balance = 250 WHERE id = 1;
   COMMIT;
   ```

   Nobody waits for it, not even another `FOR UPDATE` for the same row. Instead, the `COMMIT` fails with 40001 if another transaction
   has changed or deleted a row that it returned. It says nothing about rows that it didn't find, so new ones can appear.
4. **Use `SERIALIZABLE`,** if the decision also depends on rows that aren't there, or on too many to lock.

## Read everything as of one time

A statement sees what was committed when it began. So two of them in one transaction can see different things, which is what
`READ COMMITTED` means. For a report that needs several queries, say that they belong together:

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT count(*) FROM payments;
SELECT sum(balance) FROM accounts;   -- of the same time, whatever others do in between
COMMIT;
```

- The time is that of the first statement that reads or writes rows, not of the `BEGIN`. The transaction also sees its own changes.
- If it changes a row that somebody else has changed since that time, the `COMMIT` fails with 40001. Then run it all again. Without `REPEATABLE READ`
  that is only so in the [cases above](#conflicts-show-up-at-the-commit).
- As in Postgres, it doesn't notice if a row that it has only read is changed. Read it with `FOR UPDATE`, if that matters.
- Nobody waits for it. But the rows that others replace meanwhile are kept in memory, and there is only
  [so much of that](../sql/limits.md#long-reads). So a transaction that reads for a long time while others write a lot can fail with 40001, and the message
  `too much has changed since the transaction began to read`.

`SET default_transaction_isolation = 'repeatable read'` does this for all later transactions of a connection. A statement without
`BEGIN` that meets the changes of others then runs again by itself, where Postgres would fail with 40001.

## As if they ran one after the other

With `SERIALIZABLE`, transactions give the same results as if each had run alone, one after the other. So whatever you read in one
still holds at its `COMMIT`, and you don't have to think about what others do in between:

```sql
BEGIN ISOLATION LEVEL SERIALIZABLE;
SELECT sum(balance) FROM accounts;                    -- all accounts together
UPDATE accounts SET balance = balance - 50 WHERE id = 1;
COMMIT;
```

If somebody else has changed something that the transaction has read, the `COMMIT` fails, nothing is written, and the application
runs all of it again:

```text
ERROR:  40001: could not serialize access due to read/write dependencies among transactions
```

- That is also so for rows that weren't there. If you look for the payments of a day and find none, a new one for that day counts.
- It works like `REPEATABLE READ`, and also checks at the `COMMIT` what the transaction has read. A transaction that only reads needs no check.
  It never fails for this reason, and nobody has to wait for it.
- All transactions that decide something together need it. One with `READ COMMITTED` doesn't check what it has read.
- What counts is where it has looked. A search by the primary key or an index only covers the rows that it can find there, and any other one covers
  the whole table. So with an index, there are fewer failures. A transaction that has looked at more than 1,000 places in a shard covers
  all of these tables there.
- Under `SERIALIZABLE` a transaction is refused if anything that it has read has changed. Postgres lets some of these pass, if it finds an order of
  the transactions in which they fit.
- While a `COMMIT` across several shards checks what the transaction has read, others that want to change that wait for it. This only
  takes as long as the `COMMIT`.

> [!TIP]
> With `SERIALIZABLE`, read-only transactions still need no conflict check, never fail with `40001` for read/write
> dependencies, and never block writers.

`SET default_transaction_isolation = 'serializable'` does this for all later transactions of a connection.

## Savepoints

`SAVEPOINT` lets an application go back to a point in a transaction, also after an error:

```sql
BEGIN;
INSERT INTO payments VALUES ('0194d3c0-0000-7000-8000-000000000002', 'water');
SAVEPOINT before_power;
INSERT INTO payments VALUES ('0194d3c0-0000-7000-8000-000000000001', 'power');
```

```text
ERROR:  23505: duplicate key value violates the primary key of "payments" (id)=(0194d3c0-0000-7000-8000-000000000001)
```

```sql
ROLLBACK TO before_power;
COMMIT;
SELECT note FROM payments ORDER BY note;
```

```text
 note
-------
 rent
 water
```

- While there is a savepoint, each `INSERT` and `UPDATE` looks at once whether a key or a `UNIQUE` value is taken, and whether the row
  that a `REFERENCES` asks for is there. The `COMMIT` checks it again, because others can be faster.
- That is one more read per statement. The savepoint itself costs little, however long the transaction is: 10,000 rows took 1.7
  seconds with a savepoint for each and 0.5 without, and 1.4 and 0.6 in Postgres.
- As long as there is a savepoint, the transaction keeps in memory what each row was that it has changed since. A row that
  changes many times after the same savepoint is kept once. After about 100,000 rows there can be no more savepoints. `RELEASE`
  those that aren't needed any more: with the last one, all of that is forgotten.

## What a transaction sees

- **Each statement sees its own instant,** as with `READ COMMITTED` in Postgres. Ask in one statement what has to fit together, or
  [read everything as of one time](#read-everything-as-of-one-time).
- **A transaction sees its own changes.**
- **Several statements in one message are one transaction,** as in Postgres. But a `CREATE TABLE`, `CREATE INDEX`, `ALTER TABLE`,
  `DROP TABLE` or `DROP INDEX` at the start takes effect at once, and stays if a later one fails. With `BEGIN` it doesn't. Statements
  that a driver sends in a pipeline without `BEGIN` commit one by one.
