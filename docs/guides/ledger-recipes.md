# Ledger recipes

Poneglyph has no built-in accounts or payments. These are common parts of a ledger, made from ordinary tables. Each recipe uses the
tables of the ones before it. For a whole ledger to start from, there is the [ledger template](ledger-template.md).

```sql
CREATE TABLE accounts (
    id integer PRIMARY KEY,
    name text NOT NULL,
    balance bigint NOT NULL DEFAULT 0,
    held bigint NOT NULL DEFAULT 0 CHECK (held >= 0),
    may_be_negative boolean NOT NULL DEFAULT false,
    CONSTRAINT enough_money CHECK (may_be_negative OR balance - held >= 0)
);
CREATE TABLE entries (
    account integer REFERENCES accounts,
    day date,
    id uuid DEFAULT uuidv7(),
    amount bigint NOT NULL,
    kind text NOT NULL,
    PRIMARY KEY (account, day, id)
);
INSERT INTO accounts (id, name, may_be_negative) VALUES
    (1, 'the outside world', true), (2, 'Alice', false), (3, 'Bob', false), (4, 'fees', false);
```

The account for the outside world is where money comes from and goes to. So the sum of all balances is always zero.

## Move money, with a fee

One `INSERT` can have all the entries, and one `UPDATE` for each account changes the balances:

```sql
BEGIN;
UPDATE accounts SET balance = balance - 10000 WHERE id = 1;
UPDATE accounts SET balance = balance + 10000 WHERE id = 2;
INSERT INTO entries (account, day, amount, kind) VALUES
    (1, '2026-11-30', -10000, 'deposit'), (2, '2026-11-30', 10000, 'deposit');
COMMIT;

BEGIN;
UPDATE accounts SET balance = balance - 2550 WHERE id = 2;
UPDATE accounts SET balance = balance + 2500 WHERE id = 3;
UPDATE accounts SET balance = balance + 50 WHERE id = 4;
INSERT INTO entries (account, day, amount, kind) VALUES
    (2, '2026-12-05', -2500, 'transfer'), (2, '2026-12-05', -50, 'fee'),
    (3, '2026-12-05', 2500, 'transfer'), (4, '2026-12-05', 50, 'fee');
COMMIT;
```

```sql
SELECT name, balance FROM accounts ORDER BY id;
```

```text
       name        | balance
-------------------+---------
 the outside world |  -10000
 Alice             |    7450
 Bob               |    2500
 fees              |      50
```

The account for fees takes part in every payment, and still doesn't slow them down. [Keep busy rows cheap](design-tables.md#keep-busy-rows-cheap)
says what to avoid so that it stays like that.

## Hold money for later

A card payment is approved now and booked days later. Until then the money is still there, but can't be spent:

```sql
UPDATE accounts SET held = held + 7000 WHERE id = 2;
```

Alice has 74.50, of which 70.00 are held. So she can't spend 10.00:

```sql
UPDATE accounts SET balance = balance - 1000 WHERE id = 2;
```

```text
ERROR:  23514: new row for relation "accounts" violates check constraint "enough_money"
```

To book the payment, release the hold and move the money in one transaction:

```sql
BEGIN;
UPDATE accounts SET held = held - 7000, balance = balance - 6800 WHERE id = 2;
UPDATE accounts SET balance = balance + 6800 WHERE id = 1;
INSERT INTO entries (account, day, amount, kind) VALUES
    (2, '2026-12-09', -6800, 'card'), (1, '2026-12-09', 6800, 'card');
COMMIT;
```

If each hold has to be found again, give it a row of its own in another table, with an id and the time when it ends.

## Correct a mistake

Don't change old entries. Add the opposite ones, so that the history still shows what has happened:

```sql
BEGIN;
UPDATE accounts SET balance = balance + 50 WHERE id = 2;
UPDATE accounts SET balance = balance - 50 WHERE id = 4;
INSERT INTO entries (account, day, amount, kind) VALUES
    (2, '2026-12-05', 50, 'fee refunded'), (4, '2026-12-05', -50, 'fee refunded');
COMMIT;
```

This one also has a day in the past. The day is a column like any other, so entries can come late.

## The balance on a past day

```sql
SELECT coalesce(sum(amount), 0) AS balance FROM entries WHERE account = 2 AND day <= '2026-12-05';
```

```text
 balance
---------
    7500
```

It reads the entries of one account up to that day. If accounts have millions of them, keep daily totals as below, and add up
those instead.

## Keep daily totals

`ON CONFLICT DO UPDATE` adds to a total, or makes it if it isn't there. Many transactions can do this with the same total at once, and
none of them has to try again:

```sql
CREATE TABLE totals (account integer, day date, total bigint NOT NULL, PRIMARY KEY (account, day));

INSERT INTO totals VALUES (3, '2026-12-05', 2500)
ON CONFLICT (account, day) DO UPDATE SET total = totals.total + excluded.total;
INSERT INTO totals VALUES (3, '2026-12-05', 120)
ON CONFLICT (account, day) DO UPDATE SET total = totals.total + excluded.total;

SELECT * FROM totals;
```

```text
 account |    day     | total
---------+------------+-------
       3 | 2026-12-05 |  2620
```

Put that `INSERT` into the transaction of the payment, and the totals always fit the entries.

## A statement with a running balance

```sql
SELECT day, kind, amount, sum(amount) OVER (ORDER BY day, id) AS balance
FROM entries WHERE account = 2 ORDER BY day, id;
```

```text
    day     |     kind     | amount | balance
------------+--------------+--------+---------
 2026-11-30 | deposit      |  10000 |   10000
 2026-12-05 | transfer     |  -2500 |    7500
 2026-12-05 | fee          |    -50 |    7450
 2026-12-05 | fee refunded |     50 |    7500
 2026-12-09 | card         |  -6800 |     700
```

## The last entry of every account

```sql
SELECT DISTINCT ON (account) account, day, amount FROM entries ORDER BY account, day DESC, id DESC;
```

```text
 account |    day     | amount
---------+------------+--------
       1 | 2026-12-09 |   6800
       2 | 2026-12-09 |  -6800
       3 | 2026-12-05 |   2500
       4 | 2026-12-05 |    -50
```

## Audit the whole ledger

This lists accounts whose balance isn't the sum of their entries, and should find none:

```sql
SELECT a.id, a.balance, sum(e.amount) AS entries
FROM accounts a LEFT JOIN entries e ON e.account = a.id
GROUP BY a.id, a.balance HAVING coalesce(sum(e.amount), 0) <> a.balance;
```

```text
 id | balance | entries
----+---------+---------
(0 rows)
```

And money must neither appear nor vanish:

```sql
SELECT sum(balance) AS balances, (SELECT sum(amount) FROM entries) AS entries FROM accounts;
```

```text
 balances | entries
----------+---------
        0 |       0
```

Both are right even while payments are being made, because a statement and its subqueries see one instant on all shards.
