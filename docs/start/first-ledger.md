# Your first ledger

This builds a small ledger: accounts, payments between them, and a history that always adds up. It takes about ten
minutes. You need [a running server](install.md) and `psql`.

> [!TIP]
> Amounts are stored as whole numbers of cents (`bigint`) so nothing is ever rounded. `numeric(20, 2)` works too.

## 1. Make the tables

```sql
CREATE TABLE accounts (
    id uuid PRIMARY KEY,
    name text NOT NULL,
    balance bigint NOT NULL DEFAULT 0 CHECK (balance >= 0)
);

CREATE TABLE payments (
    id uuid PRIMARY KEY,
    effective_at timestamptz NOT NULL,
    note text
);

CREATE TABLE entries (
    account uuid REFERENCES accounts,
    effective_at timestamptz,
    payment uuid REFERENCES payments,
    amount bigint NOT NULL,
    PRIMARY KEY (account, effective_at, payment)
);
```

- **Amounts are whole numbers of cents,** so nothing is ever rounded. `numeric(20, 2)` works too.
- **`CHECK (balance >= 0)`** is what stops anybody from spending more than they have.
- **The primary key of `entries`** keeps the entries of an account together, in the order of time. That makes statements of
  an account fast. [Design your tables](../guides/design-tables.md) explains why.

## 2. Open two accounts

What Alice starts with is a payment too, so that the entries explain every cent:

```sql
BEGIN;
INSERT INTO accounts VALUES
    ('0194d3c0-0000-7000-8000-00000000000a', 'the shop', 0),
    ('0194d3c0-0000-7000-8000-00000000000b', 'Alice', 2500);
INSERT INTO payments VALUES
    ('0194d3c0-0000-7000-8000-0000000000fe', '2026-12-01 09:00:00+00', 'opening balance');
INSERT INTO entries VALUES
    ('0194d3c0-0000-7000-8000-00000000000b', '2026-12-01 09:00:00+00', '0194d3c0-0000-7000-8000-0000000000fe', 2500);
COMMIT;
```

The ids are written out here so that you can copy the examples. An application makes them itself, or lets the database do it with
`DEFAULT uuidv7()`.

## 3. Make a payment

Alice buys a coffee for 9.50. Both balances change and each side gets an entry, all in one transaction:

```sql
BEGIN;
INSERT INTO payments VALUES
    ('0194d3c0-0000-7000-8000-0000000000ff', '2026-12-02 08:15:00+00', 'coffee');
UPDATE accounts SET balance = balance - 950 WHERE id = '0194d3c0-0000-7000-8000-00000000000b';
UPDATE accounts SET balance = balance + 950 WHERE id = '0194d3c0-0000-7000-8000-00000000000a';
INSERT INTO entries VALUES
    ('0194d3c0-0000-7000-8000-00000000000b', '2026-12-02 08:15:00+00', '0194d3c0-0000-7000-8000-0000000000ff', -950),
    ('0194d3c0-0000-7000-8000-00000000000a', '2026-12-02 08:15:00+00', '0194d3c0-0000-7000-8000-0000000000ff', 950);
COMMIT;
```

```sql
SELECT name, balance FROM accounts ORDER BY name;
```

```text
   name   | balance
----------+---------
 Alice    |    1550
 the shop |     950
```

The two accounts may be on different shards, or on different machines. The payment still happens as a whole or not at all.

## 4. Try to spend too much

```sql
UPDATE accounts SET balance = balance - 5000 WHERE id = '0194d3c0-0000-7000-8000-00000000000b';
```

```text
ERROR:  23514: new row for relation "accounts" violates check constraint "accounts_balance_check"
```

`psql` shows the code of an error, such as 23514, after `\set VERBOSITY verbose`. Drivers always have it.

Inside `BEGIN`, send `ROLLBACK` after such an error, and nothing of the payment has happened.

## 5. Try to pay twice

Suppose that the connection broke during the payment, and your application doesn't know whether it was made. It can
simply send everything again, because the payment has an id of its own:

```sql
INSERT INTO payments VALUES
    ('0194d3c0-0000-7000-8000-0000000000ff', '2026-12-02 08:15:00+00', 'coffee');
```

```text
ERROR:  23505: duplicate key value violates the primary key of "payments" (id)=(0194d3c0-0000-7000-8000-0000000000ff)
```

> [!IMPORTANT]
> The error `23505` says that the payment was made already. Inside `BEGIN`, it comes from the `COMMIT`, and nothing else of the second
> attempt happens either. Because the `CHECK` on Alice's balance runs before that, look for the id in `payments` before concluding
> she has too little when a second attempt fails with `23514`.

## 6. Ask questions

A statement of Alice's account, with the balance after each entry:

```sql
SELECT e.effective_at, p.note, e.amount,
       sum(e.amount) OVER (ORDER BY e.effective_at, e.payment) AS balance
FROM entries e JOIN payments p ON p.id = e.payment
WHERE e.account = '0194d3c0-0000-7000-8000-00000000000b'
ORDER BY e.effective_at, e.payment;
```

```text
      effective_at      |      note       | amount | balance
------------------------+-----------------+--------+---------
 2026-12-01 09:00:00+00 | opening balance |   2500 |    2500
 2026-12-02 08:15:00+00 | coffee          |   -950 |    1550
```

What she had at the end of December 1:

```sql
SELECT sum(amount) FROM entries
WHERE account = '0194d3c0-0000-7000-8000-00000000000b' AND effective_at < '2026-12-02';
```

```text
 sum
------
 2500
```

And the check that every auditor likes. It lists the accounts whose balance isn't the sum of their entries:

```sql
SELECT a.name, a.balance, coalesce(sum(e.amount), 0) AS entries
FROM accounts a LEFT JOIN entries e ON e.account = a.id
GROUP BY a.id, a.name, a.balance
HAVING coalesce(sum(e.amount), 0) <> a.balance;
```

```text
 name | balance | entries
------+---------+---------
(0 rows)
```

You can run it while thousands of payments are being made. A `SELECT` sees one instant on all shards, so it never finds half a
payment.

## Where to go from here

- [Connect your application](connect.md) has this payment in Python, and how to connect from other languages.
- [Transactions and retries](../guides/transactions.md) says which errors to expect, and what to do about each.
- [Ledger template](../guides/ledger-template.md) is a whole ledger to start from, after the examples of Stripe and Uber.
- [Ledger recipes](../guides/ledger-recipes.md) has holds, daily totals, corrections and more.
