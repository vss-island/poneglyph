# Ledger template

A ledger to start from, instead of an empty database. It follows what Stripe, Uber and others have published about theirs, and is
made of ordinary tables, so change whatever doesn't fit. The files are in
[`templates/ledger`](https://github.com/vss-island/poneglyph/tree/main/templates/ledger):

```sh
psql -h 127.0.0.1 -v ON_ERROR_STOP=1 -f schema.sql -f chart.sql -f rights.sql
```

If you are new to ledgers, build [your first one](../start/first-ledger.md) before this. Its tables have the same names as some of these,
so [start a server](../start/install.md#start-a-server) with a new folder for the template.

## How money is modelled

**Every movement of money is between a customer's account and an internal account, and has exactly two
entries.** What one gets, the other gives. So money can't appear or vanish, and one amount says it all: above zero the customer gets money, below zero the customer pays.

| Table | What a row is |
| --- | --- |
| `account_types` | A type of account, such as `wallet` or `fees`, and whether customers or the company have it |
| `accounts` | One account in one currency, with its balance |
| `movements` | One movement of money: from where, to where, how much, why and when |
| `entries` | What one movement did to one account. There are always two |

Whatever happens in your application is an *event*, such as an order. It has as many movements as it takes:

| Event | Movements | Amount for the customer |
| --- | --- | --- |
| Deposit | Customer and `cash` | + |
| Payment to a shop | Customer and `cash` | − |
| Fee | Customer and `fees` | − |
| Refund that the company pays for | Customer and `losses` | + |
| Hold | Customer and `holds` | − |
| Capture of a hold | The hold reversed, then customer and `cash` | +, − |
| Payment to another customer | First customer and `transfers`, then second customer and `transfers` | −, + |

A balance says how much the company owes the account. That is why `cash` is below zero when customers have money: the
company has it at the bank.

## The tables

```sql
-- A template for a ledger. Every movement of money is between a customer's account and an internal one, and has two entries.
-- See docs/guides/ledger-template.md.

-- The chart of accounts: which types of accounts there are.
CREATE TABLE account_types (
    type text PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('customer', 'internal')),
    -- Money only passes through a clearing account. What stays there is unfinished, or a mistake.
    clearing boolean NOT NULL DEFAULT false CHECK (kind = 'internal' OR NOT clearing),
    description text NOT NULL,
    UNIQUE (type, kind)
);

CREATE TABLE accounts (
    id uuid PRIMARY KEY DEFAULT uuidv7(),
    kind text NOT NULL,
    type text NOT NULL,
    -- The customer in your application, or a name for an internal account.
    owner text NOT NULL,
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    -- In the smallest unit of the currency, such as cents. The sum of the account's entries.
    balance bigint NOT NULL DEFAULT 0,
    -- How far a customer's balance may go below zero.
    overdraft bigint NOT NULL DEFAULT 0 CHECK (overdraft >= 0),
    opened_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT enough_money CHECK (kind = 'internal' OR balance + overdraft >= 0),
    FOREIGN KEY (type, kind) REFERENCES account_types (type, kind),
    UNIQUE (owner, type, currency),
    -- For the foreign keys of movements.
    UNIQUE (id, kind, currency)
);

CREATE TABLE movements (
    -- Chosen by the application before it sends anything, so that nothing is booked twice.
    id uuid PRIMARY KEY,
    -- What it belongs to in your application, such as an order. An event can have many movements.
    event text NOT NULL,
    type text NOT NULL,
    customer_account uuid NOT NULL,
    internal_account uuid NOT NULL,
    currency text NOT NULL,
    -- What the customer's account gets. Below zero, it pays. The internal account gets the opposite.
    amount bigint NOT NULL CHECK (amount <> 0),
    internal_amount bigint NOT NULL GENERATED ALWAYS AS (-amount) STORED,
    -- When it happened, which can be in the past, and when the ledger heard of it.
    effective_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    -- A movement can be reversed once.
    reverses uuid UNIQUE REFERENCES movements CHECK (reverses <> id),
    customer_kind text NOT NULL DEFAULT 'customer' CHECK (customer_kind = 'customer'),
    internal_kind text NOT NULL DEFAULT 'internal' CHECK (internal_kind = 'internal'),
    -- One customer's account and one internal account, both in the currency of the movement.
    FOREIGN KEY (customer_account, customer_kind, currency) REFERENCES accounts (id, kind, currency),
    FOREIGN KEY (internal_account, internal_kind, currency) REFERENCES accounts (id, kind, currency)
);
CREATE INDEX ON movements (event);

CREATE TABLE entries (
    account uuid,
    effective_at timestamptz,
    movement uuid REFERENCES movements,
    amount bigint CHECK (amount <> 0),
    PRIMARY KEY (account, effective_at, movement, amount)
);
-- No movement has a third entry: one gets the money, one gives it.
CREATE UNIQUE INDEX one_gets_one_gives ON entries (movement, (amount > 0));

-- No movement without its two entries, with opposite amounts.
ALTER TABLE movements
    ADD CONSTRAINT customer_entry FOREIGN KEY (customer_account, effective_at, id, amount)
        REFERENCES entries DEFERRABLE INITIALLY DEFERRED,
    ADD CONSTRAINT internal_entry FOREIGN KEY (internal_account, effective_at, id, internal_amount)
        REFERENCES entries DEFERRABLE INITIALLY DEFERRED;

-- What is still on clearing accounts, such as holds that nobody has captured or released.
CREATE VIEW open_events AS
SELECT a.type, m.event, m.currency, -sum(m.amount) AS amount, min(m.effective_at) AS since
FROM movements m
JOIN accounts a ON a.id = m.internal_account
JOIN account_types t ON t.type = a.type
WHERE t.clearing
GROUP BY a.type, m.event, m.currency
HAVING sum(m.amount) <> 0;

-- What the customers and the company have, by type of account. For each currency, the total is zero.
CREATE VIEW trial_balance AS
SELECT currency, kind, type, count(*) AS accounts, sum(balance) AS balance
FROM accounts GROUP BY currency, kind, type;

-- What must never be. An empty answer means that the ledger is right.
CREATE VIEW ledger_errors AS
SELECT 'balance is not the sum of the entries' AS problem, a.id
FROM accounts a LEFT JOIN entries e ON e.account = a.id
GROUP BY a.id, a.balance HAVING a.balance <> coalesce(sum(e.amount), 0)
UNION ALL
SELECT 'entries do not fit the movement', m.id
FROM movements m LEFT JOIN entries e ON e.movement = m.id
GROUP BY m.id, m.amount, m.customer_account, m.internal_account, m.effective_at
HAVING count(*) <> 2 OR count(*) FILTER (
    WHERE e.effective_at = m.effective_at
    AND (e.account = m.customer_account AND e.amount = m.amount
        OR e.account = m.internal_account AND e.amount = -m.amount)
) <> 2
UNION ALL
SELECT 'reversal is not the opposite of its movement', r.id
FROM movements r JOIN movements m ON m.id = r.reverses
WHERE r.customer_account <> m.customer_account OR r.internal_account <> m.internal_account OR r.amount <> -m.amount;
```

The database itself refuses what isn't a movement:

| Rule | What enforces it |
| --- | --- |
| One side is a customer's account, the other an internal one | The foreign keys with `customer_kind` and `internal_kind` |
| Both accounts have the currency of the movement | The same foreign keys |
| Both entries are there, with opposite amounts | `customer_entry` and `internal_entry`, checked at the `COMMIT` |
| There is no third entry | `one_gets_one_gives` |
| Customers can't spend more than they have | `enough_money` |
| Nothing is booked twice | The id of the movement, which the application chooses |
| Nothing is reversed twice | `UNIQUE` on `reverses` |

What it can't refuse is a balance that somebody changes by hand, or a reversal with another amount or other accounts than its movement. The
[statements](#move-money) below never do that, and [`ledger_errors`](#check-the-ledger) finds it.

## Your accounts

Start with the internal accounts of your business:

```sql
-- The types of accounts. Change them to those of your business.
INSERT INTO account_types (type, kind, clearing, description) VALUES
    ('wallet', 'customer', false, 'What the customer can spend, which the company owes them'),
    ('cash', 'internal', false, 'Money at the bank or the payment provider'),
    ('fees', 'internal', false, 'What the company has earned'),
    ('losses', 'internal', false, 'Refunds and fraud that the company pays for'),
    ('holds', 'internal', true, 'Approved, but not captured or released yet'),
    ('transfers', 'internal', true, 'On the way from one customer to another');

-- One internal account of each type. Make them for each of your currencies.
INSERT INTO accounts (id, kind, type, owner, currency) VALUES
    ('0194d3c0-0000-7000-8000-000000000001', 'internal', 'cash', 'company', 'EUR'),
    ('0194d3c0-0000-7000-8000-000000000002', 'internal', 'fees', 'company', 'EUR'),
    ('0194d3c0-0000-7000-8000-000000000003', 'internal', 'losses', 'company', 'EUR'),
    ('0194d3c0-0000-7000-8000-000000000004', 'internal', 'holds', 'company', 'EUR'),
    ('0194d3c0-0000-7000-8000-000000000005', 'internal', 'transfers', 'company', 'EUR');
```

## Who may do what

History only stays as it is if nobody can change it. So let the application connect as a user that can't:

```sql
-- The application can add movements and entries, but not change or delete them.
CREATE USER ledger_app;
GRANT SELECT ON account_types, accounts, movements, entries, open_events, trial_balance, ledger_errors TO ledger_app;
GRANT INSERT (id, kind, type, owner, currency), UPDATE (balance) ON accounts TO ledger_app;
GRANT INSERT (id, event, type, customer_account, internal_account, currency, amount, effective_at, reverses)
    ON movements TO ledger_app;
GRANT INSERT ON entries TO ledger_app;
```

This only helps [with passwords](../run/passwords.md).

## Move money

All movements go through one statement. It adds the movement and both entries, and changes both balances. The second one reverses a movement:

```sql
-- Move money between a customer's account and an internal one. All of it happens, or nothing.
PREPARE post (uuid, text, text, uuid, uuid, text, bigint, timestamptz) AS
WITH movement AS (
    INSERT INTO movements (id, event, type, customer_account, internal_account, currency, amount, effective_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
), both_entries AS (
    INSERT INTO entries (account, effective_at, movement, amount)
    VALUES ($4, $8, $1, $7), ($5, $8, $1, -$7)
), customer AS (
    UPDATE accounts SET balance = balance + $7 WHERE id = $4
)
UPDATE accounts SET balance = balance - $7 WHERE id = $5;

-- Undo a movement with an opposite one: the id of the new one, the id of the wrong one, and when.
PREPARE reverse (uuid, uuid, timestamptz) AS
WITH wrong AS (
    SELECT * FROM movements WHERE id = $2
), movement AS (
    INSERT INTO movements
        (id, event, type, customer_account, internal_account, currency, amount, effective_at, reverses)
    SELECT $1, event, 'reversal', customer_account, internal_account, currency, -amount, $3, id FROM wrong
), both_entries AS (
    INSERT INTO entries (account, effective_at, movement, amount)
    SELECT customer_account, $3, $1, -amount FROM wrong
    UNION ALL SELECT internal_account, $3, $1, amount FROM wrong
), customer AS (
    UPDATE accounts SET balance = balance - (SELECT amount FROM wrong)
    WHERE id = (SELECT customer_account FROM wrong)
)
UPDATE accounts SET balance = balance + (SELECT amount FROM wrong)
WHERE id = (SELECT internal_account FROM wrong);
```

They are in `statements.sql`. Most drivers prepare statements by themselves. Then send what comes after `AS`, with the values.

Alice and Bob get accounts, and Alice pays in 100.00:

```sql
INSERT INTO accounts (id, kind, type, owner, currency) VALUES
    ('0194d3c0-0000-7000-8000-00000000000a', 'customer', 'wallet', 'Alice', 'EUR'),
    ('0194d3c0-0000-7000-8000-00000000000b', 'customer', 'wallet', 'Bob', 'EUR');

EXECUTE post('0194d3c0-0000-7000-9000-000000000001', 'deposit-1', 'deposit',
    '0194d3c0-0000-7000-8000-00000000000a', '0194d3c0-0000-7000-8000-000000000001', 'EUR', 10000, '2026-12-01 09:00+00');
```

If the application doesn't know whether that has arrived, it sends the same again:

```sql
EXECUTE post('0194d3c0-0000-7000-9000-000000000001', 'deposit-1', 'deposit',
    '0194d3c0-0000-7000-8000-00000000000a', '0194d3c0-0000-7000-8000-000000000001', 'EUR', 10000, '2026-12-01 09:00+00');
```

```text
ERROR:  23505: duplicate key value violates the primary key of "movements" (id)=(0194d3c0-0000-7000-9000-000000000001)
```

For a payment, the second attempt can also fail with 23514, if the first one has left too little. So after either error, look for the id in
`movements`. If it is there with everything else as the application sent it, the first attempt has arrived. If anything differs, the application has used
an id twice.

A third entry is refused, whoever tries to add it:

```sql
INSERT INTO entries (account, effective_at, movement, amount)
VALUES ('0194d3c0-0000-7000-8000-00000000000b', '2026-12-01 09:00+00', '0194d3c0-0000-7000-9000-000000000001', 500);
```

```text
ERROR:  23505: duplicate key value violates unique constraint "one_gets_one_gives", because "entries" (movement, amount > 0)=(0194d3c0-0000-7000-9000-000000000001, t) is there already
```

### Hold money, then capture it

A hold is a movement to `holds`, so what the customer can spend is always just `balance`. Alice orders something for up to 70.00:

```sql
EXECUTE post('0194d3c0-0000-7000-9000-000000000002', 'order-1', 'hold',
    '0194d3c0-0000-7000-8000-00000000000a', '0194d3c0-0000-7000-8000-000000000004', 'EUR', -7000, '2026-12-02 12:00+00');
SELECT * FROM open_events;
```

```text
 type  |  event  | currency | amount |         since
-------+---------+----------+--------+------------------------
 holds | order-1 | EUR      |   7000 | 2026-12-02 12:00:00+00
```

The order comes to 68.00. In one transaction, the hold is reversed and she pays that:

```sql
BEGIN;
EXECUTE reverse('0194d3c0-0000-7000-9000-000000000003', '0194d3c0-0000-7000-9000-000000000002', '2026-12-04 15:00+00');
EXECUTE post('0194d3c0-0000-7000-9000-000000000004', 'order-1', 'capture',
    '0194d3c0-0000-7000-8000-00000000000a', '0194d3c0-0000-7000-8000-000000000001', 'EUR', -6800, '2026-12-04 15:00+00');
COMMIT;
```

To cancel a hold, or when it has expired, only reverse it. A movement can be reversed once, so if one worker captures a hold while
another cancels it, one of them fails with 23505.

### Pay another customer

Alice sends Bob 5.00, for a fee of 0.50. The money passes through `transfers`, so each movement still has one customer:

```sql
BEGIN;
EXECUTE post('0194d3c0-0000-7000-9000-000000000005', 'transfer-1', 'transfer',
    '0194d3c0-0000-7000-8000-00000000000a', '0194d3c0-0000-7000-8000-000000000005', 'EUR', -500, '2026-12-05 08:00+00');
EXECUTE post('0194d3c0-0000-7000-9000-000000000006', 'transfer-1', 'transfer',
    '0194d3c0-0000-7000-8000-00000000000b', '0194d3c0-0000-7000-8000-000000000005', 'EUR', 500, '2026-12-05 08:00+00');
EXECUTE post('0194d3c0-0000-7000-9000-000000000007', 'transfer-1', 'fee',
    '0194d3c0-0000-7000-8000-00000000000a', '0194d3c0-0000-7000-8000-000000000002', 'EUR', -50, '2026-12-05 08:00+00');
COMMIT;
```

### Undo a mistake

The fee was wrong. Nothing is changed or deleted. An opposite movement points to the wrong one:

```sql
EXECUTE reverse('0194d3c0-0000-7000-9000-000000000008', '0194d3c0-0000-7000-9000-000000000007', '2026-12-06 10:00+00');
```

If there is no movement with the second id, nothing happens, and the statement reports 0 changed rows. If the customer has already spent
the money of a deposit, reversing it fails with 23514, unless the account has enough `overdraft`.

## Read the ledger

A customer's statement:

```sql
SELECT e.effective_at, m.event, m.type, e.amount,
    sum(e.amount) OVER (ORDER BY e.effective_at, e.movement) AS balance
FROM entries e JOIN movements m ON m.id = e.movement
WHERE e.account = '0194d3c0-0000-7000-8000-00000000000a'
ORDER BY e.effective_at, e.movement;
```

```text
      effective_at      |   event    |   type   | amount | balance
------------------------+------------+----------+--------+---------
 2026-12-01 09:00:00+00 | deposit-1  | deposit  |  10000 |   10000
 2026-12-02 12:00:00+00 | order-1    | hold     |  -7000 |    3000
 2026-12-04 15:00:00+00 | order-1    | reversal |   7000 |   10000
 2026-12-04 15:00:00+00 | order-1    | capture  |  -6800 |    3200
 2026-12-05 08:00:00+00 | transfer-1 | transfer |   -500 |    2700
 2026-12-05 08:00:00+00 | transfer-1 | fee      |    -50 |    2650
 2026-12-06 10:00:00+00 | transfer-1 | reversal |     50 |    2700
```

The balance at a time in the past is the sum of the entries until then, also if some of them were recorded later:

```sql
SELECT sum(amount) AS balance FROM entries
WHERE account = '0194d3c0-0000-7000-8000-00000000000a' AND effective_at < '2026-12-04';
```

```text
 balance
---------
    3000
```

All accounts together. The balances of a currency always add up to zero:

```sql
SELECT * FROM trial_balance ORDER BY currency, kind, type;
```

```text
 currency |   kind   |   type    | accounts | balance
----------+----------+-----------+----------+---------
 EUR      | customer | wallet    |        2 |    3200
 EUR      | internal | cash      |        1 |   -3200
 EUR      | internal | fees      |        1 |       0
 EUR      | internal | holds     |        1 |       0
 EUR      | internal | losses    |        1 |       0
 EUR      | internal | transfers |        1 |       0
```

## Check the ledger

Run these every now and then, and tell somebody if they find something. They see one instant, so payments can go on meanwhile. They
read the whole ledger, so for a large one, run them at quiet times.

Is everything right? This should be empty:

```sql
SELECT * FROM ledger_errors;
```

```text
 problem | id
---------+----
(0 rows)
```

Is something stuck? An event that is on a clearing account for days was forgotten, or half of it is missing:

```sql
SELECT * FROM open_events WHERE since < now() - interval '7 days';
```

```text
 type | event | currency | amount | since
------+-------+----------+--------+-------
(0 rows)
```

Did something arrive late? `effective_at` is when it happened, and `recorded_at` when the ledger heard of it:

```sql
SELECT type, count(*) AS late FROM movements
WHERE recorded_at > effective_at + interval '1 day' AND recorded_at >= now() - interval '1 day' GROUP BY type;
```

What only you can check is whether the ledger has everything that the bank and your application have. Compare `cash` with the statements of your
bank, and the events with those of your application.

## Where this comes from

| In the template | Who does it |
| --- | --- |
| The entries of a movement add up to zero, and a correction is a new movement | [Uber](https://www.uber.com/blog/ubers-payments-platform), whose *money orders* can't be changed |
| One event with several movements | [Uber](https://eng.uber.com/money-scale-strong-data/), where a trip has several orders, such as for a tip |
| Ids that make sure that everything is booked once | [Uber](https://eng.uber.com/money-scale-strong-data/), [TigerBeetle](https://docs.tigerbeetle.com/coding/data-modeling/) |
| Clearing accounts that have to come back to zero, and a search for those that don't | [Stripe](https://stripe.dev/blog/ledger-stripe-system-for-tracking-and-validating-money-movement) |
| Checks for what is late or missing | [Stripe](https://stripe.dev/blog/ledger-stripe-system-for-tracking-and-validating-money-movement), as *timeliness* and *completeness* |
| Whole numbers of the smallest unit, and an account type | [TigerBeetle](https://docs.tigerbeetle.com/coding/data-modeling/) |

Two things are different here:

- **Exactly two entries.** Uber's orders can have more. Here a fee is a movement of its own, which is easier to check and to reverse.
- **Holds are movements.** [Modern Treasury](https://www.moderntreasury.com/journal/how-to-scale-a-ledger-part-iii) and TigerBeetle
  have *pending* ones instead, which become final later. As movements to a clearing account, holds need no second kind of balance.

## Change it

- **Money between two internal accounts,** such as moving earned fees to another bank account, isn't possible, because one side is always a
  customer. If you need that, drop the constraint `movements_customer_kind_check`, and let `post` and `reverse` write `customer_kind` too:
  `'internal'` when the first account is one of yours. The application's user needs the right to that:
  `GRANT INSERT (customer_kind) ON movements TO ledger_app`.
- **Other currencies:** give each customer one account per currency. An exchange is two movements of one event, one in each currency, with an internal
  account for each.
- **Overdrafts:** `overdraft` says how far below zero a customer may go. The application's user can't change it.
- **Long histories:** [keep daily totals](ledger-recipes.md#keep-daily-totals), so that a balance in the past doesn't read years of entries.
- **Speed:** a busy internal account doesn't slow payments down. With 32 clients on a machine with 4 CPUs, about 8,000 movements per second went
  through one internal account, and 1,800 in Postgres. It stays like that as long as nothing is added to `accounts` that changes with each payment,
  such as `updated_at`. [Design your tables](design-tables.md#keep-busy-rows-cheap) says why.
