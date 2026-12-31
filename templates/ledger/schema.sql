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
