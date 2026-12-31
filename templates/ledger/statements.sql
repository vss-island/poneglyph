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
