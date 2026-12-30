# Insert, update and delete

```sql
CREATE TABLE accounts (id integer PRIMARY KEY, name text NOT NULL UNIQUE, balance bigint NOT NULL DEFAULT 0);
```

## INSERT

```sql
INSERT INTO accounts (id, name) VALUES (1, 'Alice'), (2, 'Bob') RETURNING *;
```

```text
 id | name  | balance
----+-------+---------
  1 | Alice |       0
  2 | Bob   |       0
```

`INSERT … SELECT` first runs the whole query, which doesn't see the new rows. The new rows have to fit into one transaction, and the query
can't return more than 56,173 rows, also if `ON CONFLICT` would skip them. So copy a large table in parts. Many rows from an application go fastest
as arrays, see [Send fewer messages](../start/connect.md#send-fewer-messages).

## ON CONFLICT

`DO NOTHING` skips rows whose key is taken. `DO UPDATE` changes the row that is there, and `excluded` is the one that you wanted to insert:

```sql
INSERT INTO accounts VALUES (2, 'Bob', 50), (3, 'Carol', 70)
ON CONFLICT (id) DO UPDATE SET balance = accounts.balance + excluded.balance;
SELECT * FROM accounts ORDER BY id;
```

```text
 id | name  | balance
----+-------+---------
  1 | Alice |       0
  2 | Bob   |      50
  3 | Carol |      70
```

It can name the columns of the primary key or of a `UNIQUE` constraint. For the primary key, many transactions can add to the same row at
once, and none has to try again. For a `UNIQUE` constraint, it tries again by itself without `BEGIN` if somebody else takes the value first, and
otherwise the `COMMIT` fails with the error 40001.

## UPDATE and DELETE

```sql
UPDATE accounts SET balance = balance - 20 WHERE id = 3 AND balance >= 20 RETURNING balance;
```

```text
 balance
---------
      50
```

```sql
DELETE FROM accounts WHERE id = 2;
```

- **The new value is worked out twice,** when you send the statement and again at the `COMMIT`, with the row as it is then. So
  `balance = balance - 20` can't lose the change of another transaction. [Transactions and retries](../guides/transactions.md#conflicts-show-up-at-the-commit)
  explains it.
- **A transaction can write 768 KiB,** which is several thousand rows. That counts the whole new row for an `UPDATE`, and the key for a `DELETE`.
  So change a big table in parts, such as `WHERE id BETWEEN 1 AND 10000`.
- `UPDATE … FROM` and `DELETE … USING` don't exist yet. Use a subquery.

## Subqueries in changes

```sql
UPDATE accounts SET balance = (SELECT max(balance) FROM accounts) WHERE name = 'Alice';
```

What a subquery or the query of an `INSERT … SELECT` has read isn't checked again at the `COMMIT`. If two clients run
`UPDATE accounts SET balance = (SELECT sum(amount) FROM entries WHERE …)` while entries are added, the older sum can stay.
`balance = balance + …` can't get lost in this way.

If the subquery uses columns of the row, the `COMMIT` also fails with the error 40001 if another transaction has changed that row.
