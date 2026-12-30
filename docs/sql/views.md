# Views

A view is a query with a name. Other queries read it like a table:

```sql
CREATE TABLE accounts (id int PRIMARY KEY, name text NOT NULL);
CREATE TABLE postings (
    id bigint PRIMARY KEY,
    account int NOT NULL REFERENCES accounts,
    amount numeric(20, 2) NOT NULL
);

CREATE VIEW balances AS
    SELECT a.id, a.name, coalesce(sum(p.amount), 0) AS balance
    FROM accounts a LEFT JOIN postings p ON p.account = a.id
    GROUP BY a.id;

SELECT name, balance FROM balances WHERE id = 1;
```

A view keeps no rows. Each time, its query runs as a part of the one that reads it, as if it stood in `FROM` there. So the answer
is always up to date, also within a transaction, and a condition such as `id = 1` can go down to the tables.

## Change a view

`CREATE OR REPLACE VIEW` gives a view another query. The new one has to have the same columns with the same types, and can have
more after them. `ALTER VIEW … RENAME TO` gives it another name, and `DROP VIEW` drops it. All of this also works in
transactions.

```sql
CREATE OR REPLACE VIEW balances AS
    SELECT a.id, a.name, coalesce(sum(p.amount), 0) AS balance, count(p.id) AS postings
    FROM accounts a LEFT JOIN postings p ON p.account = a.id
    GROUP BY a.id;
ALTER VIEW balances RENAME TO account_balances;
DROP VIEW account_balances;
```

With several machines, this gives the tables of the view a new version, like `ALTER TABLE`. So a transaction that is changing them at that
moment fails with the error 40001 and has to run again. And after a transaction has replaced, renamed or dropped a view that was there
before, it can't use the view's tables any more. Commit first.

## When the tables change

As in Postgres:

- Tables and columns can get other names. The view goes on as before.
- `SELECT *` stands for the columns that were there when the view was made. It doesn't get new ones.
- A table can't be dropped as long as a view reads it, unless with `CASCADE`, which drops the view too. The same goes for a view that
  another one reads.
- A column that a view uses can't be dropped and can't get another type. Drop the view first, and make it again in the same
  transaction. Here, `DROP COLUMN … CASCADE` doesn't drop the view for you.

## What is not supported

- `INSERT`, `UPDATE` and `DELETE` on a view. Change the tables.
- Materialized and temporary views, and `WITH CHECK OPTION`
- Views of system tables, such as `pg_class`
- The columns of a view have no lengths and digits in `information_schema.columns` and `\d`: one of type `varchar(5)` is shown as `text`.
- `pg_get_viewdef` shows the query as it was written, where Postgres shows `*` as single columns. If a table or column has a new name since
  then, that is in it, with the old one as an alias. This can't be loaded again if a subquery calls something else by the name of that
  table, and means the table itself with `public.t.a`.

All views in a statement can have 100 queries together, also those within other views.
