# Roles and rights

A role is a user or a group, and rights say what it may do. They work as in Postgres 16. A role that may only do what an application needs:

```sql
CREATE TABLE accounts (id bigint PRIMARY KEY, name text NOT NULL);
CREATE TABLE entries (id uuid PRIMARY KEY, account bigint NOT NULL REFERENCES accounts, amount bigint NOT NULL);

CREATE USER app;
GRANT SELECT ON accounts, entries TO app;
GRANT INSERT ON entries TO app;
```

It can add entries, but nobody can use it to change or delete one:

```sql
SET ROLE app;
DELETE FROM entries;
```

```text
ERROR:  42501: permission denied for table entries
```

`SET ROLE` goes on as another role, which is also good for trying out rights. `RESET ROLE` goes back.

```sql
RESET ROLE;
```

**Rights only help with passwords.** As long as no user has one, everybody on the same machine can connect as anyone. See
[Passwords and encryption](../run/passwords.md).

## Who may do what

- **The user `poneglyph`** and all others with `SUPERUSER` may do everything. So may users from before there were rights.
- **The owner** of a table, view, sequence or type is the role that has made it. Only the owner can alter or drop it, and has all rights on
  it. `ALTER TABLE … OWNER TO` changes that.
- **All others** need a right, which the owner gives with `GRANT` and takes back with `REVOKE`. `PUBLIC` stands for every role.

| Rights on | |
| --- | --- |
| Tables and views | `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `REFERENCES`. `TRIGGER` can be given too, but there are no triggers |
| Single columns | `INSERT (a, b)`, `UPDATE (a)`, `REFERENCES (a)` |
| Sequences | `USAGE`, `SELECT`, `UPDATE`. A `serial` column needs `USAGE` on its sequence, and an identity column needs nothing |
| [Schemas](schemas.md) | `USAGE`, which everybody has on `public` at first, and `CREATE`, which only the owner and superusers have at first |
| `DATABASE poneglyph` | `CONNECT` and `TEMPORARY`, which everybody has at first, and `CREATE` |

- `UPDATE … WHERE` and `DELETE … WHERE` also need `SELECT`, because they read, and so does `RETURNING`.
- A view reads its tables with the rights of the view's owner. So whoever may only read some columns or rows gets a view, and no right on
  the table. Errors don't show what the view leaves out either.
- An error names a row by its key, as in `"entries" (id)=(7)`. Whoever may change a table but not read it sees `(id)=(…)` instead.
- `GRANT … ON ALL TABLES IN SCHEMA public` is for all tables that are there now. For those that a role makes later, there is
  `ALTER DEFAULT PRIVILEGES`:

```sql
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO app;
```

What `REVOKE` takes away is gone with the next statement, also for clients that are connected already. On the other nodes of a
[cluster](../run/cluster.md), that can take a second or two.

## Groups

A role can be a member of others, and has their rights:

```sql
CREATE ROLE reports;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO reports;
CREATE USER ann IN ROLE reports;
CREATE USER ben;
GRANT reports TO ben;
```

`CREATE ROLE` is the same as `CREATE USER`, but nobody can connect as that role. `GRANT … WITH ADMIN OPTION` lets the member add others.

## See who has what

In `psql`, `\du` shows the roles, `\drg` their members, `\dp` the rights on tables and `\ddp` the default ones. In SQL:

```sql
SELECT has_table_privilege('ann', 'accounts', 'SELECT') AS can_read, has_table_privilege('ann', 'accounts', 'UPDATE') AS can_change;
```

```text
 can_read | can_change
----------+------------
 t        | f
```

## What is missing

- `SELECT` on single columns. Give the right on a view with these columns instead.
- `GRANT … ON TYPE`, `DROP OWNED`, `REASSIGN OWNED`, `VALID UNTIL`, `CONNECTION LIMIT` for a role, and row security.
- `GRANT … ON FUNCTION` for functions that you make, because there are none.
- A role can only be dropped once nothing belongs to it and it has no rights any more. The hint names the first thing that is in the way.
- `information_schema` shows every role what there is, not only what the role has rights on.
- `COPY` between a table and a file on the server doesn't exist, and `BACKUP` is only for superusers.
