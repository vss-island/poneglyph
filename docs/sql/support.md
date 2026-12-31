# What is supported

Poneglyph understands a large part of the SQL of Postgres 16. What it doesn't support is an error, and never ignored. Type
into the box to search this page.

<div class="filterable" data-label="Search features, such as jsonb or join">

| Feature | Supported | Notes |
| --- | --- | --- |
| `CREATE TABLE`, `IF NOT EXISTS` | Yes | Give most tables a primary key. See [Design your tables](../guides/design-tables.md) |
| `ALTER TABLE` | Mostly | Add, drop, rename and widen columns, and constraints. See [Change tables in use](../guides/change-tables.md) |
| `DROP TABLE`, `DROP INDEX`, `DROP VIEW`, `CASCADE` | Yes | |
| `CREATE INDEX`, `CREATE UNIQUE INDEX`, `CONCURRENTLY` | Mostly | Also with expressions and `WHERE`, but without `INCLUDE` and `DESC`. See [Indexes](indexes.md) |
| `CREATE TABLE … AS`, `WITH NO DATA`, `SELECT … INTO` | Yes | At most 24 MiB of rows, and without changes in `WITH` |
| `CREATE TEMPORARY TABLE`, `ON COMMIT`, `DISCARD TEMP` | Yes | Also temporary views, sequences and types. See [Temporary tables](temporary-tables.md) |
| `CREATE TABLE (LIKE …)` | Yes | With all of `INCLUDING` and `EXCLUDING`. `COMMENTS` leaves out those on indexes. Not `LIKE` a view |
| `PARTITION BY HASH` | Partly | Chooses the shard of a row. There are no `PARTITION OF` tables |
| `CREATE VIEW`, `OR REPLACE`, `ALTER VIEW … RENAME` | Mostly | For reading, not for changing rows. See [Views](views.md) |
| Materialized views | No | |
| Triggers, functions, procedures, `DO` | No | |
| `GENERATED … AS IDENTITY`, `serial`, `bigserial` | Mostly | Only in `CREATE TABLE`, or for a column that exists. See [Numbered ids](types.md#numbered-ids) |
| `CREATE SEQUENCE`, `ALTER SEQUENCE`, `DEFAULT nextval(…)` | Yes | Also `nextval`, `currval`, `lastval` and `setval`. `SELECT last_value FROM numbers` and `pg_sequences` show it. See [Sequences](types.md#sequences) |
| `COMMENT ON` | Mostly | For tables, columns, constraints, indexes, views, sequences, types and schemas |
| `… OWNER TO` | Yes | For tables, views, sequences, types and schemas. See [Roles and rights](roles.md) |
| Dumps of `pg_dump` | Mostly | See [Move from Postgres](../guides/from-postgres.md) |
| Generated columns | Mostly | Stored ones. See [Columns worked out from others](constraints.md#columns-worked-out-from-others) |
| `CREATE SCHEMA`, `ALTER SCHEMA`, `DROP SCHEMA`, `SET SCHEMA`, `search_path` | Yes | See [Schemas](schemas.md) |
| `INSERT … VALUES`, `INSERT … SELECT`, `RETURNING` | Yes | Also `DEFAULT VALUES` and `OVERRIDING SYSTEM VALUE` |
| `ON CONFLICT DO NOTHING`, `DO UPDATE` | Yes | With columns, expressions and `WHERE`, or `ON CONSTRAINT` |
| `UPDATE`, `DELETE`, `RETURNING` | Yes | |
| `UPDATE … FROM`, `DELETE … USING` | Yes | |
| `UPDATE … SET (a, b) = (…)` | Yes | With values, `ROW (…)` or a `SELECT`, not with `VALUES` |
| `MERGE` | Mostly | Without `RETURNING`. See [MERGE](changes.md#merge) |
| `TRUNCATE` | Yes | Also with `CASCADE` and `RESTART IDENTITY`. See [Empty a table](../guides/change-tables.md#empty-a-table) |
| `COPY … FROM STDIN`, `TO STDOUT` | Mostly | Text, CSV and binary, but no files on the server. See [Load and save many rows](../guides/load-data.md) |
| `SELECT DISTINCT`, `DISTINCT ON` | Yes | |
| `JOIN`: inner, left, right, full, cross | Yes | With `ON`, `USING`, `NATURAL` or commas, also in parentheses |
| `LATERAL` | Yes | Not with a table in the same parentheses. See [LATERAL](queries.md#lateral) |
| Subqueries: values, `IN`, `EXISTS`, `FROM` | Yes | Also with columns of the query around them. See [Queries](queries.md#subqueries) |
| `WITH` | Yes | |
| `WITH RECURSIVE` | Mostly | A query can't read a later one. No `SEARCH` or `CYCLE`. See [Queries](queries.md#with-recursive) |
| `INSERT`, `UPDATE` or `DELETE` within `WITH` | Yes | At the top of a statement. See [Changes in WITH](changes.md#changes-in-with) |
| `UNION`, `INTERSECT`, `EXCEPT`, `ALL` | Yes | |
| `GROUP BY`, `HAVING`, `FILTER` | Yes | With the primary key in `GROUP BY`, the other columns of the table can be used, too |
| `GROUPING SETS`, `ROLLUP`, `CUBE`, `GROUPING` | Yes | Without `GROUP BY DISTINCT`. See [Subtotals](queries.md#subtotals) |
| Window functions, `WINDOW` | Mostly | No `EXCLUDE` or `DISTINCT`. See [Queries](queries.md#window-functions) |
| `ORDER BY`, `LIMIT`, `OFFSET`, `FETCH FIRST 5 ROWS ONLY` | Yes | Not `WITH TIES` |
| `(a, b) > (1, 2)`, `(a, b) IN (…)` | Yes | See [Queries](queries.md#page-through-results). A row can't be a value by itself, as in `SELECT (a, b)` |
| `SELECT … FOR UPDATE`, `FOR SHARE` | Mostly | For one table. Nobody waits, but the `COMMIT` can fail. Also with [`SKIP LOCKED`](queries.md#job-queues) and `NOWAIT` |
| `VALUES` as a query | Yes | |
| `PRIMARY KEY`, `NOT NULL`, `CHECK`, `DEFAULT` | Yes | A default can be an expression, such as `now() + interval '30 days'` |
| `UNIQUE` | Mostly | No `NULLS NOT DISTINCT` or `DEFERRABLE` |
| `REFERENCES`, `FOREIGN KEY` | Mostly | To a primary key or `UNIQUE` columns, also `DEFERRABLE` and with `ON DELETE CASCADE` and the like. See [Constraints](constraints.md) |
| `EXCLUDE` constraints | No | |
| `BEGIN`, `COMMIT`, `ROLLBACK` | Yes | Also `READ ONLY` |
| `REPEATABLE READ` | Yes | See [Transactions](../guides/transactions.md#read-everything-as-of-one-time) |
| `SERIALIZABLE` | Yes | See [Transactions](../guides/transactions.md#as-if-they-ran-one-after-the-other) |
| `SAVEPOINT`, `ROLLBACK TO`, `RELEASE` | Yes | |
| `SET CONSTRAINTS` | Yes | For [foreign keys that are `DEFERRABLE`](constraints.md#deferred-foreign-keys) |
| `pg_advisory_lock` | Yes | Not in a cluster. See [Advisory locks](functions.md#advisory-locks) |
| `LOCK TABLE` | No | No statement waits for the lock of a table. Only `IN ACCESS SHARE MODE` is accepted, for `pg_dump` |
| `BACKUP TO` | Yes | Not in Postgres. See [Backups](../run/backups.md) |
| `boolean`, `smallint`, `integer`, `bigint`, `numeric` | Yes | See [Data types](types.md) |
| `real`, `double precision` | Yes | Only for what needn't be exact. See [Money](types.md#money) |
| `text`, `varchar`, `uuid`, `bytea` | Yes | |
| `date`, `timestamptz`, `timestamp`, `time`, `interval` | Yes | Shown in UTC. `AT TIME ZONE` converts to other time zones |
| `time with time zone`, `interval day to second` | No | Use `time` and `interval` |
| `json`, `jsonb` | Mostly | No indexes or JSON paths. `SET d['a'] = …` is for `jsonb`. See [JSON](types.md#json) |
| `char(n)` | Yes | Not in arrays |
| `CREATE TYPE … AS ENUM`, `ALTER TYPE`, `DROP TYPE` | Yes | See [Enums](types.md#enums) |
| Ranges, domains and types with several fields | No | Use several columns, and a `CHECK` |
| Arrays | Partly | With one dimension, and not in keys or [indexes](indexes.md). See [arrays](types.md#arrays) |
| `LIKE`, `ILIKE`, `~`, `~*` | Yes | Also written `~~` and `~~*`. `LIKE ANY (…)` compares with several patterns. `SIMILAR TO` has no parts in quotes. See [Functions and operators](functions.md) |
| `extract`, `date_trunc`, `substring`, `trim`, `round` and many more | Yes | See [Functions and operators](functions.md) |
| `to_char`, `to_date`, `to_number`, `regexp_replace` | Yes | See [Functions and operators](functions.md) |
| `PREPARE`, `EXECUTE`, `DEALLOCATE` | Yes | Also the prepared statements that drivers use |
| `DECLARE`, `FETCH`, `MOVE`, `CLOSE` | Mostly | No `BINARY` or `WHERE CURRENT OF`. See [Cursors](queries.md#cursors) |
| `LISTEN`, `NOTIFY`, `pg_notify` | Yes | Not in a cluster. See [Tell others](settings.md#tell-others) |
| `statement_timeout`, Ctrl-C in `psql`, `pg_cancel_backend` | Yes | See [Settings and time limits](settings.md) |
| `EXPLAIN` | Mostly | Without costs, and only as text. See [EXPLAIN](explain.md) |
| `ANALYZE`, `VACUUM` | Yes | Accepted, but there is nothing to do |
| `\d`, `\dt` and the system tables | Mostly | See [Queries](queries.md#system-tables) |
| `CREATE USER`, passwords, TLS | Yes | See [Passwords and encryption](../run/passwords.md) |
| `GRANT`, `REVOKE`, `CREATE ROLE`, `SET ROLE` | Mostly | No `SELECT` on single columns. See [Roles and rights](roles.md) |
| Row security | No | Use a view |
| `SET`, and `options` in a connection string | Partly | Time limits and own settings work. Most others only take the value that they have. See [Settings and time limits](settings.md) |
| `SET TIME ZONE` to another one than UTC | No | Convert times with `AT TIME ZONE`, or give one with its zone, such as `'2026-12-28 13:30:00+01'` |

</div>
