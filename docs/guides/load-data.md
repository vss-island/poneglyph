# Load and save many rows

`COPY` moves many rows at once. It is the fastest way into a table, and it writes files that other programs can read.

## From a file

With `psql`, `\copy` reads a file on your machine. In CSV, the first line can have the names of the columns:

```sql
CREATE TABLE clients (id integer PRIMARY KEY, name text NOT NULL, country char(2), limit_eur numeric(12, 2) DEFAULT 0);
```

```console
$ cat clients.csv
id,name,country
1,"Smith, Ann",GB
2,Bob,
$ psql -h 127.0.0.1 app
app=> \copy clients (id, name, country) FROM clients.csv CSV HEADER
COPY 2
```

An empty value is null, and `""` is an empty text. Columns that aren't in the list get their default. If a line is wrong, none of the rows stay,
and the error says which line it was.

A file made by `pg_dump` for Postgres has `COPY` statements too. See [Move from Postgres](from-postgres.md).

## To a file

`COPY … TO STDOUT` sends a table, some of its columns, or the rows of any query:

```console
app=> \copy (SELECT id, name FROM clients ORDER BY id) TO names.csv CSV HEADER
COPY 2
```

The rows of a table come in no order. Give a query with `ORDER BY` if that matters. The whole result is built in memory first, as for
other queries.

## More than one transaction

A transaction can write [768 KiB](../sql/limits.md). A larger `COPY` fails with the error `54000`, and no row stays. If it needn't be all or
nothing, let it commit every now and then:

```sql
SET poneglyph.copy_in_parts = on;
```

Then `COPY` commits after each 1,000 rows or 128 KB, whatever comes first. This holds for the connection until you set it to `off`.
If something is wrong, the rows before it can be there already. The error says how many:

```console
ERROR:  duplicate key value violates the primary key of "clients" (id)=(7)
HINT:  The first 3000 rows are in the table.
```

Remove as many lines from the file, correct the wrong one, and go on from there. Within `BEGIN` and `COMMIT`, the setting changes nothing.

## From an application

Most drivers have functions for this, such as `copy_records_to_table` in asyncpg, `cursor.copy` in psycopg and `CopyManager` for
Java. They can use the format `binary`, which has all types but doesn't convert any: an `integer` for a `bigint` column is an error.

For a few hundred rows, [arrays](../start/connect.md#send-fewer-messages) are as good, and also work with `ON CONFLICT`.

## Options

`COPY clients FROM STDIN WITH (FORMAT csv, HEADER, DELIMITER ';')` has the options in parentheses. The older way without them works too.

| Option | Meaning |
| --- | --- |
| `FORMAT` | `text`, `csv` or `binary`. Without it, it is `text`: values with tabs between them, and `\N` for null |
| `HEADER` | The first line has the names of the columns. It is skipped, not compared |
| `DELIMITER` | What is between two values, instead of a tab or a comma |
| `NULL` | How a null looks |
| `QUOTE`, `ESCAPE` | For CSV, instead of `"` |
| `FORCE_QUOTE` | Columns that always get quotes, or `*` for all |
| `FORCE_NULL`, `FORCE_NOT_NULL` | Columns in which a quoted text can be null, or an unquoted one can't |

Not supported are files on the server, `PROGRAM`, `HEADER MATCH`, `ENCODING` other than UTF-8, and a `WHERE` for `FROM`.
