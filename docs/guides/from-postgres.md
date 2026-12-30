# Move from Postgres

`pg_dump` writes a database as SQL, and Poneglyph can run that. Tables, constraints, indexes, enums, sequences, views, comments and all rows
come over.

## In short

```sh
export PGOPTIONS="-c poneglyph.copy_in_parts=on"            # for tables with more than 768 KiB
pg_dump --no-owner --no-privileges shop > shop.sql          # from Postgres
psql -h 127.0.0.1 -v ON_ERROR_STOP=1 -f shop.sql            # into Poneglyph
```

Set `PGOPTIONS` only for the program that writes to Poneglyph, because Postgres doesn't know this setting.

`pg_restore -h 127.0.0.1 -d poneglyph --no-owner --no-privileges shop.dump` does the same with a file that `pg_dump -Fc` has made.

- **`--no-owner`:** without it, the users that own the tables have to exist. `CREATE USER shop` makes one. Nobody owns anything in
  Poneglyph, so `OWNER TO` only looks whether there is such a user.
- **`--no-privileges`:** there is no `GRANT` yet.
- **`copy_in_parts`:** a transaction can write [768 KiB](../sql/limits.md). With this setting, `COPY` commits every now and then, see
  [Load and save many rows](load-data.md#more-than-one-transaction). For the same reason, `pg_restore` can't use `--single-transaction` for more than that.
- **No `--jobs`:** transactions of `pg_restore` that change tables at the same time make each other fail.

## Try the tables first

What Poneglyph doesn't support is an error. To see all of them at once, load only the definitions, without `ON_ERROR_STOP`:

```sh
pg_dump --no-owner --no-privileges --schema-only shop | psql -h 127.0.0.1 -q 2>&1 | grep ERROR
```

[What is supported](../sql/support.md) has the whole list. These are the most common in dumps:

| In the dump | What to do |
| --- | --- |
| `CREATE FUNCTION`, `CREATE TRIGGER` | Move what they do into the application, or into `CHECK` and foreign keys |
| `CREATE EXTENSION` | `gen_random_uuid()` is built in. Leave out the others with `--extension=none`, or ignore the error |
| Another schema than `public` | Dump the schemas one by one, and change the name in the file |
| Partitions | Make one table instead. Its rows are on several shards anyway |
| An index with `WHERE`, `DESC` or an expression | Make one without them |
| `infinity` as a date or time | Use null, or a day that is far away |

## Give large tables their key first

A dump makes each table without its primary key and adds that after the rows. In Poneglyph, the primary key says where a row
is. A key that is added later is an index beside the rows instead, so a search by it takes two steps, and each write costs more.

For small tables this doesn't matter. For large ones, or those that many clients write to, write the key into `CREATE TABLE` in the file, and delete the
`ALTER TABLE … ADD CONSTRAINT … PRIMARY KEY`. See also [Design your tables](design-tables.md) about which key is good.

## Back to Postgres

`pg_dump` also reads from Poneglyph, so you can leave again, or keep a copy that other programs can read:

```sh
pg_dump -h 127.0.0.1 --no-owner --no-privileges poneglyph > shop.sql
```

It sees everything as of one time while others go on writing, also with `--jobs`. The versions 16, 17 and 18 have been tried. These
options don't work:

- `--inserts` and `--column-inserts`, because they need cursors.
- `--serializable-deferrable`. The dump is consistent without it.
- `pg_dumpall`. Dump the database, and make the users yourself.

If others write more during the dump than [fits into memory](../sql/limits.md#long-reads), it fails with `40001`. In a cluster that can happen earlier.
For copies that you make every day, use [`BACKUP TO`](../run/backups.md) instead. It copies only what is new, and it doesn't matter how much is written meanwhile.

## Afterwards

- Compare `SELECT count(*)` and a few sums of both databases.
- The sequences go on where they were, because the dump has a `setval` for each.
- Times are shown in UTC.
- Run the tests of your application. Two transactions that change the same row don't wait for each other here. The later one fails with `40001`
  and has to [run again](transactions.md).
