# SQL scripts

Each `.slt` file is a list of statements with the answers they must have, in the format of SQLite's
[sqllogictest](https://sqlite.org/sqllogictest/doc/trunk/about.wiki). `cargo test --test slt` runs all
of them five times, with different numbers of shards and with text and prepared statements.

| Directory | Contents |
| --- | --- |
| `.` | Written by hand. Postgres gives the same answers. |
| `poneglyph/` | Written by hand, for what is refused or works in another way. Postgres can't run them. |
| `generated/` | Every operation with every combination of values at the limits. `tests/postgres/matrix.rs` makes them. |

## Add a test

Add the statement and leave the answer empty, or write any error code:

```text
query ?
SELECT 7 / 2
----

statement error (00000)
SELECT 1 / 0
```

Then let a real Postgres 16 fill in the answers, and read them before you commit:

```sh
initdb -D /tmp/pg --locale=C.UTF-8 -U postgres && pg_ctl -D /tmp/pg -o "-p 5433" start
export PONEGLYPH_TEST_POSTGRES="host=127.0.0.1 port=5433 user=postgres"
PONEGLYPH_UPDATE_SLT=1 cargo test --test postgres script -- --ignored
```

That also makes the generated scripts again, after a change to `matrix.rs`. It only makes and drops
schemas whose names start with `poneglyph_test_`.

In the answers, `NULL` is null, and a text that is empty or has a space in it is in quotes. When a bug
is fixed, add the statement that showed it.

Roles belong to a whole Postgres, and rights on a schema to `public`, so the scripts about them (`rights.slt`,
`roles.slt` and `default_rights.slt` in `poneglyph/`) don't run there with the others. Their answers were compared by hand
with those of a Postgres 16 database with nothing else in it, whose first user has another name.
