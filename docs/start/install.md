# Install and start

There are no ready-made programs to download yet, so you build Poneglyph from its source. That takes five to ten minutes.

## Build it

You need [Rust](https://rustup.rs) 1.95 or newer and a C compiler. For the examples you also need `psql`, which comes with Postgres.

```sh
git clone https://github.com/vss-island/poneglyph
cd poneglyph
cargo install --locked --path .
```

This puts the program `poneglyph` into `~/.cargo/bin`. You can also leave out the last step, and write
`cargo run --release --` instead of `poneglyph` everywhere.

## Start a server

Give it a folder. If there is no database in it, a new one is made:

```sh
poneglyph /tmp/ledger
```

```text
created /tmp/ledger with 4 shards
ready on 127.0.0.1:5432
```

A database is split into *shards*, which work side by side. A new one has as many as the machine has CPUs. `--shards` chooses
another number, which can't be changed later.

If a Postgres is running on this machine, port 5432 is taken. Choose another one:

```sh
poneglyph --listen 127.0.0.1:6432 /tmp/ledger
```

## Connect

```sh
psql -h 127.0.0.1            # or with: -p 6432
```

Any name of a user and a database is accepted, because there is only one database, and no user has a password yet. So
only clients on this machine can connect. [Passwords and encryption](../run/passwords.md) shows how others can.

```sql
CREATE TABLE hello (id integer PRIMARY KEY, message text NOT NULL);
INSERT INTO hello VALUES (1, 'it works');
SELECT * FROM hello;
```

```text
 id | message
----+----------
  1 | it works
```

`\d hello`, `\dt` and most other commands of `psql` for looking around work too.

## Stop it

Press <kbd>Ctrl</kbd>+<kbd>C</kbd>, or stop the process in any other way. Everything that was confirmed is already on disk, so there is
nothing to save first. Start it again with the same folder, and it goes on where it was.

Next: [build your first ledger](first-ledger.md).
