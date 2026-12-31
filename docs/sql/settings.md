# Settings and time limits

`SET` changes a setting of the connection, and `SHOW` shows it:

```sql
SET statement_timeout = '30s';
SHOW statement_timeout;
```

- `SET LOCAL` only lasts until the transaction ends. A rollback also undoes a `SET`.
- `RESET statement_timeout` and `RESET ALL` go back to how the connection began.
- A client can set something when it connects, with `options` in its connection string or with the variable `PGOPTIONS`:
  `PGOPTIONS="-c statement_timeout=30s" psql -h 127.0.0.1`.

## Time limits

| Setting | What it limits |
| --- | --- |
| `statement_timeout` | Each statement. A `COPY … FROM STDIN` counts until its last row |
| `idle_in_transaction_session_timeout` | How long a client can do nothing in a transaction. Then its connection ends |
| `idle_session_timeout` | The same outside of a transaction |
| `lock_timeout` | How long a statement waits for an [advisory lock](functions.md#advisory-locks). Nothing else here waits for a lock |

A number without a unit is in milliseconds. The units are `us`, `ms`, `s`, `min`, `h` and `d`. 0 is no limit, and that is what
they are at first.

A statement that takes too long fails with `57014`, and changes nothing. Only a `COPY` with
[`poneglyph.copy_in_parts`](../guides/load-data.md) keeps what it has already committed, and the error says how many rows. If it has already begun to commit, it goes on to its end,
because nobody could say otherwise whether it was made. In a transaction, you can go on from a
[savepoint](../guides/transactions.md).

## How transactions read

`SET default_transaction_isolation = 'repeatable read'` lets each transaction
[read everything as of one time](../guides/transactions.md#read-everything-as-of-one-time). `SHOW transaction_isolation` tells which level the present one has.

## End a statement or a connection

- **Your own statement:** press Ctrl-C in `psql`, or use what your driver has for it, such as `cancel()`.
- **That of another connection:** `SELECT pg_cancel_backend(n)`, where `n` is what `pg_backend_pid()` returns there.
- **Another connection:** `SELECT pg_terminate_backend(n)`. Its transaction is rolled back.

If a client doesn't read the result that it is getting, its connection only ends when it goes on or goes away. It holds up nobody.

In a cluster, this works for connections to the same node. What other nodes are reading for the statement goes on for a while,
but nobody waits for it.

## Your own settings

A name with a dot is yours, and can have any text as its value. An application can use this to tell its statements who the user is:

```sql
BEGIN;
SET LOCAL shop.clerk = 'Anna';
SELECT current_setting('shop.clerk');
COMMIT;
```

`current_setting('shop.clerk', true)` returns null instead of an error if nobody has set it. All settings of a connection
together can have 64 KiB.

## Other settings

- `search_path` says in which [schemas](schemas.md#leave-the-schema-out) to look for a name.
- `application_name`, `client_min_messages` and a few more are kept and shown, but change nothing.
- [`poneglyph.copy_in_parts`](../guides/load-data.md) makes a large `COPY` commit from time to time.
- The rest only takes the value that it has, such as `timezone`, which is `UTC`. Other values are refused with `0A000`.
