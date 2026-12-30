# Connect your application

Use the Postgres driver that you already have. The address is `127.0.0.1:5432`, and any name works for the user and the
database. There is no password and no TLS yet, so your application has to run on the same machine as a server.

| Language | Client | State |
| --- | --- | --- |
| Any | `psql` | Tested on every change, with `\d` and most other commands for looking around |
| Python | psycopg, psycopg2, pg8000, asyncpg | Tested on every change |
| Python | SQLAlchemy, Alembic | Tested on every change |
| Rust | tokio-postgres | Tested on every change |
| Node.js | `pg`, `postgres` | Tried by hand with queries, transactions and arrays |
| Go | pgx | Tried by hand with queries, transactions and arrays |
| Java | JDBC (`org.postgresql`) | Tried by hand with queries and transactions |

Other drivers for Postgres have a good chance to work. If one doesn't, please
[open an issue](https://github.com/vss-island/poneglyph/issues) with the statement that failed.

## Python

This makes the payment of [the tutorial](first-ledger.md), and tries again if another payment got in its way:

```python
import psycopg
from psycopg import errors

def is_made(connection, payment):
    return connection.execute("SELECT 1 FROM payments WHERE id = %s", (payment,)).fetchone() is not None

def pay(connection, payment, payer, payee, cents, note):
    """Returns False if the payer has too little. Safe to call again with the same payment id."""
    while True:
        try:
            with connection.transaction():
                row = connection.execute(
                    "INSERT INTO payments VALUES (%s, now(), %s) RETURNING effective_at", (payment, note)
                ).fetchone()
                change = "UPDATE accounts SET balance = balance + %s WHERE id = %s"
                connection.execute(change, (-cents, payer))
                connection.execute(change, (cents, payee))
                entry = "INSERT INTO entries VALUES (%s, %s, %s, %s), (%s, %s, %s, %s)"
                at = row[0]
                connection.execute(entry, (payer, at, payment, -cents, payee, at, payment, cents))
            return True
        except errors.CheckViolation:
            # If an earlier attempt has made this payment, there may be too little for a second one.
            return is_made(connection, payment)
        except errors.UniqueViolation:
            return True  # An earlier attempt has made this payment.
        except errors.SerializationFailure:
            continue  # Somebody else was faster, so look again.

with psycopg.connect("host=127.0.0.1 user=app dbname=app", autocommit=True) as connection:
    ...
```

## SQLAlchemy and Alembic

```python
import uuid
import sqlalchemy as sa
from sqlalchemy import orm

engine = sa.create_engine("postgresql+psycopg://app@127.0.0.1/app")

class Base(orm.DeclarativeBase):
    pass

class Account(Base):
    __tablename__ = "accounts"
    id: orm.Mapped[uuid.UUID] = orm.mapped_column(primary_key=True, default=uuid.uuid4)
    name: orm.Mapped[str]
    balance: orm.Mapped[int] = orm.mapped_column(sa.BigInteger, sa.CheckConstraint("balance >= 0"))

Base.metadata.create_all(engine)
```

- **Integer keys are numbered,** as in Postgres. [With several nodes](../sql/types.md#numbered-ids), a higher number isn't always newer.
- **SQLAlchemy** works with psycopg2, psycopg and pg8000. It can make tables, read which ones there are, and use nested
  transactions.
- **Alembic** can run many migrations in one transaction. A constraint for a table that had rows before
  that needs `with op.get_context().autocommit_block():`.

## Django

Use the backend for Postgres, with psycopg:

```python
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.postgresql",
        "HOST": "127.0.0.1",
        "USER": "app",
        "NAME": "app",
    }
}
```

Models, migrations, transactions and foreign keys work. These don't yet:

- **Fields** for floating point numbers, times without a date, durations, JSON and binary data, because Poneglyph lacks
  [their types](../sql/types.md)
- **Migrations that change a field** to a type that doesn't have all values of the old one, such as a shorter `max_length`
- **Constraints for tables that have rows** within a transaction. Such a migration needs `atomic = False`, also if it renames a model that
  others refer to

## Node.js

```js
import pg from "pg";

const client = new pg.Client({ host: "127.0.0.1", user: "app", database: "app" });
await client.connect();
const { rows } = await client.query("SELECT name, balance FROM accounts WHERE id = ANY ($1)", [ids]);
```

As with Postgres, `pg` returns a `bigint` as a string, because a number in JavaScript can't hold all of them.

## Go

```go
conn, err := pgx.Connect(ctx, "postgres://app@127.0.0.1:5432/app")
var balance int64
err = conn.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = $1", id).Scan(&balance)
```

## Java

```java
var connection = DriverManager.getConnection("jdbc:postgresql://127.0.0.1:5432/app?user=app");
```

## Rust

Any program can use `tokio-postgres`. A Rust program can also [contain the whole database](../rust.md), without a server.

## Send fewer messages

- **Use prepared statements.** Most drivers do it by themselves. Then a statement is parsed only once.
- **Use arrays for lists.** `WHERE id = ANY ($1)` finds many rows with one prepared statement, and
  `INSERT INTO entries SELECT * FROM unnest($1::uuid[], $2::timestamptz[], $3::uuid[], $4::bigint[])` inserts many.
- **asyncpg** looks up array types other than `text[]` with a `WITH RECURSIVE`, which doesn't exist yet. Write
  `= ANY ($1::text[]::uuid[])` there.
