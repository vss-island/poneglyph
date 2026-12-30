# The Rust library

The database can also run inside your program, without a server. It has the same SQL and the same guarantees there. Add it to your
`Cargo.toml`:

```toml
[dependencies]
poneglyph = { git = "https://github.com/vss-island/poneglyph" }
```

This opens two accounts and makes a payment between them:

```rust
use std::sync::Arc;

use poneglyph::{Database, Uuid, Value};

# let dir = tempfile::tempdir()?;
# let path = dir.path();
let database = Arc::new(Database::create(path, 16)?);
let mut connection = database.connect()?;
connection.run("CREATE TABLE accounts (id uuid PRIMARY KEY, balance bigint NOT NULL)")?;

let (alice, shop) = (Uuid::now_v7(), Uuid::now_v7());
let open = "INSERT INTO accounts VALUES ($1, $2)";
connection.query(open, &[Value::Uuid(alice), Value::Int(25_00)])?;
connection.query(open, &[Value::Uuid(shop), Value::Int(0)])?;

connection.run("BEGIN")?;
let take = "UPDATE accounts SET balance = balance - $2 WHERE id = $1 AND balance >= $2";
let taken = connection.query(take, &[Value::Uuid(alice), Value::Int(9_50)])?;
assert_eq!(taken.count, 1);
let give = "UPDATE accounts SET balance = balance + $2 WHERE id = $1";
connection.query(give, &[Value::Uuid(shop), Value::Int(9_50)])?;
connection.run("COMMIT")?;

let result = connection.query("SELECT balance FROM accounts ORDER BY balance", &[])?;
assert_eq!(result.rows, [[Value::Int(9_50)], [Value::Int(15_50)]]);
# Ok::<(), Box<dyn std::error::Error>>(())
```

- **`Database::create`** makes a database with that many shards, and `Database::open` opens one that is there. Only one process can
  have it open at a time.
- **`Connection`** is what a client of the server has too. Each one has its own transaction. Get one for each thread with
  `database.connect()`.
- **`run`** is for statements without parameters, and can have several of them. **`query`** runs one with parameters, and returns its
  rows and how many there are or were changed.
- **`SqlError`** has the same [codes](sql/errors.md) that clients get, and `40001` asks for [the same loop](guides/transactions.md#the-rule).
- **`poneglyph::serve`** lets clients of Postgres connect to the same database, while your program uses it. `serve_with` also has options for
  TLS.
