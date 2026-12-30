# Tests

SQLite is tested by running the same code again and again with other inputs, in other setups and with
things going wrong. The tests here copy that, at every level. Put a new test at the lowest level that can show the
bug, because it is faster there and says more exactly what is wrong.

**Unit tests** are next to the code, in `src/`. They try one part by itself, and take a few seconds together:
`cargo test --lib -- --skip sim::`. Those of `src/sql/` plan statements against tables that exist only in a
catalog (`src/sql/testing.rs`), so most of them need no database.

**Simulations** run the shards on a disk and a network that fail as the test wants:

| Tests | What they do |
| --- | --- |
| `src/sim.rs` | Stops the shards inside random disk operations, then loses or damages whatever was not synced. Compares balances, entries and stores with the payments that were sent |
| `src/sim/attempts.rs`, `src/sim/contention.rs` | Single cases that are hard to hit at random, such as late questions about old attempts, and many transactions that want the same keys |
| `src/sim/network.rs` | Also loses, repeats and reorders the messages between shards, and restarts single shards while the others carry on |
| `src/sim/rows.rs` | Moves amounts between rows on such a network, which must keep their sum, also for those who read in the meantime |
| `src/sim/copies.rs` | Keeps three copies of each shard, on machines that crash, get cut off or are lost for good. No confirmed transaction may get lost, and a leader that was replaced must not say anything. Copies also come and go, on five machines, and files get damaged |
| `src/sim/cuts.rs` | Cuts the logs of these simulations at random times, as restoring a backup does, and compares the result with the past of the original |
| `src/sim/drops.rs` | Drops and alters tables while others write to them, on a bad network with crashes. All shards or none must know of it, and take no more rows for the old ones |
| `src/sim/faults.rs` | Makes reads, writes and syncs fail, and fills up the disk, before it cuts the power |

**Integration tests** use the library, or a server, on real files:

| Tests | What they do |
| --- | --- |
| `tests/kill.rs` | Kills a real process with `SIGKILL`, over and over |
| `tests/cluster.rs` | Runs three servers as one database, kills them, and cuts or stalls the connections between them while clients make payments, shards move and backups are made. The same with three copies of each shard, which also move, with damaged files, and with machines that are lost for good and replaced |
| `tests/backup.rs` | Makes backups while clients make payments, restores them to different times, and damages them |
| `tests/damage.rs` | Damages, cuts, swaps and extends the files, and fills up the disk |
| `tests/model.rs` | Does random work on tables, and compares every answer with a simple model |
| `tests/isolation.rs` | Runs two transactions at the same time in every order that their statements can have, and three in random ones |
| `tests/drops.rs` | Drops tables and indexes and makes others with the same names while clients use them |
| `tests/alters.rs` | Alters tables while clients use them, restarts, and brings a dropped column back from a backup |
| `tests/slt.rs` | Runs the thousands of SQL statements in [tests/slt](https://github.com/vss-island/poneglyph/blob/main/tests/slt/README.md) in five setups |
| `tests/random_sql.rs` | Asks random questions in several ways that must agree, such as with and without a lookup by key |
| `tests/postgres/` | Compares random queries, random changes of tables, and the answers in the scripts, with a real Postgres |
| `tests/docs.rs` | Runs the SQL in the documentation, compares the answers with those on the page, and follows the links |
| `tests/garbage.rs` | Sends broken SQL and broken messages |
| `tests/sql.rs`, `tests/database.rs`, `tests/command_line.rs` | Use the server, the library and the program like an application would |

**End-to-end tests** in `tests/end_to_end/` start the program like a user and never touch the library. They follow the
first steps in the README with `psql`, undo a mistake from a backup, move shards, lose nodes, and connect with three
drivers of Python.

`cargo test` runs all of them except for `tests/postgres/` and `tests/end_to_end/`. These need a Postgres server, or
`psql` and Python, and say at their top how to run them. CI does. Random tests always try the same cases, unless these are set:

- `PONEGLYPH_TEST_SCALE=20` tries 20 times as many. CI does that every night, with new seeds.
- `PONEGLYPH_TEST_SEED=123` starts at another seed. A failure prints the seed that repeats it.

New data goes to disk only once a shard has a MiB of it. Half of these setups use
`Database::open_with_memory` with 1,000 bytes, so that small tests cover the stores on disk too.

Two tools test the tests. `cargo llvm-cov` shows which lines they never reach. `cargo mutants` puts in
bugs and reports the ones that no test notices. CI runs both every night, `cargo mutants` on a part of the
code.
