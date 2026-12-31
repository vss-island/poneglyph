# When something goes wrong

## The server doesn't start

**The port is taken.** A Postgres on the same machine uses 5432 too. Start with `--listen 127.0.0.1:6432`.

**It can't read or use the certificate.** `--tls-cert` needs a PEM file, with the server's own certificate first, and `--tls-key` the private key
that belongs to it, without a password. Only the user that the server runs as should be able to read that one (`chmod 600`).

**Another process has the database open.** Only one can. Look for a server that is still running.

**A node says that its folder is empty.** Its disk may not be mounted. Use `--create` only for a node that is really new.

**A node waits after the start.** It needs shard 0, which has the list of tables. Start the other nodes.

**A node stops because it was created a second time, or is an old copy.** The others refuse it, so that nothing gets lost. Give the machine a new
number and [replace the lost node](cluster.md#when-a-node-is-lost).

## A client can't connect

**Only clients on the machine of the server can connect without a password.** Give a user a password there. See
[Passwords and encryption](passwords.md).

**The connection is refused at once.** The server listens on `127.0.0.1` unless you start it with an address such as `--listen 0.0.0.0:5432`. Also look
at the firewall.

**Password authentication failed.** This also comes if there is no such user. As soon as one user has a password, all others need one too. If
nobody knows one any more, [start the server with `--no-passwords`](passwords.md#when-nobody-knows-a-password-any-more).

**Connections from other machines must be encrypted.** The server has a certificate, so connect with `sslmode=require` or better.

## A disk or a file is damaged

**The disk fails with an error.** That shard stops until its node is restarted, or another copy takes over. The others carry on, unless the file [`JOURNAL`](../log-format.md#the-journal) fails, which they share, or the disk failed in the
middle of a transaction across shards. Then all shards of the node that write such transactions stop. If only a query
can't read something, that query gets the error 58030 and the shard carries on.

**A file in a `shard-…` folder is damaged.** These are stores, and everything in them can be made again from the logs. Stop the database, move the
folder away, and start it again. That also checks the whole log.

**A log is damaged.**

- With several copies, it is repaired by itself, with what the others have.
- With one copy, the database says so and doesn't use it. [Restore a backup](backups.md).
- If the last frame of a log is damaged, it looks the same as a write that a crash cut short, so it is dropped. A copy of a shard knows the
  difference, except for frames from the last seconds before a power loss.

Damage in an old part of a log is only noticed when somebody needs that part, for example for a backup or for another copy. Nothing looks for it
regularly, so make backups to a new folder from time to time.

## Many transactions fail with 40001

Others change the same rows at the same time, and your transactions have seen those rows. Look for these:

- `RETURNING` or a second `SELECT` after an `UPDATE` of a busy row. Leave it out.
- `FOR UPDATE` on a busy row. For a queue, [`SKIP LOCKED`](../sql/queries.md#job-queues) helps. Put the condition into the `WHERE` of the `UPDATE`, or into a `CHECK`.
- Somebody is altering or dropping the table.

[Transactions and retries](../guides/transactions.md#conflicts-show-up-at-the-commit) has the complete list.

## Something is slow

| What is slow | Why it may be | What helps |
| --- | --- | --- |
| A query for few rows | It looks at every row, because no condition is on the first columns of the primary key or an index | [Another key or an index](../guides/design-tables.md) |
| Payments to one account | Its row has a column such as `updated_at`, or its balance is in an index | [Keep busy rows cheap](../guides/design-tables.md#keep-busy-rows-cheap) |
| Payments, while a report runs | Large queries take turns with transactions | Run them less often, or keep [totals](../guides/ledger-recipes.md#keep-daily-totals) |
| A `DELETE` | It reads the tables that refer to this one | An index that begins with the foreign key |
| A transaction with savepoints | Each `INSERT` and `UPDATE` looks at once whether it goes with what is there | `RELEASE` them, or use `ON CONFLICT` |
| A single client | Each `COMMIT` waits for the disk | Several payments in one transaction, or several clients |

## A statement is refused

`0A000` means that the feature doesn't exist here. [What is supported](../sql/support.md) names another way for most of them.

`54000` means that a transaction or a result is too large. Change a big table in parts, see [Limits](../sql/limits.md).

## Nothing here helps

[Open an issue](https://github.com/vss-island/poneglyph/issues) with the statement, the error with its code, and what the server has printed.
Don't attach the cluster file, because it has a private key.
