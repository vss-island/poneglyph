# Passwords and encryption

A new database lets in everybody on the same machine, with any name, and nobody from other machines. That changes when the first user gets
a password: from then on, every client needs a user and a password.

## Let other machines connect

**1. Make a user**, while the server still only listens on its own machine:

```sql
CREATE USER app PASSWORD 'a long random text';
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO app;
```

A new user can connect and do nothing else, so the second line gives it rights. See [Roles and rights](../sql/roles.md).

With `\password app`, `psql` asks for a new password for a user that is already there, and the server never sees it.

**2. Get a certificate** for the name of the server, as PEM files. Any authority will do, also one of your own. For a first try, make one that
only your clients trust:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -keyout server.key -out server.crt \
  -subj /CN=db1.example.com -addext subjectAltName=DNS:db1.example.com
```

**3. Start the server on all addresses:**

```sh
poneglyph --listen 0.0.0.0:5432 --tls-cert server.crt --tls-key server.key /var/lib/poneglyph
```

**4. Connect:**

```sh
psql "host=db1.example.com user=app sslmode=verify-full sslrootcert=server.crt"
```

With `sslmode=verify-full`, the client makes sure that it talks to your server. `sslmode=require` only encrypts.

The server reads the certificate when it starts, so restart it when you have a new one. In a [cluster](cluster.md), all nodes have the same
users. Start each with these options, and with a certificate for its own name.

## Who can connect

| | No user has a password | A user has one |
| --- | --- | --- |
| From the same machine | Everybody, as the user `poneglyph` if the name is unknown | With a password. TLS is up to the client |
| From other machines | Nobody | With a password. If the server has a certificate, only with TLS |

A tunnel or proxy on the server's machine, such as `ssh -L` or PgBouncer, counts as a client on the same machine, whoever is behind it. So
give a user a password before you run one.

Without a certificate, clients on other machines can connect too, but then others in the network can read what they send. Do that only in a
network that you trust. A client that connects never sends the password itself, with or without TLS, but `CREATE USER` does.

## Change users

| Statement | What it does |
| --- | --- |
| `CREATE USER ann PASSWORD '…'` | Makes a user. Without a password, that user can't connect once others have one |
| `ALTER USER ann PASSWORD '…'` | Changes the password. Connections that are open stay open |
| `ALTER USER ann PASSWORD NULL` | Keeps the user from connecting |
| `ALTER USER ann RENAME TO anna` | Changes the name |
| `DROP USER ann` | Removes the user. The rows that `ann` has written stay |
| `SELECT rolname FROM pg_roles` | Shows all users, like `\du` in `psql` |

- **What a user may do** depends on its [rights](../sql/roles.md). `CREATE USER ann SUPERUSER` makes one who may do everything.
  Users that were made before Poneglyph had rights can still do everything. `ALTER USER ann NOSUPERUSER` changes that.
- The user `poneglyph` is always there, and has no password until you give it one.
- The last password can't be removed, because anyone could connect then.
- `current_user` is the name of the user who is connected. With a column such as `made_by text DEFAULT current_user`, a table keeps who has
  added each row.
- **Keep the files private.** Whoever can read the folder of the database needs no password. A new folder is only for the user that the
  server runs as. If an older one is for everybody, the server says so when it starts, and `chmod 700` changes that.
- A client has 60 seconds to sign in. If more than 500 from other machines are trying at the same time, the one that has waited longest has to
  go. So connections that somebody opens and leaves don't keep others out.
  In a cluster, a connection can stay longer if the disk of shard 0 hangs, because the server can't end it while it asks that shard who the
  users are.
- The database doesn't keep the passwords, only a text to check them with (SCRAM-SHA-256, as in Postgres). Whoever gets the files or a backup
  can still try out weak ones, so take long random ones.

## When nobody knows a password any more

Stop the server, and start it with `--no-passwords`. It then lets in everybody on the same machine, and nobody else:

```sh
poneglyph --no-passwords /var/lib/poneglyph
psql -h 127.0.0.1 -c "ALTER USER app PASSWORD 'another long random text'"
```

Then start it again without that option. In a cluster, do this on one node, with its usual `--cluster`, `--node` and `--node-listen`.
