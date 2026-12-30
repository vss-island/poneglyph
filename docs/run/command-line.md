# Command line

`poneglyph --help` shows the same in short.

## Serve a database

```sh
poneglyph [options] <directory>
poneglyph --cluster <file> --node <number> [--create] [options] <directory>
```

The first form is for one machine, and makes a database if the folder has none. The second is for one node of a database on
[several machines](cluster.md).

| Option | Meaning |
| --- | --- |
| `--listen <address>` | Where to accept clients. The default is `127.0.0.1:5432`. With `0.0.0.0:5432`, clients on other machines can connect too, once [a user has a password](passwords.md) |
| `--tls-cert <file>`, `--tls-key <file>` | A certificate and its private key as PEM files, to encrypt the connections of clients. Those on other machines have to do that then |
| `--no-passwords` | Lets in everybody on this machine, and nobody else. For when nobody knows a password any more |
| `--shards <number>` | How many shards a new database has. The default is one for each CPU. It can't be changed later |
| `--cluster <file>` | The database is the one that this file describes |
| `--node <number>` | Which of its nodes this is, from 1 |
| `--create` | Create the node. Without this, an empty directory is an error, because the node's data may just be somewhere else |
| `--node-listen <address>` | Where to accept connections of other nodes, if that isn't the node's address in the file, for example `0.0.0.0:5433` |

The server prints `ready on …` when clients can connect.

## Make a cluster file

```sh
poneglyph --new-cluster <file> --nodes <addresses> [--shards <number>] [--copies <number>]
```

| Option | Meaning |
| --- | --- |
| `--new-cluster <file>` | Make this file. It has a private key, so keep it secret. An old file is never replaced |
| `--nodes <addresses>` | Where the nodes reach each other, for example `db1:5433,db2:5433,db3:5433` |
| `--shards <number>` | How many shards there are. The default is 8 for each node, and at most 1,024 |
| `--copies <number>` | How many nodes have each shard: 1, 3 or 5. The default is 3, or 1 if there are fewer than 3 nodes |

## Change a running cluster

If one of these fails, for example because a machine is restarted at that moment, run it again.

| Command | What it does |
| --- | --- |
| `poneglyph --cluster <file> --show-shards` | Shows which node leads each shard, and where the copies are |
| `poneglyph --cluster <file> --move-shard <number> --to <node>` | Lets another node lead the shard. If several nodes have copies, it must be one of them |
| `poneglyph --cluster <file> --move-shard <number> --from <node> --to <node>` | Moves one copy to another node |
| `poneglyph --cluster <file> --replace-node <node> --with <node>` | Gives everything that a node has to another one. If there are several copies, the first one may be lost |
| `poneglyph --cluster <file> --set-copies <number>` | Changes how many nodes have each shard, to 1, 3 or 5 |

## Restore a backup

The SQL statement `BACKUP TO '/a/folder'` makes [a backup](backups.md) while the database runs. These make a new database from it, and end:

```sh
poneglyph --restore <backup> [--until <time>] <directory>
poneglyph --restore <backup> [--until <time>] --new-cluster <file> --nodes <addresses> [--copies <number>]
poneglyph --restore <backup> --cluster <file> --node <number> <directory>
```

| Option | Meaning |
| --- | --- |
| `--restore <backup>` | The folder of the backup |
| `--until <time>` | Leave out everything after this time, such as `'2026-12-28 13:30:00+00'` |

The first is for one machine. For several, make a cluster file with the second, and then run the third on every machine.
