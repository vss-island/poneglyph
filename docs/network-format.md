# How the nodes of a cluster talk, version 1

This is between the nodes only. Clients use the protocol of Postgres.

## The cluster file

`poneglyph --new-cluster` makes it, and every node needs a copy. Lines that start with `#` don't count.

```text
database <UUID>
shards <number of shards>
node <number> <host>:<port> [<first shard>-<last shard>]
-----BEGIN CERTIFICATE-----
...
-----BEGIN PRIVATE KEY-----
...
```

The range says which shards a node is created with, and each shard must be in exactly one. The address
may differ between the copies if the nodes don't all reach a node in the same way. Everything else has
to be the same.

## The file `NODE`

It is in the directory of a node, next to the logs of its shards. Integers are little-endian.

| Bytes | Content |
| --- | --- |
| 8 | `PONEGNOD` |
| 4 | version, 1 |
| 2 | number of the node |
| 2 | number of its shards |
| 2 for each shard | the shard |
| 4 | CRC-32 (IEEE) of all that |

A directory without this file has a database on one machine. The `MANIFEST` next to it is the same for
both, and it is made last.

## Connections

There is one TCP connection between each two nodes, and the node with the lower number opens it. It uses
TLS 1.3. Both sides show the certificate from the cluster file and accept no other one, so whoever has
no private key gets no answer at all. There are no separate keys for each node: any node can say that it
is any other one, and also read and change everything.

Both sides first send `PONENODE`, the version of this format (4 bytes), and a message with the database,
the number of shards and the node's number. If something doesn't fit, they hang up.

From then on, each message is a length (4 bytes) and that many bytes in the format of
[postcard](https://postcard.jamesmunns.com/wire-format). `src/cluster/wire.rs` has the messages. Every
change to them, or to anything in them, needs a new version, and all nodes must run the same one.

- **What runs where:** the first message after a new connection lists the shards that run on the
  sender's node. Another one says that a shard has stopped.
- **Between shards:** the messages that `src/shard.rs` describes. They get lost when the connection
  breaks, and the shards send them again.
- **Requests** of clients who are connected to another node than the one with the shard. Each has a
  number, and its response has the same one. If the connection breaks first, the client hears that the
  outcome is unknown.
- **Pings** with the time of the sender's clock, once per second. A node that sends nothing for five
  seconds counts as gone. If the clocks of two nodes differ by more than ten seconds, they don't talk.
