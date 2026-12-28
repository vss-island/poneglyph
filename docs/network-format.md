# How the nodes of a cluster talk, version 10

This is between the nodes only. Clients use the protocol of Postgres.

## The cluster file

`poneglyph --new-cluster` makes it, and every node needs a copy. Lines that start with `#` don't count.

```text
database <UUID>
shards <number of shards>
restored <UUID> <time>
node <number> <host>:<port> [<first shard>-<last shard>]
-----BEGIN CERTIFICATE-----
...
-----BEGIN PRIVATE KEY-----
...
```

The line `restored` is only there if the database begins with what is in a backup. It has the database that
the backup was made of, and the last time that counts, in nanoseconds since the Unix epoch. All nodes must
use the same time. So a node with shards can't be created without the backup then.

The range says which shards a node is created with, and each shard must be in exactly one. The address
may differ between the copies if the nodes don't all reach a node in the same way. Everything else has
to be the same.

## The file `NODE`

It is in the directory of a node, next to the logs of its shards. Integers are little-endian.

| Bytes | Content |
| --- | --- |
| 8 | `PONEGNOD` |
| 4 | version, 2 |
| 2 | number of the node |
| 40 | its last start |
| 2 | number of its shards |
| 24 for each shard | see below |
| 2 | number of shards that have left this node |
| 10 for each of them | the shard (2) and the epoch that it had after that (8) |
| 2 | number of other nodes that it has met |
| 42 for each of them | number of the node (2) and its last known start (40) |
| 4 | CRC-32 (IEEE) of all that |

A start is a random number made when the node was created (16 bytes), how often it has been started (8),
and a random number made for this start (16).

| Bytes | Content for each shard |
| --- | --- |
| 2 | the shard |
| 2 | 0, or the node that it was given to |
| 4 | checksum of the last frame in its log, if it was given away |
| 8 | length of its log, if it was given away |
| 8 | epoch: how often the shard has moved, plus one. New frames in its log have this one too |

A node takes a shard only if the epoch is higher than all that it has had. So a node that was cut off for
a while can't bring back what it once gave away.

A directory without this file has a database on one machine. The `MANIFEST` next to it is the same for
both, and it is made last. Files of a shard that is not in `NODE` don't count. They can be left over
from a move that was interrupted.

## Connections

There is one TCP connection between each two nodes, and the node with the lower number opens it. It uses
TLS 1.3. Both sides show the certificate from the cluster file and accept no other one, so whoever has
no private key gets no answer at all. There are no separate keys for each node: any node can say that it
is any other one, and also read and change everything.

Both sides first send `PONENODE`, the version of this format (4 bytes), and a message with the database,
the number of shards, the node's number, its start, its shards and its clock. Then both say whether they
accept the other one, or why not. They refuse

- another cluster, or a node that isn't in their cluster file,
- a clock that differs from theirs by more than ten seconds,
- a node with a shard that they have themselves or that they know on a third node, with the same epoch,
- a node that was created again, or a copy that isn't the newest start of the node that they know. They
  write down each new start before they accept it. The one that is refused stops its shards.

At most 64 connections at a time may be at this stage. More of them wait. So a stranger can keep nodes from
connecting again, but can't use up the memory or files of a node. Let only the nodes reach the port.

From then on, each message is a length (4 bytes) and that many bytes in the format of
[postcard](https://postcard.jamesmunns.com/wire-format). `src/cluster/wire.rs` has the messages. Every
change to them, or to anything in them, needs a new version, and all nodes must run the same one. That
goes for new records in the log too, because a node that takes a shard gets its log.

- **What runs where:** after a new connection, the first message except for pings lists the shards that run on the
  sender's node, with their epochs. If two nodes have the same shard, the higher epoch is right, and the
  other node stops its shard. Another message says that a shard has stopped.
- **Moving a shard:** the new node asks for parts of the log, and then for the shard itself. If a node
  has given a shard away and the other one may not have it yet, it says so after each new connection.
  `src/cluster/moving.rs` describes the steps.
- **Between shards:** the messages that `src/shard.rs` describes. They get lost when the connection
  breaks, and the shards send them again.
- **Requests** of clients who are connected to another node than the one with the shard. Each has a
  number, and its response has the same one. If the connection breaks first, the client hears that the
  outcome is unknown.
- **Pings** with the time of the sender's clock, once per second. A node that sends nothing for five
  seconds counts as gone. If the clocks of two nodes differ by more than ten seconds, they don't talk.

An operator's program connects in the same way, but says that it is node 0. It can ask where the shards
are, and ask a node to take one.
