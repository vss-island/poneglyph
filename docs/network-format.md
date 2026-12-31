# How the nodes of a cluster talk, version 65

This is between the nodes only. Clients use the protocol of Postgres.

## The cluster file

`poneglyph --new-cluster` makes it, and every node needs a copy. Lines that start with `#` don't count.

```text
database <UUID>
shards <number of shards>
copies <1, 3 or 5>
restored <UUID> <time>
node <number> <host>:<port> [<first shard>-<last shard>]
-----BEGIN CERTIFICATE-----
...
-----BEGIN PRIVATE KEY-----
...
```

The line `copies` says how many nodes have each shard when the database is new. Without it, that is one.

The line `restored` is only there if the database begins with what is in a backup. It has the database that
the backup was made of, and the last time that counts, in nanoseconds since the Unix epoch. All nodes must
use the same time. So a node with shards can't be created without the backup then.

The range says which shards a node is created with, and each shard must be in exactly one. If there are several copies, that node has the first one, and the others are on the next
nodes with a range, in the order of their numbers. After the last one comes the first one again.

The address
may differ between the copies if the nodes don't all reach a node in the same way. Everything else has
to be the same.

## The file `NODE`

It is in the directory of a node, next to the logs of its shards. Integers are little-endian.

| Bytes | Content |
| --- | --- |
| 8 | `PONEGNOD` |
| 4 | version, 3 |
| 2 | number of the node |
| 40 | its last start |
| 2 | number of its shards |
| 26 or more for each shard | see below |
| 1 | 1 if another node has refused this one because these are not its newest files, otherwise 0 |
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
| 2 | number of nodes that had a copy when this one got its own, or 0 if only this one can have the shard |
| 2 for each of them | its number |

With copies, the epoch here doesn't count. The epochs of the frames are the terms of Raft then, and the node
has a [vote file](log-format.md#the-vote-file) for the shard, which also says where the copies are now. Version 2 of the file, from before there were
copies, ends each shard after the epoch, and doesn't say whether the node was refused. It can still be read.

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
the number of shards, the node's number, its start, its shards, what it knows about where the copies of all
shards are, and its clock. Then both say whether they accept the other one, or why not. They refuse

- another cluster, or a node that isn't in their cluster file,
- a clock that differs from theirs by more than ten seconds,
- a node with a shard that they have themselves or that they know on a third node, with the same epoch,
- a node that names other nodes with the copies of a shard than they do, as of the same frame of its log, or
  that has a copy that counts and doesn't know it. It was created with another cluster file, and two leaders
  could each count a majority. If one of them only has older news, that is fine,
- a node that was created again, or a copy that isn't the newest start of the node that they know. They
  write down each new start before they accept it. The one that is refused stops its shards, and writes
  down that it can't be started again. Otherwise its count would become higher than the one they know.

At most 64 connections at a time may be at this stage. More of them wait. So a stranger can keep nodes from
connecting again, but can't use up the memory or files of a node. Let only the nodes reach the port.

From then on, each message is a length (4 bytes) and that many bytes in the format of
[postcard](https://postcard.jamesmunns.com/wire-format). `src/cluster/wire.rs` has the messages. Every
change to them, or to anything in them, needs a new version, and all nodes must run the same one. That
goes for new records in the log too, because a node that takes a shard gets its log. And it goes for what the copies of a shard
promise each other: since version 60, one that has just started elects nobody for about a second.

A message with more than 256 KiB is sent in parts, so that others don't have to wait for all of it. Each part has its own length in
front, with the highest bit set, and the last part has the second highest one set too. Pings and short messages between the copies of
a shard can come between the parts, but never parts of another message.

- **What runs where:** after a new connection, the first message except for pings lists the shards that run on the
  sender's node, with their epochs. If two nodes have the same shard, the higher epoch is right, and the
  other node stops its shard. Another message says that a shard has stopped.
- **Between the copies of a shard:** messages of Raft, in the format of the library
  [raft](https://github.com/tikv/raft-rs), which is Protocol Buffers. The numbers of the copies are those of
  their nodes. An entry has one frame of the log. The messages get lost when the connection breaks, and Raft
  sends again what is still needed. Votes and answers to new entries can overtake messages with entries. So can signs of life of a leader
  with the context `early`, which it sends besides the usual ones, and the answers to them. They only say that
  the other copy is there. While a leader is busy with something that takes long, its node repeats them for up to 2 seconds. A rejection with the context `lost` says that a copy
  [has lost frames](log-format.md#repairing-a-copy). The leader of a shard is the one who says that the shard runs on its node,
  and the epoch is its term.
- **Where the copies are:** each node says what it knows about that after a new connection, with the number of
  the frame that says so, and again when it changes for a copy that leads, or when a copy begins to lead. A node with a copy that isn't
  needed any more deletes it then.
- **Changing where the copies are:** a node asks the leader to let it join, and later to count its copy.
  The leader answers how far that is, and whoever asked asks again until it is done. A node whose copy has lost its vote
  asks the leader to [let it join again](log-format.md#repairing-a-copy).
- **Moving a shard** that only one node can have: the new node asks for parts of the log, and then for the shard itself. If a node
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
are, ask a node to take a shard or a copy, ask the node of a shard to let others have copies, and ask a leader
to hand over or to let a copy go.
