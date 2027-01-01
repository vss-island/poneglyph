# How the nodes of a cluster talk, version 64

This protocol is used between nodes only. Clients always speak the Postgres wire protocol.

![Cluster wire protocol v64 showing mutual TLS 1.3 links, NODE v3 identity checks, handshake limits, chunked postcard multiplexing, and Raft replication](diagrams/cluster-protocol.excalidraw)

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

- `copies` sets how many nodes hold each shard when the database is created (default: `1`).
- `restored` is present only when the database begins from a backup. It records the source database UUID and the
  cutoff time in nanoseconds since the Unix epoch so every node restores to the same instant.
- The shard range specifies initial ownership; every shard must appear in exactly one range. With multiple copies,
  that node gets the first copy and the next nodes with ranges (wrapping around) hold the others.
- Only the `<host>:<port>` address may differ between nodes (for split-horizon networking). Everything else must match.

> [!CAUTION]
> Keep the cluster file secret. It contains the shared TLS private key used by every node; there are no per-node keys,
> so anyone holding it can impersonate any node and read or modify all data.

## The file `NODE`

`NODE` (`src/cluster/node_file.rs`) lives inside a node's directory next to its shard logs. Integers are
little-endian. A directory without this file is a single-machine database; `MANIFEST` is identical for both and is
written last. Files of shards not listed in `NODE` are ignored (they may remain from an interrupted move).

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

A `Start` token is 40 bytes: a random `id` generated when the node was created (16 bytes), a monotonic start `count`
(8 bytes), and a random `run` nonce for this boot (16 bytes). Together they detect both recreated nodes and cloned
old disks.

::: details Per-shard entries inside NODE
| Bytes | Content for each shard |
| --- | --- |
| 2 | the shard |
| 2 | 0, or the node that it was given to |
| 4 | checksum of the last frame in its log, if it was given away |
| 8 | length of its log, if it was given away |
| 8 | epoch: how often the shard has moved, plus one. New frames in its log have this one too |
| 2 | number of nodes that had a copy when this one got its own, or 0 if only this one can have the shard |
| 2 for each of them | its number |

With copies, the epoch here doesn't count. The epochs of the frames are the terms of Raft then, and the node has a
[vote file](log-format.md#the-vote-file) for the shard, which also says where the copies are now. Version 2 of the
file, from before there were copies, ends each shard after the epoch, and doesn't say whether the node was refused. It
can still be read.

A node takes a shard only if the epoch is higher than all that it has had, so a node that was cut off cannot bring back
a shard it once gave away.
:::

## Connections

There is one TCP connection between each pair of nodes, opened by the node with the lower node number. It uses mutual
TLS 1.3: both sides present the cluster file's certificate and reject any other certificate.

### Handshake and refusals

Both sides send `PONENODE`, the wire format version (`64`, 4 bytes), and a `Hello` message containing the database id,
shard count, node number, `Start`, local shards/epochs, known copy placements, and wall clock. Both respond with a
`Verdict` (`Ok(())` or `Refusal`).

> [!WARNING]
> At most `MAX_STRANGERS = 64` connections may sit in the handshake stage simultaneously (`src/cluster/link.rs`). Extra
> connections wait, so restrict the node port to cluster peers with a firewall.

::: details Conditions that refuse a peer during handshake
Peers are rejected if they have:
- another cluster's database id, or a node number missing from the cluster file,
- a wall clock differing by more than `MAX_CLOCK_DIFFERENCE = 10 s`,
- a shard that this node already owns or knows to be on a third node at the same epoch,
- conflicting copy membership at the same log frame (or a voting copy that doesn't know itself) — preventing split-brain
  majorities from mismatched cluster files; older membership views are allowed,
- a recreated node (`Start.id` mismatch) or a stale copy (`Start.count <= known.count`). Peers persist each new
  `Start` before accepting it. A refused node stops its shards and sets `is_refused = 1` in `NODE` so it cannot
  restart and climb past the known count.
:::

### Chunked postcard framing

After the handshake, each frame is a 4-byte length prefix followed by [postcard](https://postcard.jamesmunns.com/wire-format)
bytes (`src/cluster/wire.rs`, max `256 MiB`). Any change to message types, log records, or replica promises requires
bumping `VERSION` (since version 60, a newly started copy refuses to elect anyone for about a second).

Messages larger than `PART = 256 KiB` are split into chunks so pings and urgent Raft messages never stall behind large
query results or log transfers:

- Each chunk carries its own 4-byte length with the highest bit (`IS_PART`, `1 << 31`) set.
- The final chunk also sets the second highest bit (`IS_LAST`, `1 << 30`).
- `Ping` and urgent Raft messages may interleave between chunks, but chunks of two large messages never interleave.

::: details Message families on the wire
- **What runs where (`Running`, `Stopped`, `Given`):** after reconnecting, the first non-ping message lists active
  shards and epochs. If two nodes claim the same shard, the higher epoch wins and the other stops.
- **Between copies of a shard (`Copy`):** Raft messages encoded by [raft](https://github.com/tikv/raft-rs) (Protocol
  Buffers). Copy IDs equal node IDs; each Raft entry is one log frame. Votes, append responses, and `early` leader
  heartbeats (repeated up to 2 s while a leader is busy) can overtake chunked frames. A rejection with context `lost`
  signals [missing frames](log-format.md#repairing-a-copy).
- **Where copies are (`Members`):** exchanged on reconnect and whenever membership changes for a leader or a new leader
  takes over. Nodes drop unneeded copies upon learning they were removed.
- **Changing membership:** nodes ask the leader to join as a learner and later promote to voter, polling until done.
  A copy that lost its vote file asks to [join again](log-format.md#repairing-a-copy).
- **Moving a single-copy shard:** the destination pulls log chunks and then live state (`src/cluster/moving.rs`).
- **Between shards (`Peer`):** cross-shard protocol messages from `src/shard.rs`, retried automatically on drop.
- **Client forwarding (`Request` / `Response`):** numbered requests forwarded to the shard's node; a broken link reports
  outcome unknown (`08007`).
- **Liveness (`Ping`):** sent every `1 s` with the sender's clock. `5 s` of silence marks the peer gone; skew over
  `10 s` drops the connection.
:::

An operator CLI connects over the same protocol identifying itself as node `0` (`OPERATOR`). It can inspect shard
placement, move shards or copies, promote replication factor, hand off leadership, or remove a copy.
