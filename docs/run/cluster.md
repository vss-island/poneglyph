# Several machines

The shards of one database can be on several machines, which are called nodes. Each node has its own
shards and can answer every query, so a client can connect to any of them.

## Choose how many

| Nodes | Copies of each shard | What can be lost without losing a confirmed transaction |
| --- | --- | --- |
| 1 or 2 | 1 | Nothing. Make [backups](backups.md) |
| 3 or more | 3, the default | Any one node |
| 5 or more | 5, with `--copies 5` | Any two nodes |

More nodes than copies give more room and more CPUs, because each node then has only a part of the shards. Shards can move to other machines
but not split, so there should be some to spare. The default is 8 for each node.

## Set it up

**1. Make the cluster file.** The addresses are where the nodes reach each other:

```sh
poneglyph --new-cluster cluster.txt --nodes db1:5433,db2:5433,db3:5433 --shards 24
```

**2. Copy that file to every machine,** and keep it secret. It has the private key that protects the connections between the nodes, and
whoever has it can read and change everything.

**3. Start each node with its own number.** The first time, it needs `--create`:

```sh
poneglyph --cluster cluster.txt --node 1 --create /var/lib/poneglyph   # on db1, the first time
poneglyph --cluster cluster.txt --node 1 /var/lib/poneglyph            # on db1, from then on
```

Without `--create`, a node never starts empty. If its disk wasn't mounted, that would look like a new node, and its data would seem to be
gone. The list of tables is on shard 0, so a node waits until it can reach that shard when it starts.

**4. Look at the result:**

```sh
poneglyph --cluster cluster.txt --show-shards
```

### Before you rely on it

> [!CAUTION]
> **Never run a node twice.** The other nodes remember the newest start of each node, and refuse older copies and nodes
> that were created a second time. Those then stop and cannot be started again. A copy that cannot reach any other node
> will not find out and will still answer local clients.

- **Let only the nodes reach the port for nodes,** for example with a firewall. Strangers can't read or
  change anything there, but they can keep nodes from connecting again.
- **Use NTP.** The clocks of the machines must not differ by more than ten seconds, or the nodes won't talk to
  each other.
- **The clocks must also go at about the same speed,** if a shard has several copies. If the clock of one machine goes at less than about
  half the speed of the others, a query there can miss what was confirmed within the last moments, while another copy takes over.
  A clock that shows a wrong time, or is put right, does no harm, and neither does a machine that sleeps. But if a virtual machine is stopped, for
  example for a snapshot, and its clocks go on from where they were, the same can happen for up to half a second after that. So let it set
  its clock when it goes on, or stop the node before. No confirmed transaction gets lost, whatever the clocks do. See [How copies agree](#how-copies-agree).
- **Give a user a password,** or each node accepts clients only from its own machine. See [Passwords and encryption](passwords.md). All nodes
  have the same users. While the node with shard 0 is away, the others go by the users that they have heard of.
  So if the first password of all was made just then or shortly before, a node that hasn't heard of it still lets in everybody on its own machine.

## When a node is lost

With several copies, nothing has to be done at once. Another copy takes over the shards that the node led, usually within two seconds, and
has everything that was confirmed. If the node still runs and only its disk hangs, it can take two seconds longer. A node that comes back catches up by itself.

A transaction that was running may be reported with an unknown outcome (`08007`). Send it again with the same ids. If it had an `UPDATE` or
`DELETE`, look first whether it was made, because those would do their work a second time. A new row with an id of its own in the
same transaction tells you, and stops a second time too. See [Make requests safe to repeat](../guides/transactions.md#make-requests-safe-to-repeat).

While half of the copies of a shard or more can't be reached, that shard doesn't answer at all. So **replace a lost node soon.** With three
copies, the others stop if a second one is lost before that. This doesn't happen by itself:

::: steps
1. Add a line such as `node 4 db4:5433` to the cluster file on every machine. The new node needs a number of its own, because the others
   would refuse an empty node with the old one. The line of the lost node has to stay in the file.
2. Restart the nodes one after another.
3. Start the new node with `--create`.
4. Give it everything that the lost one had:

   ```sh
   poneglyph --cluster cluster.txt --replace-node 1 --with 4
   ```
:::

The database stays in use meanwhile.

**With one copy,** the shards of a node are away while it is. Transactions and queries on other shards carry on, but a query over all shards
fails.

## Move shards

Shards don't move by themselves. After you have added a node, move some to it:

```sh
poneglyph --cluster cluster.txt --move-shard 5 --to 3            # lets node 3 lead shard 5
poneglyph --cluster cluster.txt --move-shard 5 --from 2 --to 4   # moves the copy of node 2
poneglyph --cluster cluster.txt --set-copies 3                   # if there was only one of each shard
```

If one of them fails, for example because a machine is restarted at that moment, run it again.

- **Moving a copy** stops nothing. The new one gets the whole log and counts once it has almost
  everything, and only then the old one goes. So a shard never has fewer copies than before.
- **Moving a shard that only one node has** copies it while it is in use, and stops it only for the last part. That is about a
  MiB, or more if new data arrives faster than it can be copied. Transactions that it is working on at
  that moment may be reported with an unknown outcome. If a machine fails before the shard has stopped,
  the shard stays where it was, and you have to ask for the move again. After that, the move goes on by
  itself when both machines are back.

## How copies agree

Copies agree through [Raft](https://raft.github.io). One of them leads and does the work, and a transaction is confirmed once more than half
of them have it on disk.

**The one that leads answers queries alone.** The others have promised not to elect another one for about a second after they last heard from
it, and it counts on that for half a second. This is what needs clocks that go at about the same speed.
A copy keeps that promise after a restart too, so a shard can be without a leader for a second or two longer if several nodes were just restarted.

**Damaged files of a copy repair themselves.** The node keeps what is intact and gets the rest from the leader, and
meanwhile the copy elects nobody who may lack what it has lost. That needs a leader, or a copy that can
become one because it has everything. If it is this copy that the others need for that, the shard waits for
them instead of losing something. What was cut off a log stays next to it as `shard-NNNNN.damaged-…` until the copy
has it again.
