# Backup format, version 1

`BACKUP TO '/a/folder'` creates a live, consistent snapshot of every shard's log without stopping traffic.
`src/backup.rs` coordinates the cut point across shards so every restored time is mutually consistent.

![Backup format v1 showing the four-step live incremental backup pipeline and the four-step point-in-time restore pipeline](diagrams/backup-flow.excalidraw)

| File | Contents |
| --- | --- |
| `BACKUP` | What counts of the other files. It is replaced last, so without it there is no backup. |
| `shard-NNNNN.backup` | One per shard: a copy of the beginning of its [log](log-format.md), byte for byte |
| `LOCK` | Locked while a backup is being made |

::: steps
1. **Pick a backup timestamp.** Ask every shard for its clock; the maximum becomes `as_of`, guaranteeing every
   transaction confirmed before the backup started is included.
2. **Drain and seal every shard.** Finish all holds started before `as_of`, then log `Ceiling(as_of)` on each shard so
   no future transaction can post at or before `as_of`. Record each shard's `LogPosition`.
3. **Copy new log bytes.** Logs only ever grow, so a repeat backup into the same folder appends only new bytes (read in
   `4 MiB` chunks). Any bytes past the length recorded in `BACKUP` from an earlier failed attempt are truncated first.
4. **Atomically publish `BACKUP`.** Write `BACKUP.tmp`, sync it, rename it over `BACKUP`, and sync the directory. If
   anything fails before rename, the previous backup stays valid.
:::

> [!NOTE]
> Each `shard-NNNNN.backup` file can also contain records with timestamps after `as_of`. Restore leaves them out on
> every shard because their counterparts on other shards may not have been copied yet.

## The file `BACKUP`

All integers are little-endian. For a database with $S$ shards and $T$ tables, the exact size of `BACKUP` is:

$$
\text{size} = 46 + 36S + 8T \text{ bytes}
$$

| Bytes | Content |
| --- | --- |
| 8 | `PONEGBAK` |
| 4 | version, 1 |
| 16 | id of the database |
| 8 | time of the backup, in nanoseconds since the Unix epoch |
| 2 | number of shards ($S$) |
| 36 for each shard | see below |
| 4 | number of tables ($T$) |
| 8 for each table | when it was made |
| 4 | CRC-32 (IEEE) of all that |

::: details Per-shard entry layout (36 bytes)
| Bytes | Content for each shard |
| --- | --- |
| 8 | length of the copy |
| 8 | the byte where its last frame starts, or 0 if there is none |
| 8 | position of the next record |
| 4 | checksum of the last frame, or of the file header |
| 8 | timestamp of the last record |
:::

## Restoring

Records up to the chosen restore timestamp are written into new `shard-NNNNN.log` files in the same order, with the
same LSN positions and timestamps.

- **Fresh database id:** the restored database receives a new random UUID, so all frame checksums change and restored
  nodes can never be confused with (or talk to) the original cluster.
- **Undecided holds:** transactions undecided at the restore timestamp are resolved using the same rules as crash
  recovery. A hold stamped with exactly the restore timestamp is omitted because its transaction can only finalize
  later. If the coordinator called such a hold off afterwards, that abort record is kept.
- **Derived stores:** once the new logs are in place, opening the database rebuilds every shard's LSM store from its
  log ([store format](store-format.md)).
