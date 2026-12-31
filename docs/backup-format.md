# Backup format, version 1

`BACKUP TO '/a/folder'` makes this. `src/backup.rs` describes how, and why the parts fit together.

| File | Contents |
| --- | --- |
| `BACKUP` | What counts of the other files. It is replaced last, so without it there is no backup. |
| `shard-NNNNN.backup` | One per shard: a copy of the beginning of its [log](log-format.md), byte for byte |
| `LOCK` | Locked while a backup is being made |

Everything after the length that `BACKUP` has for a copy is left over from an attempt that failed. The next
backup cuts it off.

A copy also has some records with a later timestamp than the time of the backup. They must be left out on all
shards, because their counterparts on other shards may be missing.

## The file `BACKUP`

All integers are little-endian.

| Bytes | Content |
| --- | --- |
| 8 | `PONEGBAK` |
| 4 | version, 1 |
| 16 | id of the database |
| 8 | time of the backup, in nanoseconds since the Unix epoch |
| 2 | number of shards |
| 36 for each shard | see below |
| 4 | number of tables |
| 8 for each table | when it was made |
| 4 | CRC-32 (IEEE) of all that |

| Bytes | Content for each shard |
| --- | --- |
| 8 | length of the copy |
| 8 | the byte where its last frame starts, or 0 if there is none |
| 8 | position of the next record |
| 4 | checksum of the last frame, or of the file header |
| 8 | timestamp of the last record |

## Restoring

The records up to the chosen time are written into new logs, in the same order and with the same positions
and timestamps. The new database has another id, so all checksums are different and the frames can be too.
The stores are made from the logs. Transactions that were not decided at that time are ended in the same way
as after a crash. A hold with exactly that time is left out, because its transaction can only be later. If the log says that the coordinator called one
of them off afterwards, that record is kept too.
