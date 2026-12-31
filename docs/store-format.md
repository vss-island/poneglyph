# Store format, version 4

Each shard has a directory `shard-NNNNN` next to its log. It holds the shard's data, sorted so that
it can be looked up without reading the log.

**Everything here can be made again from the log.** If the directory is missing, or was written by
another version of this format, that happens when the database is opened. If a file is damaged, the
database says so and doesn't open or answer. Moving the directory away while the database is stopped
then repairs it. The only logs that can't be read any more are those with the accounts and transfers that
older versions had built in. See the [log format](log-format.md).

| File | Contents |
| --- | --- |
| `NNNNNNNN.run` | A run: sorted entries that never change |
| `MANIFEST` | Which runs count, and which part of the log is in them |
| `MANIFEST.tmp` | The next manifest while it is being written |

All integers are little-endian, except in keys. Checksums are CRC-32 (IEEE).

## Manifest

It is replaced as a whole: written under another name, synced and then renamed. So after a crash the
store is what it was at some frame of the log, and the frames after that one are replayed. Files that
it doesn't name are left over from a crash and are deleted.

| Size | Field |
| --- | --- |
| 8 | `PONEGIDX` |
| 4 | Format version, 4 |
| 16, 2, 2 | Database id, shard number, shard count |
| 8 | The byte of the log where the next frame starts |
| 8 | The byte of the log where the last frame starts, or 0 |
| 8 | Position of the next record |
| 8 | Timestamp of the last record |
| 4 | Checksum of the last frame, or of the log's file header |
| 4 | Number of runs |
| 17 each | The runs, oldest first: number (8), level (1), length of the file (8) |
| | State that is not in the runs (see below) |
| 4 | Checksum of everything before it |

The last frame is read again when the database is opened, to make sure that the log and the store
belong together.

The state outside the runs is:

- the highest ceiling in the log, or 0 (8)
- the end of the highest range of attempts in the log, or 0 (8)
- the tables: a count (4), then for each its name and definition as in the log, and the time when it was made (8). If it
  was dropped, name and definition are empty
- the undecided transactions of which the log has a hold: a count (4), then for each its attempt (10),
  the number of participants (2), the participants (2 each), the time when the coordinator started it
  (8), the time when this shard held it (8), and its writes as in the log
- the indexes, unless there is none and nothing was dropped or redefined: a count (4), then for each its number (4), its table (4), the number of
  columns (2), their positions (2 each), if one of the two highest bits of that number is set the values of short rows or what else it knows as in the log, the time from which on it can be used (8), and 1 (1) if it has all entries. If
  it hasn't, 0 (1), length (4) and the first key of the table whose row may have no entry yet
- the numbers of all tables and indexes that were dropped, unless there is none and nothing was redefined: a count (4), then the numbers (4 each)
- how often tables and indexes got a new definition, unless none did: a count (4), then for each its number (4) and how
  often (4)

## Run

| Part | Contents |
| --- | --- |
| Blocks | Entries in the order of their keys, about 8 KiB per block |
| Index | For each block: its length (4), the length of a key (4) and the key. That key is after all keys of the block before, and not after the first key of its own block. |
| Filter | A Bloom filter with about 10 bits per key, in groups of 64 bytes |
| Trailer, 48 bytes | `PONEGRUN`, length of the index (8), length of the filter (8), number of keys in the filter (8), checksum of the index (4), checksum of the filter (4), 1 if the filter has the beginnings of index entries and 0 if it is from an older version (4), checksum of the trailer (4) |

A block is its entries, the byte where each entry starts (4 each), the number of entries (4) and a
checksum (4). An entry is the length of its key, the length of its value plus 1, the key and the
value. Both lengths are varints: 7 bits per byte, lowest first, and the highest bit is set if more
follow. A length of 0 for the value marks a deleted key.

Every checksum in a run also covers the database id (16), the shard number (2), the number of the run
(8) and the byte where the checked part starts (8), in this order before the part itself. So a block
that ends up in the wrong place counts as damaged.

## Entries

The first byte of a key is its kind. Numbers in keys are big-endian, so that they sort correctly.

| Kind | Key | Value |
| --- | --- | --- |
| 4, row | table (4), key of the row as in the log | posting time (8), row as in the log |
| 5, decision | number of the attempt (8) | posting time (8) |
| 6, entry of an index | number of the index (4), values, key of the row as in the log | length of the values (2) |

Kinds 1 to 3 were for the accounts and transfers that older versions had built in.

The values in an entry are those of the columns of the index. Null is a 1, and any other value is a 0 and then
its bytes as in a key. If they take more than 1,000 bytes, the rest is cut off.

The filter has the keys of rows, and the first 14 bytes of the keys of index entries: the kind, the number of the index and nine
bytes of the values, which is a whole integer or half of a UUID. So a search for one value reads only the runs that can have it.

If several runs have the same key, the newest one counts. Rows are written again when SQL changes them. A deleted row is an entry without a
value, until no older run is left that could have the row. Everything else is written once.

What dropped tables and indexes had is left out of every new run. It can stay in the old ones, and nobody asks for it.

## Levels

Four neighbouring runs of the same level are merged into one. It goes to the next level, unless it is
still small enough for this one. Only neighbours are merged, so that each run covers one stretch of
the log.

If a quarter or more of a run is left over from dropped tables and indexes, it is written again without that, and
keeps its place and level.
