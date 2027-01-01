# Store format, version 4

Each shard has a directory `shard-NNNNN` next to its log. It holds the shard's data as a small log-structured merge
(LSM) tree, sorted so that rows and index entries can be looked up without scanning the log.

![Store format v4 showing the LSM write and compaction pipeline, atomic MANIFEST v4, shared block cache, and the layout of an immutable run file](diagrams/store-layout.excalidraw)

> [!IMPORTANT]
> **Everything here can be made again from the log.** If the directory is missing, or was written by another version of
> this format, it is rebuilt when the database opens. If a file is damaged, the database refuses to open or answer;
> moving the directory away while the database is stopped repairs it. The only logs that can't be read any more are
> those with the accounts and transfers that older versions had built in. See the [log format](log-format.md).

| File | Contents |
| --- | --- |
| `NNNNNNNN.run` | A run: sorted entries that never change |
| `MANIFEST` | Which runs count, and which part of the log is in them |
| `MANIFEST.tmp` | The next manifest while it is being written |

All integers are little-endian, except in keys. Checksums are CRC-32 (IEEE).

## Manifest

The manifest (`src/store/manifest.rs`) is replaced as a whole: written to `MANIFEST.tmp`, synced, directory-synced,
renamed to `MANIFEST`, and directory-synced again. After a crash, the store therefore matches some exact frame of the
log, and only the frames after that checkpoint are replayed. Any `.run` files not named by `MANIFEST` (or a leftover
`MANIFEST.tmp`) are deleted on open.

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

The last frame is read again when the database is opened, to make sure that the log and the store belong together.

::: details State stored outside the runs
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
:::

## Run

Each immutable `NNNNNNNN.run` file (`src/store/run.rs`) is written in `256 KiB` pieces and synced in `4 MiB` chunks so
no single sync stalls the shard.

| Part | Contents |
| --- | --- |
| Blocks | Entries in the order of their keys, about 8 KiB per block |
| Index | For each block: its length (4), the length of a key (4) and the key. That key is after all keys of the block before, and not after the first key of its own block. |
| Filter | A Bloom filter with about 10 bits per key, in groups of 64 bytes |
| Trailer, 48 bytes | `PONEGRUN`, length of the index (8), length of the filter (8), number of keys in the filter (8), checksum of the index (4), checksum of the filter (4), 1 if the filter has the beginnings of index entries and 0 if it is from an older version (4), checksum of the trailer (4) |

A block is its entries, the byte where each entry starts (4 each), the number of entries (4) and a checksum (4). An
entry is the length of its key, the length of its value plus 1, the key and the value. Both lengths are varints: 7 bits
per byte, lowest first, and the highest bit is set if more follow. A length of 0 for the value marks a deleted key.

> [!NOTE]
> Every checksum in a run also covers the database id (16), the shard number (2), the number of the run (8) and the byte
> where the checked part starts (8), in this order before the part itself. A block that ends up at the wrong offset or
> in the wrong run file therefore fails verification as damaged.

## Entries

The first byte of a key is its kind. Numbers in keys are big-endian, so that byte comparison matches sort order.

| Kind | Key | Value |
| --- | --- | --- |
| 4, row | table (4), key of the row as in the log | posting time (8), row as in the log |
| 5, decision | number of the attempt (8) | posting time (8) |
| 6, entry of an index | number of the index (4), values, key of the row as in the log | length of the values (2) |

Kinds 1 to 3 were for the accounts and transfers that older versions had built in.

The values in an entry are those of the columns of the index. Null is a 1, and any other value is a 0 and then its
bytes as in a key. If they take more than 1,000 bytes, the rest is cut off.

### Blocked Bloom filter sizing

Each run builds a cache-line-aligned Bloom filter (`src/store/run.rs`) in groups of 64 bytes (512 bits, 8 `u64` words).
All `PROBES = 6` bit probes for a key land inside the same 64-byte group, using `BITS_PER_KEY = 10`:

$$
G = \max\!\left(1,\ \left\lceil \frac{10\,n}{512} \right\rceil\right), \qquad
p_{\text{fp}} \approx \left(1 - e^{-k / (m/n)}\right)^{k}
= \left(1 - e^{-6 / 10}\right)^{6} \approx 0.84\%
$$

The filter stores full keys for rows and the first 14 bytes of index entries: the kind, the index number, and 9 bytes of
indexed values (a full integer or half a UUID). Point lookups therefore read only runs whose filter matches — usually
zero disk reads when a key is absent.

If several runs have the same key, the newest one counts. Rows are written again when SQL changes them. A deleted row
is an entry without a value (tombstone), until no older run is left that could have the row. Everything else is
written once.

What dropped tables and indexes had is left out of every new run. It can stay in the old ones, and nobody asks for it.

## Levels

There are no background compaction threads; `Store::work` advances flushes and merges in steps of roughly `256 KiB`
between shard requests (`WORK_PER_BYTE = 8` bytes of compaction work budgeted per incoming byte).

- Four neighbouring runs of the same level (`FANOUT = 4`) are merged into one. It moves to the next level unless it is
  still small enough for the current one.
- Only neighbours are merged, so each run covers one contiguous stretch of the log.
- If a level reaches `MAX_RUNS_PER_LEVEL = 12` ($3 \times 4$), compaction has fallen behind and new entries wait.
- If a quarter or more of a run (`WASTE = 4`) belongs to dropped tables or indexes, it is rewritten without those
  entries and keeps its place and level.

The expected number of levels for a store of size $S$ relative to its memtable flush size $F$ grows logarithmically:

$$
L \approx \left\lceil \log_{4}\!\left(\frac{S}{F}\right) \right\rceil
$$

Read amplification across levels is bounded by checking at most the runs whose Bloom filters match, while the shared
clock-FIFO block cache (`src/store/cache.rs`, capped at $\max(16\text{ MiB},\ \text{RAM}/8)$) keeps hot 8 KiB blocks
in memory.
