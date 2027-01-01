# Log format, version 2

Each shard's append-only log (`src/log.rs`) is the single source of truth. Everything else — the LSM store, secondary
indexes, and read caches — can be reconstructed from it.

![Log format v2 showing the 36-byte file header, CRC-chained PGFR frames, pre-allocated tail space, crash recovery rules, JOURNAL bundles, and Raft sidecar files](diagrams/log-format.excalidraw)

A database is a directory:

| File | Contents |
| --- | --- |
| `MANIFEST` | A file header with shard number 65535. It is written last during creation. |
| `shard-NNNNN.log` | One per shard: a file header, then frames. |
| `shard-NNNNN` | One directory per shard with its [store](store-format.md), which is made from the log. |
| `shard-NNNNN.vote`, `.end` | Only for [copies of a shard](#copies-of-a-shard) |
| `shard-NNNNN.damaged-…` | What was cut off a damaged log of a copy, from this byte on. It is deleted once the copy has everything again. |
| `JOURNAL` | [The last transactions](#the-journal) across shards. A crashed database needs it. |
| `LOCK` | Locked while a process has the database open. |

All integers are little-endian. Checksums are CRC-32 (IEEE).

## File header, 36 bytes

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 8 | `PONEGLYF` |
| 8 | 4 | Format version, 2 |
| 12 | 16 | Database id, random |
| 28 | 2 | Shard number |
| 30 | 2 | Shard count |
| 32 | 4 | Checksum of bytes 0 to 31 |

## Frame

A frame is a batch of records written with one sync. The next frame is not written until that sync
has returned. The only exception are frames that are in [the journal](#the-journal): that was synced instead of the log.

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 4 | `PGFR` |
| 4 | 4 | Payload length. At most 1 MiB, or 32 MiB if there is only one record |
| 8 | 8 | Epoch, from 1. It never goes back within a log |
| 16 | 8 | Position of the first record |
| 24 | 4 | Number of records, at least 1 |
| 28 | 4 | Checksum of the previous frame, or of the file header |
| 32 | 2 | Shard number |
| 34 | 2 | Zero |
| 36 | 4 | Checksum of the database id, bytes 0 to 35 and the payload |
| 40 | | Payload |

The checksum includes the database id because clients choose the bytes of their rows. Without it,
they could hide a complete frame in one and make recovery take it for real history.

> [!NOTE]
> The epoch goes up by one whenever the shard moves to another node, so it records which stay produced the frame
> (with Raft copies, the epoch is the Raft term). Older versions always wrote `1`. A payload larger than `1 MiB`
> appends a trailing `LARGE_END = 1` byte so older versions cannot mistake trailing zeros for a torn frame and
> truncate it.

An intact frame with an epoch of 0 or lower than in the frame before it, a count of 0, or bytes 34 and 35
set is refused. So is a log with a higher epoch than the one that the node has the shard with.

A record's position (LSN) is a count that starts at `1` for each shard. It is not a byte offset, so it stays the same
if a log is trimmed, moved, or merged with others.

## Records

Each record is an 8-byte timestamp, a 1-byte type and its fields. Timestamps are nanoseconds since
the Unix epoch and strictly increase within a shard.

| Type | Record | Fields |
| --- | --- | --- |
| 1 | Applied, for a transaction within the shard, or the shard's part of one that several shards logged [at once](#the-journal) | writes |
| 2 | Prepared, which holds the coordinator's part (older versions) | number of participants (2), their shards (2 each), writes |
| 3 | Held, which holds a participant's part | attempt, time when the coordinator started it (8), writes |
| 4 | Committed, which makes the coordinator's part (older versions) | position of the "prepared" record (8) |
| 5 | Aborted, which releases the coordinator's part (older versions) | position of the "prepared" record (8) |
| 6 | Posted, which makes the part that the shard held | attempt, posting time (8) |
| 7 | Released, which releases the part that the shard held | attempt |
| 8 | Ceiling, a promise to post nothing up to a time | that time (8) |
| 9 | Decided, which makes a large transaction within the shard, or in older versions commits an attempt and makes the coordinator's part | number of the attempt (8), writes |
| 10 | Attempts, which covers all numbers below its own | that number (8) |
| 11 | Leader, with which a copy of the shard begins to lead | none |
| 12 | Copies, which says on which nodes the copies of the shard are from now on | the nodes whose copies count, the nodes that are joining |
| 13 | Staged, which holds the coordinator's part | attempt, time when it started (8), number of participants (2), their shards (2 each), writes |
| 14 | Refused, a promise to never hold a part of an attempt | attempt |

- An attempt is the coordinating shard (2) and a number that this shard never uses twice (8). A shard
  logs "attempts" before it uses a number that the last such record doesn't cover, and goes on after
  all covered ones when it restarts. In older versions the number is the position of the "prepared"
  record. So the first number is at least the position after the log's last record.
- An attempt is final as soon as "staged" and the "held" of every participant are on disk. Its posting time is one more than the
  latest of their timestamps. After a crash, the coordinator asks the participants about each attempt that it still holds.
  If one of them doesn't hold its part, it logs "refused" and says so, and the attempt is called off.
- The exception is "released" in the coordinator's log. It counts more than all holds, and the coordinator logs it if it gives up
  before it has heard of the last one, for example because that shard has stopped.
- A "prepared" record without a decision was called off, because the older versions that wrote it logged each decision.
- An attempt that a participant holds and the coordinator neither holds nor has made was called off.
- Writes are a count (4), then each write as a type (1) and its fields. A shard stores only the
  writes that it has a part in, so the coordinator's list can be empty.
- All shards of a transaction store its posting time in "posted", which has a later timestamp of its own. So the order of a
  log is not the order in which transactions became final. In a log of an older version, the coordinator has "decided" instead, whose
  timestamp is the posting time.
- After a restart, a shard gives new records timestamps after its highest ceiling. A read of a certain
  time needs that, because the clock of the machine may have been set back in the meantime.

| Write | Fields |
| --- | --- |
| 3, insert a row | table (4), place (2), key length (4), key, value length (4), value |
| 4, create a table | name length (4), name, definition length (4), definition |
| 5, change a row | table (4), place (2), key length (4), key, what is there before, what is there afterwards |
| 6, add to a row | table (4), place (2), key length (4), key, number of columns (4), and for each its position in the row from 0 (2), amount, lowest and highest number that it can be added to |
| 7, leave a row as it is | table (4), place (2), key length (4), key, posting time of the row (8) |
| 8, need a row | table (4), place (2), key length (4), key |
| 9, make an index | shard (2), number of the index (4), table (4), number of columns (2), and for each its position in the row from 0 (2). If the highest bit of the number of columns is set: length (4) and the values that short rows have. If the second highest bit is set: length (4) and what else the index knows, see below |
| 10, drop tables and indexes | shard (2), how many (4), and their numbers (4 each) |
| 11, change tables and indexes | the same as in 10 for those that are dropped. Then how many others get a new definition (4), and for each its number (4), name length (4), name, definition length (4), definition |
| 12, look again | shard (2), since when (8), number of places (4), and for each what it is (1) and its fields: 0, a row, with table (4), place (2), key length (4), key. 1, rows of a table, with table (4) and a range. 2, rows by an index, with table (4), index (4) and a range |

- Types 1 and 2 opened accounts and posted transfers, which older versions had built in. A log with one of them
  is refused, and only those older versions can read it. Its database doesn't open, or if it is part of a cluster
  with copies, the shard is unavailable. That doesn't change this log. Those of other shards can lose an
  incomplete frame at their end, as after any crash.
- Shard 0 stores all tables and indexes. They are numbered from 0, in the order of their records that take
  effect.
- What is there before a change is 1 (1) and the posting time of that row (8), or only 0 (1) if there is
  no row. What is there afterwards is 1 (1), length (4) and the row, or only 0 (1) if there is no row.
  A log where the row before is another one is refused.
- An addition is made to the row as it is when the transaction is posted, so the log doesn't have the
  result. Several open holds can add to the same row, but then no other hold can have it. Their limits,
  which are SQL values too, are what a shard needs after a restart to decide who else may join. An amount of 0 is
  only about the limits. A numeric gets as many decimal places as the longer one of the number and the
  amount.
- If an addition is posted with an earlier time than the row has, the row keeps its time. Otherwise it
  gets that of the addition.
- "Leave a row as it is" changes nothing. While a hold has it, the row can't change. Several holds can have it for
  the same row. A log where the row is another one is refused.
- "Look again" changes nothing. It is there because a transaction with `SERIALIZABLE` has read these places as of that time. While a hold has
  it, nobody else can change anything there. A range is a length (4) and the first key, then 1 (1), length (4) and the key before which it
  ends, or only 0 (1) if it has no end.
- "Need a row" changes nothing either. It is there because another row refers to this one. While a hold has it, the
  row can change, but not go away. The row can also be a new one from an earlier write of the same record. A log
  without the row is refused.
- "Make an index" is in the log of every shard, after "create a table" with the definition of the index in that of shard 0.
  The log doesn't have the entries of an index, because a shard makes them from its rows. A shard may get this
  write more than once, and then only the first one counts.
- "Drop tables and indexes" is in the logs of all shards, as one transaction. The numbers of a table's indexes are there
  too. Numbers are never used again, but on shard 0 the names are free from then on.
- "Change tables and indexes" is in the logs of all shards too. Only shard 0 has names and definitions there, and all others have
  empty ones. Each shard counts how often a table or an index has got a new definition.
- The rows that are there don't change with the definition of their table. A row can be shorter than its table has columns now,
  also if it is posted later than the change. So if an index has a column that short rows lack, its record also has their values: for
  each column that isn't null there its position in the row from 0 (2) and the value.
- An index can know more. If it leaves out rows, 65534 (2) comes first, and then the position of a column (2). Only rows with true there have an
  entry. If values that short rows lack are worked out from others, 65535 (2) and the definition of the table follow instead of the values.
- A transaction that a shard held before a drop can be posted after it. Whatever it writes to the dropped tables then
  has no effect and isn't checked, because their rows can already be gone from the store. No later hold can have
  such a write.
- Keys, rows and definitions are lists of SQL values, described below.

New kinds of record and write get new type numbers. A reader refuses a type it doesn't know.

Version 1 was never released, and it is refused.

## SQL values

Each value is a type (1) and its bytes. The type of the column is not needed to read them.

::: details SQL value and sortable key encodings
| Type | Value | Bytes |
| --- | --- | --- |
| 0 | null | |
| 1 | boolean | 0 or 1 (1) |
| 2 | integer of any size | signed (8) |
| 3 | numeric | length (4), number of decimal places (4, signed), all digits as one signed integer |
| 4 | text, json | length (4), UTF-8 |
| 5 | UUID | in the usual UUID order (16) |
| 6 | timestamptz | microseconds since the Unix epoch, signed (8). The largest number is `infinity`, and the smallest `-infinity`, also for the types 7 and 11 |
| 7 | date | days since the Unix epoch, signed (4) |
| 8 | array | number of items (4), each as one of these values |
| 9 | real | IEEE 754 (4) |
| 10 | double precision | IEEE 754 (8) |
| 11 | timestamp | microseconds since the Unix epoch, signed (8) |
| 12 | time | microseconds since midnight (8) |
| 13 | bytea | length (4), bytes |
| 14 | interval | months (4, signed), days (4, signed), microseconds (8, signed) |
| 15 | jsonb | length (4), UTF-8 |
| 16 | label of an enum | its order, signed (8), length (4), UTF-8 |

A row holds the values of all its columns in order. If its table got more columns later, the definition of the table says what the
row has there, and dropped ones stay. A table without a primary key has a column more, with the name of a dropped one, that has a UUIDv7 as
the key. Its key holds the columns of the primary key, in
another form, in which the bytes of keys have the same order as their values. It has no types:

| Value | Bytes |
| --- | --- |
| boolean | 0 or 1 (1) |
| integer, timestamptz, order of a label | big-endian, with the highest bit flipped (8) |
| date | big-endian, with the highest bit flipped (4) |
| numeric | see below |
| text | UTF-8, with 255 after each zero byte, then two zero bytes |
| UUID | in the usual UUID order (16) |

A numeric begins with 0 if it is negative, 1 if it is zero and 2 if it is positive. Zero has nothing more.
Otherwise the number is 0.DIGITS times a power of ten, where the first digit isn't zero. The exponent
follows, written like an integer, then a byte for each two digits, which is one more than their number, and a
zero byte. Zeros at the end of the digits are left out, so that 1.0 and 1.00 are the same. If the number of
digits is odd, the last one counts as a ten. For a negative number, all bits after the first byte are flipped.

The place of a row, modulo the shard count, is its shard. The definition of the table says which columns
of the key decide it. If that is a single UUID, the place is its last two bytes, which are
random in a UUIDv7. The first ones are a timestamp. Otherwise it is the lowest 16 bits of the checksum of these columns, in the form that they have in
a key. This rule can't change once a table exists.

A definition holds these values: 2, 3, 4, 7, 8, 10, 12, 14 or 18 (its version), the number of columns, the columns, the number of
columns in the primary key, their positions from 0, the number of columns that decide the place, and their
positions. A column is:

- its name
- its type, from 0: boolean, smallint, integer, bigint, numeric, text, uuid, timestamptz, date, real, double precision, timestamp,
  time, bytea, interval, json, jsonb, "char". An array has 100 more than its items, and `char(n)` has 1000 + n. An enum is an
  array instead: whether it is for arrays of the type, and then what version 19 has after its number
- its limit as three integers: 0, 0, 0 for none, 1, length, 0 for `varchar`, 2, precision, scale, 3, decimal places of a second, 0, or
  4, length, 0 for `char`.
  In an array, it is for each item
- whether it is "not null"
- its default as an integer and a value: 0 for none, 1 for the value, 2 for `now()` or its day, 3 for
  `uuidv7()`, 4 for `gen_random_uuid()`, 6 for another expression as SQL text, 7 for the next number of the sequence with this name, and 5 for a number from the column's sequence, with 0 for
  `GENERATED BY DEFAULT AS IDENTITY`, 1 for `GENERATED ALWAYS AS IDENTITY` and 2 for `serial`

Version 3 is for tables with a `CHECK`. After the rest it has the number of checks, and for each its name and its
condition as SQL text. They are in the order of their names. Older versions of Poneglyph can't open a database with such a table.

Version 4 is for tables with a foreign key, and also has the checks. After them it has the number of foreign keys, and for
each its name, the name of the other table, the number of columns, and their positions in this table, in the order
of the other table's primary key.

Version 5 is the definition of an index: 5, the name of its table, the number of columns, and their positions in the
table. Older versions of Poneglyph can't open a database with an index.

Version 6 is the same for a `UNIQUE` constraint, whose name is that of the index. Its number is not only that of the index, but also that of a table without a definition of its own. That table has a
row for each row of the other one in which no value of the constraint is null: first these values, and then the primary key of the other
row. Its key and its place are made from the values.

Version 9 is the same for a `UNIQUE` constraint that was added to a table with rows, as long as some of these may not have
their row in the other table. Whoever changes a row then has to look whether it has one. Once all have theirs, the definition gets version 6.

Version 7 is for tables that got columns by `ALTER TABLE`. It has all that version 4 has, and then two values for each column: whether
rows can lack it, and the value that it has in those, or null. A column that was dropped has a zero byte and `dropped` as its name.

Version 8 is for tables with a constraint that the old rows may break, because nobody has checked them yet. New rows have to meet
it. It has all that version 7 has, and then a boolean for each column, for each check and for each foreign key, which is true
if it is such a constraint. For a column, that is its "not null". Once all are checked, the table gets one of the other versions again.

Version 10 is for tables with a foreign key that is `DEFERRABLE`. It has all that version 8 has, and then a number for each
foreign key: 0 if it isn't deferrable, 1 if it is, and 2 if it is `INITIALLY DEFERRED`. Older versions of Poneglyph can't open a
database with such a table.

Version 11 is the definition of the sequence of a column: 11, the name of its table, the position of the column, the first
number, the step, the smallest and the largest number, each of which is null if none was given, and whether it starts again
after the last one. The sequence is also a table without a definition of its own, with a single row once a number was taken: the
number of the sequence as its key, the last number that a node has taken, and whether that one is used up. Nodes take many at
once, so it can be ahead of the last one that a row got. Older versions of Poneglyph can't open a database with a sequence.

Version 12 is for tables with a foreign key that does something when the row it refers to is deleted or gets another key. It has all
that version 10 has, and then two numbers for each foreign key, for `ON DELETE` and `ON UPDATE`: 0 for nothing, 1 for `RESTRICT`,
2 for `CASCADE`, 3 for `SET NULL` and 4 for `SET DEFAULT`.

Version 13 is a user, whose name comes after a zero byte and `user ` in place of the name of a table: 13, and the text to check the
password with, as in Postgres (`SCRAM-SHA-256$<iterations>:<salt>$<stored key>:<server key>`), or null without a password. Older
versions of Poneglyph can't open a database with a user.

Version 14 is for tables with an array or a `char` in a column. It has all that version 12 has. Older versions of Poneglyph can't open a
database with such a table.

Versions 16 and 17 are what 6 and 9 are for a `UNIQUE` constraint, for an index made with `CREATE UNIQUE INDEX`.
Versions 21 and 22 are the same for a primary key that a table got after it was made. The table also has its hidden key then.

Version 15 is a view, whose name is where tables have theirs: 15, its query as SQL text, the number of its columns, the name and the
type of each, and the number of tables and other views that it reads. For each of these it has the name in the query, the
name now, the number of columns when the view was made, and the names that they had then. Older versions of Poneglyph can't open
a database with a view.

Version 18 is for tables with an enum or a `"char"` in a column. It has all that version 14 has.

Version 19 is an enum, whose name comes after a zero byte and `type ` in place of the name of a table: 19, a random number up to 2<sup>29</sup>
that stays the same, its name, and its labels in their order. The labels that `CREATE TYPE` makes have the orders 65,536, 131,072 and so on, and one
that is put between two others gets the middle. A label can get another name, so that a row has the old one with the same order. Then
the one in the definition counts. Older versions of Poneglyph can't open a database with an enum.

Version 20 is for tables with a foreign key to a `UNIQUE` constraint or index. It has all that version 18 has, and then an array for each foreign
key with the positions of the columns that it refers to, which is empty if that is the primary key.
Older versions of Poneglyph can't open a database with such a table.

Version 23 is for tables with a default from a sequence that was made by itself. It has all that version 20 has.

Version 24 is the definition of such a sequence. It has all that version 11 has, and then the type of its numbers. The name of the table
and the position are null if no column owns it. Older versions of Poneglyph can't open a database with one.

Version 25 is for comments, which come before any of the definitions above. After the 25 it has the comment on the whole, or null, the number of comments on
columns, and for each the position and the text, and the number of those on constraints and indexes, and for each a 0 for a constraint or a 1 for
an index, its name and the text. Then the definition itself follows, with its own version. Older versions of Poneglyph can't open a database with a comment.

Version 26 is for the owner and the rights, and comes before all of the above, also before comments. After the 26 it has the number of the owner,
whether there is a list of rights, and if so the list, and then the number of columns with rights, and for each its position and a list.
A list is the number of its entries, and for each the number of the role that has the rights, that of the role that gave them, the
rights, and those that the role may give to others. The rights are bits: 1 `INSERT`, 2 `SELECT`, 4 `UPDATE`, 8 `DELETE`, 16 `TRUNCATE`,
32 `REFERENCES`, 64 `TRIGGER`, 128 `USAGE`, 256 `CREATE`, 512 `TEMPORARY`, 1,024 `CONNECT` and 2,048 `EXECUTE`.
Without version 26, `poneglyph` is the owner, and nobody else has a right, except that everybody has `USAGE` on a type. The numbers of roles are 0 for everybody, 10 for `poneglyph`, 6,171 for
`pg_database_owner`, and 16,384 more than twice the number of the user's entry in the list of tables for all others.

Version 27 is what 13 is, for users with options or groups. After the text for the password it has the options as bits
(1 `SUPERUSER`, 2 `LOGIN`, 4 `CREATEROLE`, 8 `INHERIT`, 16 `CREATEDB`, 32 `REPLICATION`, 64 `BYPASSRLS`), and then for each group
the number of its role, that of the role that has added the user, and whether the user can add others, has its rights without `SET ROLE`, and can use `SET ROLE`. A user of
version 13 is a superuser.

Version 28 is for the rights that belong to no table. Its name is a zero byte and `rights`. After the 28 it says whether there is the schema `public`, and if so, its
owner and rights as in version 26. Then come the comment on that schema or null, the owner and rights of the database, the number of default rights, and for each the role that
makes something, the number of the schema that they are for or 0 for all, the kind (0 for tables, 1 for sequences, 2 for schemas, 5 for types), and a list of rights.

Version 29 is for a schema other than `public`. Its name is a zero byte, `schema`, a space and the name of the schema. After the 29 there is nothing more. As for tables, the
comment, owner and rights come before it. The number of a schema is 16,384 more than twice the number of its entry in the list of tables, and that of `public` is 2,200.

Whatever is in such a schema has the name of the schema, a zero byte and its own name as its name in the list, and wherever definitions refer to it. Stored SQL, such as
that of views and `CHECK`, names the schema of each type that isn't in `public`.

Version 30 is for a table with columns that are worked out from others. Such a column has 8 where others have the kind of their default, and then the expression
as SQL.
An index has no expressions. For each, its table has a column of this kind whose name is a zero byte and `dropped`, as if it had been dropped. The same
goes for a condition.

Version 31 is for an index that leaves out rows. After the 31 come the name of its table, null or what it is besides an index (0 a primary key, 1 a `UNIQUE` constraint, 2 made with
`CREATE UNIQUE INDEX`), whether all rows have their entries in that, the position of the column that must be true, and the positions of its columns.
Older versions of Poneglyph can't open a database with any of these six.

A definition with version 1 is from before there were sorted keys. It ends after the primary key. The keys of
such a table hold values in the form of the first table above, where numerics have no zeros at the end. The
place is the last two bytes of the key's UUID if the key is a single one, and otherwise the lowest 16 bits of
the checksum of the whole key.
:::

## Recovery

Frames are checked in order, starting after the last one that is in the shard's store. If one is not
intact, there are two cases:

- **Nothing intact follows it, and what is left is no longer than one frame.** It is the write that
  a crash interrupted. Nobody was told about its records, so it is cut off.
- **Anything else.** Synced history is damaged, and the log is refused without being changed. If there are other
  copies of the shard, it is [repaired](#repairing-a-copy).

## Space at the end

While a shard without copies runs, the file of its log is up to 1 MiB longer than the log. The rest is zeros, reserved
ahead. A sync then only has to write the frame, and not the new length of the file too, which takes about half the
time. When the shard stops, it gives the space back. After a crash it is still there, and recovery cuts it off like a torn
frame, which can lie in front of it or have any of its parts missing. More zeros than a shard reserves are damage.

- Whoever copies the log of a running shard has to ask the shard where it ends.
- If the disk is too full for the space, or a limit on the length of files is in the way, the log goes on without it.
- Older versions of Poneglyph can take the space for damage. So before you go back to one after a crash, start this
  version and stop it again.

## The journal

A transaction across shards of one node adds frames to several logs. If one thread has all of these shards to itself for a
moment, it writes all of these frames to `JOURNAL` first, as one bundle, and syncs only that. Then it adds them to the logs,
without a sync. When a database is opened, the frames in the journal are written to their places in the logs again, before
anything else is done with these. So after a crash either all of a transaction is there or nothing.
That is why each shard may log its part as Applied, all with the same timestamp, without a hold before it.

The file begins with this header. The bundles start at byte 4096.

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 8 | `PONEJRNL` |
| 8 | 4 | Version, 1 |
| 12 | 16 | Database id |
| 28 | 8 | How often the journal was opened |

A bundle:

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 4 | `PGJB` |
| 4 | 4 | Checksum of the rest of the bundle |
| 8 | 8 | Length of the pieces |
| 16 | 8 | Generation. The upper half says how often the journal was opened |
| 24 | 4 | Number of the bundle in this generation, from 0 |
| 28 | | Pieces: shard number (2 bytes), offset in its log (8), length (4), and the bytes |

The bundles that count are the first one and those after it with the same generation and the next number, up to the first
that isn't intact. All that comes later is older, or was never confirmed. An offset of 2⁶⁴ − 1 means that everything before it is in the
log of this shard. That is written before the log can be moved or replaced.

When 4 MiB are full, the logs are synced, and the first bundle is overwritten with zeros. After another sync, the journal begins
again at byte 4096 with the next generation. If a bundle is in the journal, but can't be added to one of its logs, the journal
isn't used any more until the database is opened again.

- Shards with copies don't use it. Transactions within one shard usually don't either. But when many of the last ones went
  across shards, a node commits several of them at once, and those within one shard can be in a bundle too, also alone. That lasts for a
  while after there are fewer of the others.
- **Whoever copies the files of a crashed database has to copy the journal, too.** Without it, a transaction that was confirmed can be
  missing, or there in part.
- Versions of Poneglyph from before the journal don't read it. So before you go back to one after a crash, start this version and stop
  it again.

## Failed writes

> [!CAUTION]
> After a failed sync, Linux [treats the data as written](https://wiki.postgresql.org/wiki/Fsync_Errors).
> Reads still find it, and another sync succeeds without writing it. So when a write or sync of a frame
> fails, the shard cuts the frame off and stops. Nobody was told about its records.

A process can be killed after the operating system failed to write a frame, and before it could cut the
frame off. So if the last frame is intact when a log is opened, it is written again in the same place
and synced. That is enough on XFS and Btrfs. It is not always enough on ext4, which can keep new
blocks marked as empty after a failed write. There, a power loss after such a kill can still lose the
frame and what follows it.

## Copies of a shard

With `--copies 3` or `5`, each shard has a log on that many nodes. `src/replica/` has the code.

All copies have the same bytes in their logs, except for frames at the end that are not confirmed yet. The
copies agree on the frames through Raft. Each frame is one entry of Raft, the first frame is entry 1, and
the epoch is the term.

A new leader begins its term with a frame that has a single "leader" record. Its timestamp is one more than
that of the record before it, so it can be below the last ceiling. That does no harm, because the
record posts nothing.

If a frame of a copy differs from what the leader has at the same place, the copy cuts it and everything
after it off. A confirmed frame can't be cut off, because a majority of the copies has it.

A "copies" record is always alone in its frame. Each of its two lists is a count (2) and the numbers of the
nodes (2 each). The new list counts as soon as the frame is in the log of a copy, and the one before it
counts again if the frame is cut off. Only one node is different from the list before, and the next change
has to wait until this one is confirmed. So any two majorities have a copy in common. The leader sends a node that
is joining only confirmed frames. Otherwise that node could have the newest log although it can't lead, and
refuse its vote to those who can. A log that is restored
from a backup has "leader" records instead, because the new database is on other nodes.

### The vote file

`shard-NNNNN.vote` is what a copy has promised to the others, and who they are. Without it, a copy could
vote twice in one term. So if the file is missing or damaged, it has to [join again](#repairing-a-copy). The file is always replaced
as a whole. It stays when the copy is deleted, because the node may get another one later.

| Bytes | Length | Contents |
| --- | --- | --- |
| 0 | 8 | `PONEGVOT` |
| 8 | 4 | Version, 2 |
| 12 | 16 | Database id |
| 28 | 2 | Shard |
| 30 | 8 | The highest term that the copy knows |
| 38 | 8 | The copy that it voted for in this term, from 1, or 0 for none |
| 46 | 8 | The last confirmed frame that says where the copies are, or 0 if they are where they were at first |
| 54 | | Where they are, as in a "copies" record |
| | 4 | CRC-32 of everything before |

Version 1, from before copies could move, ends after the vote. The copies are then where the file
[`NODE`](network-format.md#the-file-node) says.

A new copy begins with an empty log and gets all frames from the leader. It doesn't vote for anybody until it
has the frame with which it joined. An earlier copy on the same node may have confirmed other frames
before that one, and this one must not forget them.

### The end file

`shard-NNNNN.end` says how far the log of a copy goes. Without it, a log that has lost its end would look like an
older one, and the copy would elect somebody who lacks frames that it has confirmed.

| Bytes | Length | Contents |
| --- | --- | --- |
| 0 | 8 | `PONEGEND` |
| 8 | 16 | Database id |
| 24 | 2 | Shard |
| 26 | 8 | The term of the last frame |
| 34 | 8 | The number of frames |
| 42 | 8 | The length of the log in bytes |
| 50 | 4 | CRC-32 of everything before |

It is written in place after a frame is synced and before the others hear of it, but isn't synced itself. So after a
power loss it can be some seconds old, or unreadable, and then a damaged last frame counts as torn. It is
synced before frames are cut off because the leader has others, or else those would look lost.

### Repairing a copy

If the log goes less far than the end file says, or if the leader says that this copy has confirmed more than it
has, frames are lost. Then the copy goes on with what it has:

- It elects only a candidate whose log ends at least where its own once did, by term and then by number, as Raft
  would if nothing was missing. It never wants to lead itself.
- It tells the leader, who sends the frames again. Raft has no message for that, so it is a rejection with the context
  `lost`.
- If nobody leads, it asks all other copies. One that has the last lost frame sends what is missing. Sometimes nobody
  can be elected before that, because only a copy that doesn't count yet has these frames.
- This ends once its log goes that far again, or has a frame of a later term. A leader is always elected without the
  help of this copy or has everything that it had, so nothing confirmed can be missing by then.

If a frame before the end is damaged, everything from there on is saved in another file and cut off. The end file
gets the last intact frame after the damage, in case it is older than that. If the store can't be read or is ahead of
the log, it is deleted and made again.

If the vote file or the log is missing, or the header of the log is damaged, nothing can be saved. Then the node asks the
leader for a new "copies" record that lists it as joining, and starts again with an empty log. The record must be confirmed
after the loss. From then on, votes that the node has forgotten don't matter: nobody who lacks the record can win an
election any more, and for those who have it, the node had no vote.

None of this happens if there are no other copies. A single one is refused, as described above, and also if its log goes
less far than the end file says. If there is no backup, deleting the end file makes the copy go on without what
is missing.
