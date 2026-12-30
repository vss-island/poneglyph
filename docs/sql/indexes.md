# Indexes

An index finds rows by other columns than the primary key:

```sql
CREATE TABLE payments (id uuid PRIMARY KEY DEFAULT uuidv7(), reference text, day date NOT NULL, amount bigint);
CREATE INDEX ON payments (reference);
CREATE INDEX payments_by_day ON payments (day, amount);
```

It also makes `ORDER BY … LIMIT` read only the first rows, in both directions, and speeds up joins, and deletions of rows that others refer to.

- **Which conditions it helps** works like for the primary key: `=` and `IN` on the first columns, and then a range on the next one. See
  [Design your tables](../guides/design-tables.md#start-with-the-primary-key).
- **It never makes anybody wait.** `CREATE INDEX` returns at once, and the shards fill the index beside their other work. Until that is done,
  searches look at every row, as before.
- **It is on the same shard as its rows.** So a search with it asks all shards, unless it has the columns that decide the shard too.
- **If several indexes help,** the one that has the most columns with a condition is used, whatever the number of rows that it finds. If that is
  most of the table, it is slower than without an index.
- **Don't index a balance.** Many transactions can't add to a row at once if the column that they change is in an index.
- **It always has the order of the bytes.** So `varchar_pattern_ops` and `text_pattern_ops` are accepted and change nothing.
- **`CREATE UNIQUE INDEX`** does the same as a [`UNIQUE` constraint](constraints.md#unique), and takes as long. The word `CONCURRENTLY` only
  means that it can't be in a transaction with `BEGIN`, because no index keeps anybody from writing. Indexes with `WHERE`, `INCLUDE`, `DESC` or expressions
  don't exist either.

[The benchmarks](../benchmarks.md#indexes) show what an index costs and saves.

## Old tables

Tables from before rows were kept in the order of the primary key keep working, but only a complete key is looked up there. Copy the rows into
a new table to change that.
