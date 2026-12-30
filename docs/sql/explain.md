# EXPLAIN

`EXPLAIN` shows how a statement gets its rows, without running it. Look at it when a query is slow:

```sql
CREATE TABLE entries (
    account integer, no bigint, amount bigint NOT NULL, reference text, made_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (account, no)
);
CREATE INDEX entries_made_at ON entries (made_at);
EXPLAIN SELECT * FROM entries WHERE account = 7 AND amount > 100 ORDER BY no DESC LIMIT 10;
```

```text
                      QUERY PLAN
-------------------------------------------------------
 Limit
   Rows: 10
   ->  Index Scan using entries_pkey on entries
         Index Cond: account = 7
         Shards: 1 of 4
         Filter: conditions on amount
```

Read it from the inside out:

- **`Seq Scan`** reads the whole table. That is fine for small tables and for reports, but not for what runs often.
- **`Index Scan`** only reads a part of it, found by the primary key (`…_pkey`) or by an index. `Index Cond` is what it looks for.
- **`Filter`** is checked for each row that was read. If it leaves out most of them, an [index](indexes.md) on that column can help.
- **`Shards`** says how many shards have to answer. One is best: such a query stays fast however many shards and machines there are.
- **`Sort`** and **`HashAggregate`** need all rows before the first one goes out. If there is no `Sort` for an `ORDER BY`, the rows come in that order
  already, and a `LIMIT` stops reading early.
- **`(each value that is needed)`** is for joins and subqueries that look up the rows for values from another table. It is only decided while
  the query runs. If there are too many values, it reads the whole table instead.

## EXPLAIN ANALYZE

`EXPLAIN ANALYZE` runs the statement, and adds how many rows it has and how long it took. A change really happens, so put it between
`BEGIN` and `ROLLBACK` if you only want to look:

```sql
BEGIN;
EXPLAIN ANALYZE DELETE FROM entries WHERE account = 7;
ROLLBACK;
```

## Differences from Postgres

- There are no estimates and costs. Poneglyph keeps no statistics: which key or index it uses only depends on the conditions, so it is the same
  every day. `ANALYZE` without `EXPLAIN` is accepted and does nothing.
- `ANALYZE` counts the rows of the whole statement, not of each step.
- Only `FORMAT TEXT`. The options `VERBOSE`, `BUFFERS` and the like are accepted and add nothing.
- Conditions are shown with the names of their columns, not in full.
