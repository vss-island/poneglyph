# Data types

| Type | Values | Also called |
| --- | --- | --- |
| `boolean` | `true` and `false` | `bool` |
| `smallint` | -32,768 to 32,767 | `int2` |
| `integer` | -2,147,483,648 to 2,147,483,647 | `int`, `int4` |
| `bigint` | About ±9.2 × 10<sup>18</sup> | `int8` |
| `numeric`, `numeric(20, 2)` | Decimal numbers, stored exactly | `decimal` |
| `text` | Text in UTF-8 | |
| `varchar`, `varchar(40)` | The same, with at most that many characters | `character varying` |
| `uuid` | 16 bytes, such as `0194d3c0-0000-7000-8000-00000000000a` | |
| `timestamptz` | A moment in time, to the microsecond | `timestamp with time zone` |
| `date` | A day from the year 1 to 262142 | |

## Money

Use `bigint` for the smallest unit, such as cents, or `numeric` with a scale. Both are exact. There are no floating point numbers,
because those can't hold most amounts exactly.

`numeric(20, 2)` rounds what has more digits, and an amount with more than 18 digits before the point is an error:

```sql
CREATE TABLE prices (id integer PRIMARY KEY, amount numeric(20, 2));
INSERT INTO prices VALUES (1, 19.99), (2, 0.125);
SELECT id, amount, amount * 3 AS three FROM prices ORDER BY id;
```

```text
 id | amount | three
----+--------+-------
  1 |  19.99 | 59.97
  2 |   0.13 |  0.39
```

The quotient of two whole numbers is a whole number, as in Postgres. Make one of them a `numeric` if you want the rest:

```sql
SELECT 7 / 2 AS whole, 7 % 2 AS rest, 7 / 2.0 AS exact;
```

```text
 whole | rest |       exact
-------+------+--------------------
     3 |    1 | 3.5000000000000000
```

## Times and dates

Everything is in UTC. A time needs its seconds, and one that is given with another zone is converted. `current_date` and a cast from `timestamptz` to `date` give
the day in UTC:

```sql
SELECT '2026-12-28 23:30:00-05'::timestamptz AS moment, '2026-12-28 23:30:00-05'::timestamptz::date AS day;
```

```text
         moment         |    day
------------------------+------------
 2026-12-29 04:30:00+00 | 2026-12-29
```

A number of days can be added and subtracted, and the difference of two dates is a number of days. There is no `interval`:

```sql
SELECT '2026-12-28'::date + 14 AS due, '2026-12-28'::date - '2026-11-30'::date AS days;
```

```text
    due     | days
------------+------
 2027-01-11 |   28
```

## Ids

`uuidv7()` makes ids that sort by the time when they were made. `gen_random_uuid()` makes random ones, and `uuidv7_beside(id)` one that is
on the same shard as another. [Design your tables](../guides/design-tables.md#prefer-uuidv7-for-ids) says when to use which.

## Text

Text is sorted by its bytes, as in Postgres with the locale `C`. So `Z` comes before `a`. For another order, sort by `lower(…)` or in the
application.

## Arrays

Arrays exist only while a query runs, with one dimension and up to 64 MiB. A column of a table can't have an array.

```sql
SELECT ARRAY[10, 20, 30] AS list, (ARRAY[10, 20, 30])[2] AS second, 20 = ANY (ARRAY[10, 20, 30]) AS has_20;
```

```text
    list    | second | has_20
------------+--------+--------
 {10,20,30} |     20 | t
```

They save round trips: `WHERE id = ANY ($1)` finds many rows with one prepared statement, and uses the primary key or an index like
`IN`.

## Types that only queries have

`oid` and `regclass` exist for the system tables. A column can be a `bigint` instead.
