# Data types

| Type | Values | Also called |
| --- | --- | --- |
| `boolean` | `true` and `false` | `bool` |
| `smallint` | -32,768 to 32,767 | `int2` |
| `integer` | -2,147,483,648 to 2,147,483,647 | `int`, `int4` |
| `bigint` | About ±9.2 × 10<sup>18</sup> | `int8` |
| `numeric`, `numeric(20, 2)` | Decimal numbers, stored exactly | `decimal` |
| `real` | Floating point numbers with about 6 digits | `float4` |
| `double precision` | Floating point numbers with about 15 digits | `float8`, `float` |
| `text` | Text in UTF-8 | |
| `varchar`, `varchar(40)` | The same, with at most that many characters | `character varying` |
| `char(3)` | A text that is shown with spaces up to that many characters | `character`, `bpchar` |
| `uuid` | 16 bytes, such as `0194d3c0-0000-7000-8000-00000000000a` | |
| `timestamptz` | A moment in time, to the microsecond | `timestamp with time zone` |
| `timestamp` | A day and a time, without a time zone | `timestamp without time zone` |
| `date` | A day from the year 1 to 262142 | |
| `time` | The time of a day, up to `24:00:00` | `time without time zone` |
| `interval` | A length of time, such as `1 mon 3 days 02:30:00` | |
| `bytea` | Any bytes, such as `\x00ff` | |
| `jsonb` | JSON that is ready to be looked into | |
| `json` | JSON as it was written | |

## Money

Use `bigint` for the smallest unit, such as cents, or `numeric` with a scale. Both are exact. Never use `real` or `double precision`:
those can't hold most amounts exactly, and their sums can differ a little each time, because they depend on the order of the rows.

```sql
SELECT 0.1::double precision + 0.2::double precision AS floating, 0.1 + 0.2 AS exact;
```

```text
      floating       | exact
---------------------+-------
 0.30000000000000004 |   0.3
```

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

Everything is in UTC. A `timestamptz` that is given with another zone is converted. `current_date` and a cast from `timestamptz` to `date` give
the day in UTC:

```sql
SELECT '2026-12-28 23:30:00-05'::timestamptz AS moment, '2026-12-28 23:30:00-05'::timestamptz::date AS day;
```

```text
         moment         |    day
------------------------+------------
 2026-12-29 04:30:00+00 | 2026-12-29
```

A number of days can be added to a `date`, and the difference of two dates is a number of days. For everything else, there is `interval`:

```sql
SELECT '2026-12-28'::date + 14 AS due, '2026-12-28'::date - '2026-11-30'::date AS days,
       '2026-01-31'::timestamp + interval '1 month' AS month_end,
       '2026-12-28 09:30'::timestamp - '2026-12-24 08:00'::timestamp AS took;
```

```text
    due     | days |      month_end      |      took
------------+------+---------------------+-----------------
 2027-01-11 |   28 | 2026-02-28 00:00:00 | 4 days 01:30:00
```

`infinity` is later than all other dates and moments, and `-infinity` is earlier. They are good for what has no end yet:

```sql
CREATE TABLE tariffs (item int, cents bigint, valid_from date, valid_to date DEFAULT 'infinity', PRIMARY KEY (item, valid_from));
INSERT INTO tariffs VALUES (1, 250, '2025-01-01', '2026-01-01'), (1, 275, '2026-01-01', DEFAULT);
SELECT cents, valid_to, isfinite(valid_to) FROM tariffs WHERE item = 1 AND valid_from <= '2026-12-28' AND valid_to > '2026-12-28';
```

```text
 cents | valid_to | isfinite
-------+----------+----------
   275 | infinity | f
```

Nobody can say how far away that is, so `valid_to - valid_from` fails for such a row. `extract(year FROM …)` does too, but `date_part` returns
`Infinity`.

An interval keeps its months, days and time apart, because months have different lengths. Only when two intervals are compared does a month
count as 30 days and a day as 24 hours, so `interval '1 month' = interval '30 days'`. A sum, an average and a product with a number are
intervals too.

Use `timestamptz` for when something happened. A `timestamp` ignores a zone that is given with it, and is taken for UTC when it
is converted to a `timestamptz`. `AT TIME ZONE` converts between the two in any time zone:

```sql
SELECT '2026-12-30 10:00:00Z'::timestamptz AT TIME ZONE 'Asia/Tokyo' AS in_tokyo,
       '2026-12-30 10:00:00'::timestamp AT TIME ZONE 'America/New_York' AS from_new_york;
```

```text
      in_tokyo       |     from_new_york
---------------------+------------------------
 2026-12-30 19:00:00 | 2026-12-30 15:00:00+00
```

The rules of the time zones are part of Poneglyph, so that all machines have the same. A country that changes its time needs a new version.
Names such as `CET` and `EET` are always the winter time, as in Postgres.

All types with a time can have a number of decimal places for the seconds, such as `timestamp(3)` for milliseconds.

## Binary data

`bytea` has any bytes, written as `\x` and two hexadecimal digits for each. `encode` and `decode` convert them from and to other texts:

```sql
SELECT decode('UG9uZWdseXBo', 'base64') AS bytes, encode('\x506f6e65676c797068', 'escape') AS text,
       length('\x506f'::bytea) AS size;
```

```text
        bytes         |   text    | size
----------------------+-----------+------
 \x506f6e65676c797068 | Poneglyph |    2
```

## Ids

`uuidv7()` makes ids that sort by the time when they were made. `gen_random_uuid()` makes random ones, and `uuidv7_beside(id)` one that is
on the same shard as another. [Design your tables](../guides/design-tables.md#prefer-uuidv7-for-ids) says when to use which.

## Numbered ids

A `smallint`, `integer` or `bigint` column can number its rows by itself, with the syntax of Postgres:

```sql
CREATE TABLE customers (
    id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    name text NOT NULL
);
INSERT INTO customers (name) VALUES ('Robin'), ('Brook') RETURNING id, name;
```

```text
 id | name
----+-------
  1 | Robin
  2 | Brook
```

`GENERATED ALWAYS AS IDENTITY`, `serial` and `bigserial` work too. The numbers come from a sequence that belongs to the column, here
`customers_id_seq`.

After you have inserted rows with ids of your own, for example from another database, tell the sequence where to go on:

```sql
INSERT INTO customers VALUES (500, 'Franky');
SELECT setval('customers_id_seq', max(id)) FROM customers;
INSERT INTO customers (name) VALUES ('Jinbe') RETURNING id;
```

```text
 id
-----
 501
```

- **There are gaps.** Each node takes between 32 and 1,024 numbers at once, and those that it hasn't used are lost when it restarts.
  A `ROLLBACK` doesn't give numbers back either. So don't number invoices this way if none may be missing.
- **With several nodes, a higher number isn't always newer,** because each node hands out its own. Sort by a time instead.
- **With several nodes, use `setval` while nobody inserts rows, and restart the other nodes afterwards.** Otherwise they first use up
  the numbers that they have, which can be the ids of rows that you have inserted yourself. In a primary key, that is an error (23505).
- **`setval` in a subquery always runs,** even in the branch of a `CASE` that isn't chosen.
- `ALTER TABLE … ADD COLUMN` can't add such a column. An existing column can get numbers with
  `ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY`, but `ALTER COLUMN` has no `DROP IDENTITY` and `RESTART`.

### Sequences

A sequence can also be made by itself, for numbers that several tables share or that have large steps:

```sql
CREATE SEQUENCE ticket_numbers START WITH 1000 INCREMENT BY 10;
CREATE TABLE tickets (
    number bigint DEFAULT nextval('ticket_numbers') PRIMARY KEY,
    title text NOT NULL
);
INSERT INTO tickets (title) VALUES ('Leak'), ('Crack') RETURNING number;
```

```text
 number
--------
   1000
   1010
```

`ALTER SEQUENCE` changes it. With `RESTART`, it goes on with another number, on all nodes at once and only if the transaction commits. In both,
`setval` is different:

```sql
ALTER SEQUENCE ticket_numbers RESTART WITH 5000;
INSERT INTO tickets (title) VALUES ('Rust') RETURNING number;
```

```text
 number
--------
   5000
```

With `OWNED BY tickets.number`, the sequence is dropped with that column. `CACHE` is accepted and changes nothing, because each node chooses how many
numbers it takes.

## Text

Text is sorted by its bytes, as in Postgres with the locale `C`. So `Z` comes before `a`. For another order, sort by `lower(…)` or in the
application.

In a `char(n)`, spaces at the end count for nothing: `'US '` and `'US'` are equal, and `length` and `||` leave them out. Only the
result of a query has them, up to the length of the column. A `char` without a number has one character. Such a column takes up as
much room as a `text`, so a `text` with a `CHECK` is as good for codes such as `EUR`.

A `char(n)` that is compared with a `text` becomes one without the spaces at its end, and those of the `text` count. With a
`varchar(n)`, they count on neither side, as in Postgres. A column that was made as `varchar` without a number is a `text`, and so is
a `varchar` that a subquery returns, a prepared statement takes or an array has.

## Enums

An enum is a type of your own with a fixed list of labels:

```sql
CREATE TYPE payment_state AS ENUM ('pending', 'settled', 'failed');
CREATE TABLE payments (id integer PRIMARY KEY, state payment_state NOT NULL DEFAULT 'pending');
INSERT INTO payments VALUES (1, DEFAULT), (2, 'settled'), (3, 'failed');

ALTER TYPE payment_state ADD VALUE 'sent' AFTER 'pending';
UPDATE payments SET state = 'sent' WHERE id = 1;
SELECT * FROM payments WHERE state < 'failed' ORDER BY state;
```

```text
 id |  state
----+---------
  1 | sent
  2 | settled
```

Any other label is an error (22P02). Labels are compared by their order in the list, and not as texts. For that, convert them with `state::text`.
An enum can be in a primary key, an [index](indexes.md) and an array.

- `ALTER TYPE … ADD VALUE`, `RENAME VALUE` and `RENAME TO` take no time, however many rows there are. A transaction that uses one of the type's
  tables meanwhile gets the error 40001 and has to run again.
- Unlike in Postgres, a new label can be used at once, also in the transaction that adds it.
- No label can be taken away. `DROP TYPE` drops the whole type once no column or view uses it. With `CASCADE`, it drops these too, but a column of a
  primary key has to go with its table first.
- `RENAME` is refused if a `CHECK`, a default or a view has the old name in it.
- A type has up to 1,000 labels, with up to 63 bytes each. About 16 fit between two that are next to each other.
- With several nodes, a query that only names a type, such as `SELECT enum_range(NULL::payment_state)`, can miss a new label on another node for a
  while. Queries that read a column with the type don't.
- `enum_range(NULL::payment_state)` is an array of all labels, and `enum_first` and `enum_last` are the ends.

A `text` with a `CHECK` is as good if you want to take labels away later.

## Arrays

A column can hold a list of values of any type in the table above, or of an [enum](#enums):

```sql
CREATE TABLE clients (id integer PRIMARY KEY, name text NOT NULL, tags varchar(20)[] NOT NULL DEFAULT '{}');
INSERT INTO clients VALUES (1, 'Alice', '{vip,eu}'), (2, 'Bob', ARRAY['eu']), (3, 'Carol', DEFAULT);

UPDATE clients SET tags = array_append(tags, 'checked') WHERE id = 2;
UPDATE clients SET tags[1] = 'gold' WHERE id = 1;
SELECT id, tags, tags[1] AS first, cardinality(tags) AS count FROM clients WHERE tags @> '{eu}' ORDER BY id;
```

```text
 id |     tags     | first | count
----+--------------+-------+-------
  1 | {gold,eu}    | gold  |     2
  2 | {eu,checked} | eu    |     2
```

Items are numbered from 1, and one that isn't there is null. A limit such as `varchar(20)` holds for each item. An array has one
dimension and up to 64 MiB. It can't be in a primary key, a `UNIQUE` or an [index](indexes.md), so a search for an item reads all rows.
If you search by the items, or refer to other rows with them, put them in the rows of a table of their own. Unlike in Postgres, an array
always begins with number 1, so `SET a[3] = …` is refused for an empty one.

Queries make arrays too:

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

## JSON

`jsonb` holds what has no fixed columns, such as the details that a payment provider sends:

```sql
CREATE TABLE events (id integer PRIMARY KEY, details jsonb NOT NULL);
INSERT INTO events VALUES
    (1, '{"kind": "card", "amount": 1250, "card": {"brand": "visa", "last4": "4242"}}'),
    (2, '{"kind": "refund", "amount": -300, "reasons": ["damaged", "late"]}');

SELECT id, details ->> 'kind' AS kind, (details -> 'amount')::int AS amount, details #>> '{card,last4}' AS last4
FROM events ORDER BY id;
```

```text
 id |  kind  | amount | last4
----+--------+--------+-------
  1 | card   |   1250 | 4242
  2 | refund |   -300 |
```

`->` and `#>` return JSON, and `->>` and `#>>` return text. `@>` finds rows by any part, and `jsonb_set` and `||` change some of it:

```sql
UPDATE events SET details = jsonb_set(details, '{reasons,0}', '"broken"') || '{"checked": true}'
WHERE details @> '{"reasons": ["late"]}' RETURNING details;
```

```text
                                      details
------------------------------------------------------------------------------------
 {"kind": "refund", "amount": -300, "checked": true, "reasons": ["broken", "late"]}
```

Subscripts do the same: `details['card']['brand']` is JSON, and `SET details['card']['brand'] = '"visa"'` changes only that part, and makes
what is missing on the way to it.

Queries can also make JSON of rows, so that an application gets nested data at once. See the functions
[for JSON](functions.md).

As in Postgres, a `jsonb` has the members of an object in an order of its own, and only the last one of each name. Its numbers are exact, like `numeric`.
A `json` keeps its text with all spaces, so it can't be compared. A value can be nested up to 500 deep,
and be up to 16 MiB long with all digits of its numbers.

Neither can be in a primary key, a `UNIQUE` or an [index](indexes.md), so a search for a part reads all rows. Put what you search for in a column of its
own. JSON paths, such as `details @? '$.card'`, aren't supported.

## Types that only queries have

`oid` and `regclass` exist for the system tables. A column can be a `bigint` instead.
