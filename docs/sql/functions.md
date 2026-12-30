# Functions and operators

<div class="filterable" data-label="Search functions and operators">

| Name | Result |
| --- | --- |
| `+`, `-`, `*`, `/`, `%` | Arithmetic. An overflow is an error |
| `&`, `\|`, `#`, `~` | And, or, exclusive or, and not, for the bits of whole numbers |
| `=`, `<>`, `<`, `<=`, `>`, `>=` | Comparison |
| `IS NULL`, `IS TRUE`, `IS DISTINCT FROM` | Comparison that never gives a null |
| `BETWEEN`, `IN`, `NOT IN` | A range, or a list or subquery |
| `= ANY (…)`, `<> ALL (…)` and the like | Comparison with each value of an array or a subquery |
| `CASE`, `coalesce(a, b, …)` | A choice, or the first value that isn't null |
| `a \|\| b` | Two texts or arrays, one after the other |
| `LIKE`, `ILIKE`, also with `ESCAPE` | Patterns with `%` and `_`. `ILIKE` ignores case |
| `~`, `~*`, `!~`, `!~*` | [Regular expressions](#regular-expressions). Those with `*` ignore case |
| `abs(n)` | The number without its sign |
| `lower(text)`, `upper(text)`, `length(text)` | Text in lower or upper case, and its number of characters |
| `now()`, `current_timestamp`, `current_date` | The time when the transaction began, and its day in UTC |
| `uuidv7()`, `gen_random_uuid()` | A new id, sorted by time or random |
| `uuidv7_beside(id)` | A new id on the same shard as another one |
| `nextval('t_id_seq')`, `setval('t_id_seq', 100)` | The next number of a [numbered column](types.md#numbered-ids), and a way to change it |
| `currval('t_id_seq')`, `lastval()` | The last number that this connection got |
| `pg_get_serial_sequence('t', 'id')` | The name of a column's sequence |
| `quote_ident(name)` | The name as it has to be written in SQL |
| `ARRAY[…]`, `ARRAY(SELECT …)`, `list[1]` | Make an array, and get an element, counted from 1 |
| `cardinality(list)`, `array_length(list, 1)` | The number of elements |
| `array_lower(list, 1)`, `array_upper(list, 1)` | The first and last position |
| `array_to_string(list, ', ')` | The elements as one text |
| `json_build_object('key', value, …)` | A JSON object, which only a query can have |
| `current_setting('timezone')` | A setting |
| `set_config('application_name', 'shop', false)` | Returns the setting. Like `SET`, it only takes values that change nothing here |
| `count(*)`, `count(x)`, `sum(x)`, `avg(x)`, `min(x)`, `max(x)` | [Aggregate functions](#aggregate-functions) |
| `bool_and(x)`, `every(x)`, `bool_or(x)` | Whether all or any are true |
| `array_agg(x ORDER BY y)`, `string_agg(x, ', ' ORDER BY y)` | All values as an array or a text |
| `row_number()`, `rank()`, `dense_rank()`, `ntile(n)` | [Window functions](queries.md#window-functions) for positions |
| `lag(x)`, `lead(x)` | The value of an earlier or a later row |
| `first_value(x)`, `last_value(x)`, `nth_value(x, n)` | A value of the frame |
| `unnest(list, …)` | A row for each element, also of several arrays side by side |
| `generate_series(1, 10)`, `generate_series(0, 100, 5)` | A row for each number, up to 10 million |
| `generate_subscripts(list, 1)` | A row for each position |

</div>

## Aggregate functions

Each can have `DISTINCT` and `FILTER`, and can be a window function with `OVER`, except for `array_agg` and `string_agg`:

```sql
CREATE TABLE entries (id integer PRIMARY KEY, account text NOT NULL, amount bigint NOT NULL);
INSERT INTO entries VALUES (1, 'Alice', 500), (2, 'Alice', -120), (3, 'Bob', 75), (4, 'Alice', -30);

SELECT account,
       sum(amount) AS balance,
       count(*) FILTER (WHERE amount < 0) AS payments,
       string_agg(amount::text, ' ' ORDER BY id) AS history
FROM entries GROUP BY account ORDER BY account;
```

```text
 account | balance | payments |   history
---------+---------+----------+--------------
 Alice   |     350 |        2 | 500 -120 -30
 Bob     |      75 |        0 | 75
```

`array_agg` and `string_agg` bring all of their values to the node that got the query. The others are computed on the shards first.
`count(DISTINCT …)` needs memory for every different value.

## Functions that return rows

`unnest`, `generate_series` and `generate_subscripts` can be in `FROM`, with `WITH ORDINALITY`, or next to other columns in the output:

```sql
SELECT * FROM unnest(ARRAY['a', 'b', 'c']) WITH ORDINALITY AS t (letter, position);
```

```text
 letter | position
--------+----------
 a      |        1
 b      |        2
 c      |        3
```

In `FROM`, they can use columns of the tables before them, and then run for each of their rows:

```sql
CREATE TABLE parcels (id integer PRIMARY KEY, first integer NOT NULL, last integer NOT NULL);
INSERT INTO parcels VALUES (1, 10, 12), (2, 20, 20);
SELECT id, item FROM parcels, generate_series(first, last) AS item ORDER BY id, item;
```

```text
 id | item
----+------
  1 |   10
  1 |   11
  1 |   12
  2 |   20
```

`LEFT JOIN … ON true` also keeps the rows for which the function returns nothing. In the output of a query, these functions can use its
columns, but not each other or window functions.

## Regular expressions

They always take a time in proportion to the text, so no pattern can block a shard. What can't work that way is refused, which is mainly
`\1` and `(?=…)`. Classes such as `\w` and `[[:alpha:]]` have all of Unicode, and `\d` has only `0` to `9`, as in Postgres with the locale
C.UTF-8.
