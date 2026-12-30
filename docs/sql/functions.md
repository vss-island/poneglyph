# Functions and operators

<div class="filterable" data-label="Search functions and operators">

| Name | Result |
| --- | --- |
| `+`, `-`, `*`, `/`, `%`, `^` | Arithmetic, with `^` for powers. An overflow is an error |
| `&`, `\|`, `#`, `~`, `<<`, `>>` | And, or, exclusive or, not, and moves to the left and right, for the bits of whole numbers |
| `=`, `<>`, `<`, `<=`, `>`, `>=` | Comparison |
| `IS NULL`, `IS TRUE`, `IS DISTINCT FROM` | Comparison that never gives a null |
| `BETWEEN`, `IN`, `NOT IN` | A range, or a list or subquery |
| `= ANY (…)`, `<> ALL (…)` and the like | Comparison with each value of an array or a subquery |
| `CASE`, `coalesce(a, b, …)` | A choice, or the first value that isn't null |
| `a \|\| b` | Two texts, `bytea` or arrays, one after the other |
| `LIKE`, `ILIKE`, also with `ESCAPE` | Patterns with `%` and `_`. `ILIKE` ignores case |
| `~`, `~*`, `!~`, `!~*` | [Regular expressions](#regular-expressions). Those with `*` ignore case |
| `to_char(x, 'FM999,990.00')`, `to_char(t, 'YYYY-MM-DD HH24:MI')` | A number or a time [written as a pattern says](#to_char) |
| `to_number('1,250.00', '999,999.99')`, `to_date('30.12.2026', 'DD.MM.YYYY')`, `to_timestamp(s, 'YYYY-MM-DD HH24:MI')` | A number or a time [read by a pattern](#to_char) |
| `regexp_replace(s, 'a(.)', 'b\1', 'g')` | The text with something else in place of the first match, or of all with `g` |
| `regexp_match(s, '(a)(b)')`, `substring(s FROM 'a.')` | What the parts in parentheses are in the first match, and the first of these |
| `regexp_split_to_array(s, ',\s*')` | What is between the matches |
| `regexp_like`, `regexp_count`, `regexp_instr`, `regexp_substr` | Whether there is a match, how many, where, and its text |
| `nullif(a, b)` | `a`, or null if both are the same |
| `greatest(a, b, …)`, `least(a, b, …)` | The highest or lowest value that isn't null |
| `abs(n)`, `sign(n)` | The number without its sign, or -1, 0 or 1 |
| `round(n)`, `round(n, 2)`, `trunc(n)`, `trunc(n, 2)` | The number with fewer decimal places. [Halves](#rounding) are rounded away from zero for `numeric`, and to the even number for `double precision` |
| `ceil(n)`, `floor(n)` | The next whole number above or below |
| `mod(a, b)` | The rest of a division, like `a % b` |
| `power(a, b)`, `sqrt(n)`, `exp(n)`, `ln(n)`, `log(n)`, `log(base, n)` | For `numeric`, with at least 16 digits that matter |
| `pi()`, `random()` | As `double precision` |
| `lower(text)`, `upper(text)`, `initcap(text)` | Text in lower or upper case, or with a capital letter for each word |
| `length(text)`, `char_length(text)` | The number of characters |
| `concat(a, b, …)`, `concat_ws(', ', a, b, …)` | Values of any types as one text, without nulls. `concat_ws` puts the first text between them |
| `substring(text FROM 2 FOR 3)`, `substr(text, 2, 3)` | Some of the characters, counted from 1 |
| `left(text, 3)`, `right(text, 3)` | The first or last characters. With a negative number, all but so many |
| `trim(text)`, `ltrim(text, 'x')`, `rtrim(text, 'x')`, `btrim(text, 'x')` | Text without spaces, or these characters, at its ends |
| `lpad(text, 5, '0')`, `rpad(text, 5)` | Text made longer or cut to so many characters |
| `replace(text, 'a', 'b')`, `translate(text, 'ab', 'xy')` | Text with other parts, or with other characters |
| `position('b' IN text)`, `strpos(text, 'b')` | Where a text is in another one, or 0 |
| `split_part(text, ',', 2)` | One of the parts between commas |
| `starts_with(text, 'a')`, `repeat(text, 3)`, `reverse(text)` | |
| `ascii(text)`, `chr(65)`, `to_hex(n)`, `md5(x)` | |
| `now()`, `current_timestamp`, `current_date` | The time when the transaction began, and its day in UTC |
| `statement_timestamp()`, `clock_timestamp()` | The time when the statement began, and the time right now |
| `a - b`, `x + interval '1 day'` | The `interval` between two times, and a time after another one |
| `age(a, b)` | The same in years, months and days |
| `justify_days(i)`, `justify_hours(i)`, `justify_interval(i)` | Makes months of 30 days, days of 24 hours, or both |
| `date_bin('15 minutes', x, start)` | The start of the step that a time is in |
| `extract(year FROM x)`, `date_part('year', x)` | A [part of a time](#parts-of-a-time) as a `numeric` or `double precision` |
| `date_trunc('month', x)`, `date_trunc('day', x, 'Asia/Tokyo')` | The start of the month, or of another unit. Also in a time zone |
| `make_date(2026, 12, 30)`, `to_timestamp(seconds)` | A date from its parts, and a time from the seconds since 1970 |
| `localtimestamp`, `localtime` | The same without a time zone, and the time of that day |
| `x AT TIME ZONE 'Asia/Tokyo'` | What the clocks there show at a `timestamptz`, or the moment when they show a `timestamp` |
| `uuidv7()`, `gen_random_uuid()` | A new id, sorted by time or random |
| `uuidv7_beside(id)` | A new id on the same shard as another one |
| `nextval('t_id_seq')`, `setval('t_id_seq', 100)` | The next number of a [numbered column](types.md#numbered-ids) or another [sequence](types.md#sequences), and a way to change it |
| `currval('t_id_seq')`, `lastval()` | The last number that this connection got |
| `pg_get_serial_sequence('t', 'id')` | The name of a column's sequence |
| `obj_description('t'::regclass)`, `col_description('t'::regclass, 2)` | The comment on a table, or on its second column |
| `encode(bytes, 'hex')`, `decode(text, 'hex')` | [Bytes](types.md#binary-data) as text and back, also as `base64` and `escape` |
| `octet_length(x)` | The number of bytes of a text or `bytea` |
| `quote_ident(name)` | The name as it has to be written in SQL |
| `quote_literal(x)`, `quote_nullable(x)` | The value as it has to be written in SQL. For a null, the second one returns the text `NULL` |
| `ARRAY[…]`, `ARRAY(SELECT …)`, `list[1]` | Make an array, and get an element, counted from 1 |
| `cardinality(list)`, `array_length(list, 1)` | The number of elements |
| `list[2:3]`, `trim_array(list, n)` | The elements from one position to another one, or all but the last `n` |
| `array_append(list, x)`, `array_prepend(x, list)`, `array_cat(a, b)` | With one more at the end or the beginning, or both one after the other |
| `array_remove(list, x)`, `array_replace(list, x, y)` | Without an element, or with another one in its place, wherever it is |
| `array_position(list, x)`, `array_positions(list, x)` | Where an element is first, or all places |
| `array_lower(list, 1)`, `array_upper(list, 1)` | The first and last position |
| `enum_range(NULL::t)`, `enum_first(…)`, `enum_last(…)` | All labels of an [enum](types.md#enums) as an array, and the first and last one |
| `array_to_string(list, ', ')` | The elements as one text |
| `->`, `->>`, `#>`, `#>>` | [A part of JSON](types.md#json) by its name, place or path, as JSON or as text |
| `@>`, `<@` | Whether an array or a `jsonb` contains another one, or is in it |
| `a && b` | Whether two arrays have an element in common |
| `?`, `?\|`, `?&` | Whether a `jsonb` has a name, or any or all of several |
| `a \|\| b`, `d - 'name'`, `d #- '{a,b}'` | Two `jsonb` as one, or one without a part |
| `jsonb_set(d, '{a,b}', new)`, `jsonb_insert(d, '{a,0}', new)` | A `jsonb` with a new value at a path |
| `jsonb_typeof(d)`, `jsonb_array_length(d)` | What it is, and how many items an array has |
| `jsonb_strip_nulls(d)`, `jsonb_pretty(d)` | Without members that are null, and with line breaks |
| `jsonb_extract_path(d, 'a', 'b')`, `jsonb_extract_path_text(…)` | The same as `#>` and `#>>` |
| `to_jsonb(x)`, `row_to_json(t)` | A value of any type or a row of a table as JSON |
| `jsonb_build_object('key', value, …)`, `jsonb_build_array(a, …)` | A JSON object or array |
| `JSON_OBJECT('key' VALUE value RETURNING jsonb)`, `JSON_ARRAY(a, …)` | The same as the SQL standard writes it |
| `current_setting('timezone')`, `set_config('shop.user', '7', false)` | A [setting](settings.md), and a way to change it. With `true` at the end, only for the transaction |
| `pg_sleep(1.5)` | Waits this many seconds |
| `pg_backend_pid()`, `pg_cancel_backend(n)`, `pg_terminate_backend(n)` | The number of the connection, and the end of [what another one does](settings.md#end-a-statement-or-a-connection) |
| `count(*)`, `count(x)`, `sum(x)`, `avg(x)`, `min(x)`, `max(x)` | [Aggregate functions](#aggregate-functions) |
| `bool_and(x)`, `every(x)`, `bool_or(x)` | Whether all or any are true |
| `array_agg(x ORDER BY y)`, `string_agg(x, ', ' ORDER BY y)` | All values as an array or a text |
| `jsonb_agg(x ORDER BY y)`, `jsonb_object_agg(name, x)` | All values as a JSON array or object. `jsonb_agg(t)` takes the rows of a table |
| `row_number()`, `rank()`, `dense_rank()`, `ntile(n)` | [Window functions](queries.md#window-functions) for positions |
| `lag(x)`, `lead(x)` | The value of an earlier or a later row |
| `first_value(x)`, `last_value(x)`, `nth_value(x, n)` | A value of the frame |
| `unnest(list, …)` | A row for each element, also of several arrays side by side |
| `generate_series(1, 10)`, `generate_series(0, 100, 5)` | A row for each number, up to 10 million |
| `generate_series(start, end, interval '1 day')` | A row for each moment |
| `regexp_matches(s, '(a)(b)', 'g')`, `regexp_split_to_table(s, ',')` | A row for each match, or for what is between them |
| `generate_subscripts(list, 1)` | A row for each position |
| `jsonb_array_elements(d)`, `jsonb_array_elements_text(d)` | A row for each item of a JSON array |
| `jsonb_each(d)`, `jsonb_each_text(d)`, `jsonb_object_keys(d)` | A row for each member of a JSON object |

</div>

The functions for `jsonb` also exist for `json`, such as `json_agg` and `json_each`, except for
`jsonb_pretty` and those that change a value.

## Rounding

`round` keeps amounts exact, because a number with decimal places is a `numeric`:

```sql
SELECT round(2.675, 2) AS cents, round(-2.5) AS away, round(2.5::double precision) AS even;
```

```text
 cents | away | even
-------+------+------
  2.68 |   -3 |    2
```

## Parts of a time

The units are `microseconds`, `milliseconds`, `second`, `minute`, `hour`, `day`, `week`, `month`, `quarter`, `year`, `decade`, `century` and
`millennium`. `extract` also knows `epoch`, `dow`, `isodow`, `doy`, `isoyear` and `julian`. They are in UTC, unless you
convert the time with `AT TIME ZONE` first. The seconds between two moments are `extract(epoch FROM a - b)`. A report for each month:

```sql
CREATE TABLE sales (id integer PRIMARY KEY, at timestamptz NOT NULL, amount numeric(10, 2) NOT NULL);
INSERT INTO sales VALUES (1, '2026-01-05', 10.50), (2, '2026-01-20', 20.45), (3, '2026-02-01', 5);

SELECT date_trunc('month', at)::date AS month, sum(amount) AS total, round(avg(amount), 2) AS average
FROM sales GROUP BY 1 ORDER BY 1;
```

```text
   month    | total | average
------------+-------+---------
 2026-01-01 | 30.95 |   15.48
 2026-02-01 |  5.00 |    5.00
```

## Aggregate functions

Each can have `DISTINCT` and `FILTER`, and can be a window function with `OVER`, except for
`array_agg`, `string_agg` and those that make JSON:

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

`array_agg`, `string_agg` and those that make JSON, such as `json_agg` and `jsonb_object_agg`, bring all of their values to the node that
got the query. The others are computed on the shards first.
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

## to_char

`to_char` writes numbers and times by a pattern, and `to_number`, `to_date` and `to_timestamp` read them.

Patterns are those of Postgres, for all types of numbers and times. The most common parts for times are `YYYY`, `MM`, `DD`, `HH24`, `MI`, `SS`,
`MS`, `Month`, `Mon`, `Day` and `Dy`, and for numbers `9`, `0`, `,`, `.` and `S`. `FM` leaves out spaces that only fill a place. Names and signs are
always English.

```sql
SELECT to_char(1234.5, 'FM999,990.00'); -- 1,234.50
SELECT to_char(TIMESTAMP '2026-12-30 17:05:00', 'FMDay, DD Mon YYYY HH24:MI'); -- Wednesday, 30 Dec 2026 17:05
SELECT to_date('30.12.2026', 'DD.MM.YYYY'); -- 2026-12-30
SELECT to_number('1,250.00-', '9G999D99S'); -- -1250.00
```

Reading isn't strict, as in Postgres. What follows the last part of the pattern is ignored, separators can differ, and the point and the comma
always have their English meaning, so that `to_number('1.250,00', '9G999D99')` is 1.25. For text that somebody typed, a cast such as
`amount::numeric` or `day::date` refuses more mistakes.

## Regular expressions

Whether there is a match always takes a time in proportion to the text. What can't work that way is refused, which is mainly
`\1` and `(?=…)` in a pattern. Functions that need the places of matches can take longer. They stop with an error (`54000`)
after at most 10 seconds for one text, and shards never run them while they commit a change. Which part of the text matches follows the rules of Postgres. Classes such as `\w` and `[[:alpha:]]` have all of Unicode, and `\d` has only `0` to `9`, as in Postgres with the locale
C.UTF-8.
