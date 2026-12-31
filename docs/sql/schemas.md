# Schemas

A schema is a set of names. Two schemas can both have a table `items`, so several parts of an application, or several applications, can
share one database without getting in each other's way. Joins, foreign keys and transactions work across schemas like within one.

```sql
CREATE SCHEMA shop;
CREATE TABLE shop.items (id int PRIMARY KEY, name text NOT NULL);
CREATE TABLE items (id int PRIMARY KEY REFERENCES shop.items, stock int);
INSERT INTO shop.items VALUES (1, 'compass');
INSERT INTO items VALUES (1, 7);

SELECT shop.items.name, public.items.stock FROM shop.items JOIN items USING (id);
```

```text
 name    | stock
---------+-------
 compass | 7
```

Tables, views, sequences, types and indexes are in a schema. At first, what is made without the name of one goes to `public`, which every database has.
An index is always in the schema of its table. Users and roles belong to the whole database.

## Leave the schema out

`search_path` says where to look for a name without a schema, and in which order. Schemas that aren't there, or that you may not use, are skipped. The first of the others is also where new things go:

```sql
SET search_path = shop, public;
SELECT name FROM items;
CREATE TABLE orders (id int PRIMARY KEY, item int REFERENCES items);
SELECT 'orders'::regclass, current_schema();
RESET search_path;
SELECT count(*) FROM shop.orders;
```

At first it is `"$user", public`. `"$user"` is the schema with the name of the user, if there is one. So
`CREATE SCHEMA AUTHORIZATION ann` gives the user `ann` a place of their own, where nobody else's tables get in the way.

Views, defaults and constraints keep to the tables and types that they were made with, whatever the path is later.

## Change and drop

```sql
ALTER SCHEMA shop RENAME TO store;
CREATE SCHEMA archive;
ALTER TABLE store.orders SET SCHEMA archive;
SELECT table_schema, table_name FROM information_schema.tables
    WHERE table_schema IN ('store', 'archive') ORDER BY 1;
```

```text
 table_schema | table_name
--------------+------------
 archive      | orders
 store        | items
```

- **`ALTER SCHEMA … RENAME`** and **`SET SCHEMA`** only change names, and no rows, so they are fast. Views and foreign keys go on as before.
- **`ALTER TABLE … SET SCHEMA`** takes the indexes of the table along, and the sequences of its columns. There is also `ALTER VIEW`, `ALTER SEQUENCE` and
  `ALTER TYPE … SET SCHEMA`.
- **`DROP SCHEMA`** only drops an empty one. With `CASCADE`, it drops everything in it too, and the views and foreign keys of others that need that:

```sql
DROP SCHEMA archive CASCADE;
```

All of this also works in transactions. With several clients changing the same schema at the same time, some of them can fail with `40001`, and have to run again.

## Who may use a schema

Only the owner of a schema may use it at first. Others need `USAGE` to use what is in it, and `CREATE` to make something there. `USAGE` alone doesn't let
anybody read a table. That needs a [right on the table](roles.md) too:

```sql
CREATE ROLE reports;
GRANT USAGE ON SCHEMA store TO reports;
GRANT SELECT ON ALL TABLES IN SCHEMA store TO reports;
ALTER DEFAULT PRIVILEGES IN SCHEMA store GRANT SELECT ON TABLES TO reports;
```

Whoever has no `USAGE` on a schema doesn't find its tables without the schema's name, even if it is on their path.

## What is missing

- `CREATE SCHEMA … CREATE TABLE …` in one statement. Write two.
- `ALTER ROLE … SET search_path`. Set it in the options of the connection, such as `options=-csearch_path=shop`.
- `DROP SCHEMA … CASCADE` drops the columns of tables in other schemas that have a type from it, with their data. It fails if such a column is in the
  primary key that the table was made with.
- If somebody drops or renames `public` while a transaction of somebody else makes a table in it, both can work. The table is then in no schema
  until there is a `public` again: `CREATE SCHEMA public`.
- `USAGE` isn't checked for types that a cast or a column names, or for `nextval` of a sequence by its name.
- `SET CONSTRAINTS` goes by names. If `SET SCHEMA` brings a table beside another one with a foreign key of the same name, in the same transaction,
  both wait or don't wait as was said for the table that has moved. The commit checks both in any case.
- Nothing can go into the system schemas, such as `pg_catalog`, and they can't be changed.
