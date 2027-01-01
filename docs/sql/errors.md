# Error codes

Errors have the same five-letter codes as in Postgres, which every driver shows. In `psql`, `\set VERBOSITY verbose` does.

## Errors that your application should handle

| Code | Name | Meaning | What to do |
| --- | --- | --- | --- |
| `40001` | serialization failure | Others have changed what the transaction was based on. Nothing was written | [Run it all again](../guides/transactions.md#the-rule) |
| `23505` | unique violation | A primary key or a `UNIQUE` value is taken | If it is the id of your own request, it was done already |
| `23514` | check violation | A `CHECK` would be broken | Refuse the request, unless [an earlier attempt](../guides/transactions.md#make-requests-safe-to-repeat) was made |
| `23503` | foreign key violation | A row that others refer to is missing, or would be | Refuse the request, or change the order |
| `23502` | not null violation | A column needs a value | Fix the request |
| `08007` | outcome unknown | A node was lost during the `COMMIT` | [Look whether it was made](../guides/transactions.md#make-requests-safe-to-repeat) |
| `57P03` | cannot connect now | A shard can't be reached at the moment | Wait a moment and try again |

## Errors in a statement

<div class="filterable" data-label="Filter statement error codes">

| Code | Meaning |
| --- | --- |
| `0A000` | The feature doesn't exist here. The hint often names another way. See [What is supported](support.md) |
| `42601` | The syntax is wrong, or unknown |
| `42P01`, `42703`, `42883` | There is no such table, column or function. `42883` also comes if a function exists, but not for these types |
| `42704`, `3B001` | There is no such setting, index, constraint or user, or no such savepoint |
| `42P07`, `42701`, `42710` | There is a table or index, column, constraint, type or user with this name already |
| `42501` | The user doesn't have the [right](roles.md) to do this |
| `0LP01` | A `GRANT` gives a right that such a thing doesn't have, or makes a role a member of itself |
| `42939` | A user can't have this name |
| `42702`, `42725` | A name could mean several columns or functions. Put the table in front, or cast an argument |
| `42803`, `42P20` | An aggregate or window function is where it can't be, or a column isn't in `GROUP BY` |
| `42804`, `42809` | A value has the wrong type, or a function is used in the wrong way |
| `42P16`, `42830`, `42P10` | The definition of a table or foreign key is wrong, such as with two primary keys, or `ON CONFLICT` names no constraint |
| `2BP01` | Something else needs what you want to drop. `CASCADE` helps |
| `21000` | A subquery that has to be one value has several rows |

</div>

## Errors in values

| Code | Meaning |
| --- | --- |
| `22012` | Division by zero |
| `22003` | A number is too large for its type |
| `22001` | A text is too long for its `varchar` or `char` |
| `22P04`, `22021` | The data of a `COPY` doesn't have its format, or isn't UTF-8 |
| `22P02`, `22007`, `22008` | A text isn't a number, date, label or other value of that type, or there is no such day |
| `2201B` | A regular expression is wrong |

## Errors about the transaction

| Code | Meaning |
| --- | --- |
| `25P02` | An earlier statement of this transaction has failed. Send `ROLLBACK` |
| `25001`, `25P01` | The statement can't be inside `BEGIN`, or only there |
| `25006` | The transaction is `READ ONLY` |
| `26000`, `42P05` | There is no prepared statement of that name, or there is one already |
| `55000` | A backup couldn't be made, or a user is the last one with a password. The message says which |
| `55006` | You can't drop the user that you are |
| `28000`, `28P01` | The client may not connect: [without a password, or with a wrong one](../run/troubleshooting.md#a-client-cant-connect) |

## Errors about size or the machine

<div class="filterable" data-label="Filter size and runtime error codes">

| Code | Meaning |
| --- | --- |
| `54000` | The transaction or the result is over [a limit](limits.md) |
| `54001`, `54011` | The statement is nested too deeply or has too many tables, or a table has too many columns |
| `53200` | Joins, subqueries, window functions or savepoints need more memory than there is for them |
| `57014` | The statement was [canceled or took too long](settings.md), or the client stopped a `COPY` |
| `57P01`, `57P05`, `25P03` | Somebody has [ended the connection](settings.md), or it did nothing for too long |
| `58030` | A disk has failed, see [When something goes wrong](../run/troubleshooting.md) |
| `XX001` | A file is damaged, see [When something goes wrong](../run/troubleshooting.md) |
| `XX000` | A bug in Poneglyph. Please [report it](https://github.com/vss-island/poneglyph/issues) |

</div>
