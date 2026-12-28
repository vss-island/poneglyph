"""Uses Poneglyph through three drivers, as an application would. The argument is the port."""

import asyncio
import datetime
import decimal
import sys
import uuid

import asyncpg
import pg8000.dbapi
import psycopg

HOST, PORT = "127.0.0.1", int(sys.argv[1])
TABLE = """CREATE TABLE {} (
    id uuid PRIMARY KEY, n numeric, i int, b bigint, s text, at timestamptz, is_open bool
)"""
UTC = datetime.timezone.utc
ROWS = [
    (
        uuid.uuid4(),
        decimal.Decimal("-1234567890.0123456789"),
        -(2**31),
        2**63 - 1,
        "it's ☃ \\ \"quoted\"",
        datetime.datetime(2026, 12, 28, 23, 59, 59, 999999, tzinfo=UTC),
        True,
    ),
    (uuid.uuid4(), decimal.Decimal("0.00"), 0, 0, "", datetime.datetime(1969, 7, 20, tzinfo=UTC), False),
    (uuid.uuid4(), None, None, None, None, None, None),
]


def check(found, expected):
    assert found == expected, f"{found!r} is not {expected!r}"


def by_id(rows):
    return sorted(map(tuple, rows))


def with_psycopg():
    config = dict(host=HOST, port=PORT, user="test", dbname="test")
    insert = "INSERT INTO a VALUES (%s, %s, %s, %s, %s, %s, %s)"
    with psycopg.connect(**config) as connection:
        connection.execute(TABLE.format("a"))
    # Leaving the block commits, and an error rolls back.
    with psycopg.connect(**config) as connection:
        with connection.cursor() as cursor:
            cursor.executemany(insert, ROWS)
    try:
        with psycopg.connect(**config) as connection:
            connection.execute("DELETE FROM a")
            connection.execute("SELECT 1 / 0")
    except psycopg.errors.DivisionByZero:
        pass
    with psycopg.connect(**config, autocommit=True) as connection:
        for binary in (False, True):
            with connection.cursor(binary=binary) as cursor:
                check(by_id(cursor.execute("SELECT * FROM a")), sorted(ROWS))
        # After five times, psycopg prepares a statement on the server.
        for _ in range(10):
            row = connection.execute("SELECT s FROM a WHERE id = %s", (ROWS[0][0],)).fetchone()
            check(row, (ROWS[0][4],))
        try:
            connection.execute(insert, ROWS[0])
            raise AssertionError("a duplicate was accepted")
        except psycopg.errors.UniqueViolation:
            pass
        with connection.pipeline():
            answers = [connection.execute("SELECT %s::int + 1", (n,)) for n in range(5)]
        check([a.fetchone()[0] for a in answers], [1, 2, 3, 4, 5])


async def with_asyncpg():
    connection = await asyncpg.connect(host=HOST, port=PORT, user="test", database="test")
    await connection.execute(TABLE.format("b"))
    await connection.executemany("INSERT INTO b VALUES ($1, $2, $3, $4, $5, $6, $7)", ROWS)
    check(by_id(await connection.fetch("SELECT * FROM b")), sorted(ROWS))
    try:
        async with connection.transaction():
            await connection.execute("DELETE FROM b")
            await connection.fetch("SELECT 1 / 0")
    except asyncpg.DivisionByZeroError:
        pass
    # A cursor gets its rows in parts, from a portal that stays open.
    async with connection.transaction():
        await connection.executemany("INSERT INTO b (id, i) VALUES ($1, $2)", [(uuid.uuid4(), n) for n in range(1, 100)])
        query = "SELECT i FROM b WHERE i > 0 ORDER BY i"
        found = [row["i"] async for row in connection.cursor(query, prefetch=7)]
        check(found, list(range(1, 100)))
    statement = await connection.prepare("SELECT s, $1::numeric AS n FROM b WHERE id = $2")
    check([p.name for p in statement.get_parameters()], ["numeric", "uuid"])
    check([a.name for a in statement.get_attributes()], ["s", "n"])
    await connection.close()

    # Many connections at once, on one row.
    config = dict(host=HOST, port=PORT, user="test", database="test")

    async def reset(_):
        """By itself, the pool would call pg_advisory_unlock_all(), which Poneglyph doesn't have."""

    async with asyncpg.create_pool(**config, min_size=8, max_size=8, reset=reset) as pool:
        change = "UPDATE b SET i = i + 1 WHERE id = $1"
        await asyncio.gather(*(pool.execute(change, ROWS[1][0]) for _ in range(50)))
        check(await pool.fetchval("SELECT i FROM b WHERE id = $1", ROWS[1][0]), 50)


def with_pg8000():
    connection = pg8000.dbapi.connect(user="test", host=HOST, port=PORT, database="test")
    cursor = connection.cursor()
    cursor.execute(TABLE.format("c"))
    connection.commit()
    cursor.executemany("INSERT INTO c VALUES (%s, %s, %s, %s, %s, %s, %s)", ROWS)
    connection.rollback()
    cursor.execute("SELECT count(*) FROM c")
    check(cursor.fetchone()[0], 0)
    cursor.executemany("INSERT INTO c VALUES (%s, %s, %s, %s, %s, %s, %s)", ROWS)
    connection.commit()
    cursor.execute("SELECT * FROM c")
    check(by_id(cursor.fetchall()), sorted(ROWS))
    connection.close()


with_psycopg()
print("psycopg works")
asyncio.run(with_asyncpg())
print("asyncpg works")
with_pg8000()
print("pg8000 works")
