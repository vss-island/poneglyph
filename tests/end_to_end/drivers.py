"""Uses Poneglyph through three drivers, as an application would. The argument is the port."""

import asyncio
import datetime
import decimal
import json
import pathlib
import re
import sys
import uuid

import asyncpg
import pg8000.dbapi
import psycopg
from psycopg.types.json import Json, Jsonb

HOST, PORT = "127.0.0.1", int(sys.argv[1])
TABLE = """CREATE TABLE {} (
    id uuid PRIMARY KEY, n numeric, i int, b bigint, s text, at timestamptz, day date, is_open bool,
    d double precision, r real, local timestamp, clock time, raw bytea,
    span interval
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
        datetime.date(2026, 12, 28),
        True,
        0.1,
        -1.5,
        datetime.datetime(2026, 12, 28, 23, 59, 59, 999999),
        datetime.time(23, 59, 59, 999999),
        bytes(range(256)),
        datetime.timedelta(days=-400, seconds=5, microseconds=7),
    ),
    (
        uuid.uuid4(),
        decimal.Decimal("0.00"),
        0,
        0,
        "",
        datetime.datetime(1969, 7, 20, tzinfo=UTC),
        datetime.date(1969, 7, 20),
        False,
        float("inf"),
        0.0,
        datetime.datetime(1969, 7, 20),
        datetime.time(0),
        b"",
        datetime.timedelta(0),
    ),
    (uuid.uuid4(), *[None] * 13),
]


DOCUMENTS = [{"a": [1, 2.5, None], "é": "☃\n"}, [True, {}], "text", None, 7]


def check(found, expected):
    assert found == expected, f"{found!r} is not {expected!r}"


def by_id(rows):
    return sorted(map(tuple, rows))


def with_psycopg():
    config = dict(host=HOST, port=PORT, user="test", dbname="test")
    insert = "INSERT INTO a VALUES (" + ", ".join(["%s"] * 14) + ")"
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
        lists = [[1, None, -3], ["a", 'b, "c"', None, "NULL", ""], [ROWS[0][0], ROWS[1][0]]]
        for binary in (False, True):
            with connection.cursor(binary=binary) as cursor:
                found = cursor.execute("SELECT %s::int[], %s::text[], %s::uuid[]", lists).fetchone()
                check(list(found), lists)
                found = cursor.execute("SELECT * FROM a WHERE id = ANY(%s)", (lists[2],))
                check(by_id(found), sorted(ROWS[:2]))
        try:
            connection.execute(insert, ROWS[0])
            raise AssertionError("a duplicate was accepted")
        except psycopg.errors.UniqueViolation:
            pass
        connection.execute("CREATE TABLE documents (id int PRIMARY KEY, d jsonb, source json)")
        values = [(n, Jsonb(d), Json(d)) for n, d in enumerate(DOCUMENTS)]
        with connection.cursor() as cursor:
            cursor.executemany("INSERT INTO documents VALUES (%s, %s, %s)", values)
        for binary in (False, True):
            found = connection.execute("SELECT * FROM documents ORDER BY id", binary=binary).fetchall()
            check(found, [(n, d, d) for n, d in enumerate(DOCUMENTS)])
        found = connection.execute("SELECT id FROM documents WHERE d @> %s", (Jsonb({"a": [1]}),)).fetchall()
        check(found, [(0,)])
        with connection.transaction():
            # With a name, it is a cursor on the server.
            for binary in (False, True):
                with connection.cursor("numbers", binary=binary, scrollable=True) as cursor:
                    cursor.itersize = 30
                    cursor.execute("SELECT n, n * 0.5 AS half FROM generate_series(1, %s) n ORDER BY n", (100,))
                    check(cursor.description[1].name, "half")
                    check([row[0] for row in cursor], list(range(1, 101)))
                    cursor.scroll(-51)
                    check(cursor.fetchone(), (51, decimal.Decimal("25.5")))
        with connection.transaction():
            # A message of the protocol can close a cursor too, and only that one.
            for name in "ab":
                connection.execute(f"DECLARE {name} CURSOR FOR SELECT 1")
            connection.pgconn.close_portal(b"a")
            check([row[0] for row in connection.execute("FETCH b")], [1])
            try:
                with connection.transaction():
                    connection.execute("FETCH a")
                raise AssertionError("the cursor is still open")
            except psycopg.errors.InvalidCursorName:
                pass
        # psycopg prepares the FETCH by itself, and the next cursor with this name has other columns.
        for query, row in (("SELECT 1 AS a", (1,)), ("SELECT 'x' AS b, 2.5 AS c", ("x", decimal.Decimal("2.5")))):
            for binary in (False, True):
                with connection.transaction():
                    connection.execute("DECLARE same CURSOR FOR " + query)
                    found = connection.execute("FETCH 5 FROM same", prepare=True, binary=binary).fetchall()
                    check(found, [row])
        with connection.pipeline():
            answers = [connection.execute("SELECT %s::int + 1", (n,)) for n in range(5)]
        check([a.fetchone()[0] for a in answers], [1, 2, 3, 4, 5])


def as_documented():
    """Makes payments with the example in the documentation, on the tables of the tutorial."""
    pages = pathlib.Path(__file__).parents[2] / "docs/start"

    def examples(page, language):
        return re.findall(f"```{language}\n(.*?)```", (pages / page).read_text(), re.DOTALL)

    names = {}
    exec(examples("connect.md", "python")[0].split("\nwith psycopg.connect")[0], names)
    shop, alice = (uuid.UUID(f"0194d3c0-0000-7000-8000-00000000000{end}") for end in "ab")
    with psycopg.connect(host=HOST, port=PORT, user="test", dbname="test", autocommit=True) as connection:
        for sql in examples("first-ledger.md", "sql")[:2]:
            connection.execute(sql)
        payment = uuid.uuid4()
        # The second one is the same payment again, and Alice has too little left for another one.
        for id, made in [(payment, True), (payment, True), (uuid.uuid4(), False)]:
            check(names["pay"](connection, id, alice, shop, 2000, "books"), made)
        found = connection.execute("SELECT balance FROM accounts ORDER BY balance").fetchall()
        check(found, [(500,), (2000,)])


async def with_asyncpg():
    connection = await asyncpg.connect(host=HOST, port=PORT, user="test", database="test")
    await connection.execute(TABLE.format("b"))
    await connection.executemany("INSERT INTO b VALUES (" + ", ".join(f"${n}" for n in range(1, 15)) + ")", ROWS)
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
    # For arrays of other types, it first asks the system tables of Postgres about them.
    ids = sorted(str(row[0]) for row in ROWS[:2])
    query = "SELECT * FROM b WHERE id = ANY($1::text[]::uuid[])"
    check(by_id(await connection.fetch(query, ids)), sorted(ROWS[:2]))
    query = "SELECT array_agg(id::text ORDER BY id) FROM b WHERE id = ANY($1::text[]::uuid[])"
    check(await connection.fetchval(query, ids), ids)
    ids = sorted(row[0] for row in ROWS[:2])
    query = "SELECT array_agg(id ORDER BY id), array_agg(day ORDER BY id), 'b'::regclass FROM b WHERE id = ANY($1)"
    days = [row[6] for row in sorted(ROWS[:2], key=lambda row: row[0])]
    check(tuple(await connection.fetchrow(query, ids)), (ids, days, "b"))
    # It sends and gets JSON as text, in the binary format too.
    texts = [json.dumps(d) for d in DOCUMENTS]
    query = "SELECT $1::jsonb, $1::jsonb = d, $2::json FROM documents WHERE id = $3"
    for n, text in enumerate(texts):
        first, is_same, last = await connection.fetchrow(query, text, text, n)
        check((json.loads(first), is_same, last), (DOCUMENTS[n], True, text))
    await connection.close()

    # Many connections at once, on one row.
    config = dict(host=HOST, port=PORT, user="test", database="test")
    async with asyncpg.create_pool(**config, min_size=8, max_size=8) as pool:
        change = "UPDATE b SET i = i + 1 WHERE id = $1"
        await asyncio.gather(*(pool.execute(change, ROWS[1][0]) for _ in range(50)))
        check(await pool.fetchval("SELECT i FROM b WHERE id = $1", ROWS[1][0]), 50)


def with_pg8000():
    connection = pg8000.dbapi.connect(user="test", host=HOST, port=PORT, database="test")
    cursor = connection.cursor()
    cursor.execute(TABLE.format("c"))
    connection.commit()
    cursor.executemany("INSERT INTO c VALUES (" + ", ".join(["%s"] * 14) + ")", ROWS)
    connection.rollback()
    cursor.execute("SELECT count(*) FROM c")
    check(cursor.fetchone()[0], 0)
    cursor.executemany("INSERT INTO c VALUES (" + ", ".join(["%s"] * 14) + ")", ROWS)
    connection.commit()
    cursor.execute("SELECT * FROM c")
    check(by_id(cursor.fetchall()), sorted(ROWS))
    cursor.execute("SELECT %s::int[], array_agg(s ORDER BY s) FROM c", ([1, 2],))
    check(cursor.fetchone(), [[1, 2], sorted((r[4] for r in ROWS), key=lambda s: (s is None, s))])
    cursor.execute("SELECT d, source, %s::jsonb FROM documents ORDER BY id", (json.dumps(DOCUMENTS),))
    check(list(map(list, cursor.fetchall())), [[d, d, DOCUMENTS] for d in DOCUMENTS])
    connection.close()


with_psycopg()
as_documented()
print("psycopg works")
asyncio.run(with_asyncpg())
print("asyncpg works")
with_pg8000()
print("pg8000 works")
