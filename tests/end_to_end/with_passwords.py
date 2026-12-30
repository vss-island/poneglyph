"""Signs in with passwords and TLS through three drivers and psql. The arguments are the port of a new server that
listens on all addresses, and its certificate."""

import asyncio
import os
import socket
import ssl
import subprocess
import sys

import asyncpg
import pg8000.dbapi
import psycopg

PORT, CERTIFICATE = int(sys.argv[1]), sys.argv[2]
PASSWORD = "it's a pässword ☃"
WHO = "SELECT current_user"
TLS = ssl.create_default_context(cafile=CERTIFICATE)


def own_address():
    """An address of this machine that others could use. Nothing is sent."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        probe.connect(("192.0.2.1", 9))
        return probe.getsockname()[0]


def refused(connect, words):
    try:
        connect()
    except Exception as e:
        assert words in str(e), e
    else:
        raise AssertionError(f"got in, instead of: {words}")


def with_psycopg(host, user="ann", password=PASSWORD, **more):
    config = dict(host=host, port=PORT, user=user, password=password, dbname="x", connect_timeout=20)
    with psycopg.connect(**config, **more) as connection:
        return connection.execute(WHO).fetchone()[0]


def with_asyncpg(host, user="ann", password=PASSWORD, tls=TLS):
    async def run():
        connection = await asyncpg.connect(
            host=host, port=PORT, user=user, password=password, database="x", ssl=tls
        )
        try:
            return await connection.fetchval(WHO)
        finally:
            await connection.close()

    return asyncio.run(run())


def with_pg8000(host, user="ann", password=PASSWORD, tls=TLS):
    connection = pg8000.dbapi.connect(
        host=host, port=PORT, user=user, password=password, database="x", ssl_context=tls
    )
    try:
        cursor = connection.cursor()
        cursor.execute(WHO)
        return cursor.fetchone()[0]
    finally:
        connection.close()


def psql(sql, **env):
    command = ["psql", "-X", "-qAt", "-h", "localhost", "-p", str(PORT), "-U", "ann", "-c", sql, "x"]
    env = {**os.environ, "PGPASSWORD": PASSWORD, "PGSSLROOTCERT": CERTIFICATE, **env}
    done = subprocess.run(command, env=env, capture_output=True, text=True, timeout=60)
    return done.stdout.strip() or done.stderr.strip()


ADDRESS = own_address()
assert not ADDRESS.startswith("127."), ADDRESS

# Until there is a password, only clients on this machine get in, and all of them.
assert with_psycopg("127.0.0.1", password="x") == "poneglyph"
for sslmode in ["disable", "require"]:
    words = "without a password" if sslmode == "require" else "must be encrypted"
    refused(lambda: with_psycopg(ADDRESS, sslmode=sslmode), words)
with psycopg.connect(host="127.0.0.1", port=PORT, user="x", dbname="x", autocommit=True) as connection:
    quoted = PASSWORD.replace("'", "''")
    connection.execute(f"CREATE USER ann PASSWORD '{quoted}'")

WRONG = 'password authentication failed for user "ann"'
strict = dict(sslmode="verify-full", sslrootcert=CERTIFICATE)
for binding in ["require", "prefer", "disable"]:
    assert with_psycopg("localhost", channel_binding=binding, **strict) == "ann"
assert with_psycopg("localhost", sslmode="disable") == "ann"
assert with_psycopg(ADDRESS, sslmode="require", channel_binding="require") == "ann"
refused(lambda: with_psycopg(ADDRESS, sslmode="disable"), "must be encrypted")
refused(lambda: with_psycopg(ADDRESS, sslmode="require", password="x"), WRONG)
refused(lambda: with_psycopg("localhost", sslmode="disable", password="x"), WRONG)
print("psycopg works")

assert with_asyncpg("localhost") == "ann"
assert with_asyncpg("localhost", tls=False) == "ann"
refused(lambda: with_asyncpg("localhost", password="x"), WRONG)
print("asyncpg works")

assert with_pg8000("localhost") == "ann"
assert with_pg8000("localhost", tls=None) == "ann"
refused(lambda: with_pg8000("localhost", password="x"), WRONG)
print("pg8000 works")

assert psql(WHO, PGSSLMODE="verify-full", PGCHANNELBINDING="require") == "ann"
assert "TLSv1" in psql("\\conninfo")
assert psql(WHO, PGSSLMODE="require", PGSSLMAXPROTOCOLVERSION="TLSv1.2") == "ann"
assert WRONG in psql(WHO, PGPASSWORD="x")
assert "ann|" in psql("\\du")
print("psql works")
