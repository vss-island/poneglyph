#!/bin/sh
# Starts the Postgres 16 that GitHub's machines have, for the tests that compare with it.
set -eu
bin=/usr/lib/postgresql/16/bin
data="$RUNNER_TEMP/postgres"
"$bin/initdb" -D "$data" -U postgres -A trust -E UTF8 --locale=C.UTF-8 > /dev/null
"$bin/pg_ctl" -D "$data" -w -l "$RUNNER_TEMP/postgres.log" \
    -o "-p 5433 -c listen_addresses=127.0.0.1 -c fsync=off -k $RUNNER_TEMP" start
echo "PONEGLYPH_TEST_POSTGRES=host=127.0.0.1 port=5433 user=postgres" >> "$GITHUB_ENV"
