#!/bin/sh
# The tests that take long: clusters of several servers, and the program with psql and the drivers of Python. GitHub doesn't
# run them for a pull request, so run this before you merge one. It needs psql and Python 3.
set -eu
cd "$(dirname "$0")/.."
command -v psql > /dev/null || { echo "psql is missing" >&2; exit 1; }

clients="${CARGO_TARGET_DIR:-target}/clients"
[ -x "$clients/bin/pip" ] || python3 -m venv "$clients"
"$clients/bin/pip" install --quiet --disable-pip-version-check -r tests/end_to_end/requirements.txt
clients="$(cd "$clients" && pwd)"

cargo test --locked --test cluster
PONEGLYPH_TEST_PYTHON="$clients/bin/python" cargo test --locked --test end_to_end -- --ignored
