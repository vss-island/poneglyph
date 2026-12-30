"""Runs several migrations of Alembic, first one after another and then all in one transaction, through three drivers.
The argument is the port."""

import sys

import sqlalchemy as sa
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations

PORT = int(sys.argv[1])


def first(op):
    op.create_table(
        "customers",
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("name", sa.Text),
        sa.Column("fax", sa.Text),
    )
    op.create_table(
        "bills",
        sa.Column("id", sa.Integer, sa.Identity(start=5), primary_key=True),
        sa.Column("customer", sa.Integer),
        sa.Column("amount", sa.BigInteger, nullable=False),
    )
    op.create_table("mistakes", sa.Column("id", sa.Integer, primary_key=True, autoincrement=False))


def second(op):
    """Changes tables of the first one, and fills them."""
    customers = sa.table("customers", sa.column("id"), sa.column("name"))
    op.bulk_insert(customers, [{"name": "ann"}, {"name": "bob"}])
    op.add_column("bills", sa.Column("state", sa.String(10), server_default="open", nullable=False))
    op.create_index("ix_bills_customer", "bills", ["customer"])
    op.drop_table("mistakes")


def third(op):
    op.execute("INSERT INTO bills (id, customer, amount) SELECT id, id, id * 100 FROM customers")
    op.execute("UPDATE bills SET state = 'paid' WHERE id = 2")
    op.rename_table("customers", "accounts")


def fourth(op):
    op.drop_column("accounts", "fax")
    op.add_column("accounts", sa.Column("email", sa.Text))
    op.alter_column("bills", "amount", new_column_name="cents")


# A constraint for rows that were there before a transaction can only be added outside of one.
def constraints(op):
    op.alter_column("accounts", "name", nullable=False)
    op.create_foreign_key("bills_customer_fkey", "bills", "accounts", ["customer"], ["id"])
    op.create_check_constraint("bills_cents_check", "bills", "cents > 0")
    op.create_unique_constraint("accounts_name_key", "accounts", ["name"])
    op.create_unique_constraint("accounts_email_key", "accounts", ["email"])


metadata = sa.MetaData()
sa.Table(
    "accounts",
    metadata,
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("name", sa.Text, nullable=False, unique=True),
    sa.Column("email", sa.Text, unique=True),
)
sa.Table(
    "bills",
    metadata,
    sa.Column("id", sa.Integer, sa.Identity(start=5), primary_key=True),
    sa.Column("customer", sa.Integer, sa.ForeignKey("accounts.id"), index=True),
    sa.Column("cents", sa.BigInteger, nullable=False),
    sa.Column("state", sa.String(10), server_default="open", nullable=False),
)


def check(engine):
    with engine.connect() as connection:
        context = MigrationContext.configure(connection, opts={"compare_server_default": True})
        assert compare_metadata(context, metadata) == []
        rows = connection.execute(sa.text("SELECT name, cents, state FROM accounts JOIN bills ON customer = accounts.id ORDER BY 1"))
        assert rows.all() == [("ann", 100, "open"), ("bob", 200, "paid")]
    for sql in [
        "INSERT INTO bills VALUES (3, 1, 0)",
        "INSERT INTO bills VALUES (3, 9, 1)",
        "INSERT INTO accounts VALUES (3, 'ann')",
        "INSERT INTO accounts VALUES (3, NULL)",
    ]:
        try:
            with engine.begin() as connection:
                connection.execute(sa.text(sql))
        except sa.exc.DBAPIError:
            continue
        raise AssertionError(f"{sql} has worked")
    with engine.begin() as connection:
        # The numbers go on after those of the migrations, where they were used.
        account = connection.execute(sa.insert(metadata.tables["accounts"]).values(name="cid"))
        bill = connection.execute(sa.insert(metadata.tables["bills"]).values(customer=1, cents=1))
        assert account.inserted_primary_key.id > 2 and bill.inserted_primary_key.id == 5
        op = Operations(MigrationContext.configure(connection))
        op.drop_table("bills")
        op.drop_table("accounts")


for driver in ["psycopg", "psycopg2", "pg8000"]:
    engine = sa.create_engine(f"postgresql+{driver}://postgres@127.0.0.1:{PORT}/postgres")
    for migrations in [[first], [second], [third], [fourth]]:
        with engine.begin() as connection:
            for migration in migrations:
                migration(Operations(MigrationContext.configure(connection)))
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
        constraints(Operations(MigrationContext.configure(connection)))
    check(engine)
    with engine.begin() as connection:
        for migration in [first, second, third, fourth, constraints]:
            migration(Operations(MigrationContext.configure(connection)))
    check(engine)
    print(driver, "works")
