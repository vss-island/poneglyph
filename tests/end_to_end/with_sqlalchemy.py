"""Makes, reads and uses tables with SQLAlchemy, through three drivers. The argument is the port."""

import datetime
import decimal
import sys
import uuid

import sqlalchemy as sa
from sqlalchemy import orm
from sqlalchemy.dialects import postgresql

PORT = int(sys.argv[1])


class Base(orm.DeclarativeBase):
    pass


class Account(Base):
    __tablename__ = "accounts"
    id: orm.Mapped[uuid.UUID] = orm.mapped_column(primary_key=True, default=uuid.uuid4)
    owner: orm.Mapped[str] = orm.mapped_column(sa.String(40), unique=True)
    entries: orm.Mapped[list["Entry"]] = orm.relationship(back_populates="account", order_by="Entry.number")


class Entry(Base):
    __tablename__ = "entries"
    account_id: orm.Mapped[uuid.UUID] = orm.mapped_column(sa.ForeignKey("accounts.id"), primary_key=True)
    number: orm.Mapped[int] = orm.mapped_column(primary_key=True, autoincrement=False)
    amount: orm.Mapped[decimal.Decimal] = orm.mapped_column(sa.Numeric(20, 2))
    at: orm.Mapped[datetime.datetime] = orm.mapped_column(sa.DateTime(timezone=True), server_default=sa.func.now())
    note: orm.Mapped[str | None] = orm.mapped_column(sa.Text)
    account: orm.Mapped[Account] = orm.relationship(back_populates="entries")
    __table_args__ = (
        sa.CheckConstraint("amount <> 0", name="moves_something"),
        sa.Index("entries_at", "at", "number"),
    )


class Note(Base):
    __tablename__ = "notes"
    id: orm.Mapped[int] = orm.mapped_column(primary_key=True)
    code: orm.Mapped[int] = orm.mapped_column(sa.BigInteger, sa.Identity(always=True, start=10, increment=5))
    words: orm.Mapped[str]


class Reading(Base):
    __tablename__ = "readings"
    at: orm.Mapped[datetime.datetime] = orm.mapped_column(primary_key=True)
    weight: orm.Mapped[float]
    small: orm.Mapped[float] = orm.mapped_column(sa.REAL)
    time: orm.Mapped[datetime.time]
    photo: orm.Mapped[bytes]
    lasted: orm.Mapped[datetime.timedelta]
    details: orm.Mapped[dict] = orm.mapped_column(postgresql.JSONB)
    source: orm.Mapped[list] = orm.mapped_column(sa.JSON)


def check(found, expected):
    assert found == expected, f"{found!r} is not {expected!r}"


def inspect(engine):
    """What tools such as Alembic ask."""
    found = sa.inspect(engine)
    check(sorted(found.get_table_names()), ["accounts", "entries", "notes", "readings"])
    check([found.has_table("entries"), found.has_table("nope")], [True, False])
    columns = [(c["name"], str(c["type"]), c["nullable"], c["default"]) for c in found.get_columns("entries")]
    check(
        columns,
        [
            ("account_id", "UUID", False, None),
            ("number", "INTEGER", False, None),
            ("amount", "NUMERIC(20, 2)", False, None),
            ("at", "TIMESTAMP", False, "now()"),
            ("note", "TEXT", True, None),
        ],
    )
    types = [str(c["type"]) for c in found.get_columns("readings")]
    check(types, ["TIMESTAMP", "DOUBLE PRECISION", "REAL", "TIME", "BYTEA", "INTERVAL", "JSONB", "JSON"])
    check(found.get_pk_constraint("entries")["constrained_columns"], ["account_id", "number"])
    [key] = found.get_foreign_keys("entries")
    check([key["constrained_columns"], key["referred_table"], key["referred_columns"]], [["account_id"], "accounts", ["id"]])
    [index] = found.get_indexes("entries")
    check([index["name"], index["column_names"], index["unique"]], ["entries_at", ["at", "number"], False])
    [unique] = found.get_unique_constraints("accounts")
    check(unique["column_names"], ["owner"])
    check([c["name"] for c in found.get_check_constraints("entries")], ["moves_something"])
    [number, code, _] = found.get_columns("notes")
    check([number["default"], number["autoincrement"]], ["nextval('notes_id_seq'::regclass)", True])
    identity = code["identity"]
    check([identity["always"], identity["start"], identity["increment"], identity["cycle"]], [True, 10, 5, False])
    # The tables as objects, which can make the same tables again.
    tables = sa.MetaData()
    tables.reflect(engine)
    check([t.name for t in tables.sorted_tables if t.name in ("accounts", "entries")], ["accounts", "entries"])
    with engine.begin() as connection:
        Base.metadata.drop_all(connection)
    tables.create_all(engine)
    check(len(sa.inspect(engine).get_indexes("entries")), 1)


def use(engine):
    with orm.Session(engine) as session:
        notes = [Note(words=str(n)) for n in range(30)]
        session.add_all(notes)
        session.commit()
        check(sorted(note.id for note in notes), list(range(1, 31)))
        check({note.code - 5 * note.id for note in notes}, {5})
    with orm.Session(engine) as session:
        ann = Account(owner="ann")
        ann.entries = [Entry(number=n, amount=decimal.Decimal(n) + 1, note="x" * n) for n in range(5)]
        session.add_all([ann, Account(owner="bob")])
        session.commit()
        check(ann.entries[4].at.tzinfo is not None, True)
        # Only the inner part is taken back.
        try:
            with session.begin_nested():
                session.add(Account(owner="ann"))
        except sa.exc.IntegrityError:
            pass
        with session.begin_nested():
            session.add(Account(owner="cid"))
        ann.entries[0].amount += 10
        session.commit()
    with orm.Session(engine) as session:
        query = (
            sa.select(Account.owner, sa.func.coalesce(sa.func.sum(Entry.amount), 0))
            .outerjoin(Account.entries)
            .group_by(Account.owner)
            .order_by(Account.owner)
        )
        check([tuple(row) for row in session.execute(query)], [("ann", 25), ("bob", 0), ("cid", 0)])
        query = sa.select(Account).options(orm.selectinload(Account.entries)).order_by(Account.owner)
        check([len(a.entries) for a in session.scalars(query)], [5, 0, 0])
        at = datetime.datetime(2026, 12, 30, 1, 2, 3, 456789)
        values = dict(at=at, weight=0.1, small=1.5, time=at.time(), photo=b"\0\\'\xff", lasted=datetime.timedelta(1, 2))
        values |= dict(details={"unit": "kg", "steps": [1, 2.5, None], "by": {"name": "ann"}}, source=[1, {"é": "\n"}])
        session.add(Reading(**values))
        session.commit()
        read = session.scalars(sa.select(Reading).where(Reading.weight == 0.1, Reading.at == at)).one()
        check({name: getattr(read, name) for name in values}, values)
        details = Reading.details
        for condition in [
            details["unit"].astext == "kg",
            details["unit"].as_string() == "kg",
            details[("by", "name")].astext == "ann",
            details["steps"][1].as_float() > 2,
            details["steps"][0].as_integer() == 1,
            details.contains({"steps": [2.5]}),
            details.has_key("by"),
            details.has_any(postgresql.array(["x", "unit"])),
            Reading.source[0].as_integer() == 1,
            sa.func.jsonb_array_length(details["steps"]) == 3,
        ]:
            check(session.scalars(sa.select(Reading.at).where(condition)).all(), [at])
        read.details = read.details | {"unit": "g"}
        session.commit()
        steps = sa.func.jsonb_array_elements(details["steps"]).table_valued("value")
        found = sa.select(details["unit"], sa.func.jsonb_agg(steps.c.value)).select_from(Reading, steps).group_by(sa.text("1"))
        check([tuple(row) for row in session.execute(found)], [("g", [1, 2.5, None])])
        session.execute(sa.update(Reading).values(details=details.concat({"n": 1}).delete_path(["steps"])))
        check(session.scalars(sa.select(details)).all(), [{"unit": "g", "by": {"name": "ann"}, "n": 1}])
        ended = sa.select(Reading.at + Reading.lasted).where(Reading.at > at - datetime.timedelta(days=1))
        check(session.scalars(ended).all(), [at + values["lasted"]])
        rounded = sa.select(sa.cast(Entry.amount / 3, sa.Numeric(10, 1))).order_by(Entry.number)
        check(session.scalars(rounded).all()[:2], [decimal.Decimal("3.7"), decimal.Decimal("0.7")])


for driver in ["psycopg2", "psycopg", "pg8000"]:
    engine = sa.create_engine(f"postgresql+{driver}://test:x@127.0.0.1:{PORT}/test")
    Base.metadata.create_all(engine)
    # They are there already.
    Base.metadata.create_all(engine)
    inspect(engine)
    use(engine)
    Base.metadata.drop_all(engine)
    check(sa.inspect(engine).get_table_names(), [])
    engine.dispose()
    print(f"{driver} works")
