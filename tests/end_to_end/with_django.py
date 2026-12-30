"""Runs the migrations of Django's own apps and of `shop`, and then uses the models and the admin pages.
The argument is the port."""

import io
import sys
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal

import django
from django.conf import settings

settings.configure(
    ALLOWED_HOSTS=["*"],
    DATABASES={
        "default": {
            "ENGINE": "django.db.backends.postgresql",
            "HOST": "127.0.0.1",
            "PORT": sys.argv[1],
            "USER": "postgres",
            "PASSWORD": "x",
            "NAME": sys.argv[2] if len(sys.argv) > 2 else "poneglyph",
        }
    },
    DEFAULT_AUTO_FIELD="django.db.models.BigAutoField",
    INSTALLED_APPS=[
        "django.contrib.admin",
        "django.contrib.auth",
        "django.contrib.contenttypes",
        "django.contrib.messages",
        "django.contrib.sessions",
        "shop",
    ],
    MIDDLEWARE=[
        "django.contrib.sessions.middleware.SessionMiddleware",
        "django.contrib.auth.middleware.AuthenticationMiddleware",
        "django.contrib.messages.middleware.MessageMiddleware",
    ],
    PASSWORD_HASHERS=["django.contrib.auth.hashers.MD5PasswordHasher"],
    ROOT_URLCONF="with_django",
    SECRET_KEY="x",
    TEMPLATES=[
        {
            "BACKEND": "django.template.backends.django.DjangoTemplates",
            "APP_DIRS": True,
            "OPTIONS": {
                "context_processors": [
                    "django.template.context_processors.request",
                    "django.contrib.auth.context_processors.auth",
                    "django.contrib.messages.context_processors.messages",
                ]
            },
        }
    ],
    TIME_ZONE="America/Chicago",
    USE_TZ=True,
)
sys.modules["with_django"] = sys.modules["__main__"]
django.setup()

from django.contrib import admin
from django.contrib.auth.models import Group, Permission, User
from django.core import serializers
from django.core.management import call_command
from django.db import IntegrityError, connection, models, transaction
from django.db.models import functions
from django.db.models.fields.json import KeyTextTransform
from django.test import Client
from django.urls import path
from django.utils.timezone import localtime
from shop.models import Author, Book, Reading, Tag

admin.site.register([Author, Book, Tag])
urlpatterns = [path("admin/", admin.site.urls)]


def run(*command, **options):
    out = io.StringIO()
    call_command(*command, stdout=out, **options)
    return out.getvalue()


def refused(action):
    try:
        with transaction.atomic():
            action()
    except IntegrityError:
        return True
    return False


def migrate():
    run("migrate")
    assert "No changes detected" in run("makemigrations", check=True, dry_run=True)
    old = Book.objects.get()
    assert (old.title, old.price, old.is_sold, old.author.name) == ("Old", Decimal("9.5"), False, "first")
    assert Permission.objects.count() == 4 * len({m for m in django.apps.apps.get_models()})


def use_models():
    ann = Author.objects.create(name="ann")
    Author.objects.bulk_create([Author(name="bob"), Author(name="cy")])
    bob = Author.objects.get(name="bob")
    assert len({ann.pk, bob.pk, Author.objects.get(name="cy").pk}) == 3
    books = [Book(author=ann, title=f"Book {n}", price=n, pages=n) for n in range(1, 21)]
    Book.objects.bulk_create(books)
    assert len({book.pk for book in books}) == 20
    first = books[0]
    first.tags.add(*[Tag.objects.get_or_create(word=word)[0] for word in ("new", "red", "new")])
    assert sorted(first.tags.values_list("word", flat=True)) == ["new", "red"]
    assert Tag.objects.get_or_create(word="red")[1] is False
    assert Author.objects.update_or_create(name="bob", defaults={"name": "Bob"})[1] is False

    assert refused(lambda: Author.objects.create(name="ann"))
    assert refused(lambda: Book.objects.create(author=ann, title="Book 1", price=1))
    assert refused(lambda: Book.objects.create(author=bob, title="Debt", price=-1))
    assert refused(lambda: Book.objects.create(author_id=12345, title="Nobody's", price=1))

    Book.objects.filter(pages__gt=10).update(price=models.F("price") * 2, is_sold=True)
    rich = Author.objects.annotate(n=models.Count("books"), worth=models.Sum("books__price"))
    assert rich.filter(n__gt=1).values_list("name", "n", "worth").get() == ("ann", 20, 365)
    found = Book.objects.select_related("author").filter(
        models.Q(title__startswith="Book 1") | models.Q(title__icontains="OLD"), author__joined__isnull=False
    )
    assert found.count() == 12
    assert found.order_by("-pages", "title").first().title == "Book 19"
    assert Book.objects.filter(author__in=Author.objects.filter(name="ann")).exists()
    assert Book.objects.aggregate(models.Avg("pages"), models.Max("price"))["price__max"] == 40
    with transaction.atomic():
        locked = Book.objects.select_for_update().get(pk=first.pk)
        locked.title = "Changed"
        locked.save()
    assert Author.objects.prefetch_related("books__tags").get(name="ann").books.count() == 20
    deleted, by_model = ann.delete()
    assert by_model == {"shop.Book_tags": 2, "shop.Book": 20, "shop.Author": 1} and deleted == 23


def use_types():
    photo = bytes(range(256))
    first = Reading.objects.create(at=time(8, 30, 0, 5), photo=photo)
    Reading.objects.create(at=time(17), weight=0.1 + 0.2)
    first.refresh_from_db()
    assert (first.weight, first.at, bytes(first.photo)) == (0.5, time(8, 30, 0, 5), photo)
    late = Reading.objects.get(at__gte=time(12))
    assert (late.weight, late.photo) == (0.30000000000000004, None)
    Reading.objects.update(weight=models.F("weight") * 2)
    found = Reading.objects.aggregate(models.Sum("weight"), models.Avg("weight"), models.Min("at"))
    assert found == {"weight__sum": 1.6, "weight__avg": 0.8, "at__min": time(8, 30, 0, 5)}
    assert Reading.objects.filter(photo=photo, weight__lt=1.5).count() == 1
    late.lasted = timedelta(days=2, microseconds=5)
    late.save()
    assert Reading.objects.get(lasted__gt=timedelta(hours=1)).lasted == late.lasted
    assert Reading.objects.aggregate(models.Sum("lasted"))["lasted__sum"] == late.lasted + timedelta(minutes=1)
    ends = Reading.objects.annotate(end=models.F("made") + models.F("lasted"), start=models.F("made") - timedelta(days=1))
    assert ends.get(pk=late.pk).end - ends.get(pk=late.pk).start == late.lasted + timedelta(days=1)
    late.details = {"unit": "kg", "steps": [1, 2.5, None], "by": {"name": "ann"}, "none": None}
    late.save()
    late.refresh_from_db()
    assert late.details["steps"] == [1, 2.5, None]
    details = [
        {"details__unit": "kg"},
        {"details__by__name": "ann"},
        {"details__by__name__startswith": "a"},
        {"details__unit__icontains": "K"},
        {"details__unit__in": ["g", "kg"]},
        {"details__steps__1": 2.5},
        {"details__steps__1__gt": 2},
        {"details__contains": {"steps": [1]}},
        {"details__has_key": "by"},
        {"details__has_any_keys": ["x", "unit"]},
        {"details__has_keys": ["by", "unit"]},
        {"details__unit__isnull": False},
        {"details__none": None},
        {"details": late.details},
    ]
    for condition in details:
        assert Reading.objects.get(**condition) == late, condition
    assert Reading.objects.get(details={}) == Reading.objects.get(details__unit__isnull=True) == first
    assert Reading.objects.filter(details__contained_by={"x": 1}).get() == first
    assert Reading.objects.exclude(details__unit="kg").count() == 0  # no unit is null
    assert list(Reading.objects.order_by("details__unit").values_list("details__unit", flat=True)) == ["kg", None]
    by_unit = Reading.objects.values(unit=KeyTextTransform("unit", "details")).annotate(count=models.Count("id"))
    assert {row["unit"]: row["count"] for row in by_unit} == {"kg": 1, None: 1}
    made = Reading.objects.annotate(made_of=functions.JSONObject(at="at", more=models.F("details__by")))
    assert made.get(pk=late.pk).made_of == {"at": "17:00:00", "more": {"name": "ann"}}
    first.refresh_from_db()
    age = models.ExpressionWrapper(functions.Now() - models.F("made"), output_field=models.DurationField())
    assert Reading.objects.annotate(age=age).filter(age__lt=timedelta(minutes=5)).count() == 2
    today = localtime(first.made)
    assert Reading.objects.filter(made__year=today.year, made__month=today.month, made__date=today.date()).count() == 2
    by_hour = Reading.objects.annotate(hour=functions.ExtractHour("at"), day=functions.TruncDay("made"))
    midnight = today.replace(hour=0, minute=0, second=0, microsecond=0)
    assert list(by_hour.order_by("at").values_list("hour", "day")) == [(8, midnight), (17, midnight)]
    books = Book.objects.annotate(
        short=functions.Concat(
            functions.Left("title", 2), models.Value("."), functions.Length("title"), output_field=models.TextField()
        ),
        cost=functions.Round("price"),
        most=functions.Greatest("price", models.Value(Decimal(3))),
        third=functions.Substr("title", 2, 2),
        plain=functions.Trim(functions.Lower("title")),
        code=functions.LPad(functions.Right("title", 1), 3, models.Value("0")),
        where=functions.StrIndex("title", models.Value("d")),
    )
    found = books.values_list("short", "cost", "most", "third", "plain", "code", "where")
    assert found.get(title="Old") == ("Ol.3", Decimal(10), Decimal("9.5"), "ld", "old", "00d", 3)


def use_numbers():
    """Rows with numbers of their own, as from `loaddata`, and what Django does so that others don't get the same."""
    text = serializers.serialize("json", [Author(pk=500, name="loaded", joined=datetime(2026, 1, 2, tzinfo=timezone.utc))])
    for row in serializers.deserialize("json", text):
        row.save()
    reset = run("sqlsequencereset", "shop", no_color=True)
    assert "setval" in reset
    with connection.cursor() as cursor:
        for statement in connection.ops.sequence_reset_sql(django.core.management.color.no_style(), [Author]):
            cursor.execute(statement)
        tables = connection.introspection.table_names(cursor)
        assert {"shop_author", "auth_user", "django_migrations"} <= set(tables)
        columns = connection.introspection.get_table_description(cursor, "shop_book")
        assert [c.name for c in columns if c.is_autofield] == ["id"]
        constraints = connection.introspection.get_constraints(cursor, "shop_book")
        assert constraints["one_title"]["unique"] and constraints["price_is_real"]["check"]
        assert constraints["one_title"]["columns"] == ["author_id", "title"]
        of_authors = [c for c in constraints.values() if c["foreign_key"] == ("shop_author", "id")]
        assert [c["columns"] for c in of_authors] == [["author_id"]]
        by_title = [c for c in constraints.values() if c["index"] and c["columns"] == ["title"]]
        assert by_title and all(c["orders"] == ["ASC"] and not c["unique"] for c in by_title)
    assert Author.objects.create(name="next").pk == 501
    assert "class ShopBook(models.Model):" in run("inspectdb", "shop_book")


def use_admin():
    root = User.objects.create_superuser("root", password="secret")
    root.groups.add(Group.objects.create(name="all"))
    client = Client()
    assert client.login(username="root", password="secret")
    form = {"name": "from a form", "_save": "Save"}
    assert client.post("/admin/shop/author/add/", form).status_code == 302
    author = Author.objects.get(name="from a form")
    page = client.get("/admin/shop/author/")
    assert page.status_code == 200 and b"Author object" in page.content
    page = client.get(f"/admin/shop/author/{author.pk}/history/")
    assert page.status_code == 200 and b"Added" in page.content
    assert client.post(f"/admin/shop/author/{author.pk}/delete/", {"post": "yes"}).status_code == 302
    assert not Author.objects.filter(pk=author.pk).exists()


if __name__ == "__main__":
    for step in (migrate, use_models, use_types, use_numbers, use_admin):
        step()
        print(step.__name__.replace("_", " "), "works")
    # The last one can't be undone, because columns only get wider.
    run("migrate", "shop", "0004", fake=True)
    run("migrate", "shop", "zero")
    print("undoing works")
