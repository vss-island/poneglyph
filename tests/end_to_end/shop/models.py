from datetime import timedelta

from django.db import models


class Author(models.Model):
    name = models.CharField(max_length=40, unique=True)
    joined = models.DateTimeField(auto_now_add=True)


class Tag(models.Model):
    word = models.SlugField(primary_key=True)


class Reading(models.Model):
    """Of a scale in the shop, with a field of every type that the others don't have."""

    weight = models.FloatField(default=0.5)
    at = models.TimeField(db_index=True)
    made = models.DateTimeField(auto_now=True)
    photo = models.BinaryField(null=True)
    details = models.JSONField(default=dict)
    lasted = models.DurationField(default=timedelta(minutes=1))


class Book(models.Model):
    author = models.ForeignKey(Author, on_delete=models.CASCADE, related_name="books")
    title = models.CharField(max_length=100, db_index=True)
    price = models.DecimalField(max_digits=10, decimal_places=2)
    is_sold = models.BooleanField(default=False)
    printed = models.DateField(null=True)
    pages = models.PositiveIntegerField(default=1)
    tags = models.ManyToManyField(Tag)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["author", "title"], name="one_title"),
            models.CheckConstraint(condition=models.Q(price__gte=0), name="price_is_real"),
        ]
