import datetime

import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    initial = True
    dependencies = []
    operations = [
        migrations.CreateModel(
            name="Writer",
            fields=[
                ("id", models.AutoField(primary_key=True, serialize=False)),
                ("name", models.CharField(max_length=20)),
                ("joined", models.DateTimeField(auto_now_add=True)),
            ],
        ),
        migrations.CreateModel(
            name="Tag",
            fields=[("word", models.SlugField(primary_key=True, serialize=False))],
        ),
        migrations.CreateModel(
            name="Reading",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("weight", models.FloatField(default=0.5)),
                ("at", models.TimeField(db_index=True)),
                ("made", models.DateTimeField(auto_now=True)),
                ("photo", models.BinaryField(null=True)),
                ("details", models.JSONField(default=dict)),
                ("lasted", models.DurationField(default=datetime.timedelta(seconds=60))),
            ],
        ),
        migrations.CreateModel(
            name="Book",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("title", models.CharField(max_length=100)),
                ("cost", models.DecimalField(max_digits=10, decimal_places=2)),
                ("fax", models.TextField(null=True)),
                (
                    "author",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="books",
                        to="shop.writer",
                    ),
                ),
                ("tags", models.ManyToManyField(to="shop.tag")),
            ],
        ),
    ]
