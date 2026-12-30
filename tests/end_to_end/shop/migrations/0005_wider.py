from django.db import migrations, models


class Migration(migrations.Migration):
    atomic = False
    dependencies = [("shop", "0004_constraints")]
    operations = [
        migrations.AlterField(
            "Author",
            "id",
            models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID"),
        ),
        migrations.AlterField("Author", "name", models.CharField(max_length=40, unique=True)),
        migrations.AlterField("Book", "title", models.CharField(db_index=True, max_length=100)),
    ]
