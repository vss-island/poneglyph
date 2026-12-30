from django.db import migrations, models


class Migration(migrations.Migration):
    # Constraints for rows that are there already can't be added in a transaction.
    atomic = False
    dependencies = [("shop", "0003_change")]
    operations = [
        migrations.RenameModel("Writer", "Author"),
        migrations.AddConstraint(
            "Book",
            models.UniqueConstraint(fields=["author", "title"], name="one_title"),
        ),
        migrations.AddConstraint(
            "Book",
            models.CheckConstraint(condition=models.Q(price__gte=0), name="price_is_real"),
        ),
    ]
