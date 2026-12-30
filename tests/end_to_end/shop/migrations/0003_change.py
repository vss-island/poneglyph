from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("shop", "0002_fill")]
    operations = [
        migrations.RenameField("Book", "cost", "price"),
        migrations.RemoveField("Book", "fax"),
        migrations.AddField("Book", "is_sold", models.BooleanField(default=False)),
        migrations.AddField("Book", "printed", models.DateField(null=True)),
        migrations.AddField("Book", "pages", models.PositiveIntegerField(default=1)),
    ]
