from django.db import migrations


def fill(apps, _):
    writer = apps.get_model("shop", "Writer").objects.create(name="first")
    apps.get_model("shop", "Book").objects.create(author=writer, title="Old", cost="9.50")


class Migration(migrations.Migration):
    dependencies = [("shop", "0001_initial")]
    operations = [migrations.RunPython(fill, migrations.RunPython.noop)]
