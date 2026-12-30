# Backups

`BACKUP TO` copies the whole database into a folder of the server, while it is in use:

```sh
psql -h 127.0.0.1 -c "BACKUP TO '/backups/ledger'"
```

It has everything that was confirmed before, on all shards and nodes, and no transaction only in part. The
same statement again brings the backup up to date and copies only what is new. If that fails, the backup from
before is still good. So run it as often as you like, for example every ten minutes with cron:

```text
*/10 * * * * psql -h 127.0.0.1 -c "BACKUP TO '/backups/ledger'" > /dev/null
```

On one machine with 4 CPUs, a backup of 496 MiB took one second.

## Undo a mistake

One backup can be restored to any time before it was made. Say that somebody deleted the wrong rows at 13:31:

1. Bring the backup up to date with `BACKUP TO`, so that it has everything from before the mistake.
2. Restore it to a new folder, without what came after 13:30:

   ```sh
   poneglyph --restore /backups/ledger --until '2026-12-28 13:30:00+00' /var/lib/before-the-mistake
   ```

3. Start it next to the old one, and look whether it is what you want:

   ```sh
   poneglyph --listen 127.0.0.1:6432 /var/lib/before-the-mistake
   ```

4. Copy the lost rows back, or stop the old database and use the new one instead.

This works after a `DROP TABLE` too.

## Restore everything

```sh
poneglyph --restore /backups/ledger /var/lib/new
```

It makes a new database, with as many shards as before. Start it as usual afterwards. **Stop the old database** before clients use the new
one. They are two separate databases from then on.

## Restore to other machines

A backup of one machine can become a database on several, or the other way round. Make a cluster file from the
backup, copy it to every machine, and restore each node there before it starts:

```sh
poneglyph --restore /backups/ledger --new-cluster new.txt --nodes db4:5433,db5:5433
poneglyph --restore /backups/ledger --cluster new.txt --node 1 /var/lib/poneglyph    # on db4
poneglyph --restore /backups/ledger --cluster new.txt --node 2 /var/lib/poneglyph    # on db5
```

Each machine needs the folder of the backup, or a copy.

## Rules for good backups

- **Keep it on another disk or machine.** `BACKUP TO` writes to the machine whose node gets the statement.
  Mount a network drive there, or copy the folder elsewhere when the statement is done.
- **Restore it now and then**, to be sure that it works. That checks every byte, except for what comes
  after the time given with `--until`. Bringing a backup up to date doesn't check what is already in the
  folder, so also begin a new folder from time to time.
- **It isn't encrypted**, and only the server's user can read it. Everybody who can connect can make one,
  because there are no passwords yet.
- **It needs all shards.** If one is away for more than 10 seconds, `BACKUP` fails and you have to run it
  again.
- **It is about as large as the logs**, and isn't compressed. A new one can't replace parts of an old one, so a folder has one backup.

Copies of the shards on other machines don't replace a backup. They protect you from a lost machine, but a wrong `DELETE` happens on
all of them.
