//! Cuts the logs of a simulation at some time, like restoring a backup does, and compares what the
//! shards make of that with what the originals say about the time.

use super::*;
use crate::log::LogPosition;
use crate::record::Cut;
use crate::shard::recover_all;

fn is_balance(write: &LoggedWrite) -> bool {
    matches!(write.key(), Key::Row(key) if key.table == BALANCES)
}

impl Cluster {
    /// The records in the log of a shard.
    fn records(&self, shard: usize) -> Vec<Entry> {
        let mut entries = Vec::new();
        let log = MemDisk::with_bytes(self.disks[shard].bytes());
        let mut note = |_, entry: &Entry| entries.push(entry.clone());
        Log::open(log, &self.identity(shard), None, &mut note).unwrap();
        entries
    }

    /// Shards of a new database with what these ones had at a time.
    pub fn restored(&self, until: Time) -> Vec<Shard<MemDisk, Token>> {
        let shards = (0..self.disks.len()).map(|i| {
            let identity = LogIdentity {
                database: 8,
                ..self.identity(i)
            };
            let mut entries = self.records(i);
            let mut cut = Cut::new(until);
            entries.retain(|e| cut.keeps(e));
            let mut disk = MemDisk::default();
            Log::create(&mut disk, &identity).unwrap();
            let mut log = Log::open(disk.clone(), &identity, None, &mut |_, _: &Entry| ()).unwrap();
            log.append(&entries).unwrap();
            let directory = Box::new(MemDirectory::default());
            Shard::open(disk, directory, &identity, self.memory).unwrap()
        });
        let mut shards: Vec<_> = shards.collect();
        // The nodes of a cluster start one after the other. So a coordinator can begin new attempts
        // before another shard asks about an old one, and must not give them the same number.
        for shard in &shards {
            for attempt in shard.state().holds().into_keys() {
                let coordinator = shards[usize::from(attempt.coordinator.0)].state();
                assert!(attempt.number < coordinator.attempts(), "cut at {until}");
            }
        }
        recover_all(&mut shards).unwrap();
        shards
    }

    /// Any time in the history of these shards.
    pub fn any_time(&mut self) -> Time {
        let shard = self.rng.below(self.disks.len() as u64) as usize;
        let records = self.records(shard);
        records[self.rng.below(records.len() as u64) as usize].at
    }

    /// Restores a few times, and compares the rows. Must only be called when nothing is on its
    /// way.
    pub fn check_cuts(&mut self) {
        for _ in 0..3 {
            let at = self.any_time();
            let restored = self.restored(at);
            self.check_wallets(&restored, at);
            for (i, (old, new)) in self.shards.iter().zip(&restored).enumerate() {
                let (old, new) = (old.state(), new.state());
                assert!(!new.has_holds());
                for table in [ROWS, ENTRIES] {
                    let mut before = rows_of(old, table);
                    before.retain(|_, row| row.posted_at <= at);
                    assert_eq!(rows_of(new, table), before, "table {table} at {at}");
                }
                // One record of each shard opens all of its accounts.
                let mut records = self.records(i).into_iter();
                let opened = records.find(|e| e.record.writes().iter().any(is_balance));
                let is_open = opened.is_some_and(|e| e.at <= at);
                let accounts = if is_open { ACCOUNTS_PER_SHARD } else { 0 };
                let balances = balances(new);
                assert_eq!(balances.len() as u64, accounts, "accounts at {at}");
                let totals = totals_at(old, at);
                for (account, (_, balance)) in balances {
                    let total = totals.get(&account).copied().unwrap_or_default();
                    assert_eq!(balance, total, "{account:?} at {at}");
                }
            }
        }
    }

    /// `end` is what a shard has said about the end of its log at some time. All records up to that time
    /// must be before it, even if the shard has restarted since. Only the first record of a new leader may
    /// come later, because it changes nothing.
    pub fn check_end(&self, shard: usize, at: Time, end: LogPosition) {
        assert!(end.offset <= self.disks[shard].bytes().len() as u64);
        for (lsn, entry) in (1..).map(Lsn::new).zip(self.records(shard)) {
            assert!(
                lsn < end.next_lsn || entry.at > at || entry.record == Record::Leader,
                "record {lsn} of shard {shard} came after the end at {at}: {entry:?}"
            );
        }
    }
}
