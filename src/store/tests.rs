//! The store alone, against a simple map.

use std::collections::BTreeMap;

use super::*;
use crate::log::LogPosition;
use crate::numbers::{Lsn, ShardCount, Time};
use crate::sim::MemDirectory;
use crate::types::ShardId;

const IDENTITY: LogIdentity = LogIdentity {
    database: 5,
    shard: ShardId(1),
    shard_count: ShardCount::new(2).unwrap(),
};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn open(directory: &MemDirectory, limit: usize) -> Result<Store, StorageError> {
    let filter_key: FilterKey = |key| key.get(..4);
    Store::open(Box::new(directory.clone()), IDENTITY, limit, filter_key).map(|(store, _)| store)
}

fn checkpoint(n: u64) -> Checkpoint {
    Checkpoint {
        position: LogPosition {
            offset: n,
            last_frame: 0,
            next_lsn: Lsn::new(n),
            last_crc: 0,
            last_at: Time::new(n),
        },
        extra: vec![1; n as usize % 5],
    }
}

fn random(state: &mut u64) -> usize {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1);
    (*state >> 40) as usize
}

fn read(store: &Store, keys: Keys) -> Model {
    let mut found = Model::new();
    let mut scan = store.scan(keys).unwrap();
    let mut last = Vec::new();
    while scan.next().unwrap() {
        assert!(last.is_empty() || *last < *scan.key());
        last = scan.key().to_vec();
        if let Some(value) = scan.value() {
            found.insert(scan.key().to_vec(), value.to_vec());
        }
    }
    found
}

fn check(store: &Store, model: &Model) {
    for n in (0..3_000).step_by(37) {
        let key = key(n);
        assert_eq!(store.get(&key).unwrap().as_ref(), model.get(&key));
    }
    let (start, end) = (key(700), key(1_900));
    let part = read(
        store,
        Keys {
            start: start.clone(),
            end: end.clone(),
        },
    );
    let want: Model = model
        .range(start..end)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert!(part == want);
}

/// Some keys are too long for the short form in memory.
fn key(n: usize) -> Vec<u8> {
    let mut key = (n as u32).to_be_bytes().to_vec();
    key.resize(4 + n % 9 * 5, 7);
    key
}

/// The process is killed at any point, the next one opens the store, and then the power fails.
#[test]
fn a_store_that_was_opened_after_a_kill_survives_a_power_loss() {
    let fill = |directory: &MemDirectory| -> Result<(), StorageError> {
        let mut store = open(directory, 1_000)?;
        for round in 1..=FANOUT {
            store.put(&key(round), &[1; 50]);
            store.freeze(checkpoint(round as u64))?;
            while store.has_work() {
                store.step()?;
            }
        }
        Ok(())
    };
    for operations in 1.. {
        let mut finished = false;
        for seed in 0..50 {
            let directory = MemDirectory::default();
            directory.fail_after(Some(operations));
            finished = fill(&directory).is_ok();
            directory.fail_after(None);
            drop(open(&directory, 1_000).unwrap());
            directory.lose_power_with(seed);
            if let Err(e) = open(&directory, 1_000) {
                panic!("after {operations} operations, seed {seed}: {e}");
            }
        }
        if finished {
            assert!(operations > 30, "the store did too little");
            return;
        }
    }
}

#[test]
fn replaced_and_deleted_keys_stay_that_way() {
    let directory = MemDirectory::default();
    let mut store = open(&directory, 20_000).unwrap();
    let mut model = Model::new();
    let mut rng = 1;
    let mut most_runs = 0;
    for round in 1..200 {
        for _ in 0..200 {
            let n = random(&mut rng) % 3_000;
            if random(&mut rng).is_multiple_of(4) {
                store.delete(&key(n));
                model.remove(&key(n));
            } else {
                // A few values are larger than a block.
                let len = random(&mut rng) % if n.is_multiple_of(100) { 20_000 } else { 60 };
                let value = vec![round as u8; len];
                store.put(&key(n), &value);
                model.insert(key(n), value);
            }
        }
        if store.is_full() {
            store.freeze(checkpoint(round)).unwrap();
        }
        while store.has_work() && !random(&mut rng).is_multiple_of(5) {
            store.step().unwrap();
        }
        most_runs = most_runs.max(store.runs.len());
        if round % 10 == 0 {
            check(&store, &model);
        }
    }
    assert!(most_runs < 20, "{most_runs} runs");
    store.freeze(checkpoint(777)).unwrap();
    while store.has_work() {
        store.step().unwrap();
    }
    check(&store, &model);
    assert!(store.runs.is_sorted_by(|a, b| a.level >= b.level));

    let filter_key: FilterKey = |key| key.get(..4);
    let copy = Box::new(directory.clone());
    let (reopened, found) = Store::open(copy, IDENTITY, 20_000, filter_key).unwrap();
    assert_eq!(found, Some(checkpoint(777)));
    check(&reopened, &model);
    let files = directory.contents();
    assert_eq!(files.len(), 1 + reopened.runs.len(), "a file was left over");
}

/// Keys that nobody can see any more must not take space forever.
#[test]
fn deleted_and_replaced_entries_leave_the_disk() {
    let directory = MemDirectory::default();
    let mut store = open(&directory, 10_000).unwrap();
    for round in 1..100 {
        for n in 0..200 {
            store.put(&key(n), &[round as u8; 100]);
        }
        for n in 200..400 {
            store.put(&key(n), &[1; 100]);
            store.delete(&key(n));
        }
        store.freeze(checkpoint(round)).unwrap();
        while store.has_work() {
            store.step().unwrap();
        }
    }
    let size: usize = directory.contents().values().map(Vec::len).sum();
    // One copy takes about 25 KB.
    assert!(size < 400_000, "{size} bytes");
}

#[test]
fn a_scan_works_in_both_directions() {
    let directory = MemDirectory::default();
    let mut store = open(&directory, 1 << 20).unwrap();
    let key = |owner: u32, n: u32| [owner.to_be_bytes(), n.to_be_bytes()].concat();
    let mut rounds = 0;
    for n in 0..3_000u32 {
        store.put(&key(n % 3, n), &[0; 40]);
        if n % 100 == 99 && n < 2_900 {
            rounds += 1;
            store.freeze(checkpoint(rounds)).unwrap();
            store.step().unwrap();
        }
    }
    assert!(store.runs.len() > 3);
    for owner in 0..4u32 {
        for direction in [Direction::Ascending, Direction::Descending] {
            let keys = Keys {
                start: key(owner, 500),
                end: key(owner, 2_950),
            };
            let mut scan = store.scan_in(keys, direction).unwrap();
            let mut found = Vec::new();
            while scan.next().unwrap() {
                found.push(scan.key().to_vec());
            }
            let mut want: Vec<_> = (500..2_950).filter(|n| n % 3 == owner).collect();
            if direction == Direction::Descending {
                want.reverse();
            }
            let want: Vec<_> = want.into_iter().map(|n| key(owner, n)).collect();
            assert!(found == want, "{owner} {direction:?}");
        }
    }
}

/// A change to any byte must be noticed when the store is opened or when the byte is needed.
#[test]
fn damage_is_noticed() {
    let directory = MemDirectory::default();
    let mut store = open(&directory, 1 << 20).unwrap();
    for n in 0..300 {
        store.put(&key(n), &[3; 50]);
    }
    store.freeze(checkpoint(9)).unwrap();
    while store.has_work() {
        store.step().unwrap();
    }
    let files = directory.contents();
    let try_read = |files: BTreeMap<String, Vec<u8>>| -> Result<(), StorageError> {
        let store = open(&MemDirectory::with_contents(files), 1 << 20)?;
        let mut scan = store.scan(Keys {
            start: Vec::new(),
            end: vec![u8::MAX],
        })?;
        while scan.next()? {}
        Ok(())
    };
    try_read(files.clone()).unwrap();
    for (name, bytes) in &files {
        for at in (0..bytes.len()).step_by(if bytes.len() > 1_000 { 13 } else { 1 }) {
            let mut damaged = files.clone();
            damaged.get_mut(name).unwrap()[at] ^= 0x10;
            let result = try_read(damaged);
            assert!(
                matches!(result, Err(StorageError::CorruptStore { .. })),
                "byte {at} of {name}"
            );
        }
        let mut without = files.clone();
        without.remove(name);
        let result = try_read(without);
        // Without a manifest there is no store, and it is made again from the log.
        assert_eq!(result.is_ok(), name == manifest::NAME);
    }
}

/// The store of another version is dropped, because the log can bring it back.
#[test]
fn another_version_starts_from_nothing() {
    let directory = MemDirectory::default();
    let mut store = open(&directory, 1 << 20).unwrap();
    store.put(&key(1), &[1]);
    store.freeze(checkpoint(9)).unwrap();
    store.step().unwrap();
    drop(store);
    let mut files = directory.contents();
    let manifest = files.get_mut(manifest::NAME).unwrap();
    manifest[8] += 1;
    let end = manifest.len() - 4;
    let crc = crc32fast::hash(&manifest[..end]);
    manifest[end..].copy_from_slice(&crc.to_le_bytes());
    let directory = MemDirectory::with_contents(files);
    let store = open(&directory, 1 << 20).unwrap();
    assert!(store.checkpoint.is_none() && store.get(&key(1)).unwrap().is_none());
    assert!(directory.contents().is_empty());
}
