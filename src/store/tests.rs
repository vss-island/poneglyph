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

/// For [`key`]. The number is the beginning.
const FILTERED: Filtered = Filtered {
    one: |key| Some(key),
    beginning: |key| key.get(..4),
};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn open(directory: &MemDirectory, limit: usize) -> Result<Store, StorageError> {
    // Room for two or three blocks, so that they come and go all the time.
    let cache = Box::leak(Box::new(Cache::new(20_000)));
    open_with(directory, limit, cache)
}

fn open_with(
    directory: &MemDirectory,
    limit: usize,
    cache: &'static Cache,
) -> Result<Store, StorageError> {
    let directory = Box::new(directory.clone());
    Store::open_with(directory, IDENTITY, limit, FILTERED, cache).map(|(store, _)| store)
}

#[test]
fn blocks_that_are_used_stay_in_memory() {
    let cache: &'static Cache = Box::leak(Box::new(Cache::new(100_000)));
    let directory = MemDirectory::default();
    let mut store = open_with(&directory, 1 << 20, cache).unwrap();
    for n in 0..3_000 {
        store.put(&key(n), &[2; 200]);
    }
    store.freeze(checkpoint(1), Vec::new()).unwrap();
    while store.has_work() {
        store.step().unwrap();
    }
    assert_eq!(cache.used(), 0);
    let is_kept = |n| store.runs.iter().any(|r| r.run.keeps(&key(n)));
    let read = |n| assert_eq!(store.get(&key(n)).unwrap(), Some(vec![2; 200]));
    assert!(!is_kept(5));
    read(5);
    assert!(is_kept(5));
    // Everything doesn't fit, but what is used in between stays.
    for n in 0..3_000 {
        read(n);
        read(5);
        assert!(cache.used() <= 100_000 && is_kept(5));
    }
    assert!(cache.used() > 80_000 && is_kept(2_999) && !is_kept(1_000));
    drop(store);
    assert_eq!(cache.used(), 0);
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
        let found = read(store, Keys::with_prefix(&key[..4]));
        assert_eq!(found.get(&key), model.get(&key));
        assert_eq!(found.len(), usize::from(model.contains_key(&key)));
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

    // Nearly one after another, with a pause, and then in no order.
    let pattern = (0..400).chain([400, 402, 404, 409, 410, 411, 411]);
    let pattern = pattern.chain((420..3_005).step_by(97)).chain(1_000..1_030);
    for direction in [Direction::Ascending, Direction::Descending] {
        let keys = Keys {
            start: Vec::new(),
            end: vec![u8::MAX],
        };
        let mut near = Near::new(store, keys, direction);
        for n in pattern.clone() {
            let key = match direction {
                Direction::Ascending => key(n),
                Direction::Descending => key(3_005 - n),
            };
            let found = near.look(&key, <[u8]>::to_vec).unwrap();
            assert_eq!(found.as_ref(), model.get(&key), "{n} {direction:?}");
        }

        // The same with ranges. Some of them aren't read to their end.
        let mut near = NearRanges::new(store, vec![u8::MAX], direction);
        let ranges = pattern.clone().map(|n| (n, n + n % 4));
        let ranges: Vec<_> = ranges.chain([(2_900, 2_990), (2_995, 9_000)]).collect();
        for (i, (from, to)) in ranges.iter().enumerate() {
            let keys = Keys {
                start: key(*from),
                end: key(*to),
            };
            if keys.start > keys.end {
                continue;
            }
            let mut want: Vec<_> = model.range(keys.start.clone()..keys.end.clone()).collect();
            if direction == Direction::Descending {
                want.reverse();
            }
            want.truncate(if i % 7 == 3 { 1 } else { usize::MAX });
            near.go_to(keys, i + 1 == ranges.len()).unwrap();
            let mut found = Vec::new();
            while found.len() < want.len() || i % 7 != 3 {
                if !near.next().unwrap() {
                    break;
                }
                let value = near.value().map(<[u8]>::to_vec);
                found.extend(value.map(|value| (near.key().to_vec(), value)));
            }
            let want = want.into_iter().map(|(k, v)| (k.clone(), v.clone()));
            assert!(found.into_iter().eq(want), "{from} to {to} {direction:?}");
        }
    }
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
            store.freeze(checkpoint(round as u64), Vec::new())?;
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
            store.freeze(checkpoint(round), Vec::new()).unwrap();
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
    store.freeze(checkpoint(777), Vec::new()).unwrap();
    while store.has_work() {
        store.step().unwrap();
    }
    check(&store, &model);
    assert!(store.runs.is_sorted_by(|a, b| a.level >= b.level));

    let copy = Box::new(directory.clone());
    let (reopened, found) = Store::open(copy, IDENTITY, 20_000, FILTERED).unwrap();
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
        store.freeze(checkpoint(round), Vec::new()).unwrap();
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
            store.freeze(checkpoint(rounds), Vec::new()).unwrap();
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

/// Runs of older versions have filters that know nothing of beginnings.
#[test]
fn a_range_with_one_beginning_reads_only_runs_that_can_have_it() {
    let directory = MemDirectory::default();
    let mut store = open(&directory, 1 << 20).unwrap();
    let mut model = Model::new();
    for round in 0..3 {
        for n in (round..3_000).step_by(3) {
            store.put(&key(n), &[round as u8; 20]);
            model.insert(key(n), vec![round as u8; 20]);
        }
        store.freeze(checkpoint(1), Vec::new()).unwrap();
        store.step_flush().unwrap();
    }
    let origins = |store: &Store, keys: &Keys| store.origins(store.filtered.shared(keys)).count();
    let read_runs = |store: &Store| -> usize {
        let keys = (0..3_000).map(|n| Keys::with_prefix(&key(n)[..4]));
        keys.map(|keys| origins(store, &keys) - 1).sum()
    };
    assert_eq!(store.runs.len(), 3);
    let runs = read_runs(&store);
    // More are wrong than usual, because here the filters have both the beginnings and the whole keys.
    assert!((3_000..3_600).contains(&runs), "{runs} runs");
    check(&store, &model);
    let start = key(5)[..4].to_vec();
    let ends = [
        ([&start[..], &[9]].concat(), true),
        (key(6)[..4].to_vec(), true),
        (key(6), false),
    ];
    for (end, has_one) in ends {
        let start = start.clone();
        assert_eq!(origins(&store, &Keys { start, end }) < 4, has_one);
    }
    let keys = Keys {
        start: start[..3].to_vec(),
        end: start.clone(),
    };
    assert_eq!(origins(&store, &keys), 4);

    drop(store);
    let run = run::file_name(1);
    let mut bytes = directory.contents()[&run].clone();
    run::remove_beginnings(&mut bytes, IDENTITY, 1);
    let files = directory.contents().into_iter();
    let files = files.map(|(name, old)| {
        if name == run {
            (name, bytes.clone())
        } else {
            (name, old)
        }
    });
    let directory = MemDirectory::with_contents(files.collect());
    let mut store = open(&directory, 1 << 20).unwrap();
    assert!((5_000..5_600).contains(&read_runs(&store)));
    check(&store, &model);
    // Once it is written again, its filter knows them.
    store.put(&key(1), &[1; 20]);
    model.insert(key(1), vec![1; 20]);
    store.freeze(checkpoint(2), Vec::new()).unwrap();
    while store.has_work() {
        store.step().unwrap();
    }
    assert_eq!(store.runs.len(), 1);
    assert!(store.runs[0].run.has_beginnings);
    check(&store, &model);
}

/// A change to any byte must be noticed when the store is opened or when the byte is needed.
#[test]
fn damage_is_noticed() {
    let directory = MemDirectory::default();
    let mut store = open(&directory, 1 << 20).unwrap();
    for n in 0..300 {
        store.put(&key(n), &[3; 50]);
    }
    store.freeze(checkpoint(9), Vec::new()).unwrap();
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
    store.freeze(checkpoint(9), Vec::new()).unwrap();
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

#[test]
fn a_prefix_covers_its_keys_and_no_others() {
    for (prefix, end) in [
        (&[1, 2][..], &[1, 3][..]),
        (&[1, 255], &[2]),
        (&[0], &[1]),
        (&[254, 255, 255], &[255]),
    ] {
        let keys = Keys::with_prefix(prefix);
        assert_eq!((&*keys.start, &*keys.end), (prefix, end));
        let longer = [prefix, &[255; 9]].concat();
        assert!(*longer < *keys.end);
    }
}

/// Short keys are kept in another form than long ones, and must sort and compare the same.
#[test]
fn a_memtable_keeps_keys_of_any_length_in_order() {
    let mut table = memtable::Memtable::default();
    let mut model = Model::new();
    let mut rng = 3;
    for len in [0, 1, 29, 30, 31, 32, 100] {
        for byte in [0, 7, 255] {
            let key = vec![byte; len];
            let value = vec![len as u8; random(&mut rng) % 9];
            let is_new = model.insert(key.clone(), value.clone()).is_none();
            assert_eq!(table.put(&key, Some(&value)), !is_new);
        }
    }
    assert_eq!(table.len(), model.len());
    let all = (std::ops::Bound::Unbounded, std::ops::Bound::Unbounded);
    let found = table.range(all).map(|(key, slot)| {
        let value = table.value(*slot).unwrap();
        (key.bytes().to_vec(), value.to_vec())
    });
    assert!(found.eq(model.clone()));

    // A deleted key is still there, to hide older values.
    let size = table.size();
    assert!(table.put(&[7; 30], None) && !table.put(&[7; 30], None));
    assert_eq!(table.get(&[7; 30]), Some(None));
    assert_eq!(table.get(&[8; 30]), None);
    assert!(!table.put(&[7; 30], Some(&[])));
    assert_eq!(table.get(&[7; 30]), Some(Some(&[][..])));
    assert_eq!(table.len(), model.len());
    assert!(table.size() > size, "the space of old values counts");
}

#[test]
fn a_manifest_can_be_read_back_but_not_a_part_of_it() {
    use manifest::{Loaded, Manifest, NAME, RunEntry};
    let run = |number| RunEntry {
        number,
        level: number as u8,
        len: number * 1_000,
    };
    let names = [NAME.to_string()];
    for runs in [Vec::new(), vec![run(3), run(7)]] {
        let saved = Manifest {
            checkpoint: checkpoint(14),
            runs,
        };
        let directory = MemDirectory::default();
        saved.save(&directory, &IDENTITY).unwrap();
        let load = |directory: &MemDirectory, identity: &LogIdentity| match Manifest::load(
            directory, identity, &names,
        ) {
            Ok(Loaded::Found(manifest)) => Ok(manifest),
            Ok(Loaded::Unusable) => Err("unusable".to_string()),
            Err(e) => Err(e.to_string()),
        };
        assert_eq!(load(&directory, &IDENTITY), Ok(saved));
        let files = directory.contents();
        assert_eq!(files.keys().collect::<Vec<_>>(), [NAME]);
        for shard in [0, 2] {
            let shard = ShardId(shard);
            let error = load(&directory, &LogIdentity { shard, ..IDENTITY });
            assert!(error.unwrap_err().contains("another shard"));
        }
        for len in 0..files[NAME].len() {
            let part = [(NAME.to_string(), files[NAME][..len].to_vec())];
            let part = MemDirectory::with_contents(part.into());
            let error = load(&part, &IDENTITY).unwrap_err();
            assert!(error.contains(NAME), "{len} bytes: {error}");
        }
        let nothing = Manifest::load(&directory, &IDENTITY, &[]);
        assert!(matches!(nothing, Ok(Loaded::Unusable)));
    }
}

/// Nobody reads forgotten keys, so it is enough that their space comes back and all others stay.
#[test]
fn forgotten_keys_go_away_and_all_others_stay() {
    let directory = MemDirectory::default();
    let mut store = open(&directory, 20_000).unwrap();
    let mut model = Model::new();
    let gone = |k: &[u8]| (key(600)..key(2_400)).contains(&k.to_vec());
    // More runs than one, and what is forgotten is in all of them.
    for round in 1..=3 {
        for n in (0..3_000).step_by(2).map(|n| n + round % 2) {
            let value = vec![round as u8; 40];
            store.put(&key(n), &value);
            model.insert(key(n), value);
        }
        store.freeze(checkpoint(round as u64), Vec::new()).unwrap();
        while store.has_work() {
            store.step().unwrap();
        }
    }
    let size = |store: &Store| store.runs.iter().map(|r| r.run.len).sum::<u64>();
    let before = size(&store);
    let levels_of = |store: &Store| -> Vec<_> { store.runs.iter().map(|r| r.level).collect() };
    let levels = levels_of(&store);
    let forgotten = || {
        vec![Keys {
            start: key(600),
            end: key(2_400),
        }]
    };
    // Also what is still in memory.
    store.put(&key(1_500), &[9; 5_000]);
    store.freeze(checkpoint(4), forgotten()).unwrap();
    while store.has_work() {
        store.step().unwrap();
    }
    model.retain(|key, _| !gone(key));
    let check_it = |store: &Store| {
        let everything = Keys {
            start: Vec::new(),
            end: vec![255],
        };
        let found = read(store, everything);
        assert!(
            model
                .iter()
                .all(|(key, value)| found.get(key) == Some(value))
        );
        assert!(found.len() == model.len(), "{} are left", found.len());
    };
    check_it(&store);
    assert_eq!(levels_of(&store), levels);
    let after = size(&store);
    assert!(after < before / 2, "{after} of {before} bytes are left");
    drop(store);
    let mut store = open(&directory, 20_000).unwrap();
    store.forget(forgotten());
    assert!(!store.has_work(), "it is done");
    check_it(&store);
}
