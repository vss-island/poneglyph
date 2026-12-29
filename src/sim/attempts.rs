//! An attempt of a transaction that ended, or that its coordinator has forgotten, must not be mistaken for
//! another one.

use super::*;

/// A late question about an aborted attempt must not be answered with a later attempt's success.
#[test]
fn a_question_about_an_old_attempt_gets_its_own_answer() {
    let mut c = Cluster::new(1, 2);
    // Fails as long as the balance is another one.
    let account = (1, 0);
    let (at, balance) = lock(&c.known)[&account];
    let change = |expected| Write::ChangeRow {
        key: balance_key(account),
        expected: Some(expected),
        value: Some(balance.store(account)),
    };
    c.submit(all_of([insert(0, 1, 10), change(at + 1)]));
    c.drain();
    assert_eq!(c.rejected, 1);
    c.submit(all_of([insert(0, 1, 10), change(at)]));
    c.drain();
    c.check_settled();
    assert_eq!(c.acknowledged.len(), 1);

    for (hold, posted) in [(1, false), (2, true)] {
        let question = Input::Peer {
            from: ShardId(1),
            at: Time::ZERO,
            message: PeerMessage::Query {
                hold: AttemptNumber::new(hold),
            },
        };
        let outputs = c.shards[0].step([question], Time::ZERO).unwrap();
        let [
            Output::Send {
                message: PeerMessage::Resolve { posted_at, .. },
                ..
            },
        ] = outputs.as_slice()
        else {
            panic!("{outputs:?}");
        };
        assert_eq!(posted_at.is_some(), posted);
    }
}

/// The coordinator's log says nothing about an attempt that it had not decided. After a restart, no
/// other attempt may get its number, because a participant can still hold a part of it.
#[test]
fn a_forgotten_attempt_is_not_mistaken_for_a_later_one() {
    let transaction = |local| all_of([insert(0, local, 1), insert(1, local, 1)]);
    // How many attempts there were before, some of them in an earlier run.
    for before in 0..2 * 8 + 2 {
        let mut c = Cluster::new(before, 2);
        for local in 0..before {
            c.submit(transaction(100 + local));
            c.drain();
            if local == 3 {
                c.start().unwrap();
                c.drain();
            }
        }
        c.submit(transaction(1));
        c.step(0, 1).unwrap();
        c.step(1, 1).unwrap(); // Shard 1 holds its part, and then the vote gets lost.
        assert!(c.shards[1].state().has_holds());
        c.unanswered.clear();
        c.crash();
        c.start().unwrap();
        c.recovered[1] = true; // It asks later.

        c.submit(transaction(2));
        c.drain();
        assert!(c.acknowledged.contains_key(&row_key(0, 2)));
        c.settle();
        c.check_settled();
        let forgotten = c.shards[1].state().row(&row_key(1, 1)).unwrap();
        assert_eq!(forgotten, None);
    }
}

/// Older versions logged the coordinator's hold, and named the attempt after the record's position.
#[test]
fn a_hold_in_the_log_of_an_older_version_is_called_off() {
    let mut c = Cluster::new(1, 2);
    let part = |shard: usize| LoggedWrite::InsertRow {
        key: row_key(shard, 1),
        value: numbers(&[shard as i64, 1, 10]),
    };
    let hold = AttemptNumber::of_record(c.shards[0].position().next_lsn);
    let attempt = Attempt {
        coordinator: ShardId(0),
        number: hold,
    };
    let records = [
        Record::Prepared {
            participants: vec![ShardId(1)],
            writes: vec![part(0)],
        },
        Record::Held {
            attempt,
            prepared_at: Time::new(5_000),
            writes: vec![part(1)],
        },
    ];
    for (i, record) in records.into_iter().enumerate() {
        let end = Some(c.shards[i].position());
        let disk = c.disks[i].clone();
        let mut log = Log::open(disk, &c.identity(i), end, &mut |_, _: &Entry| {}).unwrap();
        let at = 5_000 + i as u64;
        log.append(&[Entry {
            at: Time::new(at),
            record,
        }])
        .unwrap();
    }

    c.start().unwrap();
    assert!(c.shards.iter().all(|shard| shard.state().has_holds()));
    c.drain();
    for (i, shard) in c.shards.iter().enumerate() {
        assert!(!shard.state().has_holds());
        assert_eq!(shard.state().row(&row_key(i, 1)).unwrap(), None);
    }
    // A new attempt has another number.
    c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
    c.drain();
    c.check_settled();
    assert_eq!(c.shards[0].state().committed(hold).unwrap(), None);
    assert_eq!(c.acknowledged.len(), 2);
}

/// A retry can overtake the message that ends the attempt before it. The old hold must not be in its way
/// for good.
#[test]
fn a_retry_replaces_the_hold_of_an_aborted_attempt() {
    let mut c = Cluster::new(1, 2);
    let transaction = all_new([insert(0, 2, 10), insert(1, 2, 10)]);
    c.submit(transaction.clone());
    c.step(0, 1).unwrap();
    c.step(1, 1).unwrap(); // Shard 1 holds its part, and then both shards restart.
    c.unanswered.clear();
    c.start().unwrap();
    assert!(c.shards[1].state().has_holds());

    c.submit(transaction);
    c.step(0, 1).unwrap(); // Shard 0 aborts, and prepares again before shard 1 has asked.
    c.drain();
    c.check_settled();
    assert_eq!((c.acknowledged.len(), c.rejected), (2, 0));
}

/// A shard that asks about an undecided attempt must hear about an abort too.
#[test]
fn a_shard_that_asked_hears_about_an_abort() {
    let mut c = Cluster::new(1, 2);
    c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
    c.step(0, 1).unwrap();
    let hold = 1;
    let question = Input::Peer {
        from: ShardId(1),
        at: Time::ZERO,
        message: PeerMessage::Query {
            hold: AttemptNumber::new(hold),
        },
    };
    assert!(c.shards[0].step([question], Time::ZERO).unwrap().is_empty());
    let outputs = c.shards[0]
        .step([Input::PeerStopped(ShardId(1))], Time::ZERO)
        .unwrap();
    assert!(outputs.iter().any(|o| matches!(
        o,
        Output::Send {
            to: ShardId(1),
            message: PeerMessage::Resolve {
                posted_at: None,
                ..
            },
            ..
        }
    )));
}

/// An attempt that was called off while it waited must not hold anything when its turn comes.
#[test]
fn a_part_that_waits_is_dropped_when_its_attempt_ends() {
    let mut c = Cluster::new(1, 4);
    for coordinator in [0, 3] {
        // Shard 3 has the later clock.
        c.submit(all_of([
            insert(coordinator, 5, 10),
            insert(1, 9, 10),
            insert(2, coordinator as u64, 10),
        ]));
        c.step(coordinator, 1).unwrap();
    }
    c.step(1, 2).unwrap();
    while !c.inboxes[1].is_empty() {
        c.step(1, 2).unwrap(); // Holds the shared key for one, and the other waits.
    }
    assert_eq!(c.shards[1].state().holds().len(), 1);
    c.inboxes[2].clear();
    // Shard 2 stops before it votes, so both are called off, the one that waits first.
    for coordinator in [3, 0] {
        c.inboxes[coordinator].push_back(Input::PeerStopped(ShardId(2)));
        while !c.inboxes[coordinator].is_empty() {
            c.step(coordinator, 1).unwrap();
        }
    }
    while !c.inboxes[1].is_empty() {
        c.step(1, 1).unwrap();
    }
    assert_eq!(c.rejected, 2);
    assert!(!c.shards[1].state().has_holds());
}
