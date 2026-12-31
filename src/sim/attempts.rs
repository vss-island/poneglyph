//! An attempt of a transaction that ended, or that its coordinator has forgotten, must not be mistaken for
//! another one.

use super::*;
use crate::state::HasPosted;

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

/// The others can hear of an attempt before the coordinator has logged it. If a crash comes in between, no other attempt may get
/// its number, because a participant can still hold a part of it.
#[test]
fn a_forgotten_attempt_is_not_mistaken_for_a_later_one() {
    let transaction = |local| all_of([insert(0, local, 1), insert(1, local, 1)]);
    let mut held = 0;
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
        let input = c.inboxes[0].pop_front().unwrap();
        let unwritten = c.shards[0].handle_unwritten([input], c.now).unwrap();
        assert!(!unwritten.is_empty());
        let early = c.shards[0].take_early();
        // It says nothing if the number would be free again.
        if !early.is_empty() {
            c.deliver(0, early);
            c.step(1, 1).unwrap(); // Shard 1 holds its part, and then the vote gets lost.
            assert!(c.shards[1].state().has_holds());
            held += 1;
        }
        drop(unwritten);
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
    assert!(held > 10, "{held}");
}

/// Much older versions logged the coordinator's hold too, and named the attempt after the record's position. They logged every
/// decision, so it is called off without one, although all shards hold their parts.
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

/// A retry can come before the coordinator knows what became of the attempt before it.
#[test]
fn a_retry_waits_for_an_attempt_that_a_crash_has_interrupted() {
    let transaction = all_new([insert(0, 2, 10), insert(1, 2, 10)]);
    for is_final in [false, true] {
        let mut c = Cluster::new(1, 2);
        c.submit(transaction.clone());
        c.step(0, 1).unwrap();
        if is_final {
            c.step(1, 1).unwrap(); // Shard 1 holds its part too.
        }
        // Then both shards restart.
        c.unanswered.clear();
        c.start().unwrap();
        c.submit(transaction.clone());
        c.step(0, 1).unwrap(); // Shard 0 has to ask shard 1 first.
        assert!(c.answers.is_empty());
        c.drain();
        c.check_settled();
        let expected = if is_final { (0, 1) } else { (2, 0) };
        assert_eq!((c.acknowledged.len(), c.rejected), expected);
    }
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

/// The number and the time of the first attempt of shard 0, and the message with which it asks shard 1 for its part.
fn first_prepare(c: &mut Cluster) -> (AttemptNumber, Time, Input<Token>) {
    let prepare = c.inboxes[1].pop_front().unwrap();
    let Input::Peer {
        message: PeerMessage::Prepare { hold, .. },
        ..
    } = &prepare
    else {
        panic!("it asks first");
    };
    let hold = *hold;
    let holds = c.shards[0].state().holds();
    let prepared_at = holds.values().next().unwrap().prepared_at;
    (hold, prepared_at, prepare)
}

/// Another copy of the coordinator can lead by now and call the attempt off, while the old leader still waits for this vote and
/// would tell its client that all is well.
#[test]
fn a_part_that_was_refused_is_never_held() {
    for restarts in [false, true] {
        let mut c = Cluster::new(1, 2);
        c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
        c.step(0, 1).unwrap();
        let (hold, prepared_at, late) = first_prepare(&mut c);
        for _ in 0..2 {
            let ask = Input::Peer {
                from: ShardId(0),
                at: prepared_at,
                message: PeerMessage::Ask { hold, prepared_at },
            };
            let outputs = c.shards[1].step([ask], Time::ZERO).unwrap();
            let is_no = |output: &Output<Token>| {
                matches!(
                    output,
                    Output::Send {
                        message: PeerMessage::Answer { held_at: None, .. },
                        ..
                    }
                )
            };
            assert!(outputs.iter().all(is_no) && outputs.len() == 1);
        }
        if restarts {
            c.unanswered.clear();
            c.start().unwrap();
        }
        assert!(c.shards[1].step([late], Time::ZERO).unwrap().is_empty());
        assert!(!c.shards[1].state().has_holds());
    }
}

/// Its client can have the answer before the coordinator has written anything more. Whoever then asks all shards for the time
/// must not get one that is before that of the transaction, whether or not the shards have restarted.
#[test]
fn the_shards_know_the_time_of_what_is_final() {
    for restarts in [false, true] {
        let mut c = Cluster::new(1, 2);
        c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
        c.step(0, 1).unwrap();
        c.step(1, 1).unwrap();
        if restarts {
            c.unanswered.clear();
            c.start().unwrap();
        }
        let latest = c.shards.iter().map(|shard| shard.clock()).max().unwrap();
        c.drain();
        c.check_settled();
        let row = c.shards[1].state().row(&row_key(1, 1)).unwrap();
        assert!(row.unwrap().posted_at <= latest);
    }
}

/// All shards hold their parts, but a client has already heard that the transaction was called off.
#[test]
fn a_transaction_that_was_called_off_is_not_made_after_a_restart() {
    let mut c = Cluster::new(1, 2);
    c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
    c.step(0, 1).unwrap();
    c.step(1, 1).unwrap();
    c.inboxes[0].clear(); // The vote gets lost.
    c.inboxes[0].push_back(Input::PeerStopped(ShardId(1)));
    c.step(0, 1).unwrap();
    assert_eq!(c.rejected, 1);
    c.start().unwrap();
    c.drain();
    c.check_settled();
    for (i, shard) in c.shards.iter().enumerate() {
        let row = shard.state().row(&row_key(i, 1)).unwrap();
        assert_eq!(row, None);
    }
}

/// Without the shard that has stopped, nobody knows whether the client has an answer already. So the rows stay held, but nobody
/// waits for them.
#[test]
fn an_attempt_waits_for_a_shard_that_has_stopped() {
    let mut c = Cluster::new(1, 2);
    c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
    c.step(0, 1).unwrap();
    c.step(1, 1).unwrap();
    c.unanswered.clear();
    c.start().unwrap();
    c.recovered[1] = true;
    c.step(0, 1).unwrap(); // It asks shard 1, which has stopped again.
    c.inboxes[1].clear();
    c.submit(all_of([insert(0, 1, 20)]));
    c.step(0, 1).unwrap();
    assert!(c.answers.is_empty());
    c.inboxes[0].push_back(Input::PeerStopped(ShardId(1)));
    c.step(0, 1).unwrap();
    c.submit(all_of([insert(0, 1, 20)]));
    c.step(0, 1).unwrap();
    for token in [1, 2] {
        let answer = c.answers.get(&token);
        assert_eq!(answer, Some(&Err(Reject::ShardUnavailable(ShardId(1)))));
    }
    assert!(c.shards[0].state().has_holds());
    c.inboxes[0].push_back(Input::PeerStarted(ShardId(1)));
    c.drain();
    c.check_settled();
    let row = c.shards[0].state().row(&row_key(0, 1)).unwrap();
    assert!(row.is_some());
}

/// The same for a third shard, which only knows the coordinator. It would wait for as long as the other one is away.
#[test]
fn others_hear_that_an_attempt_waits_for_a_shard_that_has_stopped() {
    let mut c = Cluster::new(1, 3);
    c.submit(all_of([
        insert(0, 1, 10),
        insert(1, 1, 10),
        insert(2, 1, 10),
    ]));
    for shard in 0..3 {
        c.step(shard, 1).unwrap();
    }
    c.unanswered.clear();
    c.start().unwrap();
    c.recovered[1] = true;
    c.inboxes[0].push_back(Input::PeerStopped(ShardId(1)));
    c.submit(all_of([insert(2, 1, 20)]));
    let has_answer = Arc::new(AtomicBool::new(false));
    let answered = has_answer.clone();
    c.inboxes[2].push_back(Input::Read {
        scope: Scope::Row(row_key(2, 1)),
        run: Box::new(move |state, _| {
            assert_eq!(state.err(), Some(ShardId(1)));
            answered.store(true, Ordering::Relaxed);
            None
        }),
    });
    // Its question can come before the news that the shard has stopped, but it asks again.
    for _ in 0..3 {
        c.remind(2).unwrap();
        c.step(2, 64).unwrap();
        c.step(0, 64).unwrap();
        c.step(2, 64).unwrap();
        c.inboxes[1].clear();
    }
    let unavailable = Err(Reject::ShardUnavailable(ShardId(1)));
    assert_eq!(c.answers.get(&1), Some(&unavailable));
    assert_eq!(c.shards[2].waiting_reads(), 0);
    assert!(has_answer.load(Ordering::Relaxed));
    assert!(c.shards[2].state().has_holds());
    c.inboxes[0].push_back(Input::PeerStarted(ShardId(1)));
    c.drain();
    c.check_settled();
    let row = c.shards[2].state().row(&row_key(2, 1)).unwrap();
    assert!(row.is_some());
}

/// A shard forgets old attempts, but can remember them again after a crash, if what it posted last is lost. So it has to log that
/// it refuses such an attempt too.
#[test]
fn an_attempt_from_long_ago_is_refused_for_good() {
    let mut c = Cluster::new(1, 2);
    c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
    c.step(0, 1).unwrap();
    let (hold, prepared_at, _) = first_prepare(&mut c);
    c.inboxes[1].clear();
    for local in 2..10 {
        c.submit(all_of([insert(0, local, 10), insert(1, local, 10)]));
        c.step(0, 1).unwrap();
        while !c.inboxes[1].is_empty() {
            c.step(1, 1).unwrap();
            c.step(0, 1).unwrap();
        }
    }
    let attempt = Attempt {
        coordinator: ShardId(0),
        number: hold,
    };
    let known = c.shards[1].state().has_posted(attempt, prepared_at);
    assert_eq!(known, HasPosted::Unknown);
    let ask = Input::Peer {
        from: ShardId(0),
        at: prepared_at,
        message: PeerMessage::Ask { hold, prepared_at },
    };
    c.shards[1].step([ask], Time::ZERO).unwrap();
    let known = c.shards[1].state().has_posted(attempt, prepared_at);
    assert_eq!(known, HasPosted::Yes);
}

/// A backup waits like this before it asks where the logs end. If the coordinator could call the attempt off after that, the
/// copies would only have the holds, and the new database would make it.
#[test]
fn a_backup_waits_for_what_the_coordinator_holds() {
    let mut c = Cluster::new(1, 2);
    c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
    c.step(0, 1).unwrap();
    c.step(1, 1).unwrap();
    let as_of = c.shards.iter().map(|shard| shard.clock()).max().unwrap();
    let vote = std::mem::take(&mut c.inboxes[0]);
    c.inboxes[0].push_back(Input::Read {
        scope: Scope::Snapshot(as_of),
        run: Box::new(|_, _| None),
    });
    c.step(0, 1).unwrap();
    assert_eq!(c.shards[0].waiting_reads(), 1);
    drop(vote); // It gets lost.
    c.inboxes[0].push_back(Input::PeerStopped(ShardId(1)));
    c.step(0, 1).unwrap();
    assert_eq!((c.shards[0].waiting_reads(), c.rejected), (0, 1));
    for shard in c.restored(as_of) {
        assert!(rows_of(shard.state(), ROWS).is_empty());
    }
}
