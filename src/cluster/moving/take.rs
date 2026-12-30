//! The thread that changes what is on this node: it takes shards, and makes and repairs copies.

use super::*;

/// The attempts to repair a copy.
struct Repair {
    last: Instant,
    /// How long to wait after the last one.
    pause: Duration,
    /// See [`Change::Rejoin`].
    after: Option<u64>,
}

impl Files {
    pub(super) fn take_all(&self, to_take: &Receiver<Take>) {
        // Shards that this node must take, because nobody else can run them any more.
        let mut owed: BTreeMap<ShardId, (Arc<Link>, Epoch)> = BTreeMap::new();
        let mut repairs = BTreeMap::new();
        let mut last_look = Instant::now();
        loop {
            // They may have been here and left again before the other node heard of it.
            owed.retain(|shard, (_, epoch)| !self.node.read().is_past(*shard, *epoch));
            if last_look.elapsed() >= RETRY {
                self.look_after_copies(&mut repairs);
                last_look = Instant::now();
            }
            match to_take.recv_timeout(RETRY) {
                Ok(take) => {
                    if let Some((from, epoch)) = take.from {
                        if self.node.read().is_past(take.shard, epoch) {
                            continue; // It has arrived in the meantime.
                        }
                        owed.insert(take.shard, (from, epoch));
                    }
                    let from = owed.get(&take.shard).map(|(from, _)| from.clone());
                    let from = from.or_else(|| self.actors.places().node_of(take.shard));
                    let result = match take.is_copy {
                        true => self.get_copy(take.shard),
                        false => self.take(take.shard, from.as_deref()),
                    };
                    if result.is_ok() {
                        owed.remove(&take.shard);
                    }
                    log_failure(take.shard, &result);
                    if let Some(responder) = take.responder {
                        responder.respond(Response::Move(match result {
                            Ok(()) => MoveResponse::Done,
                            Err(message) => MoveResponse::Failed(message),
                        }));
                    }
                }
                Err(RecvTimeoutError::Timeout) => owed.retain(|shard, (from, _)| {
                    if !from.is_up() {
                        return true; // It says so again when it is back.
                    }
                    let result = self.take(*shard, Some(from));
                    log_failure(*shard, &result);
                    result.is_err()
                }),
                Err(RecvTimeoutError::Disconnected) => return,
            }
        }
    }

    /// Gets a shard from another node, and starts it here. If this fails, it can be tried again.
    fn take(&self, shard: ShardId, from: Option<&Link>) -> Result<(), String> {
        if !self.identity.shard_count.has(shard) {
            return Err(format!("there is no shard {}", shard.0));
        }
        if let Some(holding) = self.node.read().get(shard) {
            if !holding.copies.is_empty() {
                return Err("this node has one of several copies".into());
            }
            return match holding.given {
                None if self.actors.places().runs_here(shard) => Ok(()),
                None => Err("it is on this node, but has failed".into()),
                Some(given) => Err(format!("it is on its way to node {}", given.to)),
            };
        }
        let from = from.ok_or("no node that can be reached has it")?;
        eprintln!("shard {} is coming from node {}", shard.0, from.node);
        // An old actor may still be on its way out.
        self.actors.stop(shard);
        let released = self.actors.places().release_log(shard);
        released.map_err(|e| e.to_string())?;
        let mut problem = String::new();
        // What is wrong with the first copy may have been left over from an earlier attempt.
        for _ in 0..2 {
            match self.copy_and_start(shard, from) {
                Ok(()) => return Ok(()),
                Err(Problem::Other(message)) => return Err(message),
                Err(Problem::WrongCopy(message)) => problem = message,
            }
            // Also after the last attempt, because the next one would trust it.
            self.delete(shard).map_err(|e| e.to_string())?;
        }
        Err(problem)
    }

    /// Makes this node one of those whose copies of a shard count.
    fn get_copy(&self, shard: ShardId) -> Result<(), String> {
        if self.node.read().is_refused {
            return Err("this node must not be used any more".into());
        }
        let places = self.actors.places();
        let own = self.node.read().node;
        let mut last_step = Instant::now();
        let mut least_missing = u64::MAX;
        let mut problem = String::from("no node that can be reached leads it");
        while last_step.elapsed() < PATIENCE {
            if places.is_closed() {
                return Err("the node is stopping".into());
            }
            let is_here = self.node.read().get(shard).is_some();
            let members = places.members(shard).unwrap_or_default().copies;
            if is_here && members.voters.contains(&own) {
                return match places.has_copy(shard) {
                    true => Ok(()),
                    false => Err("the copy on this node has failed".into()),
                };
            }
            let change = match is_here {
                true => Change::Vote(own),
                false => Change::Join(own),
            };
            if let Some(from) = places.node_of(shard)
                && let Some(changed) = ask_to_change(&from, shard, change)
            {
                places.learn_members(shard, changed.members.clone());
                match changed.progress {
                    // Another node knows better than this leader, which may have been replaced.
                    Progress::Done
                        if !is_here && places.members(shard) != Some(changed.members.clone()) =>
                    {
                        problem = "its leader doesn't know the newest state of the copies".into();
                    }
                    Progress::Done if !is_here => {
                        self.start_copy(shard, changed.term, changed.members)?;
                        last_step = Instant::now();
                        continue;
                    }
                    Progress::Done | Progress::Started => {
                        last_step = Instant::now();
                        continue;
                    }
                    Progress::Behind(missing) => {
                        if missing < least_missing {
                            least_missing = missing;
                            last_step = Instant::now();
                        }
                        problem = format!("the copy still misses {missing} frames");
                    }
                    // This can be about a copy that was here before, whose files go soon.
                    Progress::Waits(why) | Progress::Impossible(why) => problem = why,
                }
            }
            std::thread::sleep(PAUSE);
        }
        Err(problem)
    }

    /// Repairs copies that have failed, and goes on with those that don't count yet. Each time, this does at
    /// most one step for each shard.
    fn look_after_copies(&self, repairs: &mut BTreeMap<ShardId, Repair>) {
        let places = self.actors.places();
        if places.is_closed() || self.node.read().is_refused {
            return;
        }
        let mut failed = places.remedies();
        // The others may have been deleted since.
        failed.retain(|(shard, _)| {
            let node = self.node.read();
            node.get(*shard).is_some_and(|h| !h.copies.is_empty())
        });
        // One that has worked for a while may try again soon if it fails once more.
        repairs.retain(|shard, repair| {
            failed.iter().any(|(s, _)| s == shard) || repair.last.elapsed() < 2 * repair.pause
        });
        for (shard, remedy) in failed {
            let now = Instant::now();
            let repair = repairs.entry(shard).or_insert(Repair {
                last: now,
                pause: Duration::ZERO,
                after: None,
            });
            if repair.last.elapsed() < repair.pause {
                continue;
            }
            repair.last = now;
            // It may still be on its way out.
            self.actors.stop_copy(shard);
            let result = match remedy {
                Remedy::Check => {
                    let _guard = lock(&self.copies);
                    if self.node.read().get(shard).is_none() {
                        continue; // It has just been deleted.
                    }
                    self.open_copy(shard, true).map(|()| true)
                }
                Remedy::Rejoin => self.rejoin(shard, &mut repair.after),
            };
            match result {
                // Only the leader has to do something, which doesn't take long.
                Ok(false) => {}
                Ok(true) => {
                    eprintln!("the copy of shard {} on this node runs again", shard.0);
                    repair.after = None;
                    repair.pause = (2 * repair.pause).clamp(RETRY, MAX_REPAIR_PAUSE);
                }
                Err(e) => {
                    eprintln!("can't repair the copy of shard {}: {e}", shard.0);
                    repair.pause = (2 * repair.pause).clamp(RETRY, MAX_REPAIR_PAUSE);
                }
            }
        }

        // An odd number of copies counts, except while one is missing. If this node was to add another one
        // and was interrupted, the operator decides.
        let own = self.node.read().node;
        for (shard, members) in places.all_members() {
            let is_missing = members.copies.voters.len().is_multiple_of(2);
            if is_missing
                && members.copies.joining.contains(&own)
                && places.has_copy(shard)
                && let Some(leader) = places.node_of(shard)
                && let Some(changed) = ask_to_change(&leader, shard, Change::Vote(own))
            {
                places.learn_members(shard, changed.members);
            }
        }
    }

    /// Lets the copy of this node start again without anything. Returns whether it runs. If not, this has to
    /// be called again with the same `after`.
    fn rejoin(&self, shard: ShardId, after: &mut Option<u64>) -> Result<bool, String> {
        let places = self.actors.places();
        let own = self.node.read().node;
        let leader = places.node_of(shard);
        let leader = leader.ok_or("no node that can be reached leads it")?;
        let change = Change::Rejoin {
            node: own,
            after: *after,
        };
        let changed = ask_to_change(&leader, shard, change).ok_or("its leader doesn't answer")?;
        match changed.progress {
            Progress::Done => {
                places.learn_members(shard, changed.members.clone());
                // As in `get_copy`. This node may not even have a copy any more.
                if places.members(shard).as_ref() != Some(&changed.members) {
                    return Err("its leader doesn't know the newest state of the copies".into());
                }
                self.start_copy(shard, changed.term, changed.members)?;
                Ok(true)
            }
            Progress::Started => {
                // Some other node may know better than this leader.
                let known = places.members(shard).map_or(0, |members| members.since);
                after.get_or_insert(known.max(changed.members.since));
                Ok(false)
            }
            Progress::Behind(_) => Ok(false),
            // If it isn't needed any more, it is deleted once this node hears of that.
            Progress::Waits(why) | Progress::Impossible(why) => Err(why),
        }
    }

    /// Makes the files of a copy that a leader has let join, and starts it.
    fn start_copy(&self, shard: ShardId, term: Epoch, members: Members) -> Result<(), String> {
        let _guard = lock(&self.copies);
        let dir = self.node.dir();
        let identity = LogIdentity {
            shard,
            ..self.identity
        };
        eprintln!("this node gets a copy of shard {}", shard.0);
        let copies = members.copies.all().collect();
        let make = || -> Result<(), Error> {
            self.delete(shard)?; // Something may be left of an earlier attempt.
            let vote = VoteFile::join(vote_directory(dir)?, identity, term, members);
            vote.map_err(|e| storage_error(dir, shard, e))?;
            let mut log = File::create(log_path(dir, shard))?;
            Log::create(&mut log, &identity)?;
            sync_dir(dir)?;
            self.change(|node| {
                node.shards.retain(|h| h.shard != shard); // It is there if the copy starts again.
                node.shards.push(Holding {
                    shard,
                    epoch: Epoch::FIRST,
                    given: None,
                    copies,
                });
            })?;
            Ok(())
        };
        make().map_err(|e| e.to_string())?;
        self.open_copy(shard, false)
    }

    /// With `check`, reads all files and repairs what is damaged.
    pub(super) fn open_copy(&self, shard: ShardId, check: bool) -> Result<(), String> {
        let (own, first, count) = {
            let node = self.node.read();
            let first = node.get(shard).map(|h| h.copies.clone());
            (node.node, first.unwrap_or_default(), node.shards.len())
        };
        let memory = self.memory.unwrap_or_else(|| memory_per_shard(count));
        let replica = open_copy(
            self.node.dir(),
            &self.identity,
            shard,
            (own, &first),
            memory,
            check,
        );
        let failure = replica.as_ref().err().map(|e| e.reason.clone());
        let added = self.actors.add_copy(shard, replica);
        added.map_err(|e| e.to_string())?;
        failure.map_or(Ok(()), Err)
    }

    fn copy_and_start(&self, shard: ShardId, from: &Link) -> Result<(), Problem> {
        let mut log = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(log_path(self.node.dir(), shard))?;
        for _ in 0..MAX_ROUNDS {
            let new = copy_log(shard, from, &mut log, None)?;
            // This moves most of it to the store, so that opening the shard is quick later.
            self.open(shard)?;
            if new < SMALL {
                break;
            }
        }
        let (epoch, end) = match ask(from, shard, MoveRequest::Give)? {
            MoveResponse::Given(epoch, end) => (epoch, end),
            other => return Err(unexpected(other)),
        };
        if self.node.read().is_past(shard, epoch) {
            let message = format!("node {} only has an old copy of it", from.node);
            return Err(Problem::Other(message));
        }
        if self.actors.places().is_past(shard, epoch) {
            return Err(self.refuse_old_copy(shard, epoch, from));
        }
        copy_log(shard, from, &mut log, Some(end.len))?;
        let mut opened = self.open(shard)?;
        if LogEnd::from(opened.position()) != end {
            let message = "the copied log is not the same as the original";
            return Err(Problem::WrongCopy(message.into()));
        }
        let set = opened.set_epoch(epoch);
        set.map_err(|e| Problem::Other(e.to_string()))?;
        sync_dir(self.node.dir()).map_err(not_synced)?;
        self.change(|node| {
            node.shards.push(Holding {
                shard,
                epoch,
                given: None,
                copies: Vec::new(),
            });
        })?;
        let mut opened = [opened];
        recover_all(&mut opened).map_err(|(_, e)| Problem::Other(e.to_string()))?;
        let [opened] = opened;
        if !self.actors.add(opened, epoch)? {
            return Err(self.refuse_old_copy(shard, epoch, from));
        }
        eprintln!("shard {} is here now", shard.0);
        Ok(())
    }

    /// `from` has given an old copy to this node, for example from a backup, while a third node has the
    /// shard with the same epoch. This remembers that, so that nobody tries to take the copy again.
    fn refuse_old_copy(&self, shard: ShardId, epoch: Epoch, from: &Link) -> Problem {
        match self.change(|node| node.remove(shard, epoch)) {
            Ok(()) => Problem::Other(format!("node {} only has an old copy of it", from.node)),
            Err(e) => e.into(),
        }
    }

    fn open(&self, shard: ShardId) -> Result<crate::ledger::FileShard, Problem> {
        let count = self.node.read().shards.len() + 1;
        let memory = self.memory.unwrap_or_else(|| memory_per_shard(count));
        let opened = open_shard(self.node.dir(), &self.identity, shard, memory);
        opened.map_err(|e| match e {
            crate::Error::Corrupt { .. } => Problem::WrongCopy(e.to_string()),
            e => Problem::Other(e.to_string()),
        })
    }
}

/// The operating system may have dropped the data, so another sync that succeeds would prove nothing.
fn not_synced(e: io::Error) -> Problem {
    Problem::WrongCopy(format!("can't write the copy to the disk: {e}"))
}

fn log_failure(shard: ShardId, result: &Result<(), String>) {
    if let Err(e) = result {
        eprintln!("can't take shard {}: {e}", shard.0);
    }
}

/// Asks the leader of a shard for a change. `None` if there is no answer, for example because it doesn't
/// lead any more.
fn ask_to_change(leader: &Link, shard: ShardId, change: Change) -> Option<Changed> {
    let (channel, answer) = channel();
    let on_response = move |response| {
        let _ = channel.send(response);
    };
    leader.ask(shard, Request::Change(change), Box::new(on_response));
    match answer.recv_timeout(PATIENCE) {
        Ok(Response::Changed(changed)) => Some(changed),
        _ => None,
    }
}

/// Copies what is missing at the end of a log, up to `end`. Without that, it stops where the log ended
/// when this began, because new entries may arrive faster than they can be copied. Returns how much
/// it was.
pub(super) fn copy_log(
    shard: ShardId,
    from: &Link,
    log: &mut File,
    mut end: Option<u64>,
) -> Result<u64, Problem> {
    let start = log.seek(SeekFrom::End(0))?;
    let mut offset = start;
    while end.is_none_or(|end| offset < end) {
        let (mut bytes, len) = match ask(from, shard, MoveRequest::Log(offset))? {
            MoveResponse::Log { bytes, len } => (bytes, len),
            other => return Err(unexpected(other)),
        };
        let end = *end.get_or_insert(len);
        if bytes.is_empty() {
            break;
        }
        bytes.truncate(usize::try_from(end.saturating_sub(offset)).unwrap_or(usize::MAX));
        log.write_all(&bytes)?;
        offset += bytes.len() as u64;
    }
    log.sync_data().map_err(not_synced)?;
    Ok(offset - start)
}
