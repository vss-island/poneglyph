//! Several copies of every shard, on machines that crash, get cut off or are lost for good. The network
//! between the copies loses, repeats and reorders messages.
//!
//! Clients and other shards send to any copy that believes it leads, also if another one has taken
//! over since.

use std::time::Duration;

use raft::prelude::{Message, MessageType};

use super::network::{Auditor, Payer};
use super::*;
use crate::replica::{
    Change, Event, Files, Members, OpenDirectory, Progress, Remedy, Replica, Settings, TICK, Vote,
    VoteFile, to_repeat,
};

/// How many copies each shard has at first.
const COPIES: usize = 3;
/// Machines that can get one later.
const MORE: usize = 2;

struct Copy {
    /// Whether the machine has files of the shard.
    exists: bool,
    disk: MemDisk,
    directory: MemDirectory,
    /// For the vote.
    votes: MemDirectory,
    /// `None` while it is down.
    replica: Option<Replica<MemDisk, Token>>,
    messages: Vec<Message>,
    /// Those that take much longer.
    late: Vec<Message>,
    /// The last sign of life that it has sent to each other copy, if it leads. Its machine can repeat them.
    signs: BTreeMap<u64, Message>,
    /// Requests that it may still answer.
    tokens: BTreeSet<Token>,
    leads: bool,
    /// The last time that it has noticed how time goes on.
    ticked_at: Duration,
    /// How many of its frames were compared with those of the others.
    compared: u64,
    /// Its files were damaged, and may still be.
    is_damaged: bool,
    /// It has to check its files when it starts.
    is_suspect: bool,
    /// It has forgotten its vote, so it has to join again. With the frame that says so, once it is known.
    rejoins: Option<Option<u64>>,
}

impl Copy {
    fn forget_messages_of(&mut self, node: u16) {
        for messages in [&mut self.messages, &mut self.late] {
            messages.retain(|m| m.from != u64::from(node));
        }
    }
}

#[derive(Default)]
struct Group {
    copies: Vec<Copy>,
    /// Who has led in which term.
    leaders: BTreeMap<Epoch, usize>,
    /// What some copy has said is confirmed.
    confirmed: Vec<Vec<u8>>,
    /// Who has the copies, as the last copy that heard of it said.
    members: Members,
}

/// Uses the inboxes, clients and checks of a [`Cluster`], but not its shards.
struct Machines {
    c: Cluster,
    groups: Vec<Group>,
    /// No message gets to or from this machine.
    cut_off: Option<usize>,
    /// These two don't hear each other, but the others hear both.
    cut_pair: Option<[usize; 2]>,
    lost: Option<usize>,
    is_settling: bool,
    /// Whether some messages take much longer than others.
    has_late: bool,
    /// The time by the clocks of all machines, which go at the same speed. But a copy can notice as late as it likes that time
    /// goes on.
    moment: Duration,
    takeovers: usize,
    stale: usize,
    crashes: usize,
    /// Copies that came, and copies that went.
    joined: usize,
    left: usize,
    /// Copies whose files were damaged, and those that joined again because of that.
    damaged: usize,
    rejoined: usize,
    /// Signs of life that a machine has sent instead of its leader.
    repeated: usize,
    /// Reads that a leader has answered without asking the others.
    answered: usize,
    /// How often somebody has looked at a leader directly and found something, also while it waited for the others.
    looks: usize,
    looks_during_batches: usize,
    /// The same for followers that knew of the latest change that a client knew of, and for those that didn't.
    looks_behind: [usize; 2],
}

impl Machines {
    fn new(seed: u64, shards: usize, memory: usize) -> Self {
        let mut c = Cluster::with_memory(seed, shards, memory);
        c.goes_anywhere = goes_anywhere(seed);
        for shard in &mut c.shards {
            shard.close_log().unwrap(); // Only a log without copies has space ahead.
        }
        c.shards.clear();
        c.is_damaging = true;
        let mut groups = Vec::new();
        for shard in 0..shards {
            let mut group = Group::default();
            group.members.copies.voters = (1..=COPIES as u16).collect();
            for i in 0..COPIES + MORE {
                let votes = MemDirectory::default();
                if i < COPIES {
                    let (own, identity) = (Box::new(votes.clone()), c.identity(shard));
                    VoteFile::create(own, identity, Vote::default(), group.members.clone())
                        .unwrap();
                }
                group.copies.push(Copy {
                    exists: i < COPIES,
                    disk: MemDisk::with_bytes(c.disks[shard].bytes()),
                    directory: MemDirectory::with_contents(c.directories[shard].contents()),
                    votes,
                    replica: None,
                    messages: Vec::new(),
                    late: Vec::new(),
                    signs: BTreeMap::new(),
                    tokens: BTreeSet::new(),
                    leads: false,
                    ticked_at: Duration::ZERO,
                    compared: 0,
                    is_damaged: false,
                    is_suspect: false,
                    rejoins: None,
                });
            }
            groups.push(group);
        }
        let mut machines = Self {
            c,
            groups,
            cut_off: None,
            cut_pair: None,
            lost: None,
            is_settling: false,
            has_late: false,
            moment: Duration::ZERO,
            takeovers: 0,
            stale: 0,
            crashes: 0,
            joined: 0,
            left: 0,
            damaged: 0,
            rejoined: 0,
            repeated: 0,
            answered: 0,
            looks: 0,
            looks_during_batches: 0,
            looks_behind: [0; 2],
        };
        machines.start_all();
        machines
    }

    fn start_all(&mut self) {
        for shard in 0..self.groups.len() {
            for i in 0..COPIES + MORE {
                self.start(shard, i);
            }
        }
    }

    /// Starts a copy that is down, unless its machine is lost.
    fn start(&mut self, shard: usize, i: usize) {
        let copy = &mut self.groups[shard].copies[i];
        let is_down = !copy.exists || copy.rejoins.is_some() || self.lost == Some(i);
        if is_down || copy.replica.is_some() {
            return;
        }
        let identity = self.c.identity(shard);
        let settings = Settings {
            identity,
            id: i as u64 + 1,
            memory: self.c.memory,
            patience: Some(10 + 2 * ((shard + i) % (COPIES + MORE))),
        };
        let opener = |directory: &MemDirectory| -> OpenDirectory {
            let directory = directory.clone();
            Arc::new(move || Ok(Box::new(directory.clone())))
        };
        let files = Files {
            log: || Ok(copy.disk.clone()),
            directory: opener(&copy.votes),
            store: opener(&copy.directory),
        };
        let replica = files.open(&settings, &[], copy.is_suspect);
        copy.compared = 0;
        match replica {
            Ok(replica) => {
                copy.replica = Some(replica);
                copy.ticked_at = self.moment;
                copy.is_suspect = false;
            }
            Err((StorageError::Io(_), _)) => self.crash(shard, i),
            Err((_, Some(Remedy::Rejoin))) if copy.is_damaged => copy.rejoins = Some(None),
            Err((e, _)) => panic!("{e}"),
        }
    }

    fn set_fuse(&self, shard: usize, i: usize, fuse: &Fuse) {
        let copy = &self.groups[shard].copies[i];
        copy.disk.set_fuse(fuse);
        copy.directory.set_fuse(fuse);
        copy.votes.set_fuse(fuse);
    }

    fn crash(&mut self, shard: usize, i: usize) {
        self.set_fuse(shard, i, &None);
        let copy = &mut self.groups[shard].copies[i];
        copy.replica = None;
        self.crashes += usize::from(copy.exists);
        copy.messages.clear();
        copy.late.clear();
        copy.signs.clear();
        if self.c.rng.below(3) > 0 {
            copy.disk.lose_power(&mut self.c.rng);
            copy.directory.lose_power(&mut self.c.rng);
            copy.votes.lose_power(&mut self.c.rng);
        }
        self.forget_clients(shard, i);
    }

    /// Clients of a copy that has stopped or doesn't lead any more get no answer.
    fn forget_clients(&mut self, shard: usize, i: usize) {
        let copy = &mut self.groups[shard].copies[i];
        copy.leads = false;
        for token in std::mem::take(&mut copy.tokens) {
            self.c.unanswered.remove(&token);
        }
    }

    /// Lets a copy do a few things. It crashes if a disk fails.
    fn step(&mut self, shard: usize, i: usize) {
        let before = self.vote(shard, i);
        match self.try_step(shard, i) {
            Ok(()) => {
                // The moment at which a forgotten vote does the most harm.
                if self.vote(shard, i) != before && self.c.rng.below(8) == 0 {
                    self.crash(shard, i);
                    if self.c.rng.below(2) == 0 {
                        self.start(shard, i);
                    }
                }
            }
            Err(StorageError::Io(_)) => self.crash(shard, i),
            Err(_) if self.groups[shard].copies[i].is_damaged => {
                self.crash(shard, i);
                self.groups[shard].copies[i].is_suspect = true;
            }
            Err(e) => panic!("{e}"),
        }
    }

    /// Damages the files of a copy while it doesn't run, if the others have everything. Otherwise the shard
    /// might rightly refuse to go on.
    fn damage(&mut self, shard: usize, i: usize) {
        let group = &self.groups[shard];
        let is_fine = |copy: &Copy| {
            let is_running = copy.replica.as_ref().is_some_and(|r| !r.has_lost());
            !copy.exists || is_running && !copy.is_damaged
        };
        if !group.copies.iter().all(is_fine) || !group.copies[i].exists {
            return;
        }
        // If one that has joined again doesn't count yet, the other two need each other.
        let voters = &group.members.copies.voters;
        if voters.len() < COPIES && voters.contains(&(i as u16 + 1)) {
            return;
        }
        self.crash(shard, i);
        let rng = &mut self.c.rng;
        let copy = &mut self.groups[shard].copies[i];
        let name = format!("shard-{shard:05}");
        // After a power loss, this file may not say how far the log went. Then nobody could notice that the
        // last frame isn't just torn.
        let end = copy
            .votes
            .files()
            .get(&format!("{name}.end"))
            .map(MemDisk::bytes);
        let Some(end) = end.filter(|end| end.len() == 54) else {
            return; // It was just about to be made.
        };
        let number = |at: usize| u64::from_le_bytes(end[at..at + 8].try_into().unwrap());
        let Some(last) = frames(&copy.disk).last().copied() else {
            return;
        };
        if (number(26), number(34)) < (last.0, frames(&copy.disk).len() as u64) {
            return;
        }
        let change = |rng: &mut Rng, bytes: &mut Vec<u8>, from: usize| {
            // More often near the end, where most of what happens is.
            let len = (bytes.len() - from) as u64;
            let len = if rng.below(2) == 0 { len.min(300) } else { len };
            if len == 0 {
                return;
            }
            let at = bytes.len() - 1 - rng.below(len) as usize;
            match rng.below(3) {
                0 => bytes[at] ^= 1 << rng.below(8),
                1 => bytes.truncate(at),
                _ => {
                    let until = (at + 1 + rng.below(200) as usize).min(bytes.len());
                    bytes[at..until].fill(0);
                }
            }
        };
        match rng.below(8) {
            0..5 => copy.disk.damage(|bytes| change(rng, bytes, 36)),
            5 => {
                let vote = copy.votes.files()[&format!("{name}.vote")].clone();
                vote.damage(|bytes| change(rng, bytes, 0));
            }
            6 => copy.disk.damage(|bytes| change(rng, bytes, 0)),
            _ => {
                let files: Vec<_> = copy.directory.files().into_values().collect();
                if !files.is_empty() {
                    let file = &files[rng.below(files.len() as u64) as usize];
                    file.damage(|bytes| change(rng, bytes, 0));
                }
            }
        }
        // Otherwise a power loss right after this could take it back.
        copy.votes.files()[&format!("{name}.end")]
            .clone()
            .sync()
            .unwrap();
        copy.is_damaged = true;
        // Some of it is only noticed when it gets in the way.
        copy.is_suspect = rng.below(2) == 0;
        self.damaged += 1;
    }

    /// A copy that has forgotten its vote asks a leader to let it start again.
    fn rejoin(&mut self, shard: usize, i: usize) {
        let node = i as u16 + 1;
        let group = &mut self.groups[shard];
        let Some(after) = group.copies[i].rejoins else {
            return;
        };
        if self.lost == Some(i) || self.cut_off == Some(i) {
            return;
        }
        let known = group.members.since;
        let leaders: Vec<_> = (0..group.copies.len())
            .filter(|n| group.copies[*n].leads && self.cut_off != Some(*n))
            .collect();
        if leaders.is_empty() {
            return;
        }
        let leader = leaders[self.c.rng.below(leaders.len() as u64) as usize];
        // What it said before it stopped arrives first.
        for other in &mut group.copies {
            other.forget_messages_of(node);
        }
        let replica = group.copies[leader].replica.as_mut().unwrap();
        if !replica.has_time() {
            return;
        }
        let progress = replica.change(Change::Rejoin { node, after }, self.c.now);
        let (term, members) = (replica.term_and_vote().0, replica.members().clone());
        match progress.unwrap() {
            Progress::Started => {
                let copy = &mut group.copies[i];
                copy.rejoins = Some(after.or(Some(known.max(members.since))));
            }
            Progress::Done => {
                let identity = self.c.identity(shard);
                let copy = &mut group.copies[i];
                if VoteFile::join(Box::new(copy.votes.clone()), identity, term, members).is_err() {
                    return;
                }
                let end = format!("shard-{shard:05}.end");
                let _ = copy.votes.remove(&end);
                copy.disk = MemDisk::default();
                Log::create(&mut copy.disk, &identity).unwrap();
                copy.directory = MemDirectory::default();
                copy.rejoins = None;
                copy.is_suspect = false;
                copy.is_damaged = false;
                self.rejoined += 1;
                self.start(shard, i);
            }
            Progress::Impossible(_) => {
                // The operator has taken the copy away in the meantime.
                if !group.members.copies.has(node) {
                    let own = Box::new(group.copies[i].votes.clone());
                    let (identity, vote) = (self.c.identity(shard), Vote::default());
                    let made = VoteFile::create(own, identity, vote, group.members.clone());
                    if made.is_err() {
                        return; // The disk failed.
                    }
                    group.copies[i].rejoins = None;
                    group.copies[i].is_damaged = false;
                    group.copies[i].exists = false;
                }
            }
            _ => {}
        }
    }

    /// Whether everything that was damaged is repaired. If a copy runs and nobody has noticed the damage, it
    /// has to look for it now.
    fn is_repaired(&mut self) -> bool {
        let mut is_repaired = true;
        for shard in 0..self.groups.len() {
            for i in 0..COPIES + MORE {
                let copy = &mut self.groups[shard].copies[i];
                if !copy.is_damaged || self.lost == Some(i) || !copy.exists {
                    continue;
                }
                is_repaired = false;
                if copy.replica.as_ref().is_some_and(|r| !r.has_lost()) {
                    self.crash(shard, i);
                    let copy = &mut self.groups[shard].copies[i];
                    copy.is_suspect = true;
                    copy.is_damaged = false;
                }
            }
        }
        is_repaired
    }

    fn vote(&self, shard: usize, i: usize) -> Option<(Epoch, u64)> {
        let replica = self.groups[shard].copies[i].replica.as_ref();
        replica.map(|r| r.term_and_vote())
    }

    fn try_step(&mut self, shard: usize, i: usize) -> Result<(), StorageError> {
        let c = &mut self.c;
        let group = &mut self.groups[shard];
        let copy = &mut group.copies[i];
        let Some(replica) = &mut copy.replica else {
            return Ok(());
        };
        if !copy.late.is_empty() && (self.is_settling || c.rng.below(60) == 0) {
            copy.messages.append(&mut copy.late);
        }
        for _ in 0..c.rng.below(5).min(copy.messages.len() as u64) {
            let next = c.rng.below(copy.messages.len() as u64) as usize;
            let message = match c.rng.below(10) {
                0 => copy.messages[next].clone(),
                _ => copy.messages.swap_remove(next),
            };
            replica.receive(message)?;
        }
        replica.time_is(self.moment);
        if replica.has_time() {
            let early = c.inboxes[shard].len();
            let now = c.now + 5_000 * shard as u64 + 700 * i as u64;
            replica.answer_reads(&mut c.inboxes[shard], now)?;
            self.answered += early - c.inboxes[shard].len();
        }
        if replica.has_time() {
            c.now = c.now + c.rng.below(50) - 10;
            let now = c.now + 5_000 * shard as u64 + 700 * i as u64;
            let available = c.inboxes[shard].len();
            // In the end only once nobody has anything else to do. Otherwise each reminder could cause
            // more messages than the others can handle until the next one.
            let is_time = !self.is_settling || c.inboxes.iter().all(|inbox| inbox.is_empty());
            if is_time && c.rng.below(10) == 0 {
                replica.remind(now)?;
            } else if available > 0 {
                let n = available.min(1 + c.rng.below(6) as usize);
                let inputs: Vec<_> = c.inboxes[shard].drain(..n).collect();
                for input in &inputs {
                    if let Input::Commit { reply_to, .. } = input {
                        copy.tokens.insert(*reply_to);
                    }
                }
                replica.handle(inputs, now)?;
            }
        }

        if !replica.is_elected() {
            copy.signs.clear();
        }
        let mut sent = Vec::new();
        let events = replica.run(|message| sent.push(message));
        for sign in sent.iter().cloned().filter_map(to_repeat) {
            copy.signs.insert(sign.to, sign);
        }
        // What was sent before a crash can arrive.
        for message in sent {
            // The other machine would refuse it otherwise.
            assert_eq!(message.from, i as u64 + 1, "{message:?}");
            let to = message.to as usize - 1;
            let is_cut = self.cut_off.is_some_and(|m| m == i || m == to)
                || self
                    .cut_pair
                    .is_some_and(|pair| pair.contains(&i) && pair.contains(&to));
            if !is_cut && group.copies[to].replica.is_some() && c.rng.below(12) > 0 {
                let to = &mut group.copies[to];
                match self.has_late && !self.is_settling && c.rng.below(20) == 0 {
                    true => to.late.push(message),
                    false => to.messages.push(message),
                }
            }
        }
        let events = events?;
        let copy = &mut group.copies[i];
        let replica = copy.replica.as_mut().expect("it has just run");
        for index in copy.compared + 1..=replica.confirmed() {
            let frame = replica.frame(index)?;
            match group.confirmed.get(index as usize - 1) {
                Some(known) => assert!(*known == frame, "copies differ in frame {index}"),
                None => group.confirmed.push(frame),
            }
            copy.compared = index;
        }
        while replica.has_work() && c.rng.below(3) == 0 {
            replica.work()?;
        }
        while c.rng.below(3) > 0 && replica.shard().is_some_and(|s| s.is_reading()) {
            replica.read_on(&Pace::rows(1 + c.rng.below(3) as u32))?;
        }
        for event in events {
            match event {
                Event::Leads(term) => {
                    let earlier = self.groups[shard].leaders.insert(term, i);
                    assert_eq!(earlier, None, "term {term} has two leaders");
                    for other in &mut self.groups[shard].copies {
                        if let Some(replica) = &mut other.replica
                            && replica.term_and_vote().0 < term
                        {
                            replica.time_is(self.moment);
                            assert!(!replica.is_sure_to_lead(), "it answers reads after {term}");
                        }
                    }
                    self.takeovers += 1;
                    self.stale += usize::from(self.old_leader(shard).is_some());
                    self.groups[shard].copies[i].leads = true;
                }
                Event::Follows => self.forget_clients(shard, i),
                Event::Copies(members) => {
                    let group = &mut self.groups[shard];
                    if members.since > group.members.since {
                        group.members = members;
                    }
                }
                Event::Says(outputs) => {
                    for output in &outputs {
                        if let Output::Reply { to, .. } | Output::Forward { reply_to: to, .. } =
                            output
                        {
                            self.groups[shard].copies[i].tokens.remove(to);
                        }
                    }
                    self.c.deliver(shard, outputs);
                }
            }
        }
        Ok(())
    }

    /// Other threads look at the leaders of all shards at the same moment, for one account of each.
    fn look(&mut self, local: u64) {
        for (place, group) in self.groups.iter().enumerate() {
            let account = (place, local % ACCOUNTS_PER_SHARD);
            let key = balance_key(account);
            let (known_at, _) = lock(&self.c.known)[&account];
            for replica in group.copies.iter().filter_map(|c| c.replica.as_ref()) {
                let read = |state: &State| unless_failed(state.row(&key), true);
                let row = replica.front().look_behind(&key, known_at, read);
                if let Some(row) = &row {
                    let row = row.as_ref().expect("accounts stay");
                    assert!(row.posted_at >= known_at, "{account:?} is older than known");
                }
                self.looks_behind[usize::from(row.is_none())] += 1;
            }
        }
        let mut leaders = Vec::new();
        for group in &mut self.groups {
            let mut replicas = group.copies.iter_mut().filter_map(|c| c.replica.as_mut());
            let leader = replicas.find_map(|replica| {
                replica.time_is(self.moment);
                replica.is_sure_to_lead().then_some(&*replica)
            });
            leaders.push(leader);
        }
        let shards = leaders.iter().map(|leader| (*leader)?.front().look());
        let shards: Vec<_> = shards.collect();
        let seen = shards.iter().map(|shard| shard.as_ref()?.seen());
        let at = seen.collect::<Option<Vec<_>>>().into_iter().flatten().max();
        for (place, shard) in shards.iter().enumerate() {
            let Some(shard) = shard else {
                continue; // It would have to be asked.
            };
            let account = (place, local % ACCOUNTS_PER_SHARD);
            let key = balance_key(account);
            let mut scopes = vec![Scope::Row(key.clone())];
            scopes.extend(at.map(Scope::Snapshot));
            scopes.extend(at.map(|at| Scope::RowAt(key.clone(), at)));
            for scope in scopes {
                let Some((state, at)) = shard.settled(&scope) else {
                    continue;
                };
                let at = at.unwrap_or_else(|| state.latest_time(Some(&key)));
                assert!(state.has_rows_at(at), "nothing later can be there");
                let Some(row) = unless_failed(state.row_at(&key, at), true) else {
                    continue;
                };
                let row = row.expect("accounts stay");
                let (known_at, _) = lock(&self.c.known)[&account];
                assert!(
                    row.posted_at >= known_at,
                    "a look missed a payment to {account:?}"
                );
                let (_, found) = Balance::load(&to_numbers(&row.value, 4));
                // Without a time, it is only as new as what clients know. Another shard can still post something before it.
                if scope.time().is_some() {
                    lock(&self.c.past).push((account, at, found));
                }
                self.looks += 1;
                let has_time = leaders[place].is_some_and(|leader| leader.has_time());
                self.looks_during_batches += usize::from(!has_time);
            }
        }
    }

    /// Somebody wants another machine to have a copy, or to lead. There are always at least three. Returns
    /// whether something begins to change.
    fn change(&mut self, shard: usize) -> bool {
        let c = &mut self.c;
        let group = &mut self.groups[shard];
        let exist: Vec<_> = group.copies.iter().map(|copy| copy.exists).collect();
        let Some(leader) = group.copies.iter_mut().rfind(|copy| copy.leads) else {
            return false;
        };
        let replica = leader.replica.as_mut().expect("it leads");
        if !replica.has_time() {
            return false;
        }
        let copies = replica.members().copies.clone();
        let any = 1 + c.rng.below((COPIES + MORE) as u64) as u16;
        let leave = |node| Change::Leave {
            node,
            instead: None,
            left: 1,
        };
        let change = match (&copies.joining[..], copies.voters.len()) {
            _ if c.rng.below(5) == 0 => Change::Lead(any),
            ([node, ..], _) if c.rng.below(10) > 0 => Change::Vote(*node),
            ([node, ..], _) => leave(*node),
            (_, COPIES) => Change::Join(any),
            (_, n) if n < COPIES + MORE && c.rng.below(3) == 0 => Change::Join(any),
            _ => leave(any),
        };
        let is_lost = |node| self.lost.is_some_and(|lost| lost + 1 == usize::from(node));
        let exists = |node| exist[usize::from(node) - 1];
        if matches!(change, Change::Join(node) if is_lost(node) || exists(node)) {
            return false; // A machine asks for itself, and only once it has deleted its earlier copy.
        }
        let progress = match replica.change(change, c.now) {
            Ok(progress) => progress,
            Err(e) => panic!("{e}"), // It only writes to memory.
        };
        if progress == Progress::Done && matches!(change, Change::Leave { .. }) {
            assert!(!copies.has(any));
        }
        progress == Progress::Started
    }

    /// A machine hears who has the copies. If it joined, it makes its files, and if it left, it deletes
    /// them.
    fn hear(&mut self, shard: usize, i: usize) {
        let identity = self.c.identity(shard);
        let node = i as u16 + 1;
        let latest = self.groups[shard].members.clone();
        if self.lost == Some(i) {
            return;
        }
        if !self.groups[shard].copies[i].exists {
            // Any leader can say so, also one that was replaced.
            let leaders = self.groups[shard].copies.iter().filter(|copy| copy.leads);
            let leaders: Vec<_> = leaders.filter_map(|copy| copy.replica.as_ref()).collect();
            if leaders.is_empty() {
                return;
            }
            let leader = leaders[self.c.rng.below(leaders.len() as u64) as usize];
            let (term, members) = (leader.term_and_vote().0, leader.members().clone());
            if !members.copies.joining.contains(&node) {
                return;
            }
            let copy = &mut self.groups[shard].copies[i];
            if VoteFile::join(Box::new(copy.votes.clone()), identity, term, members).is_err() {
                return;
            }
            copy.disk = MemDisk::default();
            Log::create(&mut copy.disk, &identity).unwrap();
            copy.directory = MemDirectory::default();
            copy.exists = true;
            self.joined += 1;
            self.start(shard, i);
        } else if !latest.copies.has(node) {
            let copy = &mut self.groups[shard].copies[i];
            let is_old = |r: &Replica<_, _>| r.members().since <= latest.since;
            if copy.replica.as_ref().is_some_and(is_old) {
                self.crash(shard, i);
                self.crashes -= 1;
                let copy = &mut self.groups[shard].copies[i];
                copy.exists = false;
                let file = VoteFile::open(Box::new(copy.votes.clone()), identity, &[]);
                file.unwrap().set_members(latest).unwrap();
                self.left += 1;
                // The machine deletes its files before it asks to join again, on the same connection. So
                // what the earlier copy said doesn't arrive after that.
                for other in &mut self.groups[shard].copies {
                    other.forget_messages_of(node);
                }
            }
        }
    }

    /// A copy that doesn't know yet that another one has taken over.
    fn old_leader(&self, shard: usize) -> Option<usize> {
        let group = &self.groups[shard];
        let (_, leader) = group.leaders.last_key_value()?;
        (0..COPIES + MORE).find(|i| i != leader && group.copies[*i].leads)
    }

    fn tick(&mut self, shard: usize, i: usize) {
        let copy = &mut self.groups[shard].copies[i];
        if let Some(replica) = &mut copy.replica {
            self.moment = self.moment.max(copy.ticked_at + TICK);
            copy.ticked_at = self.moment;
            replica.tick();
        }
    }

    /// Lets a copy that has just started wait until it may vote.
    fn wait_to_vote(&mut self, shard: usize, i: usize) {
        for _ in 0..10 {
            self.tick(shard, i);
        }
    }

    /// The machine of a leader says that it is there, although its copy does nothing.
    fn repeat_signs(&mut self, shard: usize, i: usize) {
        let group = &mut self.groups[shard];
        let signs: Vec<_> = group.copies[i].signs.values().cloned().collect();
        for sign in signs {
            let to = sign.to as usize - 1;
            let is_cut = self.cut_off.is_some_and(|m| m == i || m == to)
                || self
                    .cut_pair
                    .is_some_and(|pair| pair.contains(&i) && pair.contains(&to));
            if !is_cut && group.copies[to].replica.is_some() {
                group.copies[to].messages.push(sign);
                self.repeated += 1;
            }
        }
    }

    /// Whether all work is done and all copies know that.
    fn is_settled(&mut self) -> bool {
        let is_done = |group: &mut Group| {
            let count = group.confirmed.len() as u64;
            let mut live = group.copies.iter_mut().filter_map(|c| c.replica.as_mut());
            let mut leaders = 0;
            let all_know = live.all(|replica| {
                if let Some(shard) = replica.shard() {
                    leaders += 1;
                    if shard.is_waiting() || shard.is_reading() || shard.waiting_reads() > 0 {
                        return false;
                    }
                }
                replica.confirmed() == count && replica.frame_count() == count
            });
            all_know && leaders == 1
        };
        self.c.unanswered.is_empty()
            && self.c.inboxes.iter().all(|inbox| inbox.is_empty())
            && self.groups.iter_mut().all(is_done)
    }

    /// Shows what the copies are waiting for.
    fn explain(&mut self) {
        println!("lost: {:?}", self.lost);
        for (shard, group) in self.groups.iter_mut().enumerate() {
            println!("shard {shard}: {:?}", group.members);
            for (i, copy) in group.copies.iter_mut().enumerate() {
                let Some(replica) = &mut copy.replica else {
                    println!("  {}: exists: {}", i + 1, copy.exists);
                    continue;
                };
                let (count, confirmed) = (replica.frame_count(), replica.confirmed());
                let waits = replica.shard().map(|s| (s.is_waiting(), s.is_reading()));
                println!(
                    "  {}: leads: {}, frames: {count}, confirmed: {confirmed}, term and vote: {:?}, \
                     waits: {waits:?}, {:?}",
                    i + 1,
                    copy.leads,
                    replica.term_and_vote(),
                    replica.members(),
                );
            }
        }
    }

    /// Repairs everything except for a lost machine, and waits until there is nothing left to do. Then
    /// checks that all copies are the same.
    fn settle(&mut self) {
        self.cut_off = None;
        self.cut_pair = None;
        self.is_settling = true;
        for shard in 0..self.groups.len() {
            for i in 0..COPIES + MORE {
                self.set_fuse(shard, i, &None);
            }
        }
        for round in 0.. {
            if round == 20_000 {
                self.explain();
                panic!("the copies never finish");
            }
            self.start_all();
            for shard in 0..self.groups.len() {
                for i in 0..COPIES + MORE {
                    self.hear(shard, i);
                    self.rejoin(shard, i);
                }
                for i in 0..COPIES + MORE {
                    if round % 4 == 0 {
                        self.tick(shard, i);
                    }
                    self.step(shard, i);
                }
            }
            if self.is_settled() && self.is_repaired() {
                break;
            }
        }
        for (shard, group) in self.groups.iter_mut().enumerate() {
            let mut alone_shards = Vec::new();
            for copy in &mut group.copies {
                let Some(replica) = copy.replica.take() else {
                    continue;
                };
                drop(replica); // Two can't use one directory.
                let files = MemDirectory::with_contents(copy.directory.contents());
                let log = MemDisk::with_bytes(copy.disk.bytes());
                let identity = self.c.identity(shard);
                let memory = self.c.memory;
                let alone = Shard::<_, Token>::open(log, Box::new(files), &identity, memory);
                alone_shards.push(alone.unwrap());
                let bytes = copy.disk.bytes();
                assert!(bytes.ends_with(&group.confirmed.concat()));
                self.c.disks[shard] = copy.disk.clone();
                self.c.directories[shard] = copy.directory.clone();
            }
            for pair in alone_shards.windows(2) {
                assert!(pair[0].state().contents() == pair[1].state().contents());
            }
            self.c.epochs[shard] = *group.leaders.keys().last().unwrap();
        }
    }
}

/// The term of each frame.
fn frames(disk: &MemDisk) -> Vec<(u64, u64)> {
    let (bytes, mut offset, mut frames) = (disk.bytes(), 36, Vec::new());
    while let Some(header) = bytes.get(offset..offset + 40) {
        let len = u32::from_le_bytes(header[4..8].try_into().unwrap());
        let term = u64::from_le_bytes(header[8..16].try_into().unwrap());
        frames.push((term, frames.len() as u64 + 1));
        offset += 40 + len as usize;
    }
    frames
}

#[test]
fn copies_take_over_without_losing_a_payment() {
    let (mut takeovers, mut stale, mut crashes, mut payments) = (0, 0, 0, 0);
    let (mut joined, mut left, mut damaged, mut rejoined) = (0, 0, 0, 0);
    let (mut repeated, mut answered) = (0, 0);
    let (mut looks, mut looks_during_batches, mut looks_behind) = (0, 0, [0; 2]);
    let (mut acknowledged, mut reads, mut snapshots, mut losses) = (0, 0, 0, 0);
    for seed in seeds(400) {
        println!("seed {seed}"); // Shown only if the test fails.
        let shards = 1 + seed as usize % 3;
        let mut m = Machines::new(seed, shards, 1_000 << (seed % 6));
        m.has_late = true;
        let mut payers: Vec<_> = (0..3).map(|_| Payer::new()).collect();
        let mut auditor = Auditor::default();
        let steps = 4_500 * shards as u64;
        // In every other run, the same three machines keep the copies.
        let machines = if seed % 2 == 0 { COPIES } else { COPIES + MORE };
        // One run in three goes on with two machines from here.
        let mut loss = (m.c.rng.below(3 * steps), None);
        for step in 0..steps {
            let shard = m.c.rng.below(shards as u64) as usize;
            let i = m.c.rng.below(machines as u64) as usize;
            if step == loss.0 {
                let i = loss.1.unwrap_or(i);
                for shard in 0..shards {
                    m.crash(shard, i);
                }
                m.lost = Some(i);
                losses += 1;
            }
            if step % 8 == 0 {
                m.look(step / 8);
            }
            match m.c.rng.below(200) {
                0..5 => {
                    let transaction = match m.c.rng.below(2) {
                        0 => m.c.random_transaction(),
                        _ => m.c.contended_transaction(),
                    };
                    m.c.submit(transaction);
                }
                5..11 => {
                    let i = m.c.rng.below(payers.len() as u64) as usize;
                    payers[i].act(&mut m.c, i);
                }
                11 => m.c.disturb(shard),
                12..15 => auditor.act(&mut m.c),
                15..18 => m.c.submit_read(),
                18 if m.c.rng.below(3) == 0 => {
                    let operations = 1 + m.c.rng.below(20);
                    m.set_fuse(shard, i, &Countdown::new(Fault::Crash, operations));
                }
                19 if m.c.rng.below(8) == 0 => {
                    // A machine stops, or once in a while all of them.
                    let all = m.c.rng.below(6) == 0;
                    for shard in 0..shards {
                        for other in 0..COPIES + MORE {
                            if all || other == i {
                                m.crash(shard, other);
                            }
                        }
                    }
                }
                20 if m.c.rng.below(5) == 0 => {
                    m.cut_off = match m.cut_off {
                        Some(_) => None,
                        // Mostly one that leads.
                        None => {
                            let copies = &m.groups[shard].copies;
                            let leader = copies.iter().position(|copy| copy.leads);
                            leader.or(Some(i))
                        }
                    };
                }
                20 => {
                    let other = m.c.rng.below(machines as u64) as usize;
                    m.cut_pair = (m.c.rng.below(4) == 0 && other != i).then_some([i, other]);
                }
                21..24 => m.start(shard, i),
                // If a machine is lost, the others need every copy that they have.
                24 if loss.0 >= steps && m.c.rng.below(4) == 0 => m.damage(shard, i),
                25 => m.rejoin(shard, i),
                70..76 if machines > COPIES => {
                    let leader = m.groups[shard].copies.iter().rposition(|copy| copy.leads);
                    let will_lose = (step..steps).contains(&loss.0);
                    if m.change(shard) && will_lose && m.c.rng.below(10) == 0 {
                        // The worst moment is while only some have heard of the change.
                        loss = (step + 1 + m.c.rng.below(100), leader);
                    }
                }
                76..80 if machines > COPIES => m.hear(shard, i),
                // Time stands almost still on a machine that is cut off, because it is overloaded, for
                // example. So its copies go on leading for a while after others have taken over.
                26..60 if m.cut_off == Some(i) && m.c.rng.below(8) > 0 => {}
                26..60 => m.tick(shard, i),
                60..70 => {
                    // Clients look for what the new leader has done, but ask the old one.
                    if let Some(old) = m.old_leader(shard) {
                        m.c.submit_read();
                        m.step(shard, old);
                    }
                }
                80..84 => m.repeat_signs(shard, i),
                _ => m.step(shard, i),
            }
        }
        m.settle();
        // From here on, one copy of each shard goes on alone, and is checked like any other.
        let c = &mut m.c;
        c.start().unwrap();
        c.settle();
        c.check_settled();
        snapshots += auditor.check(c);
        c.check_cuts();
        takeovers += m.takeovers;
        stale += m.stale;
        crashes += m.crashes;
        joined += m.joined;
        left += m.left;
        damaged += m.damaged;
        rejoined += m.rejoined;
        repeated += m.repeated;
        answered += m.answered;
        looks += m.looks;
        looks_during_batches += m.looks_during_batches;
        for (all, more) in looks_behind.iter_mut().zip(m.looks_behind) {
            *all += more;
        }
        payments += payers.iter().map(|p| p.payments).sum::<usize>();
        acknowledged += m.c.acknowledged.len();
        reads += m.c.reads.load(Ordering::Relaxed);
    }
    println!("{takeovers} takeovers, {stale} while the old leader still thought it led");
    println!("{crashes} crashes, {losses} machines lost, {payments} payments passed on");
    println!("{joined} new copies, {left} deleted, {damaged} damaged, {rejoined} joined again");
    println!("{repeated} signs of life repeated");
    println!("{acknowledged} rows, {reads} reads, {snapshots} scans of a shard");
    println!("{answered} answers without asking the others");
    println!("{looks} looks, {looks_during_batches} of them while a batch waited");
    let [known, unknown] = looks_behind;
    println!("{known} looks at followers, {unknown} at others or at ones that knew too little");
    // Guards against a change that quietly stops this from testing anything.
    assert!(takeovers > 1_500 && stale > 70 && crashes > 3_000 && losses > 60);
    assert!(joined > 150 && left > 30 && damaged > 150 && rejoined > 15);
    assert!(repeated > 3_000 && answered > 1_000);
    assert!(looks > 10_000 && looks_during_batches > 2_000);
    assert!(known > 10_000 && unknown > 10_000);
    assert!(payments > 1_500 && acknowledged > 8_000 && reads > 10_000 && snapshots > 700);
}

impl Machines {
    /// Lets some copies of a shard go on until the shard has another leader than `old`.
    fn elect(&mut self, shard: usize, copies: &[usize], old: Option<usize>) -> usize {
        for _ in 0..10_000 {
            for i in copies {
                self.start(shard, *i);
                self.tick(shard, *i);
                self.step(shard, *i);
            }
            let mut leaders = copies
                .iter()
                .filter(|i| self.groups[shard].copies[**i].leads);
            if let Some(leader) = leaders.find(|i| Some(**i) != old) {
                return *leader;
            }
        }
        panic!("nobody leads");
    }

    /// Lets time go on for these copies of a shard, and each do something.
    fn go_on(&mut self, shard: usize, copies: &[usize]) {
        for i in copies {
            self.tick(shard, *i);
            self.step(shard, *i);
            self.step(shard, *i);
        }
    }

    /// Asks the leader of the first shard for a change until it gives a certain answer. Also returns
    /// since when the copies were as they were before.
    fn ask_for(&mut self, change: Change, until: fn(&Progress) -> bool) -> (Progress, u64) {
        loop {
            let leader = self.elect(0, &[0, 1, 2], None);
            let replica = self.groups[0].copies[leader].replica.as_mut().unwrap();
            if replica.has_time() {
                let before = replica.members().since;
                let progress = replica.change(change, Time::new(1)).unwrap();
                if until(&progress) {
                    return (progress, before);
                }
            }
            self.step(0, leader);
        }
    }
}

/// The others don't choose a new leader while its machine repeats its signs of life. But they confirm nothing with their
/// answers, and once somebody else leads, late ones change nothing.
#[test]
fn repeated_signs_only_keep_the_leader() {
    for seed in 0..20 {
        let mut m = Machines::new(seed, 1, 1 << 20);
        let old = m.elect(0, &[0, 1, 2], None);
        while !m.is_settled() || m.groups[0].copies[old].signs.len() < 2 {
            m.elect(0, &[0, 1, 2], None);
        }
        assert!(m.groups[0].copies[old].leads);
        let others: Vec<_> = (0..COPIES).filter(|i| *i != old).collect();
        let term = m.vote(0, old).unwrap().0;
        for _ in 0..100 {
            m.repeat_signs(0, old);
            for i in &others {
                m.tick(0, *i);
                while !m.groups[0].copies[*i].messages.is_empty() {
                    m.step(0, *i);
                }
            }
        }
        assert!(others.iter().all(|i| m.vote(0, *i).unwrap().0 == term));

        // A read needs an answer to a question that came after it.
        let was_read = Arc::new(AtomicUsize::new(0));
        let read = {
            let was_read = Arc::clone(&was_read);
            Input::Read {
                scope: Scope::Row(row_key(0, 9)),
                run: Box::new(move |_, _| {
                    was_read.fetch_add(1, Ordering::Relaxed);
                    None
                }),
            }
        };
        let signs = m.groups[0].copies[old].signs.clone();
        let replica = m.groups[0].copies[old].replica.as_mut().unwrap();
        replica.handle([read], Time::new(5_000)).unwrap();
        m.cut_off = Some(old);
        // All that is on its way was sent before the question.
        m.step(0, old);
        while !m.groups[0].copies[old].messages.is_empty() {
            m.step(0, old);
        }
        m.cut_off = None;
        for sign in signs.values() {
            let other = &mut m.groups[0].copies[sign.to as usize - 1];
            let replica = other.replica.as_mut().unwrap();
            replica.receive(sign.clone()).unwrap();
            let mut answers = Vec::new();
            replica.run(|answer| answers.push(answer)).unwrap();
            assert_eq!(answers.len(), 1);
            let replica = m.groups[0].copies[old].replica.as_mut().unwrap();
            for answer in answers {
                replica.receive(answer).unwrap();
            }
            replica.run(|_| ()).unwrap();
        }
        assert_eq!(was_read.load(Ordering::Relaxed), 0);

        // Without them another copy takes over, and then they are too late.
        m.cut_off = Some(old);
        let new = m.elect(0, &others, Some(old));
        let term = m.vote(0, new).unwrap().0;
        m.cut_off = None;
        for _ in 0..100 {
            m.repeat_signs(0, old);
            for i in &others {
                m.tick(0, *i);
                m.step(0, *i);
            }
        }
        assert!(m.groups[0].copies[new].leads);
        assert_eq!(m.vote(0, new).unwrap().0, term);
        assert_eq!(was_read.load(Ordering::Relaxed), 0);
        m.settle();
    }
}

/// Its clock has stopped, so it can't notice by itself that it was replaced.
#[test]
fn a_replaced_leader_says_nothing() {
    for seed in 0..20 {
        let mut m = Machines::new(seed, 2, 1 << 20);
        let old = m.elect(0, &[0, 1, 2], None);
        while m.groups[0].copies[old]
            .replica
            .as_mut()
            .unwrap()
            .shard()
            .is_none()
        {
            m.step(0, old);
            m.elect(0, &[0, 1, 2], None);
        }
        m.cut_off = Some(old);
        let others: Vec<_> = (0..COPIES).filter(|i| *i != old).collect();
        m.elect(0, &others, Some(old));

        // The new leader makes a payment.
        let key = row_key(0, 9);
        m.c.submit(all_of([insert(0, 9, 10)]));
        while !m.c.unanswered.is_empty() {
            m.elect(0, &others, Some(old));
        }
        assert!(m.c.acknowledged.contains_key(&key));

        let told = Arc::new(AtomicUsize::new(0));
        let tell = || {
            let told = Arc::clone(&told);
            move || _ = told.fetch_add(1, Ordering::Relaxed)
        };
        let (clock, end, read) = (tell(), tell(), tell());
        let questions = [
            Input::Clock(Box::new(move |_| clock())),
            Input::End {
                at: Time::ZERO,
                tell: Box::new(move |_| end()),
            },
            Input::Read {
                scope: Scope::Row(key),
                run: Box::new(move |_, _| {
                    read();
                    None
                }),
            },
            Input::Peer {
                from: ShardId(1),
                at: Time::new(1),
                message: PeerMessage::Query {
                    hold: AttemptNumber::new(1),
                },
            },
        ];
        let replica = m.groups[0].copies[old].replica.as_mut().unwrap();
        assert!(replica.has_time(), "it still thinks that it leads");
        let clock = tell();
        let mut early = VecDeque::from([Input::Clock(Box::new(move |_| clock()))]);
        replica.time_is(m.moment);
        replica.answer_reads(&mut early, Time::new(5_000)).unwrap();
        assert_eq!(early.len(), 1);
        // Half of the time there is something for the log, too.
        if seed % 2 == 0 {
            replica.handle(questions, Time::new(5_000)).unwrap();
        } else {
            let deposit = Input::Commit {
                reply_to: usize::MAX,
                transaction: all_of([insert(0, 50, 10)]),
            };
            replica
                .handle(questions.into_iter().chain([deposit]), Time::new(5_000))
                .unwrap();
        }
        m.c.inboxes[1].clear();
        for _ in 0..100 {
            m.step(0, old);
        }
        // Nor does it say anything once it hears of the new leader.
        m.cut_off = None;
        while m.groups[0].copies[old].leads {
            m.elect(0, &[0, 1, 2], Some(old));
        }
        assert_eq!(told.load(Ordering::Relaxed), 0);
        assert!(m.c.inboxes[1].is_empty());
        m.settle();
    }
}

#[test]
fn nobody_gets_a_second_vote_in_a_term() {
    let mut m = Machines::new(1, 1, 1 << 20);
    let mut ask = |from: u64| {
        let mut message = Message {
            from,
            to: 2,
            term: 9,
            log_term: 9,
            index: 1_000,
            ..Message::default()
        };
        message.set_msg_type(MessageType::MsgRequestVote);
        m.wait_to_vote(0, 1);
        let replica = m.groups[0].copies[1].replica.as_mut().unwrap();
        replica.receive(message).unwrap();
        let mut answers = Vec::new();
        replica.run(|answer| answers.push(answer)).unwrap();
        m.crash(0, 1);
        m.start(0, 1);
        assert_eq!(answers.len(), 1);
        assert_eq!((answers[0].to, answers[0].term), (from, 9));
        !answers[0].reject
    };
    assert!(ask(1));
    assert!(!ask(3), "it forgot its vote");
    assert!(ask(1), "the first answer may have been lost");
}

/// An earlier copy on its machine may have confirmed something that the candidate doesn't have.
#[test]
fn a_new_copy_elects_nobody_before_it_knows_that_it_joined() {
    let mut m = Machines::new(1, 1, 1 << 20);
    let leader = m.elect(0, &[0, 1, 2], None);
    while !matches!(
        m.groups[0].copies[leader].replica.as_ref(),
        Some(r) if r.members().copies.joining == [4]
    ) {
        let replica = m.groups[0].copies[leader].replica.as_mut().unwrap();
        if replica.has_time() {
            replica.change(Change::Join(4), Time::new(1)).unwrap();
        }
        m.elect(0, &[0, 1, 2], None);
    }
    while !m.groups[0].copies[3].exists {
        m.hear(0, 3);
    }
    m.wait_to_vote(0, 3);
    for kind in [MessageType::MsgRequestPreVote, MessageType::MsgRequestVote] {
        let mut message = Message {
            from: 2,
            to: 4,
            term: 9,
            log_term: 9,
            index: 1_000,
            ..Message::default()
        };
        message.set_msg_type(kind);
        let replica = m.groups[0].copies[3].replica.as_mut().unwrap();
        replica.receive(message).unwrap();
        replica.run(|answer| panic!("{answer:?}")).unwrap();
    }
    m.settle();
    let [old, new] = [0, 3].map(|i| m.groups[0].copies[i].disk.bytes());
    assert!(old == new);
}

/// A leader counts on what a copy has confirmed, although that one has stopped since and remembers nothing of it. `try_step` checks
/// that nobody is sure to lead when another one begins to.
#[test]
fn a_copy_that_starts_again_waits_before_it_elects_another() {
    let mut were_sure = 0;
    for seed in 0..100 {
        let mut m = Machines::new(seed, 1, 1 << 20);
        let old = m.elect(0, &[0, 1, 2], None);
        let [voter, new] = [1, 2].map(|n| (old + n) % COPIES);
        // One hears nothing of the leader, and asks the other one for its vote again and again.
        m.cut_pair = Some([old, new]);
        for _ in 0..30 {
            m.go_on(0, &[old, voter, new]);
        }
        let asks = |m: &Message| m.get_msg_type() == MessageType::MsgRequestPreVote;
        let request = loop {
            m.go_on(0, &[old, voter]);
            m.tick(0, new);
            m.step(0, new);
            let messages = &m.groups[0].copies[voter].messages;
            if let Some(request) = messages.iter().find(|m| asks(m)) {
                break request.clone();
            }
        };
        assert!(
            m.groups[0].copies[old].leads,
            "the other one still hears it"
        );
        m.crash(0, voter);
        m.start(0, voter);
        m.groups[0].copies[voter].messages.push(request);
        let leader = m.groups[0].copies[old].replica.as_mut().unwrap();
        leader.time_is(m.moment);
        were_sure += u32::from(leader.is_sure_to_lead());
        m.cut_off = Some(old);
        // All of this takes no time.
        for _ in 0..100 {
            m.step(0, voter);
            m.step(0, new);
        }
        m.elect(0, &[voter, new], Some(old));
        m.settle();
    }
    assert!(were_sure > 30, "{were_sure}");
}

/// A copy forgets who leads when it hears of a later term, also if nobody leads in that one. It must not elect anybody then either,
/// because the leader still counts on what the copy has confirmed.
#[test]
fn a_copy_that_hears_of_a_later_term_waits_before_it_elects_another() {
    let mut were_sure = 0;
    for seed in 0..100 {
        let mut m = Machines::new(seed, 1, 1 << 20);
        let old = m.elect(0, &[0, 1, 2], None);
        let [voter, new] = [1, 2].map(|n| (old + n) % COPIES);
        m.cut_pair = Some([old, new]);
        for _ in 0..5 {
            m.go_on(0, &[old, voter, new]);
        }
        // With this, a candidate that lost an election refuses its vote. It can have asked for votes while nobody heard the
        // leader, and its answer can take long.
        let term = m.vote(0, old).unwrap().0.get() + 1;
        let refusal = |from: usize, to: usize| {
            let mut message = Message {
                from: from as u64 + 1,
                to: to as u64 + 1,
                term,
                reject: true,
                ..Message::default()
            };
            message.set_msg_type(MessageType::MsgRequestPreVoteResponse);
            message
        };
        m.groups[0].copies[new].messages.push(refusal(voter, new));
        let asks = |m: &Message| m.get_msg_type() == MessageType::MsgRequestPreVote;
        while !m.groups[0].copies[voter]
            .messages
            .iter()
            .any(|m| asks(m) && m.term > term)
        {
            m.go_on(0, &[old, voter]);
            m.start(0, new); // It may crash when it hears of the later term.
            m.tick(0, new);
            m.step(0, new);
        }
        assert!(m.groups[0].copies[old].leads);
        let leader = m.groups[0].copies[old].replica.as_mut().unwrap();
        leader.time_is(m.moment);
        were_sure += u32::from(leader.is_sure_to_lead());
        let late = refusal(new, voter);
        let voting = m.groups[0].copies[voter].replica.as_mut().unwrap();
        voting.receive(late).unwrap();
        m.cut_off = Some(old);
        // All of this takes no time.
        for _ in 0..100 {
            m.step(0, voter);
            m.step(0, new);
        }
        m.elect(0, &[voter, new], Some(old));
        m.settle();
    }
    assert!(were_sure > 30, "{were_sure}");
}

/// Whoever is asked to take over is elected at once, although the others have just heard of the leader.
#[test]
fn a_leader_that_has_handed_over_is_never_sure_again() {
    let mut elected = 0;
    for seed in 0..40 {
        let mut m = Machines::new(seed, 1, 1 << 20);
        let old = m.elect(0, &[0, 1, 2], None);
        let all = [0, 1, 2];
        for _ in 0..5 {
            m.go_on(0, &all);
        }
        let new = (old + 1) % COPIES;
        let leader = m.groups[0].copies[old].replica.as_mut().unwrap();
        if leader.shard().is_none() {
            continue;
        }
        let change = Change::Lead(new as u16 + 1);
        leader.change(change, Time::new(1)).unwrap();
        m.step(0, old);
        let messages = &mut m.groups[0].copies[new].messages;
        let is_request = |m: &Message| m.get_msg_type() == MessageType::MsgTimeoutNow;
        let Some(late) = messages.iter().position(is_request) else {
            continue; // It got lost.
        };
        let request = messages.swap_remove(late);
        // The leader gives up, and goes on.
        for _ in 0..30 {
            m.go_on(0, &all);
        }
        assert!(m.groups[0].copies[old].leads);
        m.groups[0].copies[new].messages.push(request);
        m.cut_off = Some(old);
        let before = m.moment;
        m.elect(0, &all, Some(old));
        elected += u32::from(m.moment - before < 5 * TICK);
        m.settle();
    }
    assert!(elected > 10, "{elected}");
}

/// While the lead is being handed over, the shard does nothing.
#[test]
fn a_copy_that_can_not_take_over_holds_nobody_up() {
    let mut m = Machines::new(1, 1, 1 << 20);
    let leader = m.elect(0, &[0, 1, 2], None);
    let lost = (leader + 1) % COPIES;
    let others: Vec<_> = (0..COPIES).filter(|i| *i != lost).collect();
    m.crash(0, lost);
    // After a while the leader notices.
    for _ in 0..30 {
        m.elect(0, &others, None);
        m.tick(0, leader);
    }
    m.elect(0, &others, None);
    let replica = m.groups[0].copies[leader].replica.as_mut().unwrap();
    assert!(replica.has_time());
    let change = Change::Lead(lost as u16 + 1);
    let progress = replica.change(change, Time::new(1)).unwrap();
    assert!(matches!(progress, Progress::Waits(_)), "{progress:?}");
    assert!(replica.has_time());
}

/// The operator may have been told by a node that doesn't know that it has lost its copy.
#[test]
fn a_copy_only_goes_if_the_new_one_counts() {
    let mut m = Machines::new(1, 1, 1 << 20);
    let leader = m.elect(0, &[0, 1, 2], None);
    let node = ((leader + 1) % COPIES) as u16 + 1;
    while m.groups[0].copies[leader]
        .replica
        .as_mut()
        .unwrap()
        .shard()
        .is_none()
    {
        m.elect(0, &[0, 1, 2], None);
    }
    let replica = m.groups[0].copies[leader].replica.as_mut().unwrap();
    let instead = Some(4);
    let progress = replica
        .change(
            Change::Leave {
                node,
                instead,
                left: 1,
            },
            Time::new(1),
        )
        .unwrap();
    assert!(matches!(progress, Progress::Impossible(_)), "{progress:?}");
    assert_eq!(replica.members().copies.voters, [1, 2, 3]);

    // No copy is there in addition to the three.
    let others: Vec<_> = (1..=3).filter(|n| *n != leader as u16 + 1).collect();
    let leave = |instead| Change::Leave {
        node: others[0],
        instead,
        left: 3,
    };
    for instead in [None, Some(others[1])] {
        let (progress, _) = m.ask_for(leave(instead), |_| true);
        assert!(matches!(progress, Progress::Impossible(_)), "{progress:?}");
    }
    // Also if one doesn't count, because it has to start again.
    let rejoin = Change::Rejoin {
        node: others[1],
        after: None,
    };
    m.ask_for(rejoin, |p| matches!(p, Progress::Started));
    let instead = Some(leader as u16 + 1);
    let (progress, _) = m.ask_for(leave(instead), |_| true);
    assert!(matches!(progress, Progress::Impossible(_)), "{progress:?}");
    // With a new one there are enough, but only one of them would count.
    m.ask_for(Change::Join(4), |p| matches!(p, Progress::Started));
    let (progress, _) = m.ask_for(leave(instead), |_| true);
    assert!(matches!(progress, Progress::Waits(_)), "{progress:?}");
    let copies = &m.groups[0].members.copies;
    assert_eq!((copies.voters.len(), copies.joining.len()), (2, 2));
}

/// Two of three copies confirm a frame. Then one of these loses it, and the other one is gone.
#[test]
fn a_copy_that_has_lost_a_frame_elects_only_those_who_have_it() {
    let damages = ["cut", "torn", "in the middle", "also the end file"];
    for (seed, damage) in (0..20).flat_map(|seed| damages.map(|damage| (seed, damage))) {
        let mut m = Machines::new(seed, 1, 1 << 20);
        // Everything before this frame gets damaged, too.
        m.ask_for(Change::Join(4), |p| matches!(p, Progress::Done));
        let leader = m.elect(0, &[0, 1, 2], None);
        while !m.is_settled() {
            m.elect(0, &[0, 1, 2], None);
        }
        let (damaged, behind) = ((leader + 1) % COPIES, (leader + 2) % COPIES);
        m.crash(0, behind);
        m.c.submit(all_of([insert(0, 9, 10)]));
        while !m.c.unanswered.is_empty() {
            m.elect(0, &[leader, damaged], None);
        }
        let count = m.groups[0].confirmed.len() as u64;
        // Otherwise a power loss could take it back, and then nobody can know what is missing.
        let end = &m.groups[0].copies[damaged].votes.files()["shard-00000.end"];
        end.clone().sync().unwrap();
        for i in [leader, damaged] {
            m.crash(0, i);
        }
        let last = m.groups[0].confirmed.last().unwrap().len();
        let copy = &mut m.groups[0].copies[damaged];
        assert_eq!(frames(&copy.disk).len() as u64, count);
        let len = copy.disk.bytes().len();
        copy.disk.damage(|bytes| match damage {
            "cut" => bytes.truncate(len - last),
            "torn" => bytes.truncate(len - 1),
            _ => bytes[100] ^= 1,
        });
        if damage == "also the end file" {
            copy.votes.files()["shard-00000.end"].damage(|bytes| bytes[30] ^= 1);
        }
        copy.is_damaged = true;
        copy.is_suspect = true;

        // Those two could elect one of them, but neither has the payment.
        for _ in 0..500 {
            for i in [damaged, behind] {
                m.start(0, i);
                m.tick(0, i);
                m.step(0, i);
                assert!(!m.groups[0].copies[i].leads, "{damage}");
            }
        }
        let replica = m.groups[0].copies[damaged].replica.as_ref().unwrap();
        assert!(replica.has_lost());
        // With the one that has it, they go on. Without the file, this copy may think that there were more frames.
        if damage != "also the end file" {
            let new = m.elect(0, &[leader, damaged], None);
            let replica = m.groups[0].copies[damaged].replica.as_ref();
            // Once it has the frame again, it can win too.
            assert!(new == leader || replica.is_some_and(|r| !r.has_lost()));
        }
        m.settle();
    }
}

/// A leader wrote a frame that only reached a copy that doesn't count yet, and then lost it.
#[test]
fn lost_frames_come_back_without_a_leader() {
    let mut m = Machines::new(3, 1, 1 << 20);
    m.ask_for(Change::Join(4), |p| matches!(p, Progress::Done));
    m.groups[0].copies[3].exists = false;
    let leader = m.elect(0, &[0, 1, 2], None);
    while !m.is_settled() {
        m.elect(0, &[0, 1, 2], None);
    }
    let newest = m.groups[0].copies[leader].disk.clone();
    let (disk, votes) = (MemDisk::with_bytes(newest.bytes()), MemDirectory::default());
    let members = m.groups[0].members.clone();
    VoteFile::create(
        Box::new(votes.clone()),
        m.c.identity(0),
        Vote::default(),
        members,
    )
    .unwrap();
    for i in 0..COPIES {
        m.crash(0, i);
    }
    let copy = &mut m.groups[0].copies[3];
    (copy.disk, copy.votes, copy.exists) = (disk, votes, true);
    let all = frames(&newest);
    newest.damage(|bytes| bytes[100] ^= 1);
    m.groups[0].copies[leader].is_damaged = true;
    m.groups[0].copies[leader].is_suspect = true;
    m.start(0, leader);
    let replica = m.groups[0].copies[leader].replica.as_ref().unwrap();
    assert!(replica.has_lost() && replica.frame_count() < all.len() as u64);
    let mut answers = 0;
    for _ in 0..100 {
        for i in [leader, 3] {
            m.start(0, i);
            m.tick(0, i);
            m.step(0, i);
            assert!(!m.groups[0].copies[i].leads);
        }
        let copy = &mut m.groups[0].copies[leader];
        let replica = copy.replica.as_mut().unwrap();
        if !replica.has_lost() || replica.is_behind() {
            continue;
        }
        let gives_back =
            |m: &&Message| m.context == b"lost"[..] && m.get_msg_type() == MessageType::MsgAppend;
        if let Some(answer) = copy.messages.iter().find(gives_back) {
            answers += 1;
            // It only takes what fits to its own frames, and what it had before.
            let wrong: [fn(&mut Message); 4] = [
                |m| m.log_term += 1,
                |m| m.index += 1,
                |m| m.entries.last_mut().unwrap().term += 1,
                |m| {
                    let mut extra = m.entries.last().unwrap().clone();
                    extra.index += 1;
                    m.entries.push(extra);
                },
            ];
            for change in wrong {
                let mut message = answer.clone();
                change(&mut message);
                replica.receive(message.clone()).unwrap();
                assert!(!replica.is_behind(), "{message:?}");
            }
        }
    }
    assert!(answers > 0);
    assert!(
        !m.groups[0].copies[leader]
            .replica
            .as_ref()
            .unwrap()
            .has_lost()
    );
    assert_eq!(frames(&newest), all);
    m.settle();
}

/// If a file is damaged that says what the copy once had, a leader still knows some of it.
#[test]
fn a_leader_knows_what_a_copy_has_lost() {
    let mut m = Machines::new(3, 1, 1 << 20);
    let leader = m.elect(0, &[0, 1, 2], None);
    while !m.is_settled() {
        m.elect(0, &[0, 1, 2], None);
    }
    let i = (leader + 1) % COPIES;
    let copy = &mut m.groups[0].copies[i];
    let count = frames(&copy.disk).len() as u64;
    copy.replica = None;
    let last = m.groups[0].confirmed.last().unwrap().len();
    let copy = &mut m.groups[0].copies[i];
    copy.disk.cut(copy.disk.bytes().len() - last);
    copy.votes.files()["shard-00000.end"].damage(|bytes| bytes[30] ^= 1);
    m.start(0, i);
    let replica = m.groups[0].copies[i].replica.as_mut().unwrap();
    assert_eq!(replica.frame_count(), count - 1);
    assert!(!replica.has_lost(), "it can't know that yet");
    m.settle();
    assert!(frames(&m.groups[0].copies[i].disk).len() as u64 >= count);
}

/// A leader that was replaced without knowing it may still list a node as joining that has voted since, and
/// has then forgotten that. So its word only counts once the others have confirmed it again.
#[test]
fn a_node_starts_again_only_if_the_others_have_agreed_since() {
    let mut m = Machines::new(1, 1, 1 << 20);
    m.ask_for(Change::Join(4), |p| matches!(p, Progress::Done));
    let rejoin = |after| Change::Rejoin { node: 4, after };
    let any = |p: &Progress| !matches!(p, Progress::Waits(_));
    let (progress, before) = m.ask_for(rejoin(None), any);
    assert!(matches!(progress, Progress::Started), "{progress:?}");
    m.ask_for(rejoin(Some(before)), |p| matches!(p, Progress::Done));
    let (progress, _) = m.ask_for(rejoin(Some(u64::MAX)), any);
    assert!(matches!(progress, Progress::Started), "{progress:?}");
}

/// The fourth machine has a copy with everything, which doesn't count yet. Also returns who leads.
fn with_a_joining_copy() -> (Machines, usize) {
    let mut m = Machines::new(1, 1, 1 << 20);
    m.ask_for(Change::Join(4), |p| matches!(p, Progress::Done));
    while !m.groups[0].copies[3].exists {
        m.elect(0, &[0, 1, 2], None);
        m.hear(0, 3);
    }
    let leader = m.elect(0, &[0, 1, 2], None);
    while !m.is_settled() {
        m.elect(0, &[0, 1, 2, 3], None);
    }
    (m, leader)
}

/// Otherwise it could be the only one that has them. It can't lead, and wouldn't vote for the others.
#[test]
fn a_joining_copy_gets_only_what_is_confirmed() {
    let (mut m, leader) = with_a_joining_copy();
    // Only the new copy hears of these rows.
    let frames = |m: &Machines, i: usize| {
        let replica = m.groups[0].copies[i].replica.as_ref().unwrap();
        (replica.frame_count(), replica.confirmed())
    };
    let (before, _) = frames(&m, 3);
    m.c.submit(all_of([insert(0, 9, 10)]));
    for _ in 0..10 {
        for i in [leader, 3] {
            m.step(0, i);
        }
    }
    assert_eq!(frames(&m, leader), (before + 1, before));
    assert_eq!(frames(&m, 3), (before, before));
    // Once the others have them, it gets them right away.
    for _ in 0..30 {
        for i in 0..4 {
            m.step(0, i);
        }
    }
    assert_eq!(frames(&m, 3).0, frames(&m, leader).1);
    assert!(frames(&m, 3).0 > before);
    m.settle();
}

/// All of them are in the memory of the leader until they have been sent.
#[test]
fn a_joining_copy_that_does_not_answer_gets_few_messages() {
    let (mut m, leader) = with_a_joining_copy();
    let confirmed = |m: &Machines| {
        let replica = m.groups[0].copies[leader].replica.as_ref();
        replica.unwrap().confirmed()
    };
    for id in 0..30 {
        let before = confirmed(&m);
        m.c.submit(all_of([insert(0, id, 10)]));
        while confirmed(&m) == before {
            m.elect(0, &[0, 1, 2], None);
        }
    }
    let messages = &m.groups[0].copies[3].messages;
    let with_frames = messages.iter().filter(|m| !m.entries.is_empty()).count();
    assert!((1..=4).contains(&with_frames), "{with_frames} messages");
    m.settle();
}
