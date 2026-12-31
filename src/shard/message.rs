//! What a shard is told and what it says.

use super::*;

pub(crate) type CommitResult = Result<CommitReceipt, Reject>;

/// Since when the shard has logged that it holds its part, or why it can't. Once all have voted yes, the transaction is final,
/// so the posting time follows from these times.
pub(super) type Vote = Result<Time, No>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum No {
    /// Writes that were already made. They must be left out, and the rest checked again.
    Duplicates(Vec<Duplicate>),
    Rejected(usize, Reject),
    /// Something later than this attempt is in its way, so it must start again.
    StartAgain,
}

/// What a coordinator asks another shard to hold.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Prepared {
    /// When the coordinator started the attempt, by its clock.
    pub(super) prepared_at: Time,
    pub(super) part: Part,
    /// What the updates in the part do.
    pub(super) steps: Steps,
    pub(super) unreferenced: Unreferenced,
    pub(super) versions: Versions,
}

impl Prepared {
    /// `steps` can have others than those that the part needs.
    pub(super) fn new(
        prepared_at: Time,
        part: Part,
        steps: &Steps,
        unreferenced: &Unreferenced,
        versions: &Versions,
    ) -> Self {
        let needed = part.iter().flat_map(|(_, write)| match write {
            Write::Update { steps, .. } => &steps[..],
            _ => &[],
        });
        let step = |number: &StepNumber| Some((*number, steps.get(number)?.clone()));
        Self {
            prepared_at,
            steps: needed.filter_map(step).collect(),
            unreferenced: unreferenced.clone(),
            versions: versions.clone(),
            part,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum PeerMessage {
    Prepare {
        hold: AttemptNumber,
        prepared: Prepared,
    },
    Vote {
        hold: AttemptNumber,
        vote: Vote,
    },
    /// The coordinator's decision: the posting time, or `None` if it was aborted.
    Resolve {
        hold: AttemptNumber,
        posted_at: Option<Time>,
    },
    /// Asks the coordinator for a decision that a crash may have hidden from this shard.
    Query {
        hold: AttemptNumber,
    },
    /// The answer if the coordinator can't know that after a crash, because it needs another shard that has stopped. So nobody
    /// should wait for it.
    Blocked {
        hold: AttemptNumber,
        by: ShardId,
    },
    /// Asks a participant whether it holds its part, because a crash has hidden the votes from the coordinator. If not, it must
    /// never do so from then on.
    Ask {
        hold: AttemptNumber,
        prepared_at: Time,
    },
    /// Since when it does.
    Answer {
        hold: AttemptNumber,
        held_at: Option<Time>,
    },
}

impl PeerMessage {
    pub fn hold(&self) -> AttemptNumber {
        match self {
            Self::Prepare { hold, .. }
            | Self::Vote { hold, .. }
            | Self::Resolve { hold, .. }
            | Self::Blocked { hold, .. }
            | Self::Ask { hold, .. }
            | Self::Answer { hold, .. }
            | Self::Query { hold } => *hold,
        }
    }
}

/// What a read looks at, which decides the holds it waits for.
#[derive(Clone, Debug)]
pub(crate) enum Scope {
    Row(RowKey),
    /// Everything on the shard.
    All,
    /// Everything as it was at a time. It must be one that a clock has reached: that of a shard, from
    /// [`Input::Clock`], or that of a machine.
    Snapshot(Time),
    /// The same for a single row.
    RowAt(RowKey, Time),
    /// The shard as it is right now, including unfinished holds. Waits for nothing.
    #[cfg(test)]
    Unsettled,
}

impl Scope {
    /// The time that a read is as of, if that was decided before.
    pub fn time(&self) -> Option<Time> {
        match self {
            Self::Snapshot(at) | Self::RowAt(_, at) => Some(*at),
            _ => None,
        }
    }
}

/// Looks at a shard's state. Gets an error if it had to wait for a shard that has stopped.
///
/// If it takes longer than its [`Pace`], it returns the rest of its work, which goes on after some
/// requests of others. The state is a later one then, so it must only look at what doesn't change
/// any more, which is everything up to the time of a [`Scope::Snapshot`].
pub(crate) type ReadFn =
    Box<dyn FnOnce(Result<&State, ShardId>, &Pace) -> Option<Rest> + Send + Sync>;

/// What is left of a read that has paused.
pub(crate) struct Rest(pub ReadFn);

/// Gets the end of a shard's log.
pub(crate) type TellEnd = Box<dyn FnOnce(LogPosition) + Send + Sync>;

/// Gets the time of a shard.
pub(crate) type TellTime = Box<dyn FnOnce(Time) + Send + Sync>;

/// `T` says where a reply goes. The shard only stores it and hands it back.
pub(crate) enum Input<T> {
    /// Best goes to a shard that the transaction writes to, see `Places::coordinator`.
    Commit {
        reply_to: T,
        transaction: Transaction,
    },
    Read {
        scope: Scope,
        run: ReadFn,
    },
    /// Asks for the time of this shard. Whatever was confirmed before is not later.
    Clock(TellTime),
    /// Asks where the log ends once it has every record up to this time. All later records get later
    /// timestamps, also after a restart. The time must be one that the clock of a shard has reached.
    End {
        at: Time,
        tell: TellEnd,
    },
    Peer {
        from: ShardId,
        /// The sender's clock.
        at: Time,
        message: PeerMessage,
    },
    /// Another shard stopped and won't answer until [`Input::PeerStarted`].
    PeerStopped(ShardId),
    /// A shard that had stopped is back.
    PeerStarted(ShardId),
}

#[derive(Debug)]
pub(crate) enum Output<T> {
    Reply {
        to: T,
        result: CommitResult,
    },
    Send {
        to: ShardId,
        at: Time,
        message: PeerMessage,
    },
    /// Another shard should coordinate this transaction, because it has come in the way of others here. It was called off, so
    /// it is as if this shard had never got it.
    Forward {
        to: ShardId,
        reply_to: T,
        transaction: Transaction,
    },
}

impl Transaction {
    /// The shard that coordinates, unless one on the client's node can do it.
    pub(crate) fn coordinator(&self, shard_count: ShardCount) -> ShardId {
        let first = self.writes.first();
        first.map_or(ShardId(0), |w| w.shard(shard_count))
    }
}
