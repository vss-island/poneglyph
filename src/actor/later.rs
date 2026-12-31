//! Lets small changes go before large ones that came earlier.
//!
//! A change of 100,000 rows takes a shard some 20 ms or more. If several clients load that many at a time, whoever wants to
//! change a single row would wait for all of them that are in the mailbox already.

use super::*;

/// With more rows than this, others go first.
const MANY: usize = if cfg!(test) { 3 } else { 1_000 };
/// The most rows of several large changes that go together, with one sync. A single one can have more.
const MAX_ROWS: usize = 10 * MANY;

/// The messages about large changes, in the order in which they came.
#[derive(Default)]
pub(super) struct Later(VecDeque<(Input<ReplyTo>, usize)>);

impl Later {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Keeps what is about many rows, and returns the others. `size` says how many rows a message is about.
    pub fn sort(
        &mut self,
        inputs: Vec<Input<ReplyTo>>,
        size: impl Fn(&Input<ReplyTo>) -> usize,
    ) -> Vec<Input<ReplyTo>> {
        let mut first = Vec::with_capacity(inputs.len());
        for input in inputs {
            let size = size(&input);
            if size > MANY
                || self
                    .0
                    .iter()
                    .any(|(earlier, _)| must_follow(&input, earlier))
            {
                self.0.push_back((input, size));
            } else {
                first.push(input);
            }
        }
        first
    }

    /// The next ones, at least one if there is any.
    pub fn take(&mut self) -> Vec<Input<ReplyTo>> {
        let mut rows = 0;
        let mut next = Vec::new();
        while let Some((input, size)) = self
            .0
            .pop_front_if(|(_, size)| next.is_empty() || rows + *size <= MAX_ROWS)
        {
            rows += size;
            next.push(input);
        }
        next
    }
}

/// Whether a message must not overtake this earlier one. Shards could cope with that, but only after they have asked each
/// other again, which takes long.
fn must_follow(input: &Input<ReplyTo>, earlier: &Input<ReplyTo>) -> bool {
    let news_of = |input: &Input<ReplyTo>| match input {
        Input::PeerStopped(peer) | Input::PeerStarted(peer) => Some(*peer),
        _ => None,
    };
    let message = |input: &Input<ReplyTo>| match input {
        Input::Peer { from, message, .. } => Some((*from, message.hold())),
        _ => None,
    };
    let peer = |input: &Input<ReplyTo>| news_of(input).or(message(input).map(|(from, _)| from));
    let has_news = news_of(input).is_some() || news_of(earlier).is_some();
    let is_same_peer = peer(input).is_some() && peer(input) == peer(earlier);
    // The log ends after everything that was there before.
    matches!(input, Input::End { .. })
        || has_news && is_same_peer
        || message(input).is_some() && message(input) == message(earlier)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::numbers::AttemptNumber;

    fn message(from: u16, hold: u64) -> Input<ReplyTo> {
        Input::Peer {
            from: ShardId(from),
            at: Time::new(1),
            message: PeerMessage::Query {
                hold: AttemptNumber::new(hold),
            },
        }
    }

    fn names(inputs: &[Input<ReplyTo>]) -> Vec<(u16, Option<u64>)> {
        let name = |input: &Input<ReplyTo>| match input {
            Input::Peer { from, message, .. } => (from.0, Some(message.hold().get())),
            Input::PeerStopped(peer) | Input::PeerStarted(peer) => (peer.0, None),
            _ => unreachable!("the test has no others"),
        };
        inputs.iter().map(name).collect()
    }

    #[test]
    fn small_changes_go_first_unless_they_belong_to_a_large_one() {
        let mut later = Later::default();
        let size = |input: &Input<ReplyTo>| match input {
            Input::Peer { message, .. } if message.hold().get() >= 100 => 28,
            Input::Peer { message, .. } if message.hold().get() >= 50 => 5,
            _ => 1,
        };
        let inputs = vec![
            message(1, 100),
            message(1, 1),
            message(2, 50),
            message(2, 51),
            Input::PeerStopped(ShardId(3)),
            Input::PeerStopped(ShardId(2)),
            message(2, 2),
            message(3, 2),
        ];
        let first = later.sort(inputs, size);
        assert_eq!(names(&first), [(1, Some(1)), (3, None), (3, Some(2))]);
        // The sizes can be different when the next ones come.
        let first = later.sort(vec![message(1, 100), message(1, 3)], |_| 0);
        assert_eq!(names(&first), [(1, Some(3))]);
        assert_eq!(names(&later.take()), [(1, Some(100))]);
        let rest = [
            (2, Some(50)),
            (2, Some(51)),
            (2, None),
            (2, Some(2)),
            (1, Some(100)),
        ];
        assert_eq!(names(&later.take()), rest);
        assert!(later.is_empty() && later.take().is_empty());
    }
}
