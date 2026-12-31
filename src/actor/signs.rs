//! Repeats the signs of life of leaders whose threads are busy.
//!
//! The copies choose a new leader if they hear nothing for about a second. A leader can be busy for that long with a large
//! transaction or a slow disk, and its successor would have to do the same work again, or never get that far.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use raft::prelude::Message;
use tokio::time::{MissedTickBehavior, interval};

use super::Places;
use super::copy::SIGN_OF_LIFE;
use crate::replica::TICK;
use crate::types::ShardId;

/// How long to do this. If a leader takes longer, its disk may never answer, and then another copy must take over. The others
/// wait for at least another second after the last sign. The largest transactions take about a second on a machine that is
/// overloaded.
const MAX_BUSY: Duration = Duration::from_secs(2);

/// The last sign of life that each leader on this node has sent to each other copy.
#[derive(Default)]
pub(super) struct Signs(Mutex<HashMap<(ShardId, u64), Sign>>);

struct Sign {
    message: Message,
    /// When the leader itself sent it.
    since: Instant,
    repeated: Instant,
}

impl Signs {
    fn lock(&self) -> MutexGuard<'_, HashMap<(ShardId, u64), Sign>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The leader of a shard has sent this. `message` is what to repeat.
    pub fn sent(&self, shard: ShardId, message: Message, now: Instant) {
        let sign = Sign {
            since: now,
            repeated: now,
            message,
        };
        self.lock().insert((shard, sign.message.to), sign);
    }

    /// The copy on this node doesn't lead any more.
    pub fn stop(&self, shard: ShardId) {
        self.lock().retain(|(of, _), _| *of != shard);
    }

    /// Those that should have been followed by another one by now.
    fn due(&self, now: Instant) -> Vec<(ShardId, Message)> {
        let mut signs = self.lock();
        signs.retain(|_, sign| now.saturating_duration_since(sign.since) < MAX_BUSY);
        let late = signs.iter_mut().filter_map(|((shard, _), sign)| {
            let is_late = now.saturating_duration_since(sign.repeated) > SIGN_OF_LIFE;
            is_late.then(|| {
                sign.repeated = now;
                (*shard, sign.message.clone())
            })
        });
        late.collect()
    }
}

impl Places {
    /// Never ends.
    pub(crate) async fn repeat_signs_of_life(&self) {
        let mut ticks = interval(TICK);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            for (shard, message) in self.signs.due(Instant::now()) {
                self.send_to_copy(shard, &message);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_busy_leader_needs_help() {
        let signs = Signs::default();
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let due = |ms| {
            let mut due: Vec<_> = signs.due(at(ms)).iter().map(|(s, m)| (s.0, m.to)).collect();
            due.sort_unstable();
            due
        };
        let to = |to| Message {
            to,
            ..Message::default()
        };
        for (shard, node) in [(0, 2), (0, 3), (1, 2)] {
            signs.sent(ShardId(shard), to(node), start);
        }
        assert_eq!(due(200), []);
        // The leader of shard 1 goes on.
        signs.sent(ShardId(1), to(2), at(200));
        assert_eq!(due(300), [(0, 2), (0, 3)]);
        assert_eq!(due(450), [(1, 2)]);
        assert_eq!(due(700), [(0, 2), (0, 3), (1, 2)]);
        signs.stop(ShardId(1));
        assert_eq!(due(1_900), [(0, 2), (0, 3)]);
        // It may never go on.
        assert_eq!(due(2_100), []);
        signs.sent(ShardId(0), to(2), at(3_000));
        assert_eq!(due(3_300), [(0, 2)]);
    }
}
