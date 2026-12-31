//! Ending a statement before it is done, because the client says so or because it takes too long.
//!
//! Whatever can take long asks [`check`] from time to time. A statement that has begun to commit isn't ended any more,
//! because nobody could say then whether it was made.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Instant;

use tokio::sync::Notify;

use super::error::{SqlError, code};

/// How many quick steps are fine between two calls of [`Interrupt::check`].
const STEPS: u32 = 64;

tokio::task_local! {
    /// That of the statement that runs. `None` is for work that must be done to the end.
    static CURRENT: Option<Interrupt>;
}

/// Says whether a statement has to end. Clones are for the same statement.
#[derive(Clone, Debug)]
pub(crate) struct Interrupt(Arc<Shared>);

#[derive(Debug)]
struct Shared {
    /// See `statement_timeout`.
    deadline: Option<Instant>,
    /// 0, or a [`Reason`].
    reason: AtomicU8,
    changed: Notify,
}

/// Why somebody else ends a statement.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Reason {
    Canceled = 1,
    /// The whole connection has to go.
    Terminated = 2,
}

impl Interrupt {
    pub fn new(deadline: Option<Instant>, reason: Option<Reason>) -> Self {
        Self(Arc::new(Shared {
            deadline,
            reason: AtomicU8::new(reason.map_or(0, |reason| reason as u8)),
            changed: Notify::new(),
        }))
    }

    /// Makes this one for the next statement, if nobody has it any more from the one before.
    pub fn renew(&mut self, deadline: Option<Instant>, reason: Option<Reason>) {
        match Arc::get_mut(&mut self.0) {
            Some(shared) => {
                shared.deadline = deadline;
                *shared.reason.get_mut() = reason.map_or(0, |reason| reason as u8);
            }
            None => *self = Self::new(deadline, reason),
        }
    }

    /// That of the statement that runs on this thread now.
    pub fn current() -> Option<Self> {
        CURRENT.try_with(Clone::clone).ok().flatten()
    }

    pub fn interrupt(&self, reason: Reason) {
        self.0.reason.fetch_max(reason as u8, Ordering::Relaxed);
        self.0.changed.notify_waiters();
    }

    /// Fails if the statement has to end.
    pub fn check(&self) -> Result<(), SqlError> {
        let message = match self.0.reason.load(Ordering::Relaxed) {
            0 if self.0.deadline.is_none_or(|end| Instant::now() < end) => return Ok(()),
            0 => "canceling statement due to statement timeout",
            reason if reason == Reason::Terminated as u8 => return Err(terminated()),
            _ => "canceling statement due to user request",
        };
        Err(SqlError::new(code::CANCELED, message))
    }

    /// Ends when the statement has to.
    async fn reached(&self) -> SqlError {
        loop {
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            // Whatever happens from here on wakes it.
            changed.as_mut().enable();
            if let Err(e) = self.check() {
                return e;
            }
            match self.0.deadline {
                // Without a server there is no clock that wakes anybody.
                Some(end) if tokio::runtime::Handle::try_current().is_ok() => {
                    let _ = tokio::time::timeout_at(end.into(), changed).await;
                }
                _ => changed.await,
            }
        }
    }
}

/// For a client whose connection somebody has ended.
pub(crate) fn terminated() -> SqlError {
    let message = "terminating connection due to administrator command";
    SqlError::new(code::TERMINATED, message)
}

/// Fails if the statement that runs on this thread has to end.
pub(crate) fn check() -> Result<(), SqlError> {
    let result = CURRENT.try_with(|current| current.as_ref().map_or(Ok(()), Interrupt::check));
    result.unwrap_or(Ok(()))
}

/// Waits for something that changes nothing, or for the end of the statement.
pub(super) async fn or_interrupted<T>(waited_for: impl Future<Output = T>) -> Result<T, SqlError> {
    let Some(interrupt) = Interrupt::current() else {
        return Ok(waited_for.await);
    };
    tokio::select! {
        biased;
        result = waited_for => Ok(result),
        error = interrupt.reached() => Err(error),
    }
}

/// Whether a statement runs, so that this is a part of it.
pub(super) fn is_in_statement() -> bool {
    CURRENT.try_with(|_| ()).is_ok()
}

/// Runs a statement that can be ended.
///
/// An `async fn` would have room for `statement` twice: as an argument, and while it waits for it.
pub(super) fn with<T>(
    interrupt: Interrupt,
    statement: impl Future<Output = T>,
) -> impl Future<Output = T> {
    CURRENT.scope(Some(interrupt), statement)
}

/// Does a part of a statement on another thread.
pub(super) fn during<T>(interrupt: Option<Interrupt>, part: impl FnOnce() -> T) -> T {
    CURRENT.sync_scope(interrupt, part)
}

/// Runs something to its end, whatever happens to the statement. It puts things in order after an error.
pub(super) fn to_the_end<T>(work: impl Future<Output = T>) -> impl Future<Output = T> {
    CURRENT.scope(None, work)
}

/// For a loop with many quick steps.
#[derive(Debug, Default)]
pub(super) struct Steps {
    interrupt: Option<Interrupt>,
    count: u32,
}

impl Steps {
    pub fn new() -> Self {
        Self {
            interrupt: Interrupt::current(),
            count: 0,
        }
    }

    /// Must be called in each step.
    pub fn next(&mut self) -> Result<(), SqlError> {
        let Some(interrupt) = &self.interrupt else {
            return Ok(());
        };
        self.count = self.count.wrapping_add(1);
        match self.count.is_multiple_of(STEPS) {
            true => interrupt.check(),
            false => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::executor::block_on;

    use super::*;

    #[test]
    fn a_statement_ends_at_its_time_or_when_somebody_says_so() {
        let message = |interrupt: &Interrupt| interrupt.check().unwrap_err().message;
        let late = Interrupt::new(Some(Instant::now()), None);
        assert!(message(&late).contains("statement timeout"));
        // Whoever says so is more important, and the end of the connection most of all.
        late.interrupt(Reason::Terminated);
        late.interrupt(Reason::Canceled);
        assert_eq!(late.check().unwrap_err().code, code::TERMINATED);

        let end = Instant::now() + Duration::from_secs(60);
        let interrupt = Interrupt::new(Some(end), None);
        assert!(interrupt.check().is_ok());
        interrupt.clone().interrupt(Reason::Canceled);
        assert!(message(&interrupt).contains("user request"));
    }

    #[test]
    fn only_what_belongs_to_the_statement_is_ended() {
        assert!(check().is_ok() && !is_in_statement());
        let canceled = Interrupt::new(None, Some(Reason::Canceled));
        block_on(with(canceled, async {
            assert!(check().is_err() && is_in_statement());
            assert!(
                (0..STEPS)
                    .try_fold(Steps::new(), |mut s, _| s.next().map(|()| s))
                    .is_err()
            );
            to_the_end(async { assert!(check().is_ok() && is_in_statement()) }).await;
            let never = or_interrupted(std::future::pending::<()>()).await;
            assert_eq!(never.unwrap_err().code, code::CANCELED);
        }));
    }

    #[test]
    fn waiting_ends_when_another_thread_says_so() {
        let interrupt = Interrupt::new(None, None);
        let other = interrupt.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            other.interrupt(Reason::Canceled);
        });
        let waited = with(interrupt, or_interrupted(std::future::pending::<()>()));
        assert!(block_on(waited).is_err());
    }
}
