//! What can be asked of a shard. Each question is a type that knows the type of its answer, see [`Ask`].
//! [`Question`] and [`Answer`] are the same as data, for a shard on another machine.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::numbers::{TableNumber, Time};
use crate::shard::{ReadFn, Rest, Scope};
use crate::sql::error::SqlError;
use crate::sql::select::{PartResult, Running, Scan};
use crate::state::Table;
use crate::types::ShardId;

/// Why a shard didn't answer a question.
pub(crate) enum ReadFailure {
    /// It had to wait for this shard, which has stopped.
    Stopped(ShardId),
    /// It is on another node, which says this.
    Remote(String),
}

/// A question to one shard.
pub(crate) trait Ask {
    type Answer: Send + 'static;

    /// What the answer depends on.
    fn scope(&self) -> Scope;

    /// Answers it on the thread of a shard of this node.
    fn read(
        self,
        on_answer: impl FnOnce(Result<Self::Answer, ReadFailure>) + Send + Sync + 'static,
    ) -> ReadFn;

    /// For a shard on another node. Returns the answer instead if that node can't work it out.
    fn into_question(self) -> Result<Question, Self::Answer>;

    /// What the other node has sent back, or `None` if that answers another question.
    fn from_answer(answer: Answer) -> Option<Self::Answer>;
}

/// All tables, in the order of their numbers. Only [`TABLES_SHARD`](crate::record::TABLES_SHARD) knows
/// them all.
pub(crate) struct Tables {
    /// If given, the shard makes no more tables with an earlier time than this one. It must be one that a
    /// clock has reached.
    pub until: Option<Time>,
}

impl Ask for Tables {
    type Answer = Arc<Vec<Table>>;

    fn scope(&self) -> Scope {
        self.until.map_or(Scope::All, Scope::Snapshot)
    }

    fn read(
        self,
        on_answer: impl FnOnce(Result<Self::Answer, ReadFailure>) + Send + Sync + 'static,
    ) -> ReadFn {
        Box::new(move |state, _| {
            on_answer(match state {
                Ok(state) => Ok(state.tables().clone()),
                Err(stopped) => Err(ReadFailure::Stopped(stopped)),
            });
            None
        })
    }

    fn into_question(self) -> Result<Question, Self::Answer> {
        Ok(Question::Tables(self.until))
    }

    fn from_answer(answer: Answer) -> Option<Self::Answer> {
        match answer {
            Answer::Tables(tables) => Some(tables),
            _ => None,
        }
    }
}

/// Not really a question: the answer comes once all transactions of other shards have ended that the shard held
/// something for when this arrived.
///
/// If all shards have answered after a change of a table, whoever knew only the old one is done. A transaction that was held
/// on another shard than its coordinator has ended. One that wasn't will be refused: either where it gets to a shard with
/// rows of the table, or by its coordinator, which looks at the tables again before it decides.
pub(crate) struct HoldsHaveEnded;

impl Ask for HoldsHaveEnded {
    type Answer = ();

    fn scope(&self) -> Scope {
        Scope::All
    }

    fn read(
        self,
        on_answer: impl FnOnce(Result<Self::Answer, ReadFailure>) + Send + Sync + 'static,
    ) -> ReadFn {
        Box::new(move |state, _| {
            on_answer(state.map(drop).map_err(ReadFailure::Stopped));
            None
        })
    }

    fn into_question(self) -> Result<Question, Self::Answer> {
        Ok(Question::HoldsHaveEnded)
    }

    fn from_answer(answer: Answer) -> Option<Self::Answer> {
        matches!(answer, Answer::HoldsHaveEnded).then_some(())
    }
}

/// Not really a question either: when the answer comes, the shard has everything up to this time, and all that it posts
/// from then on is later. The time must be one that a clock has reached.
pub(crate) struct EndsBefore(pub Time);

impl Ask for EndsBefore {
    type Answer = ();

    fn scope(&self) -> Scope {
        Scope::Snapshot(self.0)
    }

    fn read(
        self,
        on_answer: impl FnOnce(Result<Self::Answer, ReadFailure>) + Send + Sync + 'static,
    ) -> ReadFn {
        HoldsHaveEnded.read(on_answer)
    }

    fn into_question(self) -> Result<Question, Self::Answer> {
        Ok(Question::EndsBefore(self.0))
    }

    fn from_answer(answer: Answer) -> Option<Self::Answer> {
        matches!(answer, Answer::EndsBefore).then_some(())
    }
}

/// About how many bytes a shard has of the rows and entries of these tables and indexes, or altogether.
pub(crate) struct Size(pub Option<Vec<TableNumber>>);

impl Ask for Size {
    type Answer = u64;

    fn scope(&self) -> Scope {
        Scope::Unsettled
    }

    fn read(
        self,
        on_answer: impl FnOnce(Result<Self::Answer, ReadFailure>) + Send + Sync + 'static,
    ) -> ReadFn {
        Box::new(move |state, _| {
            on_answer(match state {
                Ok(state) => Ok(state.size_of(self.0.as_deref())),
                Err(stopped) => Err(ReadFailure::Stopped(stopped)),
            });
            None
        })
    }

    fn into_question(self) -> Result<Question, Self::Answer> {
        Ok(Question::Size(self.0))
    }

    fn from_answer(answer: Answer) -> Option<Self::Answer> {
        match answer {
            Answer::Size(size) => Some(size),
            _ => None,
        }
    }
}

/// A shard's part of a SELECT.
impl Ask for Arc<Scan> {
    type Answer = Result<PartResult, SqlError>;

    fn scope(&self) -> Scope {
        Scan::scope(self)
    }

    fn read(
        self,
        on_answer: impl FnOnce(Result<Self::Answer, ReadFailure>) + Send + Sync + 'static,
    ) -> ReadFn {
        go_on(Running::new(self), on_answer)
    }

    fn into_question(self) -> Result<Question, Self::Answer> {
        Ok(Question::Scan(self))
    }

    fn from_answer(answer: Answer) -> Option<Self::Answer> {
        match answer {
            Answer::Scan(part) => Some(part),
            _ => None,
        }
    }
}

/// The rest of a scan of a [snapshot](Scope::Snapshot) that has paused.
impl Ask for Running {
    type Answer = Result<PartResult, SqlError>;

    fn scope(&self) -> Scope {
        self.scan().scope()
    }

    fn read(
        self,
        on_answer: impl FnOnce(Result<Self::Answer, ReadFailure>) + Send + Sync + 'static,
    ) -> ReadFn {
        go_on(self, on_answer)
    }

    /// If the shard has moved, the other node begins again.
    fn into_question(self) -> Result<Question, Self::Answer> {
        self.begin_again().map(Question::Scan).map_err(Err)
    }

    fn from_answer(answer: Answer) -> Option<Self::Answer> {
        <Arc<Scan>>::from_answer(answer)
    }
}

/// Runs a scan with all its pauses.
fn go_on(
    mut scan: Running,
    on_answer: impl FnOnce(Result<Result<PartResult, SqlError>, ReadFailure>) + Send + Sync + 'static,
) -> ReadFn {
    Box::new(move |state, pace| {
        let result = match state {
            Ok(state) => scan.run(state, pace).map(Ok),
            Err(stopped) => Some(Err(ReadFailure::Stopped(stopped))),
        };
        match result {
            Some(result) => {
                on_answer(result);
                None
            }
            None => Some(Rest(go_on(scan, on_answer))),
        }
    })
}

/// Any [`Ask`], in a message to another node.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Question {
    Tables(Option<Time>),
    Scan(Arc<Scan>),
    HoldsHaveEnded,
    EndsBefore(Time),
    Size(Option<Vec<TableNumber>>),
}

/// Each variant answers the question with the same name.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Answer {
    Tables(Arc<Vec<Table>>),
    Scan(Result<PartResult, SqlError>),
    HoldsHaveEnded,
    EndsBefore,
    Size(u64),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_to_another_question_is_none() {
        let tables = || Answer::Tables(Arc::default());
        let failed = || Answer::Scan(Err(SqlError::new("22012", "division by zero")));
        assert!(Tables::from_answer(tables()).is_some());
        assert!(Tables::from_answer(failed()).is_none());
        assert!(<Arc<Scan>>::from_answer(failed()).is_some());
        assert!(<Arc<Scan>>::from_answer(tables()).is_none());
    }
}
