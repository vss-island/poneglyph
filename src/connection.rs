//! SQL from Rust, without a server in between.

use std::panic::resume_unwind;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{self, JoinHandle};

use bigdecimal::BigDecimal;
use chrono::DateTime;
use futures::executor::block_on;

use crate::actor::STACK_SIZE;
use crate::sql::Database;
use crate::sql::error::{SqlError, code};
use crate::sql::session::{Outcome, Session};
use crate::sql::value::{Type, Value, check_numeric, date, integer};
use crate::types::Error;

/// Runs one statement after another. It can have one open transaction, like the connection of a client.
/// Threads that work at the same time need one each.
///
/// Dropping it rolls back a transaction that is still open.
pub struct Connection {
    /// `None` only while it is dropped.
    requests: Option<Sender<Request>>,
    answers: Receiver<Result<Rows, SqlError>>,
    /// Complicated statements take more stack space than the caller may have.
    thread: Option<JoinHandle<()>>,
}

enum Request {
    Script(String),
    Statement(String, Vec<Value>),
}

/// The result of one statement.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Rows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    /// How many rows the statement has returned or changed.
    pub count: usize,
}

impl Database {
    /// Makes a connection, which has a thread of its own.
    pub fn connect(self: &Arc<Self>) -> Result<Connection, Error> {
        let (requests, inbox) = channel();
        let (outbox, answers) = channel();
        let mut session = Session::new(self.clone());
        let thread = thread::Builder::new()
            .name("connection".into())
            .stack_size(STACK_SIZE)
            .spawn(move || {
                for request in inbox {
                    let answer = match request {
                        Request::Script(sql) => run(&mut session, &sql),
                        Request::Statement(sql, params) => query(&mut session, &sql, &params),
                    };
                    if outbox.send(answer).is_err() {
                        return;
                    }
                }
            })?;
        Ok(Connection {
            requests: Some(requests),
            answers,
            thread: Some(thread),
        })
    }
}

impl Connection {
    /// Runs all statements in the text and returns the result of the last one.
    ///
    /// Several statements are one transaction, unless they contain BEGIN or COMMIT. But without BEGIN, a
    /// CREATE TABLE is made at once, together with what comes before it, and stays if a later statement
    /// fails.
    pub fn run(&mut self, sql: &str) -> Result<Rows, SqlError> {
        self.ask(Request::Script(sql.into()))
    }

    /// Runs one statement. `params` are the values of `$1`, `$2` and so on.
    ///
    /// They are never read as SQL, so they are the right place for anything that comes from a user. A
    /// [`Value::Text`] can stand for a value of any type.
    pub fn query(&mut self, sql: &str, params: &[Value]) -> Result<Rows, SqlError> {
        self.ask(Request::Statement(sql.into(), params.into()))
    }

    fn ask(&mut self, request: Request) -> Result<Rows, SqlError> {
        let requests = self.requests.as_ref();
        let sent = requests.is_some_and(|r| r.send(request).is_ok());
        if sent && let Ok(answer) = self.answers.recv() {
            return answer;
        }
        // It only ends early if there is a bug.
        if let Some(Err(panic)) = self.thread.take().map(JoinHandle::join) {
            resume_unwind(panic);
        }
        Err(SqlError::new(code::INTERNAL, "the connection has ended"))
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.requests = None;
        // Afterwards nothing holds on to the database any more.
        let _ = self.thread.take().map(JoinHandle::join);
    }
}

fn run(session: &mut Session, sql: &str) -> Result<Rows, SqlError> {
    let (mut outcomes, error) = block_on(session.run_script(sql));
    match error.or_else(|| no_copy(session, &outcomes)) {
        Some(e) => Err(e),
        None => Ok(outcomes.pop().map(Rows::from).unwrap_or_default()),
    }
}

fn query(session: &mut Session, sql: &str, params: &[Value]) -> Result<Rows, SqlError> {
    let prepared = session.prepare(sql, &[])?;
    let (needed, count) = (prepared.params.len(), params.len());
    let params = if needed == count {
        let params = params.iter().zip(&prepared.params);
        params.map(|(value, ty)| convert(value, *ty)).collect()
    } else {
        let message = format!("the statement needs {needed} parameters, but got {count}");
        Err(SqlError::new(code::PROTOCOL, message))
    };
    let params: Vec<_> = params.inspect_err(|_| session.fail())?;
    let outcome = [block_on(session.execute(&prepared, &params))?];
    match no_copy(session, &outcome) {
        Some(e) => Err(e),
        None => Ok(outcome
            .into_iter()
            .map(Rows::from)
            .next()
            .unwrap_or_default()),
    }
}

/// The error of a `COPY`, whose rows go to and come from a client of the server.
fn no_copy(session: &mut Session, outcomes: &[Outcome]) -> Option<SqlError> {
    let is_copy = |o: &Outcome| matches!(o, Outcome::CopyIn { .. } | Outcome::CopyOut { .. });
    outcomes.iter().any(is_copy).then(|| {
        session.fail();
        SqlError::unsupported("COPY without a server").hint("Use SELECT and INSERT.")
    })
}

fn convert(value: &Value, ty: Type) -> Result<Value, SqlError> {
    match (value, ty) {
        (Value::Null, _) | (Value::Bool(_), Type::Bool) | (Value::Uuid(_), Type::Uuid) => {
            Ok(value.clone())
        }
        // A program can make values that SQL can't.
        (Value::Numeric(n), Type::Numeric) => check_numeric(n.clone()).map(Value::Numeric),
        (Value::Timestamptz(t), Type::Timestamptz) => match DateTime::from_timestamp_micros(*t) {
            Some(_) => Ok(value.clone()),
            None => {
                let message = format!("{ty} out of range");
                Err(SqlError::new(code::DATETIME_OUT_OF_RANGE, message))
            }
        },
        (Value::Date(day), Type::Date) => date(i64::from(*day)),
        (Value::Timestamp(t), Type::Timestamp) => match DateTime::from_timestamp_micros(*t) {
            Some(_) => Ok(value.clone()),
            None => {
                let message = format!("{ty} out of range");
                Err(SqlError::new(code::DATETIME_OUT_OF_RANGE, message))
            }
        },
        (Value::Time(t), Type::Time) if (0..=crate::sql::value::MICROS_PER_DAY).contains(t) => {
            Ok(value.clone())
        }
        (Value::Real(_), Type::Real)
        | (Value::Double(_), Type::Double)
        | (Value::Bytea(_), Type::Bytea)
        | (Value::Interval(_), Type::Interval)
        | (Value::Jsonb(_), Type::Jsonb) => Ok(value.clone()),
        (Value::Real(n), Type::Double) => Ok(Value::Double(crate::Double(n.0.into()))),
        (Value::Int(n), Type::Int2 | Type::Int4 | Type::Int8) => integer(*n, ty),
        (Value::Int(n), Type::Numeric) => Ok(Value::Numeric(BigDecimal::from(*n))),
        (Value::Text(text), _) => Value::parse(text, ty),
        _ => {
            let message = format!("a parameter of type {ty} can't have the value {value}");
            Err(SqlError::new(code::TYPE_MISMATCH, message))
        }
    }
}

impl From<Outcome> for Rows {
    fn from(outcome: Outcome) -> Self {
        match outcome {
            Outcome::Rows { columns, rows, .. } => Self {
                columns: columns.into_iter().map(|c| c.name).collect(),
                count: rows.len(),
                rows,
            },
            Outcome::Changed { count, .. } => Self {
                count,
                ..Self::default()
            },
            Outcome::Done(_)
            | Outcome::Empty
            | Outcome::CopyIn { .. }
            | Outcome::CopyOut { .. } => Self::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Uuid;

    #[test]
    fn a_program_can_pass_any_value_that_fits() {
        let text = |t: &str| Value::Text(t.into());
        let number = |t: &str| Value::Numeric(t.parse().unwrap());
        let id = Uuid::from_u128(1);
        for (value, ty, expected) in [
            (Value::Null, Type::Uuid, Value::Null),
            (Value::Int(5), Type::Int2, Value::Int(5)),
            (Value::Int(5), Type::Numeric, number("5")),
            (number("1.50"), Type::Numeric, number("1.50")),
            (Value::Uuid(id), Type::Uuid, Value::Uuid(id)),
            (text(&id.to_string()), Type::Uuid, Value::Uuid(id)),
            (text("5"), Type::Int8, Value::Int(5)),
            (text("5"), Type::Text, text("5")),
            (
                Value::Timestamptz(0),
                Type::Timestamptz,
                Value::Timestamptz(0),
            ),
            (Value::Date(0), Type::Date, Value::Date(0)),
            (text("1970-01-02"), Type::Date, Value::Date(1)),
        ] {
            assert_eq!(convert(&value, ty), Ok(expected), "{value:?} as {ty}");
        }
        for (value, ty, expected) in [
            (Value::Int(40_000), Type::Int2, code::OUT_OF_RANGE),
            (Value::Int(5), Type::Text, code::TYPE_MISMATCH),
            (Value::Int(1), Type::Bool, code::TYPE_MISMATCH),
            (number("5"), Type::Int8, code::TYPE_MISMATCH),
            (Value::Uuid(id), Type::Text, code::TYPE_MISMATCH),
            (text("five"), Type::Int8, code::INVALID_TEXT),
            (
                Value::Timestamptz(i64::MAX),
                Type::Timestamptz,
                code::DATETIME_OUT_OF_RANGE,
            ),
            (
                Value::Date(i32::MAX),
                Type::Date,
                code::DATETIME_OUT_OF_RANGE,
            ),
            (Value::Date(0), Type::Timestamptz, code::TYPE_MISMATCH),
        ] {
            let error = convert(&value, ty).unwrap_err();
            assert_eq!(error.code, expected, "{value:?} as {ty}");
        }
    }
}
