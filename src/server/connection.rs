//! Reading what a client sends, from its first byte to its last.
//!
//! The library has a loop like this one, but it takes messages of up to 1 GB from anybody, also from somebody who
//! hasn't signed in and never will.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::BytesMut;
use futures::SinkExt;
use pgwire::api::{ClientInfo, PgWireConnectionState, PgWireServerHandlers};
use pgwire::error::PgWireError;
use pgwire::messages::PgWireFrontendMessage;
use pgwire::messages::response::TransactionStatus;
use pgwire::tokio::TlsAcceptor;
use pgwire::tokio::server::{negotiate_tls, process_error, process_message};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_util::codec::Decoder;

use super::sign_in::{fatal, is_here};
use super::{Connection, Handlers};
use crate::sql::error::{SqlError, code};
use crate::sql::interrupt::terminated;
use crate::sql::session::Status;

/// How long a client has to sign in.
const MAX_SIGN_IN: Duration = Duration::from_secs(60);
/// The longest message before that. The ones that are needed have less than 1 KB.
const MAX_MESSAGE: usize = 16 << 10;
/// How many clients on other machines can be signing in.
const MAX_WAITING: usize = 500;
/// How much space there is for what comes next.
const READ: usize = 8 << 10;

/// The clients on other machines that haven't signed in yet. Each takes some memory and an open file.
///
/// If there are too many, the one that has waited longest has to go. So somebody who opens connections and leaves them
/// can't keep others out, because signing in takes far less time than opening that many.
#[derive(Default)]
pub(super) struct Waiting(Mutex<Queue>);

#[derive(Default)]
struct Queue {
    next: u64,
    waiting: BTreeMap<u64, oneshot::Sender<()>>,
}

/// A place in [`Waiting`].
pub(super) struct Place {
    of: Arc<Waiting>,
    number: u64,
    /// Ends when the client has to go.
    left: oneshot::Receiver<()>,
}

impl Waiting {
    /// `None` for a client on this machine, which doesn't count.
    pub fn enter(self: &Arc<Self>, address: SocketAddr) -> Option<Place> {
        (!is_here(address)).then(|| self.next())
    }

    fn next(self: &Arc<Self>) -> Place {
        let (sender, left) = oneshot::channel();
        let mut queue = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if queue.waiting.len() >= MAX_WAITING {
            queue.waiting.pop_first();
        }
        let number = queue.next;
        queue.next += 1;
        queue.waiting.insert(number, sender);
        Place {
            of: self.clone(),
            number,
            left,
        }
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut queue = self.of.0.lock().unwrap_or_else(PoisonError::into_inner);
        queue.waiting.remove(&self.number);
    }
}

/// Forgets a client that has gone.
struct Leaving(Arc<Connection>);

impl Drop for Leaving {
    fn drop(&mut self) {
        self.0.database.clients.leave(&self.0.client);
    }
}

/// Ends when the client has to make room for another one.
async fn pushed_out(place: Option<&mut Place>) {
    match place {
        Some(place) => {
            let _ = (&mut place.left).await;
        }
        None => std::future::pending().await,
    }
}

/// Answers a client until it goes away. An error means that it is gone.
pub(super) async fn serve_client(
    socket: TcpStream,
    tls: Option<TlsAcceptor>,
    handlers: Handlers,
    mut place: Option<Place>,
) -> io::Result<()> {
    let end = tokio::time::Instant::now() + MAX_SIGN_IN;
    let socket = tokio::select! {
        () = tokio::time::sleep_until(end) => return Ok(()),
        () = pushed_out(place.as_mut()) => return Ok(()),
        socket = negotiate_tls(socket, tls) => socket?,
    };
    // Without a certificate, there is nothing to say to a client that begins with TLS.
    let Some(mut socket) = socket else {
        return Ok(());
    };
    let startup_handler = handlers.startup_handler();
    let simple_query_handler = handlers.simple_query_handler();
    let extended_query_handler = handlers.extended_query_handler();
    let copy_handler = handlers.copy_handler();
    let connection = handlers.0.clone();
    let _leaving = Leaving(connection.clone());
    let cancel_handler = handlers.cancel_handler();
    let mut buffer = std::mem::take(socket.read_buffer_mut());
    let mut is_busy = false;
    // It stays the same for all messages, because beginning to wait costs more than going on.
    let mut terminated = pin!(connection.client.terminated());
    // Since when the client does nothing. What others tell it doesn't count.
    let mut idle_since = tokio::time::Instant::now();
    loop {
        let is_signing_in = matches!(
            socket.state(),
            PgWireConnectionState::AwaitingStartup
                | PgWireConnectionState::AuthenticationInProgress
        );
        if !is_signing_in {
            place = None;
        }
        // Something that isn't a message ends the connection.
        let Ok(message) = socket.codec_mut().decode(&mut buffer) else {
            return Ok(());
        };
        let Some(message) = message else {
            if is_signing_in && buffer.len() > MAX_MESSAGE {
                let message = "a message is too long for somebody who hasn't signed in";
                let error = fatal(code::PROTOCOL, message.into(), None);
                return process_error(&mut socket, error, false).await;
            }
            let limit = match socket.state() {
                PgWireConnectionState::ReadyForQuery => {
                    // Whatever the client has sent is done.
                    if std::mem::take(&mut is_busy) {
                        connection
                            .client
                            .end(status_of(socket.transaction_status()));
                    }
                    connection.idle_limit().await
                }
                _ => None,
            };
            // As in Postgres, only between two transactions.
            let can_hear = matches!(socket.state(), PgWireConnectionState::ReadyForQuery)
                && matches!(socket.transaction_status(), TransactionStatus::Idle);
            if can_hear {
                let send = async {
                    super::send_notices(&mut socket, &connection.client).await?;
                    socket.flush().await
                };
                tokio::select! {
                    biased;
                    sent = send => sent?,
                    // It doesn't read them, so there is no way to say that this is the end.
                    () = &mut terminated => return Ok(()),
                    _ = idle(idle_since, limit.clone()) => return Ok(()),
                }
            }
            let read = read_more(socket.get_mut(), &mut buffer);
            let count = if is_signing_in {
                tokio::select! {
                    () = tokio::time::sleep_until(end) => return Ok(()),
                    () = pushed_out(place.as_mut()) => return Ok(()),
                    count = read => count?,
                }
            } else {
                let error = tokio::select! {
                    biased;
                    count = read => Ok(count?),
                    () = connection.client.mailbox.arrived(), if can_hear => continue,
                    () = &mut terminated => Err(None),
                    error = idle(idle_since, limit) => Err(Some(error)),
                };
                match error {
                    Ok(count) => count,
                    Err(e) => {
                        let error = match e {
                            Some(e) => fatal(&e.code, e.message, None),
                            None => ended(),
                        };
                        return process_error(&mut socket, error, false).await;
                    }
                }
            };
            if count == 0 {
                return Ok(());
            }
            idle_since = tokio::time::Instant::now();
            continue;
        };
        if matches!(message, PgWireFrontendMessage::Terminate(_)) {
            return Ok(());
        }
        if !is_signing_in && !is_busy {
            connection.client.begin();
            is_busy = true;
        }
        let is_cancel = matches!(message, PgWireFrontendMessage::CancelRequest(_));
        // Whatever comes after it is independent, even if it is already here. A cancellation isn't for that.
        let is_last = match message {
            PgWireFrontendMessage::Sync(_) => true,
            _ => !message.is_extended_query(),
        };
        let is_extended = match socket.state() {
            PgWireConnectionState::CopyInProgress(is_extended) => is_extended,
            _ => message.is_extended_query(),
        };
        // The library doesn't expect more statements after a COPY.
        let is_copying = matches!(socket.state(), PgWireConnectionState::CopyInProgress(_));
        let result = if is_copying {
            connection.on_copy(&mut socket, message, is_extended).await
        } else {
            let result = process_message(
                message,
                &mut socket,
                startup_handler.clone(),
                simple_query_handler.clone(),
                extended_query_handler.clone(),
                copy_handler.clone(),
                cancel_handler.clone(),
            );
            result.await
        };
        if let Err(error) = result {
            let error = match connection.client.is_terminated() {
                true => ended(),
                false => error,
            };
            let is_fatal = error.is_fatal();
            process_error(&mut socket, error, is_extended).await?;
            if is_fatal {
                return Ok(());
            }
        }
        if is_cancel {
            return Ok(());
        }
        idle_since = tokio::time::Instant::now();
        let is_ready = matches!(socket.state(), PgWireConnectionState::ReadyForQuery);
        if is_last && is_ready && std::mem::take(&mut is_busy) {
            connection
                .client
                .end(status_of(socket.transaction_status()));
        }
    }
}

/// What a client gets whose connection somebody has ended.
pub(super) fn ended() -> PgWireError {
    let error = terminated();
    fatal(&error.code, error.message, None)
}

/// Ends when the client has done nothing for too long, if there is a limit.
async fn idle(since: tokio::time::Instant, limit: Option<(Duration, SqlError)>) -> SqlError {
    match limit {
        Some((limit, error)) => {
            tokio::time::sleep_until(since + limit).await;
            error
        }
        None => std::future::pending().await,
    }
}

impl Connection {
    /// How long the client can do nothing now, and what it gets afterwards.
    async fn idle_limit(&self) -> Option<(Duration, SqlError)> {
        let session = self.session.lock().await;
        let (setting, code, what) = match session.status() {
            Status::Idle => ("idle_session_timeout", code::IDLE_SESSION, "idle-session"),
            _ => (
                "idle_in_transaction_session_timeout",
                code::IDLE_TRANSACTION,
                "idle-in-transaction",
            ),
        };
        let limit = session.settings().timeout(setting)?;
        let message = format!("terminating connection due to {what} timeout");
        Some((limit, SqlError::new(code, message)))
    }
}

fn status_of(status: TransactionStatus) -> Status {
    match status {
        TransactionStatus::Idle => Status::Idle,
        TransactionStatus::Transaction => Status::InTransaction,
        TransactionStatus::Error => Status::Failed,
    }
}

/// Returns 0 at the end.
async fn read_more(
    socket: &mut (impl AsyncReadExt + Unpin),
    buffer: &mut BytesMut,
) -> io::Result<usize> {
    buffer.reserve(READ);
    socket.read_buf(buffer).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn who_has_waited_longest_makes_room() {
        let waiting = Arc::new(Waiting::default());
        let mut places: Vec<_> = (0..MAX_WAITING).map(|_| waiting.next()).collect();
        let is_out =
            |place: &mut Place| place.left.try_recv() == Err(oneshot::error::TryRecvError::Closed);
        assert!(!is_out(&mut places[0]));
        // Somebody has signed in.
        places.remove(3);
        places.push(waiting.next());
        assert!(!is_out(&mut places[0]));
        places.push(waiting.next());
        assert!(is_out(&mut places[0]));
        assert!(!is_out(&mut places[1]));
        drop(places);
        assert!(waiting.0.lock().unwrap().waiting.is_empty());
        let address = |text: &str| text.parse().unwrap();
        assert!(waiting.enter(address("127.0.0.1:1")).is_none());
        assert!(waiting.enter(address("10.0.0.1:1")).is_some());
    }
}
