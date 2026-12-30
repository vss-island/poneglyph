//! Reading what a client sends, from its first byte to its last.
//!
//! The library has a loop like this one, but it takes messages of up to 1 GB from anybody, also from somebody who
//! hasn't signed in and never will.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::BytesMut;
use pgwire::api::{ClientInfo, PgWireConnectionState, PgWireServerHandlers};
use pgwire::messages::PgWireFrontendMessage;
use pgwire::tokio::TlsAcceptor;
use pgwire::tokio::server::{negotiate_tls, process_error, process_message};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_util::codec::Decoder;

use super::Handlers;
use super::sign_in::{fatal, is_here};
use crate::sql::error::code;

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
    let cancel_handler = handlers.cancel_handler();
    let mut buffer = std::mem::take(socket.read_buffer_mut());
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
            let read = read_more(socket.get_mut(), &mut buffer);
            let count = if is_signing_in {
                tokio::select! {
                    () = tokio::time::sleep_until(end) => return Ok(()),
                    () = pushed_out(place.as_mut()) => return Ok(()),
                    count = read => count?,
                }
            } else {
                read.await?
            };
            if count == 0 {
                return Ok(());
            }
            continue;
        };
        if matches!(message, PgWireFrontendMessage::Terminate(_)) {
            return Ok(());
        }
        let is_cancel = matches!(message, PgWireFrontendMessage::CancelRequest(_));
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
            let is_fatal = error.is_fatal();
            process_error(&mut socket, error, is_extended).await?;
            if is_fatal {
                return Ok(());
            }
        }
        if is_cancel {
            return Ok(());
        }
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
