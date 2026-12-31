//! Lets Postgres clients connect. The `pgwire` library handles the protocol, and this connects it
//! to one [`Session`] for each connection.

use std::collections::HashMap;
use std::fmt::Debug;
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::ops::Deref;
use std::panic::AssertUnwindSafe;
use std::pin::{Pin, pin};
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::thread::available_parallelism;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{BufMut, BytesMut};
use futures::future::BoxFuture;
use futures::{FutureExt, Sink, SinkExt, stream};
use pgwire::api::auth::{
    DefaultServerParameterProvider, StartupHandler, finish_authentication, protocol_negotiation,
    save_startup_parameters_to_metadata,
};
use pgwire::api::cancel::CancelHandler;
use pgwire::api::copy::send_copy_in_response;
use pgwire::api::portal::{Format, Portal, PortalExecutionState};
use pgwire::api::query::{
    ExtendedQueryHandler, SimpleQueryHandler, send_describe_response, send_execution_response,
    send_query_response, send_ready_for_query,
};
use pgwire::api::results::{
    CopyResponse, DescribePortalResponse, FieldFormat, FieldInfo, QueryResponse, Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::{Entry, PortalStore};
use pgwire::api::{
    ClientInfo, ClientPortalStore, DEFAULT_NAME, PgWireConnectionState, PgWireServerHandlers,
    PidSecretKeyGenerator, RandomPidSecretKeyGenerator, SessionExtensions, Type as PgType,
};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::cancel::CancelRequest;
use pgwire::messages::copy::{CopyData, CopyDone, CopyOutResponse};
use pgwire::messages::data::DataRow;
use pgwire::messages::extendedquery::{
    Bind, BindComplete, Close, CloseComplete, Describe, Execute, Parse, ParseComplete,
    TARGET_TYPE_BYTE_PORTAL, TARGET_TYPE_BYTE_STATEMENT,
};
use pgwire::messages::response::{EmptyQueryResponse, NotificationResponse, TransactionStatus};
use pgwire::messages::simplequery::Query;
use pgwire::messages::startup::SecretKey;
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage, ProtocolVersion};

use rustls::pki_types::CertificateDer;
use tokio::runtime::Handle;
use tokio::sync::{Mutex, MutexGuard};
use tokio::task::block_in_place;

use crate::actor::STACK_SIZE;
use crate::sql::channels::Notice;
use crate::sql::clients::Client;
use crate::sql::copy::CopyFormat;
use crate::sql::error::{SqlError, code};
use crate::sql::plan::OutputColumn;
use crate::sql::rights::Role;
use crate::sql::session::{CopyError, Outcome, Prepared, Session, Status};
use crate::sql::value::{Type, Value};
use crate::sql::{Database, SERVER_VERSION};
use connection::{Place, Waiting, ended, serve_client};
use shared::Shared;
use sign_in::{Access, SignIn, fatal, too_early};
pub use sign_in::{ServeOptions, Tls};

mod connection;
mod shared;
mod sign_in;

/// How many connections for each CPU get a thread of their own. All others share one thread for each CPU.
///
/// The fewer share a thread, the faster small statements are, because the system can keep a client on this machine and
/// its thread on the same CPU. But if there are many, threads that share clients get by with fewer switches.
const OWN_THREADS: usize = 7;

/// Answers Postgres clients until the process ends. Returns only if it can't start.
///
/// As long as no user has a password, only clients on the same machine can connect, and they can read and write
/// everything. [`serve_with`] has options for this.
pub fn serve(database: Arc<Database>, listener: TcpListener) -> io::Result<()> {
    serve_until(database, listener, std::future::pending())
}

/// Like [`serve`], but closes all connections and returns once `stop` is ready.
pub fn serve_until(
    database: Arc<Database>,
    listener: TcpListener,
    stop: impl Future<Output = ()>,
) -> io::Result<()> {
    serve_with(database, listener, ServeOptions::default(), stop)
}

/// Like [`serve_until`], with options.
pub fn serve_with(
    database: Arc<Database>,
    listener: TcpListener,
    options: ServeOptions,
    stop: impl Future<Output = ()>,
) -> io::Result<()> {
    let access = Arc::new(Access::new(options, &database));
    listener.set_nonblocking(true)?;
    let cpus = available_parallelism()?.get();
    let shared = (0..cpus)
        .map(|_| Thread::start())
        .collect::<io::Result<Vec<_>>>()?;
    // Each has some open files, so they only start once there are enough clients.
    let mut own: Vec<Thread> = Vec::new();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let accept = async {
        let listener = tokio::net::TcpListener::from_std(listener)?;
        let waiting = Arc::new(Waiting::default());
        loop {
            let accepted = listener.accept().await;
            let accepted = accepted.and_then(|(socket, address)| Ok((socket.into_std()?, address)));
            let (socket, address) = match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    // Such as too many open files. Others may close theirs in a moment.
                    eprintln!("can't accept a connection: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            let is_free = |t: &Thread| t.connections() == 0;
            if own.len() < cpus * OWN_THREADS && !own.iter().any(is_free) {
                // If that fails, the client can still share one.
                own.extend(Thread::start());
            }
            let free = own.iter().find(|t| is_free(t));
            let least_busy = free.or(shared.iter().min_by_key(|t| t.connections()));
            least_busy.expect("there is a CPU").serve(
                socket,
                waiting.enter(address),
                &database,
                &access,
            );
        }
    };
    runtime.block_on(async {
        tokio::select! {
            result = accept => result,
            () = stop => Ok(()),
            never = hear_of_changes(&database, &shared[0]) => never,
            never = drop_left_behind(&database, &shared[0]) => never,
        }
    })
}

/// How often a node asks for new tables and rights. A statement that fails because of an old one asks itself, but one
/// that a `REVOKE` on another node should stop would go on.
const ASK_EVERY: Duration = Duration::from_secs(1);

async fn hear_of_changes<T>(database: &Arc<Database>, thread: &Thread) -> T {
    if !database.has_other_nodes() {
        return std::future::pending().await;
    }
    loop {
        tokio::time::sleep(ASK_EVERY).await;
        let database = database.clone();
        // If the shard with the list is away, the next time may be better.
        let ask = move || _ = database.hear_of_changes();
        let _ = thread.runtime.spawn_blocking(ask).await;
    }
}

/// How often to look for temporary tables whose clients are gone. Usually, only a crash leaves some.
const TIDY_EVERY: Duration = Duration::from_secs(60);

/// The same after it couldn't drop some, usually because a node that has just started doesn't know the others yet.
const TIDY_AGAIN: Duration = Duration::from_secs(5);

async fn drop_left_behind<T>(database: &Arc<Database>, thread: &Thread) -> T {
    loop {
        let database = database.clone();
        let tidy = async move { database.drop_left_behind().await };
        let is_tidy = thread.runtime.spawn(tidy).await.unwrap_or(false);
        tokio::time::sleep(if is_tidy { TIDY_EVERY } else { TIDY_AGAIN }).await;
    }
}

/// A thread that serves the same clients until they leave, or a single one.
///
/// If all threads shared all clients, a message would often wake another thread than the one that has just
/// answered. On an otherwise idle CPU that takes longer than most statements.
struct Thread {
    /// Has one thread. It isn't the kind of runtime that can only have one, because a slow statement leaves the other
    /// clients to a new thread, see [`block_in_place`].
    runtime: tokio::runtime::Runtime,
    /// One reference for each connection, and this one.
    open: Arc<()>,
}

impl Thread {
    fn start() -> io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_stack_size(STACK_SIZE)
            .enable_all()
            .build()?;
        let open = Arc::new(());
        Ok(Self { runtime, open })
    }

    fn connections(&self) -> usize {
        Arc::strong_count(&self.open) - 1
    }

    fn serve(
        &self,
        socket: TcpStream,
        place: Option<Place>,
        database: &Arc<Database>,
        access: &Arc<Access>,
    ) {
        let client = Arc::new(Client::default());
        if let Ok(address) = socket.peer_addr() {
            client.is_at(address);
        }
        let session = Session::new(database.clone()).beside(self.open.clone());
        let session = session.with_client(client.clone());
        let handlers = Handlers(Arc::new(Connection::new(session, client, database, access)));
        let tls = access.options.tls.as_ref();
        let tls = tls.map(|tls| tls.acceptor.clone());
        self.runtime.spawn(async move {
            let connection = handlers.0.clone();
            // An error here means that the client went away.
            let socket = tokio::net::TcpStream::from_std(socket)?;
            let result = serve_client(socket, tls, handlers, place).await;
            connection.session.lock().await.end().await;
            result
        });
    }
}

/// A client who gets nothing before somebody flushes the client itself, or until there is much to send.
struct Unflushed<'a, C>(&'a mut C);

impl<C: Sink<PgWireBackendMessage> + Unpin> Sink<PgWireBackendMessage> for Unflushed<'_, C> {
    type Error = C::Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), C::Error>> {
        self.0.poll_ready_unpin(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, item: PgWireBackendMessage) -> Result<(), C::Error> {
        self.0.start_send_unpin(item)
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), C::Error>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), C::Error>> {
        self.0.poll_close_unpin(cx)
    }
}

impl<C: ClientPortalStore> ClientPortalStore for Unflushed<'_, C> {
    type PortalStore = C::PortalStore;

    fn portal_store(&self) -> &C::PortalStore {
        self.0.portal_store()
    }
}

impl<C: ClientInfo> ClientInfo for Unflushed<'_, C> {
    fn socket_addr(&self) -> SocketAddr {
        self.0.socket_addr()
    }

    fn is_secure(&self) -> bool {
        self.0.is_secure()
    }

    fn protocol_version(&self) -> ProtocolVersion {
        self.0.protocol_version()
    }

    fn set_protocol_version(&mut self, version: ProtocolVersion) {
        self.0.set_protocol_version(version);
    }

    fn pid_and_secret_key(&self) -> (i32, SecretKey) {
        self.0.pid_and_secret_key()
    }

    fn set_pid_and_secret_key(&mut self, pid: i32, secret_key: SecretKey) {
        self.0.set_pid_and_secret_key(pid, secret_key);
    }

    fn state(&self) -> PgWireConnectionState {
        self.0.state()
    }

    fn set_state(&mut self, state: PgWireConnectionState) {
        self.0.set_state(state);
    }

    fn transaction_status(&self) -> TransactionStatus {
        self.0.transaction_status()
    }

    fn set_transaction_status(&mut self, status: TransactionStatus) {
        self.0.set_transaction_status(status);
    }

    fn metadata(&self) -> &HashMap<String, String> {
        self.0.metadata()
    }

    fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
        self.0.metadata_mut()
    }

    fn session_extensions(&self) -> &SessionExtensions {
        self.0.session_extensions()
    }

    fn sni_server_name(&self) -> Option<&str> {
        self.0.sni_server_name()
    }

    fn client_certificates<'a>(&self) -> Option<&[CertificateDer<'a>]> {
        self.0.client_certificates()
    }
}

struct Handlers(Arc<Connection>);

impl PgWireServerHandlers for Handlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.0.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.0.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.0.clone()
    }

    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        self.0.clone()
    }
}

#[derive(Clone)]
struct Connection(Shared<Parts>);

struct Parts {
    session: Mutex<Session>,
    client: Arc<Client>,
    database: Arc<Database>,
    access: Arc<Access>,
    sign_in: Mutex<SignIn>,
}

impl Deref for Connection {
    type Target = Parts;

    fn deref(&self) -> &Parts {
        &self.0
    }
}

impl Connection {
    fn new(
        session: Session,
        client: Arc<Client>,
        database: &Arc<Database>,
        access: &Arc<Access>,
    ) -> Self {
        Self(Shared::new(Parts {
            session: Mutex::new(session),
            client,
            database: database.clone(),
            access: access.clone(),
            sign_in: Mutex::default(),
        }))
    }

    /// The session, for one statement.
    ///
    /// The library reports some errors by itself, such as an unknown portal. `client_status` tells
    /// the session about them.
    async fn session(&self, client_status: TransactionStatus) -> MutexGuard<'_, Session> {
        let mut session = self.session.lock().await;
        if client_status == TransactionStatus::Error {
            session.fail();
        }
        session
    }
}

/// A prepared statement, and its text.
#[derive(Clone)]
struct Statement {
    prepared: Shared<Arc<Prepared>>,
    text: Arc<str>,
}

/// Statements with more bytes than this get a thread of their own. Reading this many takes a few
/// milliseconds, and other clients of the thread wait that long.
const LARGE_STATEMENT: usize = 8 << 10;

/// Runs a statement whose text has `len` bytes. If it panics, only this connection ends.
///
/// It is pinned, because each function that takes a future by value makes room for it twice. All of that is copied when the
/// library puts it into a box, for every statement.
async fn run<T>(len: usize, statement: Pin<&mut impl Future<Output = T>>) -> PgWireResult<T> {
    let statement = async {
        if len > LARGE_STATEMENT {
            block_in_place(|| Handle::current().block_on(statement))
        } else {
            statement.await
        }
    };
    let result = AssertUnwindSafe(statement).catch_unwind().await;
    result.map_err(|_| {
        let message = "the statement hit a bug, so its outcome is unknown";
        let error = ErrorInfo::new("FATAL".into(), code::INTERNAL.into(), message.into());
        PgWireError::UserError(Box::new(error))
    })
}

fn transaction_status(session: &Session) -> TransactionStatus {
    match session.status() {
        Status::Idle => TransactionStatus::Idle,
        Status::InTransaction => TransactionStatus::Transaction,
        Status::Failed => TransactionStatus::Error,
    }
}

fn error_info(e: SqlError) -> ErrorInfo {
    let mut info = ErrorInfo::new("ERROR".into(), e.code.into(), without_zeros(e.message));
    info.hint = e.hint.map(|hint| without_zeros(hint.into()));
    info
}

/// Each text in a message to the client ends with a zero byte, so one within it would make the rest another field. A name
/// that only the planner uses has one, and can get into an error when it shows a part of a statement.
fn without_zeros(text: String) -> String {
    match text.contains('\0') {
        true => text.replace('\0', ""),
        false => text,
    }
}

fn user_error(e: SqlError) -> PgWireError {
    PgWireError::UserError(Box::new(error_info(e)))
}

/// What a script or a `COPY` leads to.
struct Results {
    outcomes: Vec<Outcome>,
    error: Option<ErrorInfo>,
    /// The session's, afterwards.
    status: TransactionStatus,
}

/// Sends the results of a script to the client. Then it can send the next one, unless it has to send the rows for a
/// `COPY` first.
async fn send_results<C>(client: &mut C, about: &Client, results: Results) -> PgWireResult<()>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let Results {
        outcomes,
        error,
        status,
    } = results;
    for outcome in outcomes {
        if let Outcome::CopyOut {
            format,
            columns,
            rows,
        } = outcome
        {
            let tag = send_copy(client, &format, &columns, &rows).await?;
            send_execution_response(client, tag).await?;
            continue;
        }
        match response(outcome, &Format::UnifiedText)? {
            Response::Query(rows) => send_query_response(client, rows, true).await?,
            Response::Execution(tag)
            | Response::TransactionStart(tag)
            | Response::TransactionEnd(tag) => send_execution_response(client, tag).await?,
            Response::CopyIn(copy) => {
                send_copy_in_response(client, copy).await?;
                client.set_state(PgWireConnectionState::CopyInProgress(false));
                return Ok(());
            }
            _ => {
                let empty = PgWireBackendMessage::EmptyQueryResponse(EmptyQueryResponse::new());
                client.feed(empty).await?;
            }
        }
    }
    if let Some(e) = error {
        client
            .feed(PgWireBackendMessage::ErrorResponse(e.into()))
            .await?;
    }
    client.set_state(PgWireConnectionState::ReadyForQuery);
    client.set_transaction_status(status);
    if status == TransactionStatus::Idle {
        send_notices(client, about).await?;
    }
    send_ready_for_query(client, status).await
}

/// Writes what others have said with `NOTIFY` in a channel that the client listens to.
async fn send_notices<C>(client: &mut C, about: &Client) -> Result<(), C::Error>
where
    C: Sink<PgWireBackendMessage> + Unpin,
{
    for (from, Notice { channel, payload }) in about.mailbox.take() {
        let notice = NotificationResponse::new(from, channel.to_string(), payload.to_string());
        let notice = PgWireBackendMessage::NotificationResponse(notice);
        client.feed(notice).await?;
    }
    Ok(())
}

/// Sends the rows of a `COPY … TO STDOUT`, each in a message like Postgres does.
async fn send_copy<C>(
    client: &mut C,
    format: &CopyFormat,
    columns: &[OutputColumn],
    rows: &[Vec<Value>],
) -> PgWireResult<Tag>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let number = i8::from(format.is_binary());
    let formats = vec![i16::from(number); columns.len()];
    let start = CopyOutResponse::new(number, columns.len() as i16, formats);
    client
        .feed(PgWireBackendMessage::CopyOutResponse(start))
        .await?;
    let names: Vec<_> = columns.iter().map(|c| c.name.clone()).collect();
    let types: Vec<_> = columns.iter().map(|c| c.ty).collect();
    let mut bytes = Vec::new();
    let data = |bytes: &mut Vec<u8>| {
        let data = CopyData::new(std::mem::take(bytes).into());
        PgWireBackendMessage::CopyData(data)
    };
    format.start(&names, &mut bytes);
    // Only the start of the binary format is no row.
    if !format.is_binary() && !bytes.is_empty() {
        client.feed(data(&mut bytes)).await?;
    }
    for row in rows {
        format.write_row(row, &types, &mut bytes);
        client.feed(data(&mut bytes)).await?;
    }
    format.end(&mut bytes);
    if !bytes.is_empty() {
        client.feed(data(&mut bytes)).await?;
    }
    client
        .feed(PgWireBackendMessage::CopyDone(CopyDone::new()))
        .await?;
    Ok(Tag::new("COPY").with_rows(rows.len()))
}

fn copy_error(e: CopyError) -> ErrorInfo {
    let mut info = error_info(e.error);
    info.where_context = e.place.map(without_zeros);
    info
}

impl Connection {
    /// Does what the client says during a `COPY … FROM STDIN`. `None` if it gets no answer yet.
    fn copy(&self, message: PgWireFrontendMessage) -> BoxFuture<'_, PgWireResult<Option<Results>>> {
        Box::pin(async move {
            let mut session = self.session.lock().await;
            let (outcomes, error) = match message {
                PgWireFrontendMessage::CopyData(copy) => {
                    let result = run(copy.data.len(), pin!(session.copy_data(&copy.data))).await?;
                    match result {
                        Ok(()) => return Ok(None),
                        Err(e) => (Vec::new(), Some(e)),
                    }
                }
                // How much work this is isn't known.
                PgWireFrontendMessage::CopyDone(_) => {
                    run(usize::MAX, pin!(session.end_copy())).await?
                }
                PgWireFrontendMessage::CopyFail(fail) => {
                    (Vec::new(), Some(session.stop_copy(&fail.message)))
                }
                // Some clients send these right after the statement, before the rows.
                PgWireFrontendMessage::Flush(_) | PgWireFrontendMessage::Sync(_) => {
                    return Ok(None);
                }
                _ => {
                    session.fail();
                    let message = "unexpected message type during COPY from stdin";
                    let error = SqlError::new(code::PROTOCOL, message);
                    (Vec::new(), Some(error.into()))
                }
            };
            if error.is_some() && self.client.is_terminated() {
                return Err(ended());
            }
            Ok(Some(Results {
                outcomes,
                error: error.map(copy_error),
                status: transaction_status(&session),
            }))
        })
    }

    /// Handles what comes from a client during a `COPY … FROM STDIN`. `is_extended` says that the statement was
    /// prepared.
    async fn on_copy<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
        is_extended: bool,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let Some(results) = self.copy(message).await? else {
            return Ok(());
        };
        if !is_extended {
            return send_results(client, &self.client, results).await;
        }
        client.set_transaction_status(results.status);
        if let Some(e) = results.error {
            return Err(PgWireError::UserError(Box::new(e)));
        }
        for outcome in results.outcomes {
            if let Response::Execution(tag) = response(outcome, &Format::UnifiedText)? {
                send_execution_response(client, tag).await?;
            }
        }
        // `Sync` comes next, and gets the answer that the client can go on.
        client.set_state(PgWireConnectionState::AwaitingSync);
        Ok(())
    }
}

#[async_trait]
impl StartupHandler for Connection {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let result = async {
            let mut state = self.sign_in.lock().await;
            let user = match message {
                PgWireFrontendMessage::Startup(startup) if matches!(*state, SignIn::Start) => {
                    protocol_negotiation(client, &startup).await?;
                    save_startup_parameters_to_metadata(client, &startup);
                    let start = self.access.start(&self.database, client, &mut state);
                    start.await?
                }
                PgWireFrontendMessage::PasswordMessageFamily(answer) => {
                    self.access.go_on(client, &mut state, answer).await?
                }
                _ => return Err(too_early()),
            };
            if let Some((user, role)) = user {
                let is_allowed = self.database.check_may_connect(&user, role);
                is_allowed.map_err(|e| fatal(&e.code, e.message, e.hint.as_deref()))?;
                let (number, key) = PIDS.generate(client);
                let settings = client.metadata().clone();
                self.enter((user, role), settings, number, key_bytes(&key))
                    .await?;
                client.set_pid_and_secret_key(number, key);
                let mut parameters = DefaultServerParameterProvider::default();
                parameters.server_version = SERVER_VERSION.into();
                parameters.time_zone = "UTC".into();
                parameters.date_style = "ISO, MDY".into();
                finish_authentication(client, &parameters).await?;
            }
            Ok(())
        };
        result.await.map_err(sign_in::end)
    }
}

impl Connection {
    /// Lets a user in, with the settings that the client starts with.
    fn enter(
        &self,
        (user, role): (String, Role),
        settings: HashMap<String, String>,
        number: i32,
        key: Vec<u8>,
    ) -> BoxFuture<'_, PgWireResult<()>> {
        Box::pin(async move {
            let mut session = self.session.lock().await;
            session.set_user(&user, role);
            // Such as `application_name`. Some clients also ask for what can't be changed here, and work without.
            for (name, value) in &settings {
                let _ = session.set_first(&name.to_lowercase(), value);
            }
            if let Some(options) = settings.get("options") {
                let set = session.set_options(options).await;
                set.map_err(|e| fatal(&e.code, e.message, e.hint.as_deref()))?;
            }
            session.keep_first_settings();
            session.set_client_number(number);
            drop(session);
            let clients = &self.database.clients;
            clients.enter(number, key, role, self.client.clone());
            Ok(())
        })
    }
}

/// Each connection of this process gets another number, and a key that nobody can guess.
static PIDS: LazyLock<RandomPidSecretKeyGenerator> = LazyLock::new(Default::default);

fn key_bytes(key: &SecretKey) -> Vec<u8> {
    match key {
        SecretKey::I32(key) => key.to_be_bytes().into(),
        SecretKey::Bytes(key) => key.to_vec(),
    }
}

/// Whoever knows the key of a connection can cancel what it does, without signing in.
#[async_trait]
impl CancelHandler for Connection {
    async fn on_cancel_request(&self, request: CancelRequest) {
        let key = key_bytes(&request.secret_key);
        self.database.clients.cancel(request.pid, &key);
    }
}

#[async_trait]
impl SimpleQueryHandler for Connection {
    async fn on_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if !matches!(client.state(), PgWireConnectionState::ReadyForQuery) {
            return Err(PgWireError::NotReadyForQuery);
        }
        client.set_state(PgWireConnectionState::QueryInProgress);
        let results = self.run_script(client.transaction_status(), query).await?;
        send_results(client, &self.client, results).await
    }

    async fn do_query<C>(&self, _: &mut C, _: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        unreachable!("on_query does everything")
    }
}

#[async_trait]
impl ExtendedQueryHandler for Connection {
    type Statement = Statement;
    type QueryParser = Self;

    fn query_parser(&self) -> Arc<Self> {
        Arc::new(self.clone())
    }

    // The next five do the same as the library's own. But that sends each of these answers in a packet
    // of its own, and here they wait for `Sync` or `Flush`.

    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self._on_execute(&mut Unflushed(client), message).await?;
        // The client sends the rows once it knows that they are wanted.
        if let PgWireConnectionState::CopyInProgress(_) = client.state() {
            client.flush().await?;
        }
        Ok(())
    }

    async fn on_describe<C>(&self, client: &mut C, message: Describe) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // A cursor of `DECLARE` can be described like a portal, and psycopg does that. And a `FETCH` that was prepared can be
        // about another cursor by now, with the same name and other columns.
        if message.target_type == TARGET_TYPE_BYTE_PORTAL {
            let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
            let (cursor, format) = match client.portal_store().get_portal(name) {
                None => (Some(name.to_owned()), Format::UnifiedText),
                Some(Entry::Value(portal)) => {
                    // Its remaining rows are those of the cursor that it began with.
                    if let PortalExecutionState::Suspended(rows) = &*portal.state.lock().await {
                        let answer = DescribePortalResponse::new(rows.row_schema().to_vec());
                        return send_describe_response(&mut Unflushed(client), &answer).await;
                    }
                    let cursor = portal.statement.statement.prepared.fetched_cursor();
                    let format = portal.result_column_format.clone();
                    (cursor.map(str::to_owned), format)
                }
                Some(Entry::Empty) => (None, Format::UnifiedText),
            };
            if let Some(cursor) = cursor {
                let status = client.transaction_status();
                let columns = self.cursor_columns(status, cursor).await;
                if let Some(columns) = columns {
                    let columns = columns.into_iter().map(|c| (c.name, c.ty));
                    let fields = fields(columns, &format).map_err(user_error)?;
                    let answer = DescribePortalResponse::new(fields);
                    return send_describe_response(&mut Unflushed(client), &answer).await;
                }
            }
        }
        self._on_describe(&mut Unflushed(client), message).await
    }

    async fn on_close<C>(&self, client: &mut C, message: Close) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        match message.target_type {
            TARGET_TYPE_BYTE_STATEMENT => client.portal_store().rm_statement(name),
            TARGET_TYPE_BYTE_PORTAL if client.portal_store().get_portal(name).is_some() => {
                client.portal_store().rm_portal(name);
            }
            // It can be a cursor of `DECLARE`. It's no error if there is nothing with this name.
            TARGET_TYPE_BYTE_PORTAL => {
                self.close_cursor(name).await;
            }
            _ => {}
        }
        let done = PgWireBackendMessage::CloseComplete(CloseComplete::new());
        Ok(client.feed(done).await?)
    }

    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        let parser = Parser {
            connection: self,
            declared: &message.type_oids,
        };
        match StoredStatement::parse(client, &message, parser).await? {
            Some(statement) => client.portal_store().put_statement(Arc::new(statement)),
            None => client.portal_store().put_empty_statement(name),
        }
        let done = PgWireBackendMessage::ParseComplete(ParseComplete::new());
        Ok(client.feed(done).await?)
    }

    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let statement = message.statement_name.as_deref().unwrap_or(DEFAULT_NAME);
        match client.portal_store().get_statement(statement) {
            Some(Entry::Value(statement)) => {
                let portal = Portal::try_new(&message, statement)?;
                client.portal_store().put_portal(Arc::new(portal));
            }
            Some(Entry::Empty) if message.parameters.is_empty() => {
                let portal = message.portal_name.as_deref().unwrap_or(DEFAULT_NAME);
                client.portal_store().put_empty_portal(portal);
            }
            Some(Entry::Empty) => {
                let count = message.parameters.len();
                let message = format!("the statement needs 0 parameters, but got {count}");
                return Err(user_error(SqlError::new(code::PROTOCOL, message)));
            }
            None => return Err(PgWireError::StatementNotFound(statement.to_owned())),
        }
        let done = PgWireBackendMessage::BindComplete(BindComplete::new());
        Ok(client.feed(done).await?)
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let status = client.transaction_status();
        let (outcome, status) = self.execute(status, portal).await?;
        match outcome {
            Ok(Outcome::CopyOut {
                format,
                columns,
                rows,
            }) => {
                let tag = send_copy(client, &format, &columns, &rows).await?;
                Ok(Response::Execution(tag))
            }
            Ok(outcome) => response(outcome, &portal.result_column_format),
            Err(e) => {
                // A failed COMMIT ends the transaction, which the library can't know.
                client.set_transaction_status(status);
                Err(user_error(e))
            }
        }
    }
}

// Not generic, see [`Shared`].
impl Connection {
    fn run_script(
        &self,
        status: TransactionStatus,
        query: Query,
    ) -> BoxFuture<'_, PgWireResult<Results>> {
        Box::pin(async move {
            let sql = &query.query;
            let mut session = self.session(status).await;
            self.client.runs(sql);
            let (outcomes, error) = run(sql.len(), pin!(session.run_script(sql))).await?;
            if error.is_some() && self.client.is_terminated() {
                return Err(ended());
            }
            Ok(Results {
                outcomes,
                error: error.map(error_info),
                status: transaction_status(&session),
            })
        })
    }

    fn cursor_columns(
        &self,
        status: TransactionStatus,
        cursor: String,
    ) -> BoxFuture<'_, Option<Vec<OutputColumn>>> {
        Box::pin(async move {
            let session = self.session(status).await;
            session.cursor_columns(&cursor).map(<[_]>::to_vec)
        })
    }

    /// It's no error if there is none with this name.
    fn close_cursor<'a>(&'a self, name: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let _ = self.session.lock().await.close_cursor(Some(name));
        })
    }

    /// Runs a prepared statement. The status is the session's, afterwards.
    fn execute<'a>(
        &'a self,
        status: TransactionStatus,
        portal: &'a Portal<Statement>,
    ) -> BoxFuture<'a, PgWireResult<(Result<Outcome, SqlError>, TransactionStatus)>> {
        Box::pin(async move {
            let mut session = self.session(status).await;
            let statement = &portal.statement.statement;
            self.client.runs(&statement.text);
            let outcome = {
                let execute = pin!(async {
                    let known = &statement.prepared.params;
                    let mut params = parameters(portal, &session.newest_types(known));
                    // Another node can have added the label.
                    if let Err(e) = &params
                        && session.has_newer_types(known, e)
                    {
                        params = parameters(portal, &session.newest_types(known));
                    }
                    match params {
                        Ok(params) => session.execute(&statement.prepared, &params).await,
                        Err(e) => {
                            session.fail();
                            Err(e)
                        }
                    }
                });
                run(statement.text.len(), execute).await?
            };
            Ok((outcome, transaction_status(&session)))
        })
    }

    /// Prepares a statement. The library only knows the types of Postgres itself, so `declared` has the numbers of all types
    /// that the client has given.
    fn prepare<'a>(
        &'a self,
        status: TransactionStatus,
        sql: &'a str,
        types: &'a [Option<PgType>],
        declared: &'a [u32],
    ) -> BoxFuture<'a, PgWireResult<Option<Statement>>> {
        Box::pin(async move {
            let types: Result<Vec<_>, _> =
                types.iter().map(|t| parameter_type(t.as_ref())).collect();
            let mut session = self.session(status).await;
            let prepare = async {
                match types {
                    Ok(mut types) => {
                        session.fill_in_types(&mut types, declared);
                        session.prepare(sql, &types)
                    }
                    Err(e) => {
                        session.fail();
                        Err(e)
                    }
                }
            };
            let prepared = run(sql.len(), pin!(prepare)).await?;
            Ok(Some(Statement {
                prepared: Shared::new(prepared.map_err(user_error)?),
                text: sql.into(),
            }))
        })
    }
}

/// Parses one message of a client.
struct Parser<'a> {
    connection: &'a Connection,
    /// See [`Connection::prepare`].
    declared: &'a [u32],
}

#[async_trait]
impl QueryParser for Parser<'_> {
    type Statement = Statement;

    async fn parse_sql<C>(
        &self,
        client: &C,
        sql: &str,
        types: &[Option<PgType>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let status = client.transaction_status();
        self.connection
            .prepare(status, sql, types, self.declared)
            .await
    }

    fn get_parameter_types(&self, statement: &Self::Statement) -> PgWireResult<Vec<PgType>> {
        self.connection.get_parameter_types(statement)
    }

    fn get_result_schema(
        &self,
        statement: &Self::Statement,
        format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        self.connection.get_result_schema(statement, format)
    }
}

#[async_trait]
impl QueryParser for Connection {
    type Statement = Statement;

    async fn parse_sql<C>(
        &self,
        client: &C,
        sql: &str,
        types: &[Option<PgType>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        self.prepare(client.transaction_status(), sql, types, &[])
            .await
    }

    fn get_parameter_types(&self, statement: &Self::Statement) -> PgWireResult<Vec<PgType>> {
        Ok(statement
            .prepared
            .params
            .iter()
            .map(|ty| pg_type(*ty))
            .collect())
    }

    fn get_result_schema(
        &self,
        statement: &Self::Statement,
        format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        let columns = statement.prepared.columns().unwrap_or_default();
        let columns = columns.into_iter().map(|c| (c.name, c.ty));
        fields(columns, format.unwrap_or(&Format::UnifiedText)).map_err(user_error)
    }
}

/// The type of a parameter as the client announced it, or `None` if it didn't.
fn parameter_type(ty: Option<&PgType>) -> Result<Option<Type>, SqlError> {
    let Some(ty) = ty else {
        return Ok(None);
    };
    if *ty == PgType::UNKNOWN {
        return Ok(None);
    }
    match Type::from_oid(ty.oid()) {
        Some(ty) => Ok(Some(ty)),
        None => Err(SqlError::unsupported(format!("a parameter of type {ty}"))),
    }
}

fn pg_type(ty: Type) -> PgType {
    if ty.enumeration().is_none() {
        return PgType::from_oid(ty.oid()).expect("Postgres has all of the types");
    }
    // The client only gets the number, so the rest doesn't matter.
    let kind = PgType::TEXT.kind().clone();
    PgType::new(ty.name().into(), ty.oid(), kind, "public".into())
}

/// The format of each of `count` values. The library would panic if the client sent too few.
fn formats(format: &Format, count: usize) -> Result<Vec<FieldFormat>, SqlError> {
    if let Format::Individual(formats) = format
        && formats.len() != count
    {
        let message = format!("{} format codes for {count} values", formats.len());
        return Err(SqlError::new(code::PROTOCOL, message));
    }
    Ok((0..count).map(|i| format.format_for(i)).collect())
}

fn parameters(portal: &Portal<Statement>, types: &[Type]) -> Result<Vec<Value>, SqlError> {
    let count = portal.parameters.len();
    if count != types.len() {
        let expected = types.len();
        let message = format!("the statement needs {expected} parameters, but got {count}");
        return Err(SqlError::new(code::PROTOCOL, message));
    }
    let formats = formats(&portal.parameter_format, count)?;
    let all = portal.parameters.iter().zip(types).zip(formats);
    let all = all.map(|((bytes, ty), format)| {
        let Some(bytes) = bytes else {
            return Ok(Value::Null);
        };
        if format == FieldFormat::Binary {
            return Value::from_binary(bytes, *ty);
        }
        let text = std::str::from_utf8(bytes)
            .map_err(|_| SqlError::new(code::NOT_UTF8, "a parameter is not valid UTF-8"))?;
        Value::parse(text, *ty)
    });
    all.collect()
}

fn fields(
    columns: impl ExactSizeIterator<Item = (String, Type)>,
    format: &Format,
) -> Result<Vec<FieldInfo>, SqlError> {
    let formats = formats(format, columns.len())?;
    let columns = columns.zip(formats);
    Ok(columns
        .map(|((name, ty), format)| FieldInfo::new(name, None, None, pg_type(ty), format))
        .collect())
}

fn response(outcome: Outcome, format: &Format) -> PgWireResult<Response> {
    Ok(match outcome {
        Outcome::Empty => Response::EmptyQuery,
        Outcome::Done(tag) => match tag {
            "BEGIN" => Response::TransactionStart(Tag::new(tag)),
            "COMMIT" | "ROLLBACK" => Response::TransactionEnd(Tag::new(tag)),
            tag => Response::Execution(Tag::new(tag)),
        },
        Outcome::CopyIn { is_binary, columns } => {
            let format = i8::from(is_binary);
            Response::CopyIn(CopyResponse::new(format, columns, stream::empty()))
        }
        // This has a function of its own.
        Outcome::CopyOut { .. } => Response::Execution(Tag::new("COPY")),
        Outcome::Changed { tag, count } => Response::Execution(Tag::new(tag).with_rows(count)),
        Outcome::Rows { tag, columns, rows } => {
            let types: Vec<_> = columns.iter().map(|c| c.ty).collect();
            let columns = columns.into_iter().map(|c| (c.name, c.ty));
            let fields = fields(columns, format).map_err(user_error)?;
            let formats: Vec<_> = fields.iter().map(FieldInfo::format).collect();
            let rows = rows
                .into_iter()
                .map(move |row| Ok(data_row(&row, &types, &formats)));
            let mut response = QueryResponse::new(Arc::new(fields), stream::iter(rows));
            response.set_command_tag(tag);
            Response::Query(response)
        }
    })
}

fn data_row(row: &[Value], types: &[Type], formats: &[FieldFormat]) -> DataRow {
    let mut data = BytesMut::new();
    let mut bytes = Vec::new();
    for ((value, ty), format) in row.iter().zip(types).zip(formats) {
        if value.is_null() {
            data.put_i32(-1);
            continue;
        }
        bytes.clear();
        match format {
            FieldFormat::Binary => value.to_binary(*ty, &mut bytes),
            FieldFormat::Text => bytes.extend(value.to_text(*ty).as_bytes()),
        }
        data.put_i32(bytes.len() as i32);
        data.put_slice(&bytes);
    }
    DataRow::new(data, row.len() as i16)
}

#[cfg(test)]
mod tests;
