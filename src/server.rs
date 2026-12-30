//! Lets Postgres clients connect. The `pgwire` library handles the protocol, and this connects it
//! to one [`Session`] for each connection.

use std::fmt::Debug;
use std::io;
use std::net::TcpListener;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{BufMut, BytesMut};
use futures::{FutureExt, Sink, SinkExt, stream};
use pgwire::api::auth::{
    DefaultServerParameterProvider, StartupHandler, finish_authentication, protocol_negotiation,
    save_startup_parameters_to_metadata,
};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{
    ExtendedQueryHandler, SimpleQueryHandler, send_execution_response, send_query_response,
    send_ready_for_query,
};
use pgwire::api::results::{FieldFormat, FieldInfo, QueryResponse, Response, Tag};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::{Entry, PortalStore};
use pgwire::api::{
    ClientInfo, ClientPortalStore, DEFAULT_NAME, PgWireConnectionState, PgWireServerHandlers,
    Type as PgType,
};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use pgwire::messages::extendedquery::{Bind, BindComplete, Parse, ParseComplete};
use pgwire::messages::response::{EmptyQueryResponse, TransactionStatus};
use pgwire::messages::simplequery::Query;
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};

use tokio::runtime::Handle;
use tokio::sync::{Mutex, MutexGuard};
use tokio::task::block_in_place;

use crate::actor::STACK_SIZE;
use crate::sql::error::{SqlError, code};
use crate::sql::session::{Outcome, Prepared, Session, Status};
use crate::sql::value::{Type, Value};
use crate::sql::{Database, SERVER_VERSION};
use connection::{Waiting, serve_client};
use sign_in::{Access, SignIn, too_early};
pub use sign_in::{ServeOptions, Tls};

mod connection;
mod sign_in;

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
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(STACK_SIZE)
        .enable_all()
        .build()?;
    let accept = async {
        let listener = tokio::net::TcpListener::from_std(listener)?;
        let waiting = Arc::new(Waiting::default());
        loop {
            let (socket, address) = match listener.accept().await {
                Ok(accepted) => accepted,
                Err(e) => {
                    // Such as too many open files. Others may close theirs in a moment.
                    eprintln!("can't accept a connection: {e}");
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                }
            };
            let tls = access.options.tls.as_ref();
            let tls = tls.map(|tls| tls.acceptor.clone());
            let connection = Arc::new(Connection::new(&database, &access));
            // An error here means that the client went away.
            let place = waiting.enter(address);
            tokio::spawn(serve_client(socket, tls, Handlers(connection), place));
        }
    };
    runtime.block_on(async {
        tokio::select! {
            result = accept => result,
            () = stop => Ok(()),
        }
    })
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
}

#[derive(Clone)]
struct Connection {
    session: Arc<Mutex<Session>>,
    database: Arc<Database>,
    access: Arc<Access>,
    sign_in: Arc<Mutex<SignIn>>,
}

impl Connection {
    fn new(database: &Arc<Database>, access: &Arc<Access>) -> Self {
        Self {
            session: Arc::new(Mutex::new(Session::new(database.clone()))),
            database: database.clone(),
            access: access.clone(),
            sign_in: Arc::default(),
        }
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

/// A prepared statement, and the length of its text.
#[derive(Clone)]
struct Statement {
    prepared: Arc<Prepared>,
    len: usize,
}

/// Statements with more bytes than this get a thread of their own. Reading this many takes a few
/// milliseconds, and other clients of the thread wait that long.
const LARGE_STATEMENT: usize = 8 << 10;

/// Runs a statement whose text has `len` bytes. If it panics, only this connection ends.
async fn run<T>(len: usize, statement: impl Future<Output = T>) -> PgWireResult<T> {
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
    let mut info = ErrorInfo::new("ERROR".into(), e.code.into(), e.message);
    info.hint = e.hint.map(Into::into);
    info
}

fn user_error(e: SqlError) -> PgWireError {
    PgWireError::UserError(Box::new(error_info(e)))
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
            if let Some(user) = user {
                self.session.lock().await.set_user(&user);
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
        let mut session = self.session(client.transaction_status()).await;
        let (outcomes, error) = run(query.query.len(), session.run_script(&query.query)).await?;
        let status = transaction_status(&session);
        for outcome in outcomes {
            match response(outcome, &Format::UnifiedText)? {
                Response::Query(rows) => send_query_response(client, rows, true).await?,
                Response::Execution(tag)
                | Response::TransactionStart(tag)
                | Response::TransactionEnd(tag) => send_execution_response(client, tag).await?,
                _ => {
                    let empty = PgWireBackendMessage::EmptyQueryResponse(EmptyQueryResponse::new());
                    client.feed(empty).await?;
                }
            }
        }
        if let Some(e) = error {
            let e = PgWireBackendMessage::ErrorResponse(error_info(e).into());
            client.feed(e).await?;
        }
        client.set_state(PgWireConnectionState::ReadyForQuery);
        client.set_transaction_status(status);
        send_ready_for_query(client, status).await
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

    // The next two do the same as the library's own. But that sends each of these answers in a packet
    // of its own, and here they wait for the end of the statement or for `Flush`.

    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        match StoredStatement::parse(client, &message, self.query_parser()).await? {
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
        let mut session = self.session(client.transaction_status()).await;
        let statement = &portal.statement.statement;
        let execute = async {
            match parameters(portal) {
                Ok(params) => session.execute(&statement.prepared, &params).await,
                Err(e) => {
                    session.fail();
                    Err(e)
                }
            }
        };
        let outcome = run(statement.len, execute).await?;
        match outcome {
            Ok(outcome) => response(outcome, &portal.result_column_format),
            Err(e) => {
                // A failed COMMIT ends the transaction, which the library can't know.
                client.set_transaction_status(transaction_status(&session));
                Err(user_error(e))
            }
        }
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
        let types: Result<Vec<_>, _> = types.iter().map(|t| parameter_type(t.as_ref())).collect();
        let mut session = self.session(client.transaction_status()).await;
        let prepare = async {
            match types {
                Ok(types) => session.prepare(sql, &types),
                Err(e) => {
                    session.fail();
                    Err(e)
                }
            }
        };
        let prepared = run(sql.len(), prepare).await?;
        Ok(Some(Statement {
            prepared: prepared.map_err(user_error)?,
            len: sql.len(),
        }))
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
    PgType::from_oid(ty.oid()).expect("Postgres has all of the types")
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

fn parameters(portal: &Portal<Statement>) -> Result<Vec<Value>, SqlError> {
    let types = &portal.statement.statement.prepared.params;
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
            .map_err(|_| SqlError::new("22021", "a parameter is not valid UTF-8"))?;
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
