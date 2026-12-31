//! The numbers that rows get by themselves: `GENERATED … AS IDENTITY` and `serial`, and `CREATE SEQUENCE`.
//!
//! Such a column has a sequence. That is an entry of its own in the list of tables, like an index, with a table of one
//! row that says which number was the last. To take a number, that row has to change. So that not every new row waits for
//! this, a node takes a block of numbers at once, in a commit of its own, and hands them out. What is left of a block
//! when the node stops is lost, and the numbers of several nodes are not in the order of time.
//!
//! A sequence that a transaction makes is only there for that transaction. It counts in [`Numbers`], and the commit
//! writes the row.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, TryLockError};
use std::time::{Duration, Instant};

use tokio::task::block_in_place;

use super::about::About;
use super::actor::Actor;
use super::advisory::{Key, LockCall, Locks, Mark};
use super::catalog::{Catalog, Column, DATABASE_NAME, Table, encode_row, from_stored, to_stored};
use super::change::OwnRows;
use super::channels::{Event, Events, Notice};
use super::error::{SqlError, code};
use super::interrupt::{self, Reason};
use super::name::Name;
use super::plan::{FIRST_ISOLATION, ISOLATION};
use super::rights::{Kind, Rights, Role};
use super::schema::SearchPath;
use super::settings::{
    IS_READ_ONLY, IS_SUPERUSER, SESSION_USER, Settings, checked, late_isolation, no_setting,
};
use super::system::{CatalogFunction, DATABASE, SchemaTable, SizeOf, number_of, oid_of};
use super::user::Users;
use super::value::{Type, Value};
use super::{Database, USER, read_error, select};
use crate::numbers::{TableNumber, Time};
use crate::question::Size;
use crate::types::{Error, Reject, RowKey, Transaction, Version, Write};

/// How many numbers a node takes at once from a sequence that is rarely used.
const SMALL_BLOCK: u64 = 32;
/// The most that it takes. More doesn't help much, and they can all be lost.
const LARGE_BLOCK: u64 = 1024;
/// If a block was enough for less than this time, the next one is larger.
const SOON: Duration = Duration::from_secs(1);

/// The column that a sequence is dropped with.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Owner {
    /// The name of the table.
    pub table: Name,
    pub column: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Sequence {
    /// Shard 0 numbers it like a table.
    pub number: TableNumber,
    pub version: Version,
    /// See [`Table::is_new`].
    pub is_new: bool,
    pub name: Name,
    pub owner: Option<Owner>,
    /// Whether it was made together with its column, for a `serial` or an identity. Then it always has the same type.
    pub is_of_column: bool,
    pub ty: Type,
    pub options: Options,
    pub about: Arc<About>,
    /// Its row, see [`State`].
    rows: Arc<Table>,
}

/// What comes in which order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Options {
    pub start: i64,
    /// Not 0.
    pub increment: i64,
    /// `None` for that of the type.
    pub min: Option<i64>,
    pub max: Option<i64>,
    /// Whether it starts again after the last one.
    pub cycles: bool,
}

impl std::default::Default for Options {
    fn default() -> Self {
        Self {
            start: 1,
            increment: 1,
            min: None,
            max: None,
            cycles: false,
        }
    }
}

impl Options {
    /// The smallest and the largest number.
    pub fn bounds(&self, ty: Type) -> (i64, i64) {
        let (min, max) = match ty {
            Type::Int2 => (i64::from(i16::MIN), i64::from(i16::MAX)),
            Type::Int4 => (i64::from(i32::MIN), i64::from(i32::MAX)),
            _ => (i64::MIN, i64::MAX),
        };
        let (min, max) = match self.increment > 0 {
            true => (1, max),
            false => (min, -1),
        };
        (self.min.unwrap_or(min), self.max.unwrap_or(max))
    }
}

/// The last number that somebody took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct State {
    pub last: i64,
    /// False if `last` is still to come, as after `setval(…, false)`.
    pub is_called: bool,
}

/// Numbers that somebody has taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Taken {
    first: i64,
    /// At least 1.
    count: u64,
    /// That of the sequence afterwards.
    state: State,
}

impl Sequence {
    pub fn new(
        name: Name,
        (number, version): (TableNumber, Version),
        ty: Type,
        new: NewSequence,
    ) -> Self {
        let rows = Table {
            number,
            version,
            is_new: false,
            newer: None,
            shows_time: false,
            name: name.clone(),
            columns: vec![
                Column::new("sequence", Type::Int8),
                Column::new("last_value", Type::Int8),
                Column::new("is_called", Type::Bool),
            ],
            key: vec![0],
            placed_by: Some(vec![0]),
            checks: Vec::new(),
            references: Vec::new(),
            indexes: Vec::new(),
            sequences: Vec::new(),
            about: Arc::default(),
        };
        Self {
            number,
            version,
            is_new: false,
            name,
            owner: new.owner,
            is_of_column: new.ty.is_none(),
            ty,
            options: new.options,
            about: new.about,
            rows: Arc::new(rows),
        }
    }

    pub fn oid(&self) -> i64 {
        oid_of(self.number)
    }

    /// The key of its row. The number is in there too, so that not all sequences are on the same shard.
    fn key(&self) -> RowKey {
        self.rows.row_key(&self.row(State {
            last: 0,
            is_called: false,
        }))
    }

    fn row(&self, state: State) -> [Value; 3] {
        [
            Value::Int(self.number.get().into()),
            Value::Int(state.last),
            Value::Bool(state.is_called),
        ]
    }

    /// Takes the next numbers, at most `count`.
    fn take(&self, state: Option<State>, count: u64) -> Result<Taken, SqlError> {
        let Options {
            start,
            increment,
            cycles,
            ..
        } = self.options;
        let (min, max) = self.options.bounds(self.ty);
        let is_inside = |n: &i64| (min..=max).contains(n);
        let next = match state {
            None => Some(start),
            // It can be outside after an ALTER SEQUENCE. Then there is nothing to count up to.
            Some(State {
                last,
                is_called: false,
            }) => Some(last).filter(is_inside),
            Some(State { last, .. }) => last.checked_add(increment).filter(is_inside),
        };
        let (what, end, other_end) = match increment > 0 {
            true => ("maximum", max, min),
            false => ("minimum", min, max),
        };
        let first = next.or(cycles.then_some(other_end)).ok_or_else(|| {
            let message = format!(
                "nextval: reached {what} value of sequence \"{}\" ({end})",
                self.name
            );
            SqlError::new(code::SEQUENCE_LIMIT, message)
        })?;
        let left = end.abs_diff(first) / increment.unsigned_abs();
        let more = left.min(count.max(1) - 1);
        // It fits, because it isn't beyond the end.
        let last = i128::from(first) + i128::from(increment) * i128::from(more);
        Ok(Taken {
            first,
            count: more + 1,
            state: State {
                last: last as i64,
                is_called: true,
            },
        })
    }

    fn check_inside(&self, value: i64) -> Result<(), SqlError> {
        let (min, max) = self.options.bounds(self.ty);
        if (min..=max).contains(&value) {
            return Ok(());
        }
        let message = format!(
            "setval: value {value} is out of bounds for sequence \"{}\" ({min}..{max})",
            self.name
        );
        Err(SqlError::new(code::OUT_OF_RANGE, message))
    }
}

/// The numbers of a sequence that a node has taken and not handed out yet.
#[derive(Debug)]
pub(super) struct Block {
    next: i64,
    left: u64,
    /// How many it had at first.
    size: u64,
    /// How the sequence counted then. After an `ALTER SEQUENCE`, others may be next.
    counts: Options,
    taken_at: Instant,
}

/// The blocks of a node. Whoever refills one keeps it locked, so that the others wait for that.
#[derive(Debug, std::default::Default)]
pub(super) struct Blocks(Mutex<HashMap<TableNumber, Arc<Mutex<Option<Block>>>>>);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The same for something that can take long. This thread has other things to do then, and what the owner of the lock
/// waits for can be among them.
fn wait_for<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.try_lock() {
        Ok(guard) => guard,
        Err(TryLockError::Poisoned(e)) => e.into_inner(),
        Err(TryLockError::WouldBlock) => block_in_place(|| lock(mutex)),
    }
}

impl Blocks {
    fn of(&self, number: TableNumber) -> Arc<Mutex<Option<Block>>> {
        lock(&self.0).entry(number).or_default().clone()
    }

    /// Forgets the blocks of sequences that are gone.
    pub fn keep_those_in(&self, catalog: &Catalog) {
        lock(&self.0).retain(|number, _| catalog.sequence(*number).is_some());
    }
}

impl Database {
    /// The next number of a sequence that others can use too.
    fn next_number(&self, sequence: &Arc<Sequence>) -> Result<i64, SqlError> {
        let block = self.blocks.of(sequence.number);
        let mut block = wait_for(&block);
        let has_some = |block: &&mut Block| {
            let is_same = block.counts == sequence.options;
            // Those of another type can be too large.
            block.left > 0 && is_same && sequence.check_inside(block.next).is_ok()
        };
        if let Some(block) = block.as_mut().filter(has_some) {
            let number = block.next;
            block.left -= 1;
            if block.left > 0 {
                block.next += sequence.options.increment;
            }
            return Ok(number);
        }
        let size = match &*block {
            Some(old) if old.taken_at.elapsed() < SOON => (old.size * 2).min(LARGE_BLOCK),
            _ => SMALL_BLOCK,
        };
        let mut found = None;
        let sequence = self.change_sequence(sequence, |sequence, state| {
            let taken = sequence.take(state, size)?;
            found = Some(taken);
            Ok(taken.state)
        })?;
        let taken = found.expect("it was just taken");
        let increment = sequence.options.increment;
        *block = Some(Block {
            next: taken.first.saturating_add(increment),
            left: taken.count - 1,
            size,
            counts: sequence.options,
            taken_at: Instant::now(),
        });
        Ok(taken.first)
    }

    /// The last number that somebody got. For numbers that another node has taken, it is the last of those, because
    /// nobody knows here which ones it has handed out.
    fn last_number(&self, sequence: &Sequence) -> Result<Option<State>, SqlError> {
        let block = self.blocks.of(sequence.number);
        let block = wait_for(&block);
        let mut state = self.read_sequence(sequence)?.0;
        if let (Some(state), Some(block)) = (&mut state, &*block)
            && block.left > 0
            && block.counts == sequence.options
        {
            let increment = i128::from(block.counts.increment);
            let next = i128::from(block.next);
            let is_newest = next + i128::from(block.left - 1) * increment == state.last.into();
            if state.is_called && is_newest {
                state.last = block.next - block.counts.increment;
            }
        }
        Ok(state)
    }

    /// Makes `value` the last number, or the next one if it isn't called. Other nodes still use up their blocks.
    fn set_number(&self, sequence: &Arc<Sequence>, state: State) -> Result<(), SqlError> {
        let block = self.blocks.of(sequence.number);
        let mut block = wait_for(&block);
        *block = None;
        self.change_sequence(sequence, |sequence, _| {
            sequence.check_inside(state.last)?;
            Ok(state)
        })?;
        Ok(())
    }

    /// Changes the row of a sequence in a transaction of its own. `change` can be called several times, because others
    /// may be faster. Returns the sequence as it was then.
    fn change_sequence(
        &self,
        sequence: &Arc<Sequence>,
        mut change: impl FnMut(&Sequence, Option<State>) -> Result<State, SqlError>,
    ) -> Result<Arc<Sequence>, SqlError> {
        let mut sequence = sequence.clone();
        block_in_place(|| {
            loop {
                let (state, expected) = self.read_sequence(&sequence)?;
                let new = change(&sequence, state)?;
                let write = Write::ChangeRow {
                    key: sequence.key(),
                    expected,
                    value: Some(encode_row(&sequence.row(new))),
                };
                let mut transaction = Transaction::new();
                transaction.writes.push(write);
                transaction
                    .versions
                    .insert(sequence.number, sequence.version);
                match self.ledger.commit_and_wait(transaction) {
                    Ok(_) => return Ok(sequence),
                    Err(Error::Rejected(Reject::RowChanged(_) | Reject::AlreadyExists(_))) => {}
                    Err(Error::Rejected(Reject::Outdated(_))) => {
                        // Somebody has altered or dropped it.
                        self.reload_catalog().map_err(read_error)?;
                        let newest = self.catalog();
                        let newest = newest.sequence(sequence.number);
                        sequence = newest
                            .ok_or_else(|| SqlError::no_table(&sequence.name))?
                            .clone();
                    }
                    // Whether these numbers are taken now doesn't matter, because nobody has them.
                    Err(e) => return Err(read_error(e)),
                }
            }
        })
    }

    /// `None` as long as nobody has taken a number.
    fn read_sequence(
        &self,
        sequence: &Sequence,
    ) -> Result<(Option<State>, Option<Time>), SqlError> {
        let key = vec![Value::Int(sequence.number.get().into())];
        let nothing = OwnRows::default();
        let found = select::rows_with_keys(self, &sequence.rows, vec![key], &nothing)?;
        Ok(match found.first().map(|row| &row[..]) {
            None => (None, None),
            Some([_, Value::Int(last), Value::Bool(is_called), Value::Int(at)]) => {
                let state = State {
                    last: *last,
                    is_called: *is_called,
                };
                (Some(state), Some(Time::new(*at as u64)))
            }
            Some(other) => unreachable!("{other:?} is no row of a sequence"),
        })
    }
}

/// What a connection knows about sequences, and who it is.
pub(crate) struct Numbers {
    /// Who has connected. The role stays the same if somebody gives it another name.
    user: Mutex<(Arc<str>, Option<Role>)>,
    /// The name of the one that `SET SESSION AUTHORIZATION` has chosen.
    session_user: Mutex<Option<Arc<str>>>,
    /// Whom the statement runs for.
    actor: Mutex<Arc<Actor>>,
    /// Where it looks for names without a schema.
    path: Mutex<SearchPath>,
    /// The rights that count now, if the transaction has its own list of tables. That can have older ones.
    rights: Mutex<Option<Arc<Catalog>>>,
    pub db: Arc<Database>,
    session: Mutex<OfSession>,
    /// Whether the transaction may only read.
    is_read_only: AtomicBool,
    settings: Mutex<Shown>,
    /// What the server calls the connection.
    client: OnceLock<i32>,
    /// Those of `pg_advisory_lock`.
    pub locks: Locks,
    /// What the transaction has said with `NOTIFY` and the like.
    pub events: Events,
}

/// The settings of a connection as they are now.
#[derive(std::default::Default)]
struct Shown {
    settings: Settings,
    /// The sequence that was read last as a table, by its oid. All columns have to be of the same moment.
    sequence: Option<(i64, State)>,
    /// When the transaction reads everything as of, if that is always the same. This isn't the [`Pin`](crate::old_rows::Pin), because it is
    /// still here after the transaction, until the next statement.
    as_of: Option<Time>,
    /// As they will be after the transaction, without what is only for it.
    afterwards: Settings,
    /// Those that a null in `set_config` goes back to.
    first: Settings,
    /// What the statement has changed with `set_config`.
    changes: Vec<SettingChange>,
}

/// A setting, its new value, and whether that is only for the transaction.
pub(crate) type SettingChange = (String, Option<String>, bool);

#[derive(std::default::Default)]
struct OfSession {
    /// The last number that the connection has got from each sequence.
    last_of: HashMap<TableNumber, i64>,
    /// The sequence that it has used last, and its last number.
    last: Option<(TableNumber, i64)>,
    /// The sequences that the open transaction makes, as far as it has used them. ROLLBACK TO doesn't undo that, like
    /// for other sequences.
    new: HashMap<TableNumber, OfNew>,
}

/// See [`Numbers::shown_settings`].
#[derive(Clone)]
pub(crate) struct ShownSettings((Settings, Settings), Vec<SettingChange>, (Mark, usize));

/// See [`Numbers::last`].
#[derive(Clone)]
pub(crate) struct LastNumbers(HashMap<TableNumber, i64>, Option<(TableNumber, i64)>);

#[derive(Clone, Copy, std::default::Default)]
struct OfNew {
    state: Option<State>,
    /// As in [`OfSession::last_of`].
    last: Option<i64>,
}

impl std::fmt::Debug for Numbers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Numbers")
    }
}

/// Waits this many seconds, or until the statement is ended.
fn sleep(seconds: f64) -> Result<(), SqlError> {
    /// How often to look whether that is so.
    const STEP: Duration = Duration::from_millis(10);
    let started = Instant::now();
    // Other clients share this thread.
    block_in_place(|| {
        loop {
            interrupt::check()?;
            let left = seconds - started.elapsed().as_secs_f64();
            if left.is_nan() || left <= 0.0 {
                return Ok(());
            }
            std::thread::sleep(STEP.min(Duration::from_secs_f64(left.min(1.0))));
        }
    })
}

impl Numbers {
    pub fn new(db: Arc<Database>) -> Self {
        Self {
            user: Mutex::new((USER.into(), Some(Role::FIRST))),
            session_user: Mutex::default(),
            actor: Mutex::new(Actor::first().into()),
            path: Mutex::default(),
            rights: Mutex::default(),
            locks: Locks::new(db.clone()),
            events: Events::default(),
            db,
            session: Mutex::default(),
            is_read_only: AtomicBool::new(false),
            settings: Mutex::default(),
            client: OnceLock::new(),
        }
    }

    /// A statement begins, and these are the settings.
    pub fn show_settings(&self, settings: Settings, afterwards: Settings) {
        let mut shown = lock(&self.settings);
        shown.settings = settings;
        shown.afterwards = afterwards;
        shown.changes.clear();
    }

    /// What a statement that runs again needs from before the first time.
    pub fn shown_settings(&self) -> ShownSettings {
        let shown = lock(&self.settings);
        let settings = (shown.settings.clone(), shown.afterwards.clone());
        ShownSettings(
            settings,
            shown.changes.clone(),
            (self.locks.mark(), self.events.len()),
        )
    }

    pub fn show_again(
        &self,
        ShownSettings((now, afterwards), changes, (locks, events)): ShownSettings,
    ) {
        self.locks.go_back(locks);
        self.events.go_back(events);
        self.show_settings(now, afterwards);
        lock(&self.settings).changes = changes;
    }

    /// The transaction reads everything as of this, if that is always the same.
    pub fn set_as_of(&self, as_of: Option<Time>) {
        lock(&self.settings).as_of = as_of;
    }

    /// Two nodes don't hear each other.
    pub fn check_channels(&self) -> Result<(), SqlError> {
        match self.db.has_other_nodes() {
            true => Err(SqlError::unsupported("LISTEN or NOTIFY in a cluster")),
            false => Ok(()),
        }
    }

    /// Whether a transaction that begins now can only read, unless it says something else.
    pub fn begins_read_only(&self) -> bool {
        lock(&self.settings).settings.is_read_only()
    }

    pub fn path(&self) -> SearchPath {
        lock(&self.path).clone()
    }

    pub fn set_path(&self, path: SearchPath) {
        *lock(&self.path) = path;
    }

    /// What a sequence shows as a table.
    fn read_as_table(&self, oid: i64, catalog: &Catalog) -> Result<State, SqlError> {
        let sequence = self.sequence(oid, catalog)?;
        let state = match sequence.is_new {
            true => lock(&self.session)
                .new
                .get(&sequence.number)
                .and_then(|new| new.state),
            false => self.db.last_number(&sequence)?,
        };
        let state = state.unwrap_or(State {
            last: sequence.options.start,
            is_called: false,
        });
        lock(&self.settings).sequence = Some((oid, state));
        Ok(state)
    }

    /// The rows of `pg_settings`.
    pub fn settings_rows(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let shown = lock(&self.settings);
        let (settings, first) = (shown.settings.clone(), shown.first.clone());
        drop(shown);
        table.setting_rows(&settings, &first, self.is_read_only.load(Ordering::Relaxed))
    }

    /// Those from when the client had connected.
    pub fn set_first_settings(&self, settings: Settings) {
        lock(&self.settings).first = settings;
    }

    /// What the statement has changed with `set_config`.
    pub fn take_changed_settings(&self) -> Vec<SettingChange> {
        std::mem::take(&mut lock(&self.settings).changes)
    }

    /// One of the settings that only show who the client is, or what the transaction can do.
    pub fn shown_role(&self, name: &str) -> String {
        match name {
            SESSION_USER => self.session_user().to_string(),
            IS_READ_ONLY => match self.is_read_only.load(Ordering::Relaxed) {
                true => "on".into(),
                false => "off".into(),
            },
            _ if self.actor().is_superuser() => "on".into(),
            _ => "off".into(),
        }
    }

    fn call_setting(&self, args: &[Value]) -> Result<Value, SqlError> {
        let [Value::Text(name), rest @ ..] = args else {
            return Err(SqlError::new("22004", "SET requires parameter name"));
        };
        let name = name.to_lowercase();
        if [SESSION_USER, IS_SUPERUSER, IS_READ_ONLY].contains(&name.as_str()) && rest.len() < 2 {
            return Ok(Value::Text(self.shown_role(&name)));
        }
        let mut shown = lock(&self.settings);
        if let [value, is_local] = rest {
            let value = match value {
                Value::Text(value) => checked(&name, Some(value))?,
                _ => {
                    checked(&name, None)?;
                    shown.first.get_set(&name).map(Into::into)
                }
            };
            // The query that calls this has begun to read.
            if name == ISOLATION && shown.settings.get(&name) != value.as_deref() {
                return Err(late_isolation());
            }
            // A transaction keeps the level that it has.
            if name == FIRST_ISOLATION {
                let level = shown.settings.get(ISOLATION).map(str::to_string);
                shown.settings.set(ISOLATION, level.as_deref())?;
                // Only once, however many rows call this.
                if !shown.changes.iter().any(|(name, ..)| name == ISOLATION) {
                    shown.changes.push((ISOLATION.into(), level, true));
                }
            }
            shown.settings.set(&name, value.as_deref())?;
            // The level is only that of this transaction, as with `SET`.
            let is_local = *is_local == Value::Bool(true) || name == ISOLATION;
            if !is_local {
                // It is too late for this error after the statement.
                shown.afterwards.set(&name, value.as_deref())?;
            }
            // A statement can do this for each of many rows, and only the last one counts.
            (shown.changes).retain(|(other, _, local)| (other, *local) != (&name, is_local));
            shown.changes.push((name.clone(), value, is_local));
        }
        match shown.settings.get(&name) {
            Some(value) => Ok(Value::Text(value.into())),
            // It was one of the client's own, or it may be missing.
            None if rest.len() == 2 => Ok(Value::Text(String::new())),
            None if rest == [Value::Bool(true)] => Ok(Value::Null),
            None => Err(no_setting(&name)),
        }
    }

    /// The server has given the connection this number.
    pub fn set_client(&self, number: i32) {
        let _ = self.client.set(number);
    }

    /// Whoever has connected. This can only be said once.
    pub fn set_user(&self, name: &str, role: Option<Role>) {
        *lock(&self.user) = (name.into(), role);
    }

    /// The one that has connected, whatever `SET ROLE` says.
    pub fn user(&self) -> Arc<str> {
        lock(&self.user).0.clone()
    }

    /// The role of [`Self::user`].
    pub fn user_role(&self, users: &Users) -> Role {
        let (name, role) = &*lock(&self.user);
        role.or_else(|| users.role(name)).unwrap_or(Role::NOBODY)
    }

    /// Looks whether the user has got another name.
    pub fn renew_user(&self, users: &Users) {
        let mut user = lock(&self.user);
        if let Some(name) = user.1.and_then(|role| users.known_name(role))
            && *user.0 != *name
        {
            user.0 = name.into();
        }
    }

    /// The same, but `SET SESSION AUTHORIZATION` counts.
    pub fn session_user(&self) -> Arc<str> {
        let chosen = lock(&self.session_user).clone();
        chosen.unwrap_or_else(|| self.user())
    }

    /// Whom `SET SESSION AUTHORIZATION` has chosen.
    pub fn set_session_user(&self, name: Option<&str>) {
        let mut known = lock(&self.session_user);
        if known.as_deref() != name {
            *known = name.map(Into::into);
        }
    }

    pub fn actor(&self) -> Arc<Actor> {
        lock(&self.actor).clone()
    }

    pub fn set_actor(&self, actor: Arc<Actor>) {
        *lock(&self.actor) = actor;
    }

    /// See [`OwnRows::rights`](super::change::OwnRows::rights).
    pub fn set_rights(&self, rights: Option<Arc<Catalog>>) {
        *lock(&self.rights) = rights;
    }

    /// Fails unless the client has one of these rights on a sequence.
    fn check_rights(&self, sequence: &Sequence, any: Rights) -> Result<(), SqlError> {
        let rights = lock(&self.rights).clone();
        let newest = rights.as_ref().and_then(|r| r.sequence(sequence.number));
        let access = &newest.map_or(&sequence.about, |s| &s.about).access;
        let actor = self.actor();
        actor.check(
            access,
            Kind::Sequence,
            any,
            "sequence",
            sequence.name.plain(),
        )
    }

    pub fn set_read_only(&self, is_read_only: bool) {
        self.is_read_only.store(is_read_only, Ordering::Relaxed);
    }

    /// What `currval` and `lastval` return now. A statement that runs again needs this from before the first time, or it
    /// would see its own numbers. It takes new ones.
    pub fn last(&self) -> LastNumbers {
        let session = lock(&self.session);
        LastNumbers(session.last_of.clone(), session.last)
    }

    pub fn set_last(&self, LastNumbers(last_of, last): LastNumbers) {
        let mut session = lock(&self.session);
        (session.last_of, session.last) = (last_of, last);
    }

    /// The open transaction makes a sequence with this number. An earlier one can have had the same.
    pub fn starts_new(&self, number: TableNumber) {
        lock(&self.session).new.remove(&number);
    }

    /// The row of a new sequence at the commit, if the transaction has used it. Its number is higher by `moved` then.
    pub fn new_row(&self, sequence: &Sequence, moved: u32) -> Option<(RowKey, Arc<[u8]>)> {
        let session = lock(&self.session);
        let state = session.new.get(&sequence.number)?.state?;
        let number = TableNumber::new(sequence.number.get() + moved);
        let rows = Table {
            number,
            ..Table::clone(&sequence.rows)
        };
        let sequence = Sequence {
            number,
            rows: Arc::new(rows),
            ..sequence.clone()
        };
        Some((sequence.key(), encode_row(&sequence.row(state))))
    }

    /// The transaction that has made these is committed, and the numbers are higher by `moved`.
    pub fn keep_new(&self, sequences: &[Arc<Sequence>], moved: u32) {
        let mut session = lock(&self.session);
        let later = |number: TableNumber| TableNumber::new(number.get() + moved);
        let is_new = |number| sequences.iter().any(|sequence| sequence.number == number);
        if let Some((last, _)) = session.last.as_mut().filter(|(last, _)| is_new(*last)) {
            *last = later(*last);
        }
        for number in sequences.iter().map(|sequence| sequence.number) {
            let new = session.new.remove(&number);
            if let Some(last) = new.and_then(|new| new.last) {
                session.last_of.insert(later(number), last);
            }
        }
    }

    /// `pg_table_size` and the like. Something that isn't there has the size 0.
    fn size_of(&self, of: SizeOf, catalog: &Catalog, args: &[Value]) -> Result<Value, SqlError> {
        let numbers = match (of, args) {
            (SizeOf::Database, [Value::Text(name)]) if name != DATABASE_NAME => {
                let message = format!("database \"{name}\" does not exist");
                return Err(SqlError::new("3D000", message));
            }
            (SizeOf::Database, [Value::Int(oid)]) if *oid != DATABASE => return Ok(Value::Null),
            (SizeOf::Database, _) => None,
            (_, [Value::Int(_), Value::Text(part), ..]) if part != "main" => {
                let known = ["fsm", "vm", "init"].contains(&part.as_str());
                let error = || SqlError::new(code::INVALID_PARAMETER, "invalid fork name");
                return known.then_some(Value::Int(0)).ok_or_else(error);
            }
            (_, [Value::Int(oid), ..]) => {
                let number = number_of(*oid);
                let mut tables = catalog.all_tables();
                match tables.find(|table| Some(table.number) == number) {
                    Some(table) => {
                        let indexes = table.indexes.iter().map(|index| index.number);
                        let own = (of != SizeOf::Indexes).then_some(table.number);
                        let indexes = indexes.filter(|_| of != SizeOf::Relation);
                        Some(own.into_iter().chain(indexes).collect())
                    }
                    None if of == SizeOf::Indexes => Some(Vec::new()),
                    None => Some(number.into_iter().collect()),
                }
            }
            _ => Some(Vec::new()),
        };
        let shards = self.db.ledger.shard_count().shards();
        let ask = shards.map(|shard| (shard, Size(numbers.clone())));
        let sizes = block_in_place(|| self.db.ledger.ask_each(ask)).map_err(read_error)?;
        Ok(Value::Int(sizes.iter().sum::<u64>() as i64))
    }

    /// Runs a function such as `nextval`. Only `set_config` and `pg_notify` can have a null as an argument.
    pub fn call(
        &self,
        function: CatalogFunction,
        catalog: &Catalog,
        args: &[Value],
    ) -> Result<Value, SqlError> {
        match (function, args) {
            (CatalogFunction::Schemas, [Value::Bool(with_system)]) => {
                let schemas: Vec<_> = match with_system {
                    true => catalog.path.with_system().collect(),
                    false => catalog.path.named().collect(),
                };
                let schemas = schemas.into_iter().map(|name| Value::Text(name.into()));
                return Ok(Value::Array(schemas.collect()));
            }
            (CatalogFunction::ExportSnapshot, _) => {
                let time = lock(&self.settings).as_of;
                let time = time.ok_or_else(|| {
                    let what = "pg_export_snapshot without REPEATABLE READ";
                    SqlError::unsupported(what).hint("BEGIN ISOLATION LEVEL REPEATABLE READ")
                })?;
                return Ok(Value::Text(format!("{:016X}-1", time.get())));
            }
            (CatalogFunction::SequenceColumn, [Value::Int(oid), Value::Int(column)]) => {
                // The first column comes first.
                let read = lock(&self.settings).sequence;
                let state = match read {
                    Some((known, state)) if *column > 0 && known == *oid => state,
                    _ => self.read_as_table(*oid, catalog)?,
                };
                return Ok(Value::Array(Arc::new([match column {
                    0 => Value::Int(state.last),
                    1 => Value::Int(0),
                    _ => Value::Bool(state.is_called),
                }])));
            }
            (CatalogFunction::Setting | CatalogFunction::SetSetting, _) => {
                return self.call_setting(args);
            }
            (CatalogFunction::ClientNumber, _) => {
                let number = self.client.get().copied();
                return Ok(Value::Int(number.unwrap_or(0).into()));
            }
            (CatalogFunction::Lock(function), args) => {
                let key = match args {
                    [Value::Int(number)] => Key::One(*number),
                    [Value::Int(first), Value::Int(second)] => Key::Two(*first, *second),
                    other => unreachable!("{other:?} are no numbers of a lock"),
                };
                let limit = lock(&self.settings).settings.timeout("lock_timeout");
                let has = self.locks.call(function, key, limit)?;
                return Ok(match function.call {
                    LockCall::Take => Value::Text(String::new()),
                    LockCall::Try | LockCall::Release => Value::Bool(has),
                });
            }
            (CatalogFunction::Size(of), args) => return self.size_of(of, catalog, args),
            (CatalogFunction::Notify, [channel, payload]) => {
                self.check_channels()?;
                let text = |value: &Value| match value {
                    Value::Text(text) => text.clone(),
                    _ => String::new(),
                };
                let notice = Notice::new(&text(channel), &text(payload))?;
                self.events.add(Event::Notify(notice))?;
                return Ok(Value::Text(String::new()));
            }
            (CatalogFunction::Channels, _) => {
                let names = self.db.channels.of(self.locks.owner()).into_iter();
                let names = names.map(|name| Value::Text(name.to_string()));
                return Ok(Value::Array(names.collect()));
            }
            (CatalogFunction::UnlockAll, _) => {
                self.locks.release_session();
                return Ok(Value::Text(String::new()));
            }
            (CatalogFunction::Sleep, [Value::Double(seconds)]) => {
                sleep(seconds.0)?;
                return Ok(Value::Text(String::new()));
            }
            (CatalogFunction::Cancel | CatalogFunction::Terminate, [Value::Int(number), ..]) => {
                let reason = match function {
                    CatalogFunction::Cancel => Reason::Canceled,
                    _ => Reason::Terminated,
                };
                if let Some(role) = self.db.clients.user_of(*number) {
                    let (actor, users) = (self.actor(), &catalog.users);
                    let may = actor.is_superuser()
                        || actor.roles.contains(&role) && !users.is_superuser(role);
                    if !may {
                        let what = match function {
                            CatalogFunction::Cancel => "cancel query",
                            _ => "terminate process",
                        };
                        let message = format!("permission denied to {what}");
                        return Err(SqlError::new(code::DENIED, message));
                    }
                }
                return Ok(Value::Bool(self.db.clients.interrupt(*number, reason)));
            }
            _ => {}
        }
        let [oid, args @ ..] = args else {
            let last = lock(&self.session).last;
            let message = "lastval is not yet defined in this session";
            let last = last.ok_or_else(|| SqlError::new(code::NOT_POSSIBLE_NOW, message))?;
            if let Some(sequence) = catalog.all_sequences().find(|s| s.number == last.0) {
                self.check_rights(sequence, Rights::USAGE.and(Rights::SELECT))?;
            }
            return Ok(Value::Int(last.1));
        };
        let Value::Int(oid) = *oid else {
            unreachable!("{oid:?} is no oid");
        };
        let sequence = self.sequence(oid, catalog)?;
        let number = sequence.number;
        let rights = match function {
            CatalogFunction::NextNumber => Rights::USAGE.and(Rights::UPDATE),
            CatalogFunction::SetNumber => Rights::UPDATE,
            _ => Rights::USAGE.and(Rights::SELECT),
        };
        // An identity column takes its numbers for whoever may insert rows.
        if args != [Value::Bool(true)] {
            self.check_rights(&sequence, rights)?;
        }
        let what = match function {
            CatalogFunction::NextNumber => "nextval()",
            CatalogFunction::SetNumber => "setval()",
            _ => {
                let session = lock(&self.session);
                let last = match sequence.is_new {
                    true => session.new.get(&number).and_then(|new| new.last),
                    false => session.last_of.get(&number).copied(),
                };
                let name = &sequence.name;
                let last = last.ok_or_else(|| {
                    let message = format!(
                        "currval of sequence \"{name}\" is not yet defined in this session"
                    );
                    SqlError::new(code::NOT_POSSIBLE_NOW, message)
                });
                return Ok(Value::Int(last?));
            }
        };
        if self.is_read_only.load(Ordering::Relaxed) && !sequence.name.is_temporary() {
            let message = format!("cannot execute {what} in a read-only transaction");
            return Err(SqlError::new(code::READ_ONLY, message));
        }
        if let [Value::Int(value), rest @ ..] = args {
            let is_called = !matches!(rest, [Value::Bool(false)]);
            let state = State {
                last: *value,
                is_called,
            };
            self.set_number(&sequence, state)?;
            return Ok(Value::Int(*value));
        }
        let next = match sequence.is_new {
            true => {
                let mut session = lock(&self.session);
                let new = session.new.entry(number).or_default();
                let taken = sequence.take(new.state, 1)?;
                (new.state, new.last) = (Some(taken.state), Some(taken.first));
                taken.first
            }
            false => {
                let next = self.db.next_number(&sequence)?;
                lock(&self.session).last_of.insert(number, next);
                next
            }
        };
        lock(&self.session).last = Some((number, next));
        Ok(Value::Int(next))
    }

    /// Runs `setval`, but for whoever may alter the sequence.
    pub fn set_number(&self, sequence: &Arc<Sequence>, state: State) -> Result<(), SqlError> {
        let (number, State { last, is_called }) = (sequence.number, state);
        sequence.check_inside(last)?;
        if !sequence.is_new {
            self.db.set_number(sequence, state)?;
        }
        let mut session = lock(&self.session);
        if let Some((_, known)) = session.last.as_mut().filter(|(of, _)| *of == number)
            && is_called
        {
            *known = last;
        }
        if sequence.is_new {
            let new = session.new.entry(number).or_default();
            new.state = Some(state);
            new.last = is_called.then_some(last).or(new.last);
        } else if is_called {
            session.last_of.insert(number, last);
        }
        Ok(())
    }

    fn sequence(&self, oid: i64, catalog: &Catalog) -> Result<Arc<Sequence>, SqlError> {
        let sequence = self.any_sequence(oid, catalog)?;
        catalog.path.check_not_of_others(&sequence.name)?;
        Ok(sequence)
    }

    /// The same, also if it is a temporary one of somebody else.
    fn any_sequence(&self, oid: i64, catalog: &Catalog) -> Result<Arc<Sequence>, SqlError> {
        let number = number_of(oid);
        if let Some(sequence) = number.and_then(|number| catalog.sequence(number)) {
            return Ok(sequence.clone());
        }
        // It can be from after the query began.
        let newest = self.db.catalog();
        let system = [catalog.system(), newest.system()];
        if let Some(sequence) = number.and_then(|number| newest.sequence(number)) {
            return Ok(sequence.clone());
        }
        let name = system.into_iter().find_map(|system| system.name_of(oid));
        Err(match name {
            Some(name) => {
                SqlError::new(code::WRONG_OBJECT, format!("\"{name}\" is not a sequence"))
            }
            None => {
                let message = format!("could not open relation with OID {oid}");
                SqlError::new(code::NO_TABLE, message)
            }
        })
    }
}

/// What is stored about a sequence, in the list of tables.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NewSequence {
    pub owner: Option<Owner>,
    /// `None` for that of the column that it is made for, see [`Sequence::is_of_column`].
    pub ty: Option<Type>,
    pub options: Options,
    pub about: Arc<About>,
}

/// Says that a definition is one of a sequence, see [`Listing`](super::catalog::Listing).
pub(super) const SEQUENCE_VERSION: i64 = 11;
/// The same for one that has a type of its own.
pub(super) const FREE_SEQUENCE_VERSION: i64 = 24;

impl NewSequence {
    pub fn of(sequence: &Sequence) -> Self {
        Self {
            owner: sequence.owner.clone(),
            ty: (!sequence.is_of_column).then_some(sequence.ty),
            options: sequence.options,
            about: sequence.about.clone(),
        }
    }

    /// The one that a new column gets its numbers from.
    pub fn of_column(table: Name, column: usize, options: Options) -> Self {
        Self {
            owner: Some(Owner { table, column }),
            ty: None,
            options,
            about: Arc::default(),
        }
    }

    /// Gives the table that owns it another name.
    pub fn rename_table(&mut self, name: &Name) {
        if let Some(owner) = &mut self.owner {
            owner.table = name.clone();
        }
    }

    pub fn encode(&self) -> Arc<[u8]> {
        let Options {
            start,
            increment,
            min,
            max,
            cycles,
        } = self.options;
        let optional = |n: Option<i64>| n.map_or(Value::Null, Value::Int);
        let (table, column) = match &self.owner {
            Some(owner) => (
                Value::Text(owner.table.key().into()),
                Value::Int(owner.column as i64),
            ),
            None => (Value::Null, Value::Null),
        };
        let version = match self.ty {
            None => SEQUENCE_VERSION,
            Some(_) => FREE_SEQUENCE_VERSION,
        };
        let mut row = vec![
            Value::Int(version),
            table,
            column,
            Value::Int(start),
            Value::Int(increment),
            optional(min),
            optional(max),
            Value::Bool(cycles),
        ];
        row.extend(self.ty.and_then(to_stored));
        self.about.encode(encode_row(&row))
    }

    pub fn decode(definition: &[u8]) -> Option<Self> {
        let (about, definition) = About::decode(definition)?;
        let values = super::addition::load_row(definition)?;
        let [
            Value::Int(version),
            table,
            column,
            Value::Int(start),
            Value::Int(increment),
            min,
            max,
            Value::Bool(cycles),
            ty @ ..,
        ] = &*values
        else {
            return None;
        };
        let owner = match (table, column) {
            (Value::Text(table), Value::Int(column)) => Some(Owner {
                table: table.as_str().into(),
                column: usize::try_from(*column).ok()?,
            }),
            (Value::Null, Value::Null) if *version == FREE_SEQUENCE_VERSION => None,
            _ => return None,
        };
        let ty = match (*version, ty) {
            (SEQUENCE_VERSION, []) => None,
            (FREE_SEQUENCE_VERSION, [ty]) => Some(from_stored(ty)?),
            _ => return None,
        };
        let optional = |value: &Value| match value {
            Value::Null => Some(None),
            Value::Int(n) => Some(Some(*n)),
            _ => None,
        };
        (*increment != 0).then_some(Self {
            owner,
            ty,
            options: Options {
                start: *start,
                increment: *increment,
                min: optional(min)?,
                max: optional(max)?,
                cycles: *cycles,
            },
            about: Arc::new(about),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sequence(ty: Type, options: Options) -> Sequence {
        let new = NewSequence {
            owner: None,
            ty: Some(ty),
            options,
            about: Arc::default(),
        };
        Sequence::new("s".into(), (TableNumber::new(2), 0), ty, new)
    }

    fn all(sequence: &Sequence, count: u64) -> (Vec<i64>, Option<SqlError>) {
        let (mut state, mut found) = (None, Vec::new());
        loop {
            match sequence.take(state, count) {
                Ok(taken) => {
                    let numbers = (0..taken.count as i64)
                        .map(|n| taken.first + n * sequence.options.increment);
                    found.extend(numbers);
                    assert_eq!(*found.last().unwrap(), taken.state.last);
                    state = Some(taken.state);
                }
                Err(e) => return (found, Some(e)),
            }
            if found.len() > 100_000 {
                return (found, None);
            }
        }
    }

    #[test]
    fn a_sequence_ends_with_its_type_and_no_block_changes_that() {
        for count in [1, 7, 1024] {
            let (found, error) = all(&sequence(Type::Int2, Options::default()), count);
            assert!(found.into_iter().eq(1..=32767));
            let error = error.unwrap();
            assert_eq!(error.code, code::SEQUENCE_LIMIT);
            assert_eq!(
                error.message,
                "nextval: reached maximum value of sequence \"s\" (32767)"
            );
        }
    }

    #[test]
    fn a_next_number_outside_new_bounds_is_not_given_out() {
        // As after setval('s', 50, false) and an ALTER SEQUENCE.
        let state = |last| {
            Some(State {
                last,
                is_called: false,
            })
        };
        let mut options = Options {
            max: Some(20),
            ..Options::default()
        };
        let error = sequence(Type::Int8, options).take(state(50), 32);
        assert_eq!(error.unwrap_err().code, code::SEQUENCE_LIMIT);
        let last = sequence(Type::Int8, options).take(state(20), 32).unwrap();
        assert_eq!((last.first, last.count), (20, 1));
        options.cycles = true;
        let again = sequence(Type::Int8, options).take(state(50), 32).unwrap();
        assert_eq!((again.first, again.count), (1, 20));
    }

    #[test]
    fn a_sequence_goes_down_and_around() {
        let options = Options {
            start: 5,
            increment: -3,
            min: Some(-2),
            max: Some(6),
            cycles: true,
        };
        for count in [1, 2, 3, 10] {
            let (found, _) = all(&sequence(Type::Int8, options), count);
            assert_eq!(found[..7], [5, 2, -1, 6, 3, 0, 6]);
        }
    }

    #[test]
    fn a_sequence_reaches_the_ends_of_its_type() {
        for (increment, start) in [(i64::MAX, 1), (i64::MIN, -1), (1, i64::MAX - 1)] {
            let options = Options {
                start,
                increment,
                ..Options::default()
            };
            let (found, error) = all(&sequence(Type::Int8, options), 1024);
            assert_eq!(found[0], start);
            assert!(error.is_some());
        }
    }

    #[test]
    fn a_sequence_can_be_read_back() {
        let options = Options {
            start: 5,
            increment: -3,
            min: None,
            max: Some(6),
            cycles: true,
        };
        let of_column = NewSequence::of_column("t".into(), 3, options);
        let owned = NewSequence {
            ty: Some(Type::Int4),
            ..of_column.clone()
        };
        let free = NewSequence {
            owner: None,
            ..owned.clone()
        };
        for new in [of_column, owned, free] {
            let bytes = new.encode();
            assert_eq!(NewSequence::decode(&bytes), Some(new));
            for len in 0..bytes.len() {
                assert_eq!(NewSequence::decode(&bytes[..len]), None);
            }
        }
    }
}
