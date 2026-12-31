//! Temporary tables. Each client that makes some has a schema of its own for them, which is dropped when it leaves.
//!
//! So they are ordinary tables, on disk and on all shards, that nobody else looks up.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use sqlparser::ast::{ObjectName, Statement};

use super::{Session, Source, schemas::exists};
use crate::sql::Database;
use crate::sql::about::About;
use crate::sql::bind::split_name;
use crate::sql::catalog::Table;
use crate::sql::error::{SqlError, code};
use crate::sql::name::{Name, TEMPORARY, is_temporary};
use crate::sql::plan::{DropKind, DropPlan, OnCommit, TruncatePlan};
use crate::sql::rights::{Access, Acl, Rights, Role};
use crate::sql::settings::schemas_in;

/// The schemas for temporary tables that belong to a client of this node.
#[derive(Debug, Default)]
pub(in crate::sql) struct TakenSchemas(Mutex<BTreeSet<Arc<str>>>);

impl TakenSchemas {
    fn lock(&self) -> MutexGuard<'_, BTreeSet<Arc<str>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A schema for temporary tables that only one client, or nobody but the one who drops it, uses.
pub(super) struct TakenSchema {
    db: Arc<Database>,
    name: Arc<str>,
}

impl TakenSchema {
    /// Takes a name that nobody uses, such as `pg_temp_1`.
    fn new(db: &Arc<Database>) -> Self {
        let mut taken = db.taken_schemas.lock();
        let catalog = db.catalog();
        let mut names = (1..).map(|number| format!("{}{number}", db.own_temporary()));
        let is_free = |name: &String| !taken.contains(&**name) && !exists(&catalog, name);
        let name: Arc<str> = names.find(is_free).expect("it doesn't end").into();
        taken.insert(name.clone());
        let db = db.clone();
        Self { db, name }
    }

    /// Takes one that a client has left behind.
    fn left_behind(db: &Arc<Database>) -> Option<Self> {
        let mut taken = db.taken_schemas.lock();
        let catalog = db.catalog();
        let own = db.own_temporary();
        // On another node, this one may not know its client.
        let mut names = catalog.schemas.keys().filter(|name| {
            is_temporary(name) && name.starts_with(&own) && !taken.contains(name.as_str())
        });
        let name: Arc<str> = names.next()?.as_str().into();
        taken.insert(name.clone());
        let db = db.clone();
        Some(Self { db, name })
    }

    async fn drop_schema(&self) -> Result<(), SqlError> {
        let sql = format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", self.name);
        let mut session = Session::new(self.db.clone());
        match Box::pin(session.run_script(&sql)).await {
            (_, Some(error)) => Err(error),
            _ => Ok(()),
        }
    }
}

impl Drop for TakenSchema {
    fn drop(&mut self) {
        self.db.taken_schemas.lock().remove(&self.name);
    }
}

impl Database {
    /// What the names of schemas for temporary tables of this node begin with.
    fn own_temporary(&self) -> String {
        match self.node {
            Some(node) => format!("{TEMPORARY}_{node}_"),
            None => format!("{TEMPORARY}_"),
        }
    }

    /// Drops the temporary tables that are still there because this node has stopped without doing it.
    ///
    /// Returns `false` if some still are, because a shard is away for example.
    pub(crate) async fn drop_left_behind(self: &Arc<Self>) -> bool {
        // They stay taken until the end, so that this looks at each only once.
        let mut done = Vec::new();
        let mut is_all = true;
        while let Some(schema) = TakenSchema::left_behind(self) {
            is_all &= schema.drop_schema().await.is_ok();
            done.push(schema);
        }
        is_all
    }
}

/// What a client has asked for that is about its temporary tables.
#[derive(Default)]
pub(super) struct Temporary {
    schema: Mutex<Option<TakenSchema>>,
    /// The tables whose rows don't outlast a transaction, or that don't themselves. An open transaction has its own
    /// changes of this, see [`Open::on_commit`](super::Open).
    pub on_commit: BTreeMap<Name, OnCommit>,
    /// Whether the last commit couldn't empty what it should have. Then the next one empties everything with
    /// `ON COMMIT DELETE ROWS`, because the tables can have other names by then.
    pub not_emptied: bool,
}

impl Temporary {
    fn lock(&self) -> MutexGuard<'_, Option<TakenSchema>> {
        self.schema.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The schema of the client, which may not be there yet.
    pub fn schema(&self) -> Option<Arc<str>> {
        self.lock().as_ref().map(|schema| schema.name.clone())
    }
}

/// Fails if a type of a lasting table is gone when the client leaves.
pub(super) fn check_types_last(table: &Table) -> Result<(), SqlError> {
    let columns = table.columns.iter().filter(|column| !column.is_dropped());
    let mut types = columns.filter_map(|column| column.ty.enumeration());
    match types.any(|ty| ty.definition().name.is_temporary()) && !table.name.is_temporary() {
        true => Err(SqlError::unsupported(
            "a temporary type for a column of a lasting table",
        )),
        false => Ok(()),
    }
}

/// Whether a statement can make something in the schema for temporary tables.
fn makes_temporary(statement: &Statement) -> bool {
    let is_there = |name: &ObjectName| matches!(split_name(name), Ok((Some(schema), _)) if schema == TEMPORARY);
    match statement {
        Statement::CreateTable(create) => create.temporary || is_there(&create.name),
        Statement::CreateView(create) => create.temporary || is_there(&create.name),
        Statement::CreateSequence {
            temporary, name, ..
        } => *temporary || is_there(name),
        Statement::CreateType { name, .. } => is_there(name),
        Statement::Explain { statement, .. } => makes_temporary(statement),
        _ => false,
    }
}

/// Whether a statement makes something in the first schema on the search path.
fn is_create(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::CreateTable(_)
            | Statement::CreateView(_)
            | Statement::CreateSequence { .. }
            | Statement::CreateType { .. }
    )
}

impl Session {
    /// Gives the client a name for its temporary tables if the statement needs one.
    pub(super) fn take_schema_for(&self, statement: &Statement) {
        let mut schema = self.temporary.lock();
        if schema.is_some() {
            return;
        }
        let goes_there = || {
            let path = self.settings().get_set("search_path").and_then(schemas_in);
            path.is_some_and(|path| path.iter().any(|schema| schema == TEMPORARY))
        };
        if makes_temporary(statement) || (is_create(statement) && goes_there()) {
            *schema = Some(TakenSchema::new(&self.db));
        }
    }

    /// Makes the schema of the client if a statement needs it. That is before the statement itself, so that the schema
    /// stays if that fails.
    pub(super) async fn make_temporary_schema(&mut self) -> Result<(), SqlError> {
        let Some(name) = self.temporary.schema() else {
            return Ok(());
        };
        if self.catalog().schemas.contains_key(&*name) {
            return Ok(());
        }
        // The rights to the database say who can make something in it.
        let mut access = Access::of(Role::FIRST);
        access.acl = Some(Acl::for_everybody(Rights::USAGE.and(Rights::CREATE)));
        let about = About::of(access);
        if let Some(open) = &mut self.transaction {
            // A transaction that has changed other tables needs them to stay as they are.
            return open.make_schema(&self.db, &name, &about);
        }
        let mut other = Self::new(self.db.clone());
        Box::pin(other.change_tables("CREATE SCHEMA", |open, db| {
            open.make_schema(db, &name, &about)?;
            Ok(true)
        }))
        .await
    }

    /// `DISCARD TEMP`
    pub(super) async fn discard_temporary(&mut self) -> Result<(), SqlError> {
        let Some(name) = self.temporary.schema() else {
            return Ok(());
        };
        self.change_tables("DISCARD TEMP", |open, db| open.drop_all_in(db, &name))
            .await
    }

    /// Must be called when the client has left. Without it, its temporary tables stay for a while.
    pub async fn end(&mut self) {
        self.transaction = None;
        let schema = self.temporary.lock().take();
        if let Some(schema) = schema {
            // If a shard is away, somebody else does it later.
            let _ = schema.drop_schema().await;
        }
    }

    /// What the end of a transaction does to a table.
    pub(super) fn on_commit_of(&self, table: &Name) -> Option<OnCommit> {
        let open = self.transaction.as_ref();
        let own = open.and_then(|open| open.on_commit.get(table));
        own.copied()
            .unwrap_or_else(|| self.temporary.on_commit.get(table).copied())
    }

    /// What is known about the client's tables if the transaction is successful. `None` if there is nothing.
    pub(super) fn on_commit_afterwards(&self) -> Option<BTreeMap<Name, OnCommit>> {
        let open = self.transaction.as_ref()?;
        if self.temporary.on_commit.is_empty() && open.on_commit.is_empty() {
            return None;
        }
        let mut all = self.temporary.on_commit.clone();
        for (name, what) in open.on_commit.iter() {
            match what {
                Some(what) => all.insert(name.clone(), *what),
                None => all.remove(name),
            };
        }
        let catalog = open.own.catalog(&self.db);
        all.retain(|name, _| catalog.table(name).is_some());
        Some(all)
    }

    /// Fails if a table that is emptied at each commit has rows in another one that refer to it, and that stay.
    pub(super) fn check_can_empty(
        &self,
        on_commit: &BTreeMap<Name, OnCommit>,
    ) -> Result<(), SqlError> {
        let Some(open) = &self.transaction else {
            return Ok(());
        };
        let catalog = open.own.catalog(&self.db);
        let is_emptied = |name: &Name| on_commit.get(name) == Some(&OnCommit::Empty);
        for name in on_commit.keys().filter(|name| is_emptied(name)) {
            let mut others = catalog.referrers(name).map(|(table, _)| &table.name);
            if let Some(other) = others.find(|other| !is_emptied(other)) {
                let message = format!(
                    "unsupported ON COMMIT and foreign key combination: \"{}\" refers to \"{}\", which each commit empties",
                    other.plain(),
                    name.plain()
                );
                return Err(SqlError::new(code::UNSUPPORTED, message));
            }
        }
        Ok(())
    }

    /// The tables that the end of this transaction empties, and those that it drops.
    pub(super) fn tables_to_clear(
        &self,
        on_commit: &BTreeMap<Name, OnCommit>,
    ) -> (Vec<Name>, Vec<Name>) {
        let Some(open) = &self.transaction else {
            return Default::default();
        };
        let catalog = open.own.catalog(&self.db);
        // The transaction can have renamed the table since.
        let is_used = |name: &Name| {
            let number = catalog.table(name).map(|table| table.number);
            let mut sources = open.sources.iter();
            sources.any(
                |source| matches!(source, Source::Row(table, _) if Some(table.number) == number),
            )
        };
        let with = |what| on_commit.iter().filter(move |(_, w)| **w == what);
        let emptied =
            with(OnCommit::Empty).filter(|(name, _)| self.temporary.not_emptied || is_used(name));
        let dropped = with(OnCommit::Drop);
        let names = |(name, _): (&Name, &OnCommit)| name.clone();
        (emptied.map(names).collect(), dropped.map(names).collect())
    }

    /// Does what `ON COMMIT` says, after the commit. Nobody else can look at these tables, so nobody can see the difference.
    pub(super) async fn clear_tables(
        &mut self,
        emptied: Vec<Name>,
        dropped: Vec<Name>,
    ) -> Result<(), SqlError> {
        let mut other = Self::new(self.db.clone());
        if !dropped.is_empty() {
            let drop = DropPlan {
                kind: DropKind::Table,
                names: dropped,
                if_exists: true,
                cascade: true,
            };
            Box::pin(
                other.change_tables("DROP TABLE", |open, db| open.drop_tables(db, &drop, false)),
            )
            .await?;
        }
        if !emptied.is_empty() {
            let truncate = TruncatePlan {
                names: emptied,
                cascade: true,
                restarts: false,
            };
            Box::pin(other.change_tables("TRUNCATE TABLE", |open, db| {
                open.truncate_tables(db, &truncate, false)
            }))
            .await?;
        }
        Ok(())
    }
}
