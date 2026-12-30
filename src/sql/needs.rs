//! Which rights a statement needs. Planning finds the tables that a statement names, so it also notes here what the statement
//! does with them. Whether the client has these rights is looked up each time the statement runs, because a plan can be
//! kept, and is the same for everybody.
//!
//! The notes are kept beside the plan, for the thread that makes it. Otherwise, each function that plans a part of a statement
//! would have to pass them on.

use std::cell::RefCell;

use super::actor::Actor;
use super::catalog::Catalog;
use super::error::SqlError;
use super::rights::{Kind, Rights};

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Need {
    /// The name of a table, a view or a sequence.
    pub name: String,
    pub rights: Rights,
    /// The right on each of these columns is enough too. Without any, it has to be on the whole table.
    pub columns: Vec<usize>,
    /// Whether one of the columns is enough.
    pub is_any: bool,
    /// The name of the view whose query this is for. Then its owner needs the right.
    pub by: Option<String>,
}

thread_local! {
    static FOUND: RefCell<Option<Vec<Need>>> = const { RefCell::new(None) };
}

/// Puts back what was there before, also after a panic.
struct Restore(Option<Vec<Need>>);

impl Drop for Restore {
    fn drop(&mut self) {
        FOUND.set(self.0.take());
    }
}

/// Runs something, and returns what it has noted.
pub(crate) fn collect<T>(plan: impl FnOnce() -> T) -> (T, Vec<Need>) {
    let _before = Restore(FOUND.replace(Some(Vec::new())));
    let result = plan();
    (result, FOUND.take().unwrap_or_default())
}

/// Does nothing if nobody has asked, see [`collect`].
pub(crate) fn note(need: Need) {
    FOUND.with_borrow_mut(|found| {
        if let Some(found) = found
            && !found.contains(&need)
        {
            found.push(need);
        }
    });
}

impl Need {
    pub fn of(name: &str, rights: Rights) -> Self {
        Self {
            name: name.into(),
            rights,
            columns: Vec::new(),
            is_any: false,
            by: None,
        }
    }

    fn check(&self, catalog: &Catalog, actor: &Actor) -> Result<(), SqlError> {
        let (kind, title, access) = if let Some(table) = catalog.table(&self.name) {
            (Kind::Table, "table", &table.about.access)
        } else if let Some(view) = catalog.view(Some("public"), &self.name) {
            (Kind::Table, "view", &view.new.about.access)
        } else if let Some(sequence) = catalog.sequence_named(&self.name) {
            (Kind::Sequence, "sequence", &sequence.about.access)
        } else {
            return Err(SqlError::no_table(&self.name));
        };
        let denied = match actor.check(access, kind, self.rights, title, &self.name) {
            Err(denied) if !self.columns.is_empty() => denied,
            result => return result,
        };
        let has = |column: &usize| {
            let acl = access.columns.get(column);
            acl.is_some_and(|acl| acl.rights_of(&actor.roles).has(self.rights))
        };
        let mut columns = self.columns.iter();
        let is_enough = match self.is_any {
            true => columns.any(has),
            false => columns.all(has),
        };
        match is_enough {
            true => Ok(()),
            false => Err(denied),
        }
    }
}

/// Fails unless something in the schema can be named.
pub(crate) fn check_schema(catalog: &Catalog, actor: &Actor) -> Result<(), SqlError> {
    let schema = &catalog.common.schema;
    actor.check(schema, Kind::Schema, Rights::USAGE, "schema", "public")
}

/// Fails if a right is missing.
pub(crate) fn check(needs: &[Need], catalog: &Catalog, actor: &Actor) -> Result<(), SqlError> {
    // The system tables can be read without it.
    if needs.iter().any(|need| need.by.is_none()) {
        check_schema(catalog, actor)?;
    }
    for need in needs {
        match &need.by {
            None if actor.is_superuser() => {}
            None => need.check(catalog, actor)?,
            Some(view) => {
                let Some(view) = catalog.view(Some("public"), view) else {
                    return Err(SqlError::no_table(view));
                };
                let access = &view.new.about.access;
                let owner = Actor::owner(&catalog.users, access);
                need.check(catalog, &owner)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notes_are_only_for_the_innermost_one_who_asks() {
        let need = |name| Need::of(name, Rights::SELECT);
        note(need("nobody"));
        let (inner, outer) = collect(|| {
            note(need("a"));
            note(need("a"));
            let ((), inner) = collect(|| note(need("b")));
            note(need("c"));
            inner
        });
        assert_eq!(inner, [need("b")]);
        assert_eq!(outer, [need("a"), need("c")]);
    }
}
