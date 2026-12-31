//! Which rights a statement needs. Planning finds the tables that a statement names, so it also notes here what the statement
//! does with them. Whether the client has these rights is looked up each time the statement runs, because a plan can be
//! kept, and is the same for everybody.
//!
//! The notes are kept beside the plan, for the thread that makes it. Otherwise, each function that plans a part of a statement
//! would have to pass them on.

use std::cell::{Cell, RefCell};

use super::actor::Actor;
use super::catalog::Catalog;
use super::error::SqlError;
use super::name::Name;
use super::rights::{Kind, Rights};

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Need {
    /// The name of a table, a view or a sequence.
    pub name: Name,
    /// Without any, only the one on the schema.
    pub rights: Rights,
    /// The right on each of these columns is enough too. Without any, it has to be on the whole table.
    pub columns: Vec<usize>,
    /// Whether one of the columns is enough.
    pub is_any: bool,
    /// The name of the view whose query this is for. Then its owner needs the right.
    pub by: Option<Name>,
}

thread_local! {
    static FOUND: RefCell<Option<Vec<Need>>> = const { RefCell::new(None) };
    static MISSES_NAME: Cell<bool> = const { Cell::new(false) };
}

/// Notes that a name without a schema wasn't found. That is no error yet, because `IF EXISTS` can allow it.
pub(crate) fn note_missing() {
    MISSES_NAME.set(true);
}

/// Whether something has called [`note_missing`] on this thread since the last time.
pub(crate) fn take_missing() -> bool {
    MISSES_NAME.take()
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
    pub fn of(name: &Name, rights: Rights) -> Self {
        Self {
            name: name.clone(),
            rights,
            columns: Vec::new(),
            is_any: false,
            by: None,
        }
    }

    fn check(&self, catalog: &Catalog, actor: &Actor) -> Result<(), SqlError> {
        let (kind, title, access) = if let Some(table) = catalog.table(&self.name) {
            (Kind::Table, "table", &table.about.access)
        } else if let Some(view) = catalog.view(&self.name) {
            (Kind::Table, "view", &view.new.about.access)
        } else if let Some(sequence) = catalog.sequence_named(&self.name) {
            (Kind::Sequence, "sequence", &sequence.about.access)
        } else {
            return Err(SqlError::no_table(&self.name));
        };
        let denied = match actor.check(access, kind, self.rights, title, self.name.plain()) {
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

/// Fails if one of the schemas may not be looked into. Then nothing else should be said about what is in there.
pub(crate) fn check_schemas(
    needs: &[Need],
    catalog: &Catalog,
    actor: &Actor,
) -> Result<(), SqlError> {
    // The system tables can be read without it.
    for need in needs.iter().filter(|need| need.by.is_none()) {
        let name = need.name.schema();
        // Without it, neither will the table be there.
        if let Ok(schema) = catalog.schema(name) {
            actor.check(schema, Kind::Schema, Rights::USAGE, "schema", name)?;
        }
    }
    Ok(())
}

/// Fails if it uses temporary tables of other clients. Rights don't keep out a client with the same role.
pub(crate) fn check_not_of_others(needs: &[Need], catalog: &Catalog) -> Result<(), SqlError> {
    // The query of a view was looked at when it was made.
    let mut own = needs.iter().filter(|need| need.by.is_none());
    own.try_for_each(|need| match need.rights == Rights::NONE {
        true => Ok(()),
        false => catalog.path.check_not_of_others(&need.name),
    })
}

/// Fails if a right is missing.
pub(crate) fn check(needs: &[Need], catalog: &Catalog, actor: &Actor) -> Result<(), SqlError> {
    check_schemas(needs, catalog, actor)?;
    for need in needs.iter().filter(|need| need.rights != Rights::NONE) {
        match &need.by {
            None if actor.is_superuser() => {}
            None => need.check(catalog, actor)?,
            Some(view) => {
                let Some(view) = catalog.view(view) else {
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
        let need = |name: &str| Need::of(&name.into(), Rights::SELECT);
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
