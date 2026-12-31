//! `CREATE SEQUENCE` and `ALTER SEQUENCE`.

use sqlparser::ast::{ObjectName, SequenceOptions};

use super::create_table::plan_numbers;
use super::parse::ALTERED;
use super::{Plan, new_name_of, relation_named};
use crate::sql::bind::{name_of, stored_type};
use crate::sql::catalog::Catalog;
use crate::sql::error::{SqlError, code};
use crate::sql::name::Name;
use crate::sql::sequence::Options;
use crate::sql::value::Type;

/// A sequence to make or to change. The rest is only looked up when the statement runs.
#[derive(Clone, Debug)]
pub(crate) struct SequencePlan {
    pub name: Name,
    /// `None` for `CREATE SEQUENCE`.
    pub alter: Option<Restart>,
    /// `IF NOT EXISTS` or `IF EXISTS`
    pub is_lenient: bool,
    /// What it says after `AS`.
    pub ty: Option<Type>,
    options: Vec<SequenceOptions>,
    /// The table and the column in `OWNED BY`, or nothing for `NONE`.
    pub owner: Option<Option<(Name, String)>>,
}

/// Whether an `ALTER SEQUENCE` starts again, and with which number.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Restart {
    No,
    AtStart,
    With(i64),
}

pub(super) fn plan_sequence(
    name: &ObjectName,
    is_temporary: bool,
    is_lenient: bool,
    options: &[SequenceOptions],
    catalog: &Catalog,
) -> Result<Plan, SqlError> {
    let mut name = name.clone();
    let first = name.0.first().and_then(|part| part.as_ident());
    let restart = first.and_then(|first| first.value.strip_prefix(ALTERED));
    let alter = match restart {
        None => None,
        Some("") => Some(Restart::No),
        Some("start") => Some(Restart::AtStart),
        Some(number) => Some(Restart::With(number.parse().map_err(|_| {
            let message = format!("value \"{number}\" is out of range for type bigint");
            SqlError::new(code::OUT_OF_RANGE, message)
        })?)),
    };
    if alter.is_some() {
        name.0.remove(0);
    }
    let name = match alter {
        Some(_) => relation_named(&name, catalog)?,
        None => new_name_of(&name, is_temporary, catalog)?,
    };
    let (mut ty, mut owner) = (None, None);
    let mut others = Vec::new();
    for option in options {
        match option {
            SequenceOptions::DataType(new) => {
                let (new, _) = stored_type(new, &catalog.types)?;
                if !matches!(new, Type::Int2 | Type::Int4 | Type::Int8) {
                    let message = "sequence type must be smallint, integer, or bigint";
                    return Err(SqlError::new(code::INVALID_PARAMETER, message));
                }
                ty = Some(new);
            }
            SequenceOptions::OwnedBy(of) => {
                owner = Some(of.as_ref().map(|of| plan_owner(of, catalog)).transpose()?);
            }
            other => others.push(other.clone()),
        }
    }
    if alter == Some(Restart::No) && options.is_empty() {
        return Err(SqlError::new(code::SYNTAX, "ALTER SEQUENCE needs options"));
    }
    Ok(Plan::Sequence(SequencePlan {
        name,
        alter,
        is_lenient,
        ty,
        options: others,
        owner,
    }))
}

fn plan_owner(name: &ObjectName, catalog: &Catalog) -> Result<(Name, String), SqlError> {
    let parts: Option<Vec<_>> = name.0.iter().map(|p| p.as_ident().map(name_of)).collect();
    match parts.as_deref() {
        Some([table, column]) => Ok((catalog.resolve(None, table), column.clone())),
        Some([schema, table, column]) => Ok((catalog.resolve(Some(schema), table), column.clone())),
        Some([_]) => Err(SqlError::new(code::SYNTAX, "invalid OWNED BY option")
            .hint("Specify OWNED BY table.column or OWNED BY NONE.")),
        _ => Err(SqlError::unsupported(format!("the name {name}"))),
    }
}

impl SequencePlan {
    /// How it counts afterwards. `old` is how it did before.
    pub fn options(&self, ty: Type, old: Option<(Type, Options)>) -> Result<Options, SqlError> {
        let mut old = old;
        if let Some((before, options)) = &mut old
            && *before != ty
        {
            // The ends of the old type were not chosen.
            let ends = |ty| {
                let of = |increment| Options {
                    increment,
                    ..Options::default()
                };
                (of(-1).bounds(ty).0, of(1).bounds(ty).1)
            };
            let ((min, max), (new_min, new_max)) = (ends(*before), ends(ty));
            options.min = options.min.map(|n| if n == min { new_min } else { n });
            options.max = options.max.map(|n| if n == max { new_max } else { n });
        }
        let options = plan_numbers(&self.options, ty, old.map(|(_, options)| options))?;
        if let Some(Restart::With(n)) = self.alter {
            let (min, max) = options.bounds(ty);
            for (is_wrong, what, end) in [
                (n < min, "less than MINVALUE", min),
                (n > max, "greater than MAXVALUE", max),
            ] {
                if is_wrong {
                    let message = format!("RESTART value ({n}) cannot be {what} ({end})");
                    return Err(SqlError::new(code::INVALID_PARAMETER, message));
                }
            }
        }
        Ok(options)
    }

    pub fn tag(&self) -> &'static str {
        match self.alter {
            None => "CREATE SEQUENCE",
            Some(_) => "ALTER SEQUENCE",
        }
    }
}
