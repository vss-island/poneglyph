//! `CREATE TABLE … (LIKE other INCLUDING …)`, which takes over the columns of another table.

use std::sync::Arc;

use sqlparser::ast::{self, DataType, Ident};
use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::{Token, TokenWithSpan, Word};

use super::check::renamed_condition;
use super::parse::{keyword, parse_expression};
use super::schema::rename_types;
use super::{NewUnique, relation_named};
use crate::sql::about::{About, Part};
use crate::sql::catalog::{Catalog, Column, Default, Numbered, Table, UniqueKind};
use crate::sql::error::{SqlError, code};
use crate::sql::generated::Generated;
use crate::sql::name::{Name, PUBLIC};
use crate::sql::needs::{self, Need};
use crate::sql::rights::Rights;
use crate::sql::sequence::Options;

/// `LIKE other INCLUDING a EXCLUDING b` becomes a column with the type `other` and this in front of `+a -b` as its name.
/// No text can have such a character.
const LIKE: &str = "\0like";

/// Makes something out of each `LIKE` between the columns of a new table that the parser knows, see [`LIKE`].
pub(super) fn with_likes(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |t: &TokenWithSpan, word| keyword(&t.token) == word;
    if !(tokens.iter().any(|t| is(t, Keyword::LIKE))
        && tokens.iter().any(|t| is(t, Keyword::TABLE)))
    {
        return tokens;
    }
    let mut result = Vec::with_capacity(tokens.len());
    for statement in tokens.split_inclusive(|t| t.token == Token::SemiColon) {
        let is_space = |t: &&TokenWithSpan| matches!(t.token, Token::Whitespace(_));
        let mut words = statement.iter().filter(|t| !is_space(t));
        let creates = words.next().is_some_and(|t| is(t, Keyword::CREATE))
            && words
                .take_while(|t| t.token != Token::LParen && !is(t, Keyword::AS))
                .any(|t| is(t, Keyword::TABLE));
        let mut depth = 0;
        let mut is_first = false;
        let mut rest = statement;
        while let Some((token, after)) = rest.split_first() {
            if creates && depth == 1 && is_first && is(token, Keyword::LIKE) {
                let length = after
                    .iter()
                    .take_while(|t| !matches!(t.token, Token::Comma | Token::RParen));
                let (like, after) = after.split_at(length.count());
                let like: Vec<_> = like.iter().filter(|t| !is_space(t)).collect();
                if let Some(like) = as_column(&like) {
                    result.extend(
                        like.into_iter()
                            .map(|new| TokenWithSpan::new(new, token.span)),
                    );
                    rest = after;
                    continue;
                }
            }
            match token.token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                _ => {}
            }
            if !is_space(&token) {
                is_first = matches!(token.token, Token::LParen | Token::Comma);
            }
            result.push(token.clone());
            rest = after;
        }
    }
    result
}

/// `None` if this isn't what comes after `LIKE`.
fn as_column(like: &[&TokenWithSpan]) -> Option<Vec<Token>> {
    let quoted = |value: String| {
        Token::Word(Word {
            value,
            quote_style: Some('"'),
            keyword: Keyword::NoKeyword,
        })
    };
    // In quotes, so that a table named `date` isn't taken for the type.
    let name = |token: &Token| match token {
        Token::Word(w) if w.quote_style.is_none() => Some(quoted(w.value.to_lowercase())),
        Token::Word(_) => Some(token.clone()),
        _ => None,
    };
    let mut words = like.iter().map(|t| &t.token).peekable();
    let mut of = vec![name(words.next()?)?];
    while words.next_if(|t| **t == Token::Period).is_some() {
        of.extend([Token::Period, name(words.next()?)?]);
    }
    let mut column = LIKE.to_owned();
    while let Some(word) = words.next() {
        let sign = match keyword(word) {
            Keyword::INCLUDING => '+',
            Keyword::EXCLUDING => '-',
            _ => return None,
        };
        let Token::Word(what) = words.next()? else {
            return None;
        };
        column.extend([' ', sign]);
        column.push_str(&what.value.to_lowercase());
    }
    of.insert(0, quoted(column));
    Some(of)
}

/// What a new table takes over from another one.
pub(super) struct Like {
    table: Arc<Table>,
    including: Vec<&'static str>,
    /// The `CHECK`s that it gets, with their names.
    pub checks: Vec<(Ident, ast::CheckConstraint)>,
}

/// What can come after `INCLUDING`.
const PARTS: [&str; 9] = [
    "comments",
    "compression",
    "constraints",
    "defaults",
    "generated",
    "identity",
    "indexes",
    "statistics",
    "storage",
];

impl Like {
    /// `None` if it is an ordinary column. The new table gets the name `new`.
    pub fn of(
        def: &ast::ColumnDef,
        new: &Name,
        catalog: &Catalog,
    ) -> Result<Option<Self>, SqlError> {
        let Some(options) = def.name.value.strip_prefix(LIKE) else {
            return Ok(None);
        };
        let DataType::Custom(name, _) = &def.data_type else {
            return Err(SqlError::new(
                code::SYNTAX,
                "LIKE needs the name of a table",
            ));
        };
        let mut including = Vec::new();
        for option in options.split_whitespace() {
            let (sign, what) = option.split_at(1);
            let parts: Vec<_> = PARTS
                .into_iter()
                .filter(|part| *part == what || what == "all")
                .collect();
            if parts.is_empty() {
                let message = format!("syntax error at or near \"{what}\"");
                return Err(SqlError::new(code::SYNTAX, message));
            }
            including.retain(|part| !parts.contains(part));
            if sign == "+" {
                including.extend(parts);
            }
        }
        let name = relation_named(name, catalog)?;
        let Some(table) = catalog.table(&name).cloned() else {
            return Err(match catalog.has(&name) {
                true => SqlError::unsupported(format!("LIKE \"{name}\", which is not a table")),
                false => catalog.no_table(&name),
            });
        };
        needs::note(Need::of(&name, Rights::SELECT));
        // New SQL is read with the search path, and what is stored isn't.
        let in_public = |schema: Option<&str>, name: &str| {
            let name = Name::new(PUBLIC, name);
            let is_public = schema.is_none() && catalog.types.get(&name).is_some();
            is_public.then_some(name)
        };
        // They can name their table.
        let mut table = Table::clone(&table);
        for column in &mut table.columns {
            if let Some(Default::Generated(generated)) = &mut column.default {
                let sql = renamed_condition(&generated.sql, None, Some(new))?;
                let mut e = parse_expression(&sql)?;
                rename_types(&mut e, in_public);
                generated.sql = e.to_string();
            }
        }
        let mut checks = Vec::new();
        if including.contains(&"constraints") {
            for check in &table.checks {
                let mut constraint = parse_check(&renamed_condition(&check.sql, None, Some(new))?)?;
                rename_types(&mut constraint.expr, in_public);
                let name = Ident::with_quote('"', check.name.clone());
                constraint.name = Some(name.clone());
                checks.push((name, constraint));
            }
        }
        Ok(Some(Self {
            table: table.into(),
            including,
            checks,
        }))
    }

    fn has(&self, part: &str) -> bool {
        self.including.contains(&part)
    }

    /// The columns with their old positions, and how each counts if it is an identity column.
    pub fn columns(&self) -> impl Iterator<Item = (usize, Column, Option<Options>)> {
        let computed = self.table.computed().filter(|_| self.has("indexes"));
        let computed = computed.map(|(index, generated)| {
            let new = Generated::unresolved(generated.sql.clone());
            let column = Column {
                default: Some(Default::Generated(new)),
                missing: None,
                ..self.table.columns[index].clone()
            };
            (index, column, None)
        });
        let visible = self.table.visible_columns().map(|(index, old)| {
            let mut column = Column {
                default: None,
                missing: None,
                may_have_nulls: false,
                ..old.clone()
            };
            let of_column = || self.table.sequence_of(index);
            let mut numbers = None;
            match &old.default {
                Some(Default::Number(Numbered::Serial)) if self.has("defaults") => {
                    // As in Postgres, both tables get their numbers from the same sequence.
                    column.default = of_column().map(|s| Default::Sequence(s.name.clone(), None));
                }
                Some(Default::Number(Numbered::Serial)) => {}
                Some(Default::Number(_)) => {
                    if self.has("identity")
                        && let Some(sequence) = of_column()
                    {
                        column.default.clone_from(&old.default);
                        numbers = Some(sequence.options);
                    }
                }
                Some(Default::Sequence(name, _)) if self.has("defaults") => {
                    column.default = Some(Default::Sequence(name.clone(), None));
                }
                Some(Default::Generated(generated)) => {
                    if self.has("generated") {
                        let new = Generated::unresolved(generated.sql.clone());
                        column.default = Some(Default::Generated(new));
                    }
                }
                default if self.has("defaults") => column.default.clone_from(default),
                _ => {}
            }
            (index, column, numbers)
        });
        visible.chain(computed)
    }

    /// The primary key, also if old rows of the table may still break it. The new table has none.
    pub fn key(&self) -> Option<&[usize]> {
        self.table.promised_key().filter(|_| self.has("indexes"))
    }

    /// The other indexes. They get names like new ones without a name.
    pub fn indexes(&self) -> impl Iterator<Item = NewUnique> {
        let indexes = self.table.indexes.iter().filter(|_| self.has("indexes"));
        indexes.filter_map(|index| {
            let kind = index.unique.as_ref().map(|unique| unique.kind);
            (kind != Some(UniqueKind::PrimaryKey)).then(|| NewUnique {
                name: None,
                columns: index.columns.clone(),
                only: index.only,
                kind,
            })
        })
    }

    /// Takes over the comments on the columns and the `CHECK`s. `places` has the new positions of the columns.
    pub fn comment(&self, about: &mut About, places: impl Fn(usize) -> Option<usize>) {
        if !self.has("comments") {
            return;
        }
        for (index, comment) in &self.table.about.columns {
            if let Some(place) = places(*index) {
                about.columns.insert(place, comment.clone());
            }
        }
        for (name, _) in &self.checks {
            let part = (Part::Constraint, name.value.clone());
            if let Some(comment) = self.table.about.parts.get(&part) {
                about.parts.insert(part, comment.clone());
            }
        }
    }
}

fn parse_check(sql: &str) -> Result<ast::CheckConstraint, SqlError> {
    Ok(ast::CheckConstraint {
        name: None,
        expr: Box::new(parse_expression(sql)?),
        no_inherit: false,
        enforced: None,
    })
}
