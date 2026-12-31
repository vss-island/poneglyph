//! Remembers the plans of texts that come again and again, so that these aren't parsed and planned each time.
//!
//! Many applications put the values into the text of a statement, which is then another one every time. So the values are
//! taken out first, and what is left is the template. Its plan has parameters in their place. That must never change
//! what a statement does. So only values in places where a parameter means the same are taken out, and whatever is
//! unusual is planned as it is.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::ControlFlow;
use std::sync::{Arc, PoisonError, RwLock};

use sqlparser::ast::{self, Expr as Ast, SetExpr, Statement as Sql};

use super::catalog::Catalog;
use super::plan::Plan;
use super::session::Prepared;
use super::value::{Type, Value};

/// Longer texts are always planned as they are.
const MAX_TEXT: usize = 256 << 10;
/// The bytes of all templates. With more, all are forgotten. Plans take some ten times as much.
const MAX_TEMPLATES: usize = 2 << 20;
/// The least that a template counts, because its plan takes memory too.
const MIN_SIZE: usize = 500;
/// The most texts to remember that came once.
const MAX_SEEN: usize = 100_000;

#[derive(Default)]
pub(super) struct Templates(RwLock<Known>);

#[derive(Default)]
struct Known {
    templates: HashMap<String, State>,
    size: usize,
    /// The hashes of those that came once. Most of them never come again. If two have the same hash, one is planned
    /// too early, and nothing else happens.
    seen: HashSet<u64>,
}

#[derive(Clone)]
enum State {
    /// It has to be planned with its values, at least while the catalog has as many changes as this.
    Unusable(u64),
    /// A [`Script`], or a [`Prepared`] for what [`Templates::statement`] asks. The compiler doesn't have to know, or it
    /// looks through the many types of the parser wherever a database goes to another thread, and gives up.
    Known(Arc<dyn Any + Send + Sync>),
}

/// The statements of a text without their values.
pub(super) struct Script {
    pub statements: Vec<Prepared>,
    /// See [`can_repeat`].
    pub can_repeat: bool,
}

/// What [`Templates::find`] knows about a text.
pub(super) enum Search {
    /// Nothing can be known about it.
    Unusual,
    /// It should be passed to [`Templates::learn`] if it can be planned.
    Again(Split),
    New,
    /// The values are those of all statements, one after another.
    Found(Arc<Script>, Vec<Value>),
}

/// A text whose values were taken out.
pub(super) struct Split {
    /// Has `$1` and so on in place of the values. After a zero byte, it has the type of each.
    template: String,
    /// How long it is without the types.
    len: usize,
    values: Vec<Literal>,
}

enum Literal {
    /// Which can get any type.
    Text(String),
    Number(Value, Type),
}

impl Templates {
    fn get(&self, key: &str) -> Option<State> {
        let known = self.0.read().unwrap_or_else(PoisonError::into_inner);
        known.templates.get(key).cloned()
    }

    /// Whether a text that isn't known has come before. Remembers it.
    fn has_seen(&self, key: &str) -> bool {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        let hash = hasher.finish();
        let mut known = self.0.write().unwrap_or_else(PoisonError::into_inner);
        if known.seen.len() >= MAX_SEEN {
            known.seen.clear();
        }
        !known.seen.insert(hash)
    }

    fn put(&self, key: String, state: State) {
        let mut known = self.0.write().unwrap_or_else(PoisonError::into_inner);
        let size = MIN_SIZE + key.len();
        if known.size + size > MAX_TEMPLATES {
            known.templates.clear();
            known.size = 0;
        }
        if known.templates.insert(key, state).is_none() {
            known.size += size;
        }
    }

    /// Looks for the plans of a script that differs at most in its values.
    pub fn find(&self, sql: &str, catalog: &Catalog) -> Search {
        let Some(mut split) = Split::of(sql) else {
            return Search::Unusual;
        };
        // The same text means other tables there.
        split.template += &catalog.edition.path_key();
        match self.get(&split.template) {
            None if !self.has_seen(&split.template) => Search::New,
            None => Search::Again(split),
            Some(State::Unusable(changes)) if changes == catalog.changes => Search::Unusual,
            Some(State::Known(known)) => {
                let script = known.downcast::<Script>();
                let Some(script) = script.ok().filter(|script| script.is_for(catalog)) else {
                    return Search::Again(split);
                };
                // If one doesn't fit, planning the text as it is gives the right error.
                match script.values(split.values) {
                    Some(values) => Search::Found(script, values),
                    None => Search::Unusual,
                }
            }
            Some(_) => Search::Again(split),
        }
    }

    /// Plans a text without its values. `prepare` gets each statement, with the types of its parameters.
    pub fn learn(
        &self,
        split: Split,
        catalog: &Catalog,
        mut prepare: impl FnMut(Arc<Sql>, &[Option<Type>]) -> Option<Prepared>,
    ) {
        let mut plan = || {
            let mut statements = super::plan::parse(&split.template[..split.len]).ok()?;
            let can_repeat = can_repeat(&statements);
            let mut types = split.values.iter().map(|value| match value {
                Literal::Text(_) => None,
                Literal::Number(_, ty) => Some(*ty),
            });
            let mut first = 0;
            let mut prepared = Vec::new();
            for mut statement in statements.drain(..) {
                let count = number_values(&mut statement, first)?;
                first += count;
                let types: Vec<_> = types.by_ref().take(count).collect();
                let plan = prepare(Arc::new(statement), &types)?;
                if plan.params.len() != count || !is_simple(&plan) {
                    return None;
                }
                prepared.push(plan);
            }
            // Otherwise there are some in places that aren't looked at.
            (first == split.values.len()).then_some(Script {
                statements: prepared,
                can_repeat,
            })
        };
        let state = match plan() {
            Some(script) => State::Known(Arc::new(script)),
            None => State::Unusable(catalog.changes),
        };
        self.put(split.template, state);
    }

    /// The plan of a statement with parameters, whose text must be the same. `types` are those that the client knows.
    pub fn statement(
        &self,
        sql: &str,
        types: &[Option<Type>],
        catalog: &Catalog,
    ) -> StatementSearch {
        if sql.len() > MAX_TEXT {
            return StatementSearch::New;
        }
        // No template begins like this.
        let key = format!("\0{}{types:?}{sql}", catalog.edition.path_key());
        match self.get(&key) {
            Some(State::Known(known)) => match known.downcast::<Prepared>() {
                Ok(prepared) if prepared.is_for(catalog) => StatementSearch::Found(prepared),
                _ => StatementSearch::Again(key),
            },
            Some(_) => StatementSearch::Again(key),
            None if !self.has_seen(&key) => StatementSearch::New,
            None => StatementSearch::Again(key),
        }
    }

    pub fn learn_statement(&self, key: String, prepared: &Arc<Prepared>) {
        if is_simple(prepared) {
            self.put(key, State::Known(prepared.clone()));
        }
    }
}

pub(super) enum StatementSearch {
    New,
    /// It should be passed to [`Templates::learn_statement`] with this.
    Again(String),
    Found(Arc<Prepared>),
}

/// Whether nothing but the tables decides about the plan.
fn is_simple(prepared: &Prepared) -> bool {
    let plan = prepared.plan();
    matches!(
        plan,
        Some(Plan::Select(_) | Plan::Insert(_) | Plan::Change(_))
    )
}

impl Script {
    fn is_for(&self, catalog: &Catalog) -> bool {
        self.statements.iter().all(|s| s.is_for(catalog))
    }

    /// Gives the values the types that the statements want. `None` if one isn't of that type.
    fn values(&self, values: Vec<Literal>) -> Option<Vec<Value>> {
        let types = self.statements.iter().flat_map(|s| &s.params);
        let values = values.into_iter().zip(types);
        let values = values.map(|(value, ty)| match value {
            Literal::Text(text) => Value::parse(&text, *ty).ok(),
            Literal::Number(value, own) => (own == *ty).then_some(value),
        });
        values.collect()
    }
}

/// Whether these only write, so that nothing has happened if they fail, and all of them can run again. None of them reads
/// what one before it has written. `setval` and `pg_advisory_lock` count at once, also
/// if the transaction fails.
pub(super) fn can_repeat(statements: &[Sql]) -> bool {
    let sets_number = |e: &Ast| match e {
        Ast::Function(function) => {
            let name = function.name.0.last().and_then(|part| part.as_ident());
            name.is_none_or(|name| {
                let name = name.value.to_ascii_lowercase();
                ["setval", "pg_notify"].contains(&name.as_str()) || name.contains("advisory")
            })
        }
        _ => false,
    };
    let is_repeatable = |statement: &Sql| match statement {
        Sql::Insert(insert) => {
            let source = insert.source.as_ref();
            source.is_some_and(|source| matches!(&*source.body, SetExpr::Values(_)))
        }
        Sql::Update(_) => true,
        _ => false,
    };
    statements.iter().all(|statement| {
        let found = ast::visit_expressions(statement, |e| match sets_number(e) {
            true => ControlFlow::Break(()),
            false => ControlFlow::Continue(()),
        });
        is_repeatable(statement) && found.is_continue()
    })
}

impl Split {
    /// Takes the values out of a text. `None` if it has something that this doesn't know, such as comments.
    fn of(sql: &str) -> Option<Self> {
        if sql.len() > MAX_TEXT {
            return None;
        }
        let bytes = sql.as_bytes();
        let mut template = String::with_capacity(sql.len() + 16);
        let mut values = Vec::new();
        let mut types = String::from("\0");
        // What comes before this is in the template already.
        let mut copied = 0;
        let mut at = 0;
        while let Some(byte) = bytes.get(at) {
            let start = at;
            let next = bytes.get(at + 1).copied();
            let value = match byte {
                b'\'' => {
                    let (text, end) = quoted(sql, at)?;
                    at = end;
                    types.push('t');
                    Literal::Text(text)
                }
                b'0'..=b'9' => {
                    at = number_end(bytes, at)?;
                    let (value, ty) = Value::of_number(&sql[start..at]).ok()?;
                    types.push(name_of(ty));
                    Literal::Number(value, ty)
                }
                b'"' => {
                    at += 2 + bytes[at + 1..].iter().position(|b| *b == b'"')?;
                    continue;
                }
                b if is_word(*b) => {
                    let word = bytes[at..].iter().take_while(|b| is_word(**b));
                    at += word.count();
                    // Such as E'\n', or a name with a $.
                    if matches!(bytes.get(at), Some(b'\'' | b'$')) {
                        return None;
                    }
                    continue;
                }
                b'$' | b'\\' | 0 => return None,
                b'.' if next.is_some_and(|b| b.is_ascii_digit()) => return None,
                b'-' if next == Some(b'-') => return None,
                // The sign belongs to the value, so that a plan doesn't depend on it.
                b'-' if next.is_some_and(|b| b.is_ascii_digit()) && begins_value(&sql[..at]) => {
                    let end = number_end(bytes, at + 1)?;
                    if !ends_value(&sql[end..]) {
                        at += 1;
                        continue;
                    }
                    let (value, ty) = Value::of_number(&sql[at + 1..end]).ok()?;
                    at = end;
                    types.push(name_of(ty));
                    let negative = match value {
                        Value::Int(n) => Value::Int(-n),
                        Value::Numeric(n) => Value::Numeric(-n),
                        _ => return None,
                    };
                    Literal::Number(negative, ty)
                }
                b'/' if next == Some(b'*') => return None,
                _ => {
                    at += 1;
                    continue;
                }
            };
            template.push_str(&sql[copied..start]);
            values.push(value);
            template.push('$');
            template.push_str(&values.len().to_string());
            copied = at;
        }
        template.push_str(&sql[copied..]);
        let len = template.len();
        template.push_str(&types);
        Some(Self {
            template,
            len,
            values,
        })
    }
}

fn is_word(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || !b.is_ascii()
}

fn name_of(number: Type) -> char {
    match number {
        Type::Int4 => '4',
        Type::Int8 => '8',
        _ => 'n',
    }
}

/// Where a number ends that begins at `start`.
fn number_end(bytes: &[u8], start: usize) -> Option<usize> {
    let digits = |at: usize| {
        let digits = bytes[at..].iter().take_while(|b| b.is_ascii_digit());
        at + digits.count()
    };
    let mut end = digits(start);
    if bytes.get(end) == Some(&b'.') {
        end = digits(end + 1);
    }
    // Such as 1e5, 0x1 or 1..2.
    let goes_on = bytes.get(end).is_some_and(|b| is_word(*b) || *b == b'.');
    (!goes_on).then_some(end)
}

/// Whether a `-` after this text is the sign of a value, and nothing is subtracted.
fn begins_value(before: &str) -> bool {
    let before = before.trim_ascii_end();
    let is_after = |word: &str| {
        let split = before.len().checked_sub(word.len());
        let split = split.and_then(|at| before.split_at_checked(at));
        split.is_some_and(|(earlier, last)| {
            last.eq_ignore_ascii_case(word) && earlier.ends_with(|c: char| c.is_ascii_whitespace())
        })
    };
    before.ends_with(['(', ',']) || is_after("THEN") || is_after("ELSE")
}

/// Whether a value is complete before this text. In others, something can come before the sign, as in `-1::text`.
fn ends_value(after: &str) -> bool {
    let after = after.trim_ascii_start();
    let is_word = |word: &str| {
        let begin = after.get(..word.len());
        begin.is_some_and(|w| w.eq_ignore_ascii_case(word))
            && !after[word.len()..].starts_with(|c: char| c.is_alphanumeric() || "_$".contains(c))
    };
    after.starts_with([',', ')']) || is_word("WHEN") || is_word("ELSE") || is_word("END")
}

/// Reads a text in quotes that begins at `start`. Also returns where it ends.
fn quoted(sql: &str, start: usize) -> Option<(String, usize)> {
    let bytes = sql.as_bytes();
    let mut text = String::new();
    let mut from = start + 1;
    loop {
        let end = from
            + bytes[from..]
                .iter()
                .position(|b| matches!(b, b'\'' | b'\\'))?;
        if bytes[end] == b'\\' {
            return None;
        }
        text.push_str(&sql[from..end]);
        if bytes.get(end + 1) != Some(&b'\'') {
            return Some((text, end + 1));
        }
        text.push('\'');
        from = end + 2;
    }
}

/// Numbers the parameters of a statement from 1, of which there were `before` in earlier ones. Returns how many there are
/// in the places where a value can be replaced by one. `None` if it has something in these places that isn't known.
fn number_values(statement: &mut Sql, before: usize) -> Option<usize> {
    let mut places: Vec<&mut Ast> = Vec::new();
    match statement {
        Sql::Insert(insert) => {
            let source = insert.source.as_mut()?;
            let SetExpr::Values(values) = &mut *source.body else {
                return None;
            };
            let rows = values.rows.iter_mut();
            places.extend(rows.flat_map(|row| &mut row.content));
            if let Some(ast::OnInsert::OnConflict(conflict)) = &mut insert.on
                && let ast::OnConflictAction::DoUpdate(update) = &mut conflict.action
            {
                places.extend(update.assignments.iter_mut().map(|a| &mut a.value));
                places.extend(&mut update.selection);
            }
        }
        Sql::Update(update) => {
            places.extend(update.assignments.iter_mut().map(|a| &mut a.value));
            places.extend(&mut update.selection);
        }
        Sql::Delete(delete) => places.extend(&mut delete.selection),
        Sql::Query(query) => {
            let SetExpr::Select(select) = &mut *query.body else {
                return None;
            };
            places.extend(&mut select.selection);
        }
        _ => return None,
    }
    let mut count = 0;
    for place in places {
        let result = ast::visit_expressions_mut(place, |e| {
            match e {
                Ast::Value(value) => {
                    if let ast::Value::Placeholder(name) = &mut value.value {
                        count += 1;
                        // They come in the order of the text, or this isn't one of those that were put in.
                        if *name != format!("${}", before + count) {
                            return ControlFlow::Break(());
                        }
                        *name = format!("${count}");
                    }
                }
                e if is_known(e) => {}
                _ => return ControlFlow::Break(()),
            }
            ControlFlow::Continue(())
        });
        if result.is_break() {
            return None;
        }
    }
    Some(count)
}

/// Whether a value in this expression can be a parameter.
fn is_known(e: &Ast) -> bool {
    match e {
        Ast::Identifier(_)
        | Ast::CompoundIdentifier(_)
        | Ast::BinaryOp { .. }
        | Ast::UnaryOp { .. }
        | Ast::Nested(_)
        | Ast::In {
            target: ast::InTarget::List(_),
            ..
        }
        | Ast::Between { .. }
        | Ast::IsNull(_)
        | Ast::IsNotNull(_)
        | Ast::Case { .. } => true,
        // Other types can have numbers in parentheses, or names as values.
        Ast::Cast {
            kind: ast::CastKind::Cast | ast::CastKind::DoubleColon,
            data_type,
            format: None,
            ..
        } => matches!(
            data_type,
            ast::DataType::Uuid
                | ast::DataType::Text
                | ast::DataType::Date
                | ast::DataType::Int(None)
                | ast::DataType::Integer(None)
                | ast::DataType::BigInt(None)
                | ast::DataType::Numeric(ast::ExactNumberInfo::None)
        ),
        // Those that ledgers use.
        Ast::Function(function) => {
            let name = function.name.to_string();
            let ast::FunctionArguments::List(list) = &function.args else {
                return false;
            };
            let names = ["now", "uuidv7", "uuidv7_beside", "gen_random_uuid"];
            names.iter().any(|known| name.eq_ignore_ascii_case(known)) && list.clauses.is_empty()
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(sql: &str) -> Option<(String, String, Vec<String>)> {
        let split = Split::of(sql)?;
        let (template, types) = split.template.split_at(split.len);
        let values = split.values.iter().map(|value| match value {
            Literal::Text(text) => text.clone(),
            Literal::Number(value, _) => value.to_string(),
        });
        Some((template.into(), types[1..].into(), values.collect()))
    }

    #[test]
    fn values_are_taken_out_of_a_text() {
        for (sql, template, types, values) in [
            ("a", "a", "", &[][..]),
            ("a1 = 1", "a1 = $1", "4", &["1"]),
            (
                "x='it''s',-5,3000000000,1.50",
                "x=$1,$2,$3,$4",
                "t48n",
                &["it's", "-5", "3000000000", "1.50"],
            ),
            (
                "(-5, - 6,-7 , -8 + 1)",
                "($1, - $2,$3 , -$4 + $5)",
                "44444",
                &["-5", "6", "-7", "8", "1"],
            ),
            (
                "(-1::text, a-1, -2147483648)",
                "(-$1::text, a-$2, $3)",
                "448",
                &["1", "1", "-2147483648"],
            ),
            (
                "CASE WHEN a THEN -1 WHEN b THEN -1.50 else  -2 END",
                "CASE WHEN a THEN $1 WHEN b THEN $2 else  $3 END",
                "4n4",
                &["-1", "-1.50", "-2"],
            ),
            ("athen -1, x", "athen -$1, x", "4", &["1"]),
            ("\"1 'a\" + 2", "\"1 'a\" + $1", "4", &["2"]),
            ("'é' é1 '''' ''", "$1 é1 $2 $3", "ttt", &["é", "'", ""]),
            ("99999999999999999999", "$1", "n", &["99999999999999999999"]),
        ] {
            let (t, y, v) = split(sql).unwrap();
            assert_eq!((&*t, &*y), (template, types), "{sql}");
            assert_eq!(v, values, "{sql}");
        }
    }

    #[test]
    fn unusual_texts_are_left_alone() {
        for sql in [
            "a = $1",
            "E'a'",
            "x'1f'",
            "'a\\'",
            "'a",
            "\"a",
            "1 -- 2",
            "1 /* 2 */",
            "1e5",
            "0x1f",
            "1_000",
            ".5",
            "1..2",
            "$$a$$",
            "a$1",
            "\0",
        ] {
            assert!(split(sql).is_none(), "{sql}");
        }
        assert!(split(&"a ".repeat(MAX_TEXT)).is_none());
    }

    /// Whether all values of a text can be parameters.
    fn can_replace(sql: &str) -> bool {
        let split = Split::of(sql).unwrap();
        let statements = super::super::plan::parse(&split.template[..split.len]);
        let Ok(statements) = statements else {
            return false;
        };
        let mut count = 0;
        for mut statement in statements {
            match number_values(&mut statement, count) {
                Some(more) => count += more,
                None => return false,
            }
        }
        count == split.values.len()
    }

    #[test]
    fn only_values_that_can_be_parameters_are_replaced() {
        for sql in [
            "INSERT INTO t VALUES (1, 'a', -2), (3, NULL, now())",
            "UPDATE t SET a = a + 1 WHERE id = 'x' AND b IN (1, 2); INSERT INTO t VALUES (1)",
            "UPDATE t SET a = CASE id WHEN 1 THEN 2 ELSE 3 END WHERE b BETWEEN 1 AND 2",
            "DELETE FROM t WHERE a = 1 OR b IS NULL",
            "SELECT a, b FROM t WHERE a = 1 ORDER BY b",
            "SELECT a FROM t WHERE a = '1'::int AND b = CAST('x' AS uuid)",
            "INSERT INTO t VALUES (uuidv7_beside('x'), 1)",
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET a = excluded.a + 1 WHERE t.a > 5",
        ] {
            assert!(can_replace(sql), "{sql}");
        }
        for sql in [
            "SELECT a, b FROM t WHERE a = 1 ORDER BY 2",
            "SELECT a FROM t LIMIT 1",
            "SELECT 1",
            "SELECT count(*) FROM t GROUP BY 1",
            "SELECT a FROM t WHERE a = 1 UNION SELECT 2",
            "SELECT a FROM t WHERE a IN (SELECT b FROM u ORDER BY 1)",
            "SELECT a FROM t WHERE a = '1'::varchar(5)",
            "SELECT a FROM t WHERE a = 't'::regclass",
            "SELECT a FROM t WHERE d > date '2020-01-01'",
            "INSERT INTO t SELECT 1",
            "INSERT INTO t VALUES (1) RETURNING 2",
            "UPDATE t SET a = 1 WHERE a = round(1.5, 1)",
            "CREATE TABLE t (a varchar(5) DEFAULT 'x')",
            "SET x = 1",
            "BEGIN; UPDATE t SET a = 1",
        ] {
            assert!(!can_replace(sql), "{sql}");
        }
    }

    #[test]
    fn only_scripts_that_just_write_can_run_again() {
        let check = |sql| can_repeat(&super::super::plan::parse(sql).unwrap());
        assert!(check("UPDATE t SET a = 1; INSERT INTO t VALUES (1)"));
        for sql in [
            "UPDATE t SET a = 1; SELECT 1",
            "UPDATE t SET a = 1; COMMIT",
            "CREATE TABLE t (a int); UPDATE t SET a = 1",
            "INSERT INTO t SELECT 1",
            "DELETE FROM t",
            "INSERT INTO t VALUES (1 + pg_catalog.setval('s', 5)); UPDATE t SET a = 1",
        ] {
            assert!(!check(sql), "{sql}");
        }
    }
}
