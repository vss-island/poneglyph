//! `MERGE`, which is planned as an UPDATE, DELETE or INSERT for each of its clauses. All of them read the rows from before
//! the statement, see [`WithChanges`](super::WithChanges).

use sqlparser::ast::{
    self, Expr as Ast, Ident, MergeAction, MergeClauseKind, MergeInsertKind, MergeUpdateKind,
    ObjectName, SetExpr, Statement as Sql, TableFactor,
};

use super::parse::parse;
use super::query::{Untyped, plan_query};
use super::with::plan_with;
use super::with_changes::plan_with_changes;
use super::write::{is_default, named_columns};
use super::{Plan, Select, Tables, blank_query, unsupported_clause};
use crate::sql::bind::{name_of, split_name};
use crate::sql::catalog::{Catalog, Relation};
use crate::sql::error::{SqlError, code};
use crate::sql::needs::{self, Need};
use crate::sql::rights::Rights;
use crate::sql::value::Type;

/// The name of the query in `WITH` that has the rows of the source. No text can have such a character.
const SOURCE: &str = "\0merge source";

/// Each is a query, and has the conditions of those before it within each other, which takes stack space. A statement can't have
/// more queries than this either.
const MAX_CLAUSES: usize = 100;

pub(super) fn plan_merge(
    merge: &ast::Merge,
    with: Option<&ast::With>,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    let ast::Merge {
        merge_token: _,
        optimizer_hints,
        into: _,
        table: target,
        source,
        on,
        clauses,
        output,
    } = merge;
    if !optimizer_hints.is_empty() {
        return Err(unsupported_clause(merge));
    }
    if output.is_some() {
        return Err(SqlError::unsupported("RETURNING of MERGE"));
    }
    if clauses.is_empty() {
        let message = "MERGE needs at least one WHEN clause";
        return Err(SqlError::new(code::SYNTAX, message));
    }
    if clauses.len() > MAX_CLAUSES {
        let message = format!("MERGE has more than {MAX_CLAUSES} WHEN clauses");
        return Err(SqlError::new(code::TOO_COMPLEX, message));
    }
    let (TableFactor::Table { name: table, .. }, Some(shown)) = (target, name_in_from(target))
    else {
        return Err(unsupported_clause(merge));
    };
    let unnamed = Ident::with_quote('"', "\0unnamed");
    let name = match (name_in_from(source), source) {
        (Some(name), _) => name,
        // Its columns have no name in front then.
        (None, TableFactor::Derived { .. }) => &unnamed,
        (None, _) => {
            return Err(SqlError::unsupported("a source of MERGE without an alias"));
        }
    };
    if name_of(shown) == name_of(name) {
        let message = format!("name \"{name}\" specified more than once");
        return Err(SqlError::new(code::DUPLICATE_ALIAS, message)
            .hint("The name is used both as MERGE target table and data source."));
    }
    let mut names = with.iter().flat_map(|with| &with.cte_tables);
    if let Ok((None, table)) = split_name(table)
        && names.any(|cte| name_of(&cte.alias.name) == table)
    {
        // The conditions would read that query instead of the table.
        let what = format!("MERGE INTO {table} after a WITH that gives a query the same name");
        return Err(SqlError::unsupported(what));
    }
    let builder = Builder {
        table,
        target,
        source: reader(name),
        on,
        catalog,
    };

    let mut query = blank_query(&format!(
        "WITH \"{SOURCE}\" AS MATERIALIZED (SELECT * FROM t) SELECT 1 WHERE false"
    ));
    let Some(added) = &mut query.with else {
        unreachable!("it has one");
    };
    select_of(&mut added.cte_tables[0].query).from[0].relation = source.clone();
    let one = added.cte_tables[0].clone();
    if let Some(with) = with {
        added.recursive = with.recursive;
        added
            .cte_tables
            .splice(0..0, with.cte_tables.iter().cloned());
    }

    // What is wrong with the condition has to be found also if no clause needs all of it.
    let mut whole = blank_query("SELECT 1 FROM t, t");
    let select = select_of(&mut whole);
    select.from[0].relation = target.clone();
    select.from[1].relation = builder.source.clone();
    select.selection = Some((**on).clone());
    let tables = Tables::new(catalog);
    // As if all of them were read, so that what they compute only once doesn't count as random below.
    let (tables, _) = plan_with(added, |_| 1, &tables, params, &mut Vec::new())?;
    // Each clause evaluates the conditions again that it needs, so those of several must stay the same.
    let check = |mut select: Select, is_shared: bool| match is_shared && select.is_random() {
        true => {
            let what = "a condition of MERGE that several clauses need and that changes every time";
            Err(SqlError::unsupported(what)
                .hint("Compute such a value in the query after USING instead."))
        }
        false => Ok(()),
    };
    let mut plan_check = |query: &ast::Query| {
        let untyped = Untyped::Gets(&[]);
        plan_query(query, &tables, params, &mut Vec::new(), untyped)
    };
    check(plan_check(&whole)?, clauses.len() > 1)?;

    // The rows are for the first clause whose condition they meet. By its kind: none of its conditions so far, or `None`
    // if one had none.
    let mut left: [Option<Option<Ast>>; 3] = [const { Some(None) }; 3];
    let mut actions = Vec::new();
    let kind_of = |clause: &ast::MergeClause| match clause.clause_kind {
        MergeClauseKind::Matched => 0,
        MergeClauseKind::NotMatchedBySource => 1,
        MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget => 2,
    };
    for (index, clause) in clauses.iter().enumerate() {
        let kind = kind_of(clause);
        let Some(before) = left[kind].clone() else {
            let message = "unreachable WHEN clause specified after unconditional WHEN clause";
            return Err(SqlError::new(code::SYNTAX, message));
        };
        // `DO NOTHING` only has to be right.
        if let Some(predicate) = &clause.predicate {
            let mut seen = whole.clone();
            let select = select_of(&mut seen);
            match kind {
                0 => {}
                1 => drop(select.from.remove(1)),
                _ => drop(select.from.remove(0)),
            }
            select.selection = Some(predicate.clone());
            let is_shared = clauses[index + 1..].iter().any(|c| kind_of(c) == kind);
            check(plan_check(&seen)?, is_shared)?;
        }
        let condition = and(before.clone(), clause.predicate.clone());
        left[kind] = clause.predicate.as_ref().map(|predicate| {
            let not = Ast::IsNotTrue(nested(predicate.clone()).into());
            and(before, Some(not))
        });
        if let Some(action) = builder.action(clause, condition)? {
            actions.push((kind, action));
        }
    }
    // In Postgres too, what is inserted can't be in the way of what is changed before.
    actions.sort_by_key(|(kind, _)| *kind);
    let last = actions.pop();
    for (index, (_, action)) in actions.into_iter().enumerate() {
        let mut part = one.clone();
        part.alias.name = Ident::with_quote('"', format!("\0merge part {}", index + 1));
        *part.query = action;
        if let Some(with) = &mut query.with {
            with.cte_tables.push(part);
        }
    }
    if let Some((_, last)) = last {
        query.body = last.body;
    }
    plan_with_changes(&query, catalog, params, true)
}

struct Builder<'a> {
    /// The name of the table that it changes.
    table: &'a ObjectName,
    /// The same with its alias.
    target: &'a TableFactor,
    source: TableFactor,
    on: &'a Ast,
    catalog: &'a Catalog,
}

impl Builder<'_> {
    /// What a clause does with the rows that meet the condition. `None` for `DO NOTHING`.
    fn action(
        &self,
        clause: &ast::MergeClause,
        condition: Option<Ast>,
    ) -> Result<Option<ast::Query>, SqlError> {
        let is_joined = clause.clause_kind == MergeClauseKind::Matched;
        let filter = match is_joined {
            true => and(Some(nested(self.on.clone())), condition),
            false => {
                let other = match &clause.action {
                    MergeAction::Insert(_) => self.target,
                    _ => &self.source,
                };
                let mut others = blank_query("SELECT 1 FROM t");
                let select = select_of(&mut others);
                select.from[0].relation = other.clone();
                select.selection = Some(self.on.clone());
                let is_alone = Ast::Exists {
                    subquery: others.into(),
                    negated: true,
                };
                and(Some(is_alone), condition)
            }
        };
        let mut query = blank_query("SELECT 1 FROM t");
        let from = {
            let mut from = select_of(&mut query).from[0].clone();
            from.relation = self.source.clone();
            from
        };
        let body = match &clause.action {
            MergeAction::DoNothing { .. } => return Ok(None),
            MergeAction::Update(ast::MergeUpdateExpr {
                update_token: _,
                kind: MergeUpdateKind::Set(assignments),
                update_predicate: None,
                delete_predicate: None,
            }) => {
                let Sql::Update(mut update) = statement("UPDATE t SET a = 1") else {
                    unreachable!("it is one");
                };
                update.table.relation = self.target.clone();
                update.assignments.clone_from(assignments);
                update.from = is_joined.then(|| ast::UpdateTableFromKind::AfterSet(vec![from]));
                update.selection = filter;
                SetExpr::Update(Sql::Update(update))
            }
            MergeAction::Delete { .. } => {
                let Sql::Delete(mut delete) = statement("DELETE FROM t") else {
                    unreachable!("it is one");
                };
                if let ast::FromTable::WithFromKeyword(tables) = &mut delete.from {
                    tables[0].relation = self.target.clone();
                }
                delete.using = is_joined.then(|| vec![from]);
                delete.selection = filter;
                SetExpr::Delete(Sql::Delete(delete))
            }
            MergeAction::Insert(ast::MergeInsertExpr {
                insert_token: _,
                columns,
                kind_token: _,
                kind: MergeInsertKind::Values(values),
                insert_predicate: None,
            }) => {
                let [row] = &values.rows[..] else {
                    let message = "MERGE inserts one row for each of the source";
                    return Err(SqlError::new(code::SYNTAX, message));
                };
                let (columns, row) = self.without_defaults(columns, &row.content)?;
                let Sql::Insert(mut insert) = statement("INSERT INTO t SELECT 1") else {
                    unreachable!("it is one");
                };
                insert.table = ast::TableObject::TableName(self.table.clone());
                insert.columns = columns;
                let select = select_of(&mut query);
                select.from = vec![from];
                select.projection = row.into_iter().map(ast::SelectItem::UnnamedExpr).collect();
                select.selection = filter;
                insert.source = Some(Box::new(query.clone()));
                SetExpr::Insert(Sql::Insert(insert))
            }
            MergeAction::Update(_) | MergeAction::Insert(_) => {
                return Err(unsupported_clause(clause));
            }
        };
        query.body = body.into();
        Ok(Some(query))
    }

    /// The columns and their values without those that say `DEFAULT`, which a query can't.
    fn without_defaults(
        &self,
        columns: &[ObjectName],
        row: &[Ast],
    ) -> Result<(Vec<ObjectName>, Vec<Ast>), SqlError> {
        if !row.iter().any(is_default) {
            return Ok((columns.to_vec(), row.to_vec()));
        }
        let mut columns = columns.to_vec();
        let (schema, name) = split_name(self.table)?;
        if let Relation::Table(table) = self.catalog.find(schema.as_deref(), &name)? {
            // Those with `DEFAULT` aren't in the INSERT, but they have to be there and need the right to insert them.
            let named = named_columns(&table, &name, &columns)?;
            if !named.is_empty() {
                needs::note(Need {
                    columns: named,
                    ..Need::of(&table.name, Rights::INSERT)
                });
            }
            if columns.is_empty() {
                let quoted = |name: &str| Ident::with_quote('"', name);
                let all = table.visible_columns();
                columns = all.map(|(_, column)| quoted(&column.name).into()).collect();
                columns.truncate(row.len());
            }
        }
        if columns.len() != row.len() {
            let more = match columns.len() < row.len() {
                true => "expressions than target columns",
                false => "target columns than expressions",
            };
            return Err(SqlError::new(
                code::SYNTAX,
                format!("INSERT has more {more}"),
            ));
        }
        let given = columns.into_iter().zip(row.iter().cloned());
        let (columns, row): (Vec<_>, Vec<_>) =
            given.filter(|(_, value)| !is_default(value)).unzip();
        if columns.is_empty() {
            return Err(SqlError::unsupported(
                "MERGE with nothing but DEFAULT in VALUES",
            ));
        }
        Ok((columns, row))
    }
}

/// What the rest of a statement calls a table or a query in `FROM`.
fn name_in_from(factor: &TableFactor) -> Option<&Ident> {
    let (alias, name) = match factor {
        TableFactor::Table { alias, name, .. } => (alias, name.0.last()),
        TableFactor::Derived { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::UNNEST { alias, .. }
        | TableFactor::NestedJoin { alias, .. } => (alias, None),
        _ => return None,
    };
    match alias {
        Some(alias) => Some(&alias.name),
        None => name.and_then(|name| name.as_ident()),
    }
}

/// The rows of the source under its name.
fn reader(name: &Ident) -> TableFactor {
    let mut query = blank_query(&format!("SELECT 1 FROM \"{SOURCE}\" AS s"));
    let mut relation = select_of(&mut query).from[0].relation.clone();
    if let TableFactor::Table {
        alias: Some(alias), ..
    } = &mut relation
    {
        alias.name = name.clone();
    }
    relation
}

fn select_of(query: &mut ast::Query) -> &mut ast::Select {
    match &mut *query.body {
        SetExpr::Select(select) => select,
        other => unreachable!("{other} is no SELECT"),
    }
}

fn statement(sql: &str) -> Sql {
    match parse(sql).map(|mut all| all.pop()) {
        Ok(Some(statement)) => statement,
        other => unreachable!("{other:?}"),
    }
}

fn nested(e: Ast) -> Ast {
    Ast::Nested(e.into())
}

fn and(a: Option<Ast>, b: Option<Ast>) -> Option<Ast> {
    match (a, b) {
        (Some(a), Some(b)) => Some(Ast::BinaryOp {
            left: nested(a).into(),
            op: ast::BinaryOperator::And,
            right: nested(b).into(),
        }),
        (a, b) => a.or(b),
    }
}
