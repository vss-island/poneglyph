//! `DECLARE`, `FETCH`, `MOVE` and `CLOSE`. The session has the cursors.

use sqlparser::ast::{Declare, Ident, ObjectNamePart, Statement as Sql};
use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::{Span, Token, TokenWithSpan};

use super::{OutputColumn, Plan, plan};
use crate::sql::bind::name_of;
use crate::sql::catalog::Catalog;
use crate::sql::error::{SqlError, code};
use crate::sql::value::Type;

/// `DECLARE … CURSOR FOR` a query.
#[derive(Debug)]
pub(crate) struct Declaration {
    pub name: String,
    /// The query, which returns rows.
    pub query: Plan,
    /// `WITH HOLD`: it stays when the transaction has ended.
    pub is_held: bool,
    /// `NO SCROLL`: it only goes forward.
    pub is_one_way: bool,
}

/// `FETCH` or `MOVE`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FetchPlan {
    pub name: String,
    pub direction: Direction,
    /// Those of the cursor. `None` for `MOVE`, which returns no rows.
    pub columns: Option<Vec<OutputColumn>>,
}

/// Where a cursor goes. A number below 0 goes the other way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
    /// This many rows, one after another. `i64::MAX` is `ALL`.
    Forward(i64),
    Backward(i64),
    /// To a single row, counted from 1, or from the end with a number below 0.
    Absolute(i64),
    Relative(i64),
}

pub(super) fn plan_declare(
    declared: &[Declare],
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    let [
        Declare {
            names,
            data_type: None,
            assignment: None,
            declare_type: Some(sqlparser::ast::DeclareType::Cursor),
            binary,
            // It never sees what is changed later.
            sensitive: _,
            scroll,
            hold,
            for_query: Some(query),
        },
    ] = declared
    else {
        return Err(SqlError::unsupported("this DECLARE"));
    };
    let [name] = &names[..] else {
        return Err(SqlError::unsupported("this DECLARE"));
    };
    if *binary == Some(true) {
        let error = SqlError::unsupported("a BINARY cursor");
        return Err(error.hint("Drivers can ask for binary values with each FETCH."));
    }
    let query = plan(&Sql::Query(query.clone()), catalog, params)?;
    let is_held = *hold == Some(true);
    match &query {
        Plan::Select(_) => {}
        Plan::SelectForUpdate(_) if !is_held => {}
        Plan::SelectForUpdate(_) => {
            let message = "DECLARE CURSOR WITH HOLD ... FOR UPDATE is not supported";
            let hint = "Holdable cursors must be READ ONLY.";
            return Err(SqlError::new(code::UNSUPPORTED, message).hint(hint));
        }
        _ => {
            let message = "DECLARE CURSOR must not contain data-modifying statements in WITH";
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
    }
    Ok(Plan::Declare(
        Declaration {
            name: name_of(name),
            query,
            is_held,
            is_one_way: *scroll == Some(false),
        }
        .into(),
    ))
}

/// What [`with_cursors`] has made of a `FETCH` or `MOVE`: the name of the cursor, the direction, and whether it returns rows.
/// `None` if it is another statement.
pub(crate) fn read_fetch(statement: &Sql) -> Option<Result<(String, Direction, bool), SqlError>> {
    let Sql::Fetch { name, into, .. } = statement else {
        return None;
    };
    let read = || {
        let [ObjectNamePart::Identifier(Ident { value, .. })] = &into.as_ref()?.0[..] else {
            return None;
        };
        let [command, kind, number] = value.split(' ').collect::<Vec<_>>()[..] else {
            return None;
        };
        let number = number.parse().ok()?;
        let direction = match kind {
            "forward" => Direction::Forward(number),
            "backward" => Direction::Backward(number),
            "absolute" => Direction::Absolute(number),
            "relative" => Direction::Relative(number),
            _ => return None,
        };
        Some((name_of(name), direction, command == "fetch"))
    };
    Some(read().ok_or_else(|| SqlError::new(code::SYNTAX, "syntax error in FETCH or MOVE")))
}

/// Writes `FETCH` and `MOVE` in one way that the parser knows, because it doesn't know all of them. The direction is behind
/// `INTO`, as a name that nobody else would write.
pub(super) fn with_cursors(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is_command = |token: &Token| {
        matches!(token, Token::Word(w) if w.quote_style.is_none()
            && (w.keyword == Keyword::FETCH || w.value.eq_ignore_ascii_case("move")))
    };
    if !tokens.iter().any(|t| is_command(&t.token)) {
        return tokens;
    }
    let mut start = 0;
    while start < tokens.len() {
        let length = tokens[start..]
            .iter()
            .position(|t| matches!(t.token, Token::SemiColon | Token::EOF));
        let end = length.map_or(tokens.len(), |length| start + length);
        let words = tokens[start..end].iter().map(|t| &t.token);
        let words: Vec<_> = words
            .filter(|t| !matches!(t, Token::Whitespace(_)))
            .collect();
        let mut next = end + 1;
        if words.first().is_some_and(|first| is_command(first))
            && let Some(new) = one_way(&words)
        {
            next = start + new.len() + 1;
            let new = new.map(|token| TokenWithSpan::new(token, Span::empty()));
            tokens.splice(start..end, new);
        }
        start = next;
    }
    tokens
}

/// The tokens of a `FETCH` or `MOVE` as [`read_fetch`] wants them. `None` if it is wrong, which the parser then says.
fn one_way(words: &[&Token]) -> Option<[Token; 6]> {
    let keyword = |token: Option<&&Token>| match token {
        Some(Token::Word(w)) if w.quote_style.is_none() => w.keyword,
        _ => Keyword::NoKeyword,
    };
    // The last one is always the name, even if it is also a keyword.
    let (name, words) = words.split_last()?;
    let (command, mut rest) = words.split_first()?;
    let Token::Word(_) = name else {
        return None;
    };
    if matches!(keyword(rest.last()), Keyword::FROM | Keyword::IN) {
        rest = &rest[..rest.len() - 1];
    }
    let number = |rest: &[&Token]| match rest {
        [Token::Number(n, _)] => n.parse::<i64>().ok(),
        [Token::Plus, Token::Number(n, _)] => n.parse::<i64>().ok(),
        [Token::Minus, Token::Number(n, _)] => n.parse::<i64>().ok().map(|n| -n),
        _ => None,
    };
    let counted = |rest: &[&Token]| match rest {
        [] => Some(1),
        [_] if keyword(rest.first()) == Keyword::ALL => Some(i64::MAX),
        rest => number(rest),
    };
    let (kind, number) = match (keyword(rest.first()), rest.len()) {
        (Keyword::NEXT, 1) => ("forward", 1),
        (Keyword::PRIOR, 1) => ("backward", 1),
        (Keyword::FIRST, 1) => ("absolute", 1),
        (Keyword::LAST, 1) => ("absolute", -1),
        (Keyword::ABSOLUTE, _) => ("absolute", number(&rest[1..])?),
        (Keyword::RELATIVE, _) => ("relative", number(&rest[1..])?),
        (Keyword::FORWARD, _) => ("forward", counted(&rest[1..])?),
        (Keyword::BACKWARD, _) => ("backward", counted(&rest[1..])?),
        _ => ("forward", counted(rest)?),
    };
    let command = match keyword(Some(command)) {
        Keyword::FETCH => "fetch",
        _ => "move",
    };
    let direction = format!("{command} {kind} {number}");
    Some([
        Token::make_keyword("FETCH"),
        Token::make_keyword("ALL"),
        Token::make_keyword("FROM"),
        (*name).clone(),
        Token::make_keyword("INTO"),
        Token::make_word(&direction, Some('"')),
    ])
}
