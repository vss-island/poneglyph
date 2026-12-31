//! Reads SQL text: splits it into statements, and finds `BACKUP TO`, `SET CONSTRAINTS`, `ALTER SEQUENCE` and
//! `CREATE USER`, which the parser doesn't know.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::path::PathBuf;

use sqlparser::ast::{
    self, BinaryOperator, Expr as Ast, SetExpr, Statement as Sql, UnaryOperator, VisitMut,
    VisitorMut, visit_expressions_mut,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Span, Token, TokenWithSpan, Tokenizer, Word};

use super::Plan;
use super::like::with_likes;
use super::{with_cursors, with_table_queries};
use crate::sql::error::{SqlError, code};

/// The text without the spaces and comments at the beginning. This runs for every statement, so it
/// doesn't split all of it into tokens.
pub(super) fn after_comments(sql: &str) -> &str {
    let mut rest = sql.trim_start();
    loop {
        if let Some(comment) = rest.strip_prefix("--") {
            rest = comment.split_once('\n').map_or("", |(_, next)| next);
        } else if rest.starts_with("/*") {
            // They can be nested.
            let mut depth = 0;
            loop {
                if let Some(inner) = rest.strip_prefix("/*") {
                    (depth, rest) = (depth + 1, inner);
                } else if let Some(outer) = rest.strip_prefix("*/") {
                    (depth, rest) = (depth - 1, outer);
                } else {
                    let mut chars = rest.chars();
                    if chars.next().is_none() {
                        return rest;
                    }
                    rest = chars.as_str();
                }
                if depth == 0 {
                    break;
                }
            }
        } else {
            return rest;
        }
        rest = rest.trim_start();
    }
}

/// Reads `BACKUP TO '<folder>'`, which only Poneglyph has. `None` if the text is anything else.
pub(crate) fn backup(sql: &str) -> Option<Result<Plan, SqlError>> {
    let is_backup = after_comments(sql).get(..6)?.eq_ignore_ascii_case("backup");
    if !is_backup {
        return None;
    }
    // If the parser of all other statements can't read it, that has the better message.
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize().ok()?;
    let mut tokens: Vec<_> = tokens
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    while tokens.last() == Some(&Token::SemiColon) {
        tokens.pop();
    }
    let is_word = |token: &Token, word: &str| matches!(token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word));
    Some(match &tokens[..] {
        [first, to, Token::SingleQuotedString(folder)]
            if is_word(first, "backup") && is_word(to, "to") =>
        {
            match PathBuf::from(folder) {
                folder if folder.is_absolute() => Ok(Plan::Backup(folder)),
                _ => Err(SqlError::new(
                    code::INVALID_PARAMETER,
                    "the folder for a backup must be an absolute path, such as '/backups/ledger'",
                )),
            }
        }
        _ => Err(SqlError::new(
            code::SYNTAX,
            "a backup is made with BACKUP TO '/a/folder', without other statements",
        )),
    })
}

/// Parses SQL text into statements.
pub(crate) fn parse(sql: &str) -> Result<Vec<Sql>, SqlError> {
    let mut statements = parse_with(sql, |parser| parser.parse_statements())?;
    statements.iter_mut().for_each(select_into);
    Ok(statements)
}

/// Makes a `CREATE TABLE … AS` of a `SELECT … INTO`.
fn select_into(statement: &mut Sql) {
    let Sql::Query(query) = statement else {
        return;
    };
    let mut body = &mut *query.body;
    while let SetExpr::SetOperation { left, .. } = body {
        body = left;
    }
    let SetExpr::Select(select) = body else {
        return;
    };
    let name = match select.into.as_ref().map(|into| &into.targets[..]) {
        Some([Ast::Identifier(name)]) => vec![name.clone()],
        Some([Ast::CompoundIdentifier(names)]) => names.clone(),
        _ => return,
    };
    let into = select.into.take().expect("it was just there");
    let kind = match () {
        () if into.temporary => "TEMPORARY",
        () if into.unlogged => "UNLOGGED",
        () => "",
    };
    // This has no `INTO`, so it doesn't come back here.
    let blank = parse(&format!("CREATE {kind} TABLE t AS SELECT 1"));
    let blank = blank.expect("this is a statement").pop();
    let Some(Sql::CreateTable(mut create)) = blank else {
        unreachable!("it makes a table");
    };
    create.name = name.into();
    create.query = Some(query.clone());
    *statement = Sql::CreateTable(create);
}

/// Parses an expression that is stored by itself.
pub(in crate::sql) fn parse_expression(sql: &str) -> Result<Ast, SqlError> {
    parse_with(sql, |parser| {
        let expression = parser.parse_expr()?;
        parser.expect_token(&Token::EOF)?;
        Ok(expression)
    })
}

/// How many parts of a statement are within each other at most, and how many queries it has.
pub(super) fn size_of(sql: &str) -> Result<(usize, usize), SqlError> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize();
    let tokens = tokens.map_err(|e| SqlError::new(code::SYNTAX, e.to_string()))?;
    check_depth(tokens.iter())
}

/// How deep the parser goes. An expression in parentheses is one level, and a query in one is about two. Each takes
/// stack space, here and for whatever reads the result. The most that was measured for any kind of nesting is about a
/// fifth of [`STACK_SIZE`].
///
/// [`STACK_SIZE`]: crate::actor::STACK_SIZE
const MAX_NESTED: usize = 300;

fn parse_with<T: VisitMut>(
    sql: &str,
    read: impl FnOnce(&mut Parser) -> Result<T, ParserError>,
) -> Result<T, SqlError> {
    let syntax = |message: String| SqlError::new(code::SYNTAX, message);
    let dialect = PostgreSqlDialect {};
    let tokens = tokens_of(sql)?;
    check_depth(tokens.iter().map(|t| &t.token))?;
    let tokens = with_operators(with_signs(with_cursors(tokens)));
    let tokens = with_targets(with_conflicts(tokens));
    let tokens = with_likes(with_patterns(with_whole_tables(with_locks(tokens))));
    let has_power = tokens.iter().any(|t| t.token == Token::Caret);
    let has_complement = tokens.iter().any(|t| t.token == Token::Tilde);
    let is_fetch =
        |t: &TokenWithSpan| matches!(&t.token, Token::Word(w) if w.keyword == Keyword::FETCH);
    let has_fetch = tokens.iter().any(is_fetch);
    let has_pattern = tokens.iter().any(|t| is_pattern_operator(&t.token));
    let tokens = with_views(with_sequences(with_comments(with_constraints(tokens))));
    let tokens = with_items(with_users(with_copies(with_vacuums(with_modes(
        with_explained(tokens),
    )))));
    let tokens = with_sets(with_table_queries(tokens));
    let mut parser = Parser::new(&dialect)
        .with_recursion_limit(MAX_NESTED)
        .with_tokens_with_locations(tokens);
    let mut found = read(&mut parser).map_err(|e| match e {
        ParserError::RecursionLimitExceeded => {
            SqlError::new(code::TOO_COMPLEX, "the statement is nested too deeply")
        }
        e => syntax(e.to_string().replacen("sql parser error: ", "", 1)),
    })?;
    if has_complement {
        // This goes from the inner ones to the outer ones.
        let _ = visit_expressions_mut(&mut found, |e| {
            put_sum_into_complement(e);
            ControlFlow::<()>::Continue(())
        });
    }
    if has_fetch {
        let _ = found.visit(&mut Fetches);
    }
    if has_pattern {
        let _ = visit_expressions_mut(&mut found, |e| {
            put_pattern_into_comparison(e);
            ControlFlow::<()>::Continue(())
        });
    }
    if has_power {
        let _ = visit_expressions_mut(&mut found, |e| {
            put_sign_into_power(e);
            ControlFlow::<()>::Continue(())
        });
    }
    Ok(found)
}

/// Makes a `LIMIT 5` of each `FETCH FIRST 5 ROWS ONLY`.
struct Fetches;

impl VisitorMut for Fetches {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<()> {
        let Some(fetch) = &query.fetch else {
            return ControlFlow::Continue(());
        };
        let (offset, is_alone) = match query.limit_clause.take() {
            None => (None, true),
            Some(ast::LimitClause::LimitOffset {
                limit: None,
                offset,
                limit_by,
            }) if limit_by.is_empty() => (offset, true),
            other => {
                query.limit_clause = other;
                (None, false)
            }
        };
        if !is_alone || fetch.with_ties || fetch.percent {
            return ControlFlow::Continue(());
        }
        let one = || Ast::Value(ast::Value::Number("1".into(), false).into());
        query.limit_clause = Some(ast::LimitClause::LimitOffset {
            limit: Some(fetch.quantity.clone().unwrap_or_else(one)),
            offset,
            limit_by: Vec::new(),
        });
        query.fetch = None;
        ControlFlow::Continue(())
    }
}

/// How many `COPY` can be in one text. Each means to read the rest of it again.
const MAX_COPIES: usize = 100;

/// Splits a text into tokens. The tokenizer takes what follows `COPY … FROM STDIN;` for the rows, as in a file for
/// psql. But here these come in messages of their own, and more statements can follow.
fn tokens_of(sql: &str) -> Result<Vec<TokenWithSpan>, SqlError> {
    let mut tokens: Vec<TokenWithSpan> = Vec::new();
    let mut rest = Some(sql.to_string());
    let mut count = 0;
    while let Some(sql) = rest.take() {
        let read = Tokenizer::new(&PostgreSqlDialect {}, &sql).tokenize_with_location();
        let read = read.map_err(|e| SqlError::new(code::SYNTAX, e.to_string()))?;
        for token in read {
            let Token::CopyData { data, terminated } = token.token else {
                tokens.push(token);
                continue;
            };
            count += 1;
            if terminated {
                let message = "syntax error at or near \"\\.\"";
                return Err(SqlError::new(code::SYNTAX, message)
                    .hint("The rows of COPY … FROM STDIN can't be in the same text."));
            }
            if count > MAX_COPIES {
                let message = format!("a script can have at most {MAX_COPIES} COPY … FROM STDIN");
                return Err(SqlError::new(code::TOO_COMPLEX, message));
            }
            // It goes to the end of the text.
            rest = Some(data);
        }
    }
    Ok(tokens)
}

/// Reads `>=-1` as `>= -1`. Like in Postgres, an operator only ends with a sign if it has one of some characters.
fn with_signs(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let split = |token: &Token| {
        let Token::CustomBinaryOperator(name) = token else {
            return None;
        };
        let len = name.trim_end_matches(['+', '-']).len().max(1);
        let rest = name.get(..len)?;
        if len == name.len() || name.contains(['~', '!', '@', '#', '%', '^', '&', '|', '`', '?']) {
            return None;
        }
        let mut found = Tokenizer::new(&PostgreSqlDialect {}, rest)
            .tokenize()
            .ok()?;
        found.extend(name[rest.len()..].chars().map(|sign| match sign {
            '+' => Token::Plus,
            _ => Token::Minus,
        }));
        Some(found)
    };
    if !tokens.iter().any(|t| split(&t.token).is_some()) {
        return tokens;
    }
    let tokens = tokens.into_iter().flat_map(|t| match split(&t.token) {
        Some(parts) => {
            let with_place = |token| TokenWithSpan::new(token, t.span);
            parts.into_iter().map(with_place).collect()
        }
        None => vec![t],
    });
    tokens.collect()
}

/// For Postgres, `-a ^ b ^ c` is `((-a) ^ b) ^ c`, but the parser reads `-((a ^ b) ^ c)`, also after another `^`. This
/// makes the first out of the second.
fn put_sign_into_power(e: &mut Ast) {
    const POWER: BinaryOperator = BinaryOperator::PGExp;
    /// What the first `^` of several is applied to. `None` if there is none.
    fn first(mut e: &mut Ast) -> Option<&mut Ast> {
        let mut found = false;
        while matches!(e, Ast::BinaryOp { op: POWER, .. }) {
            let Ast::BinaryOp { left, .. } = e else {
                unreachable!("it was one above");
            };
            (e, found) = (left, true);
        }
        found.then_some(e)
    }
    let nothing = || Ast::value(ast::Value::Null);
    let last = match e {
        Ast::UnaryOp {
            op: UnaryOperator::Minus | UnaryOperator::Plus,
            expr: last,
        }
        | Ast::BinaryOp {
            op: POWER,
            right: last,
            ..
        } => last,
        _ => return,
    };
    if first(last).is_none() {
        return;
    }
    let mut all = std::mem::replace(&mut **last, nothing());
    let inner = first(&mut all).expect("it was found above");
    std::mem::swap(&mut **last, inner);
    // Now the last operand is what it applies to, and what is left of the others goes around it.
    let whole = std::mem::replace(e, nothing());
    *inner = whole;
    *e = all;
}

/// Whether it is `~`, `~~` or one of their variants. The first can also be the complement of a number.
fn is_pattern_operator(token: &Token) -> bool {
    matches!(
        token,
        Token::Tilde
            | Token::TildeAsterisk
            | Token::ExclamationMarkTilde
            | Token::ExclamationMarkTildeAsterisk
            | Token::DoubleTilde
            | Token::DoubleTildeAsterisk
            | Token::ExclamationMarkDoubleTilde
            | Token::ExclamationMarkDoubleTildeAsterisk
    )
}

/// For Postgres, `a = b ~ c` is `a = (b ~ c)`, but the parser reads `(a = b) ~ c`. This makes the first out of the second, also
/// for `~ ANY (…)`. With parentheses in the text, there is an [`Ast::Nested`] around the comparison.
fn put_pattern_into_comparison(e: &mut Ast) {
    use BinaryOperator::*;
    let (Ast::BinaryOp { left, op, .. }
    | Ast::AnyOp {
        left,
        compare_op: op,
        ..
    }
    | Ast::AllOp {
        left,
        compare_op: op,
        ..
    }) = e
    else {
        return;
    };
    let is_pattern = matches!(
        op,
        PGRegexMatch
            | PGRegexIMatch
            | PGRegexNotMatch
            | PGRegexNotIMatch
            | PGLikeMatch
            | PGILikeMatch
            | PGNotLikeMatch
            | PGNotILikeMatch
    );
    let is_comparison = matches!(
        &**left,
        Ast::BinaryOp {
            op: Eq | NotEq | Lt | LtEq | Gt | GtEq,
            ..
        }
    );
    if !is_pattern || !is_comparison {
        return;
    }
    let nothing = || Ast::value(ast::Value::Null);
    let mut comparison = std::mem::replace(&mut **left, nothing());
    let Ast::BinaryOp { right: last, .. } = &mut comparison else {
        unreachable!("it was one above");
    };
    std::mem::swap(&mut **left, &mut **last);
    let pattern = std::mem::replace(e, nothing());
    **last = pattern;
    *e = comparison;
}

/// For Postgres, `~a + b` is `~(a + b)`, but the parser reads `(~a) + b`. This makes the first out of the second.
fn put_sum_into_complement(e: &mut Ast) {
    fn last(e: &mut Ast) -> Option<&mut Box<Ast>> {
        match e {
            Ast::BinaryOp { right: last, .. } | Ast::UnaryOp { expr: last, .. } => Some(last),
            _ => None,
        }
    }
    /// How far the last `~` is from the outside, along the operators without anything after their operand.
    fn depth_of_last(mut e: &mut Ast) -> Option<usize> {
        let mut found = None;
        for depth in 0.. {
            if matches!(
                e,
                Ast::UnaryOp {
                    op: UnaryOperator::BitwiseNot,
                    ..
                }
            ) {
                found = Some(depth);
            }
            match last(e) {
                Some(next) => e = next,
                None => break,
            }
        }
        found
    }
    let Ast::BinaryOp {
        left,
        op: BinaryOperator::Plus | BinaryOperator::Minus,
        ..
    } = e
    else {
        return;
    };
    let Some(depth) = depth_of_last(left) else {
        return;
    };
    let nothing = || Ast::value(ast::Value::Null);
    let Ast::BinaryOp {
        left: mut all,
        op,
        right,
    } = std::mem::replace(e, nothing())
    else {
        unreachable!("it was one above");
    };
    let mut inner = &mut all;
    for _ in 0..=depth {
        inner = last(inner).expect("it was found above");
    }
    let left = std::mem::replace(inner, Box::new(nothing()));
    **inner = Ast::BinaryOp { left, op, right };
    *e = *all;
}

/// `SET CONSTRAINTS a, b DEFERRED` becomes a `SET` of this. No text can have such a character.
pub(super) const CONSTRAINTS: &str = "\0constraints";

/// Makes something out of each `SET CONSTRAINTS` that the parser knows: the value of [`CONSTRAINTS`] is `true` for
/// `DEFERRED`, followed by the names, of which there are none for `ALL`.
fn with_constraints(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is_word = |token: &Token, word: &str| matches!(token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word));
    if !tokens.iter().any(|t| is_word(&t.token, "constraints")) {
        return tokens;
    }
    let mut start = 0;
    while start < tokens.len() {
        let rest = tokens[start..].iter();
        let length = rest.take_while(|t| t.token != Token::SemiColon).count();
        let words = tokens[start..start + length].iter().enumerate();
        let mut words = words.filter(|(_, t)| !matches!(t.token, Token::Whitespace(_)));
        let found = (words.next(), words.next(), words.next(), words.next_back());
        if let (
            Some((_, set)),
            Some((second, constraints)),
            Some((third, first)),
            Some((last, mode)),
        ) = found
            && is_word(&set.token, "set")
            && is_word(&constraints.token, "constraints")
            && let is_deferred = is_word(&mode.token, "deferred")
            && (is_deferred || is_word(&mode.token, "immediate"))
        {
            let is_all = is_word(&first.token, "all") && words.next().is_none();
            let name = Word {
                value: CONSTRAINTS.into(),
                quote_style: Some('"'),
                keyword: Keyword::NoKeyword,
            };
            let mut new = vec![
                Token::Word(name),
                Token::Eq,
                Token::make_keyword(if is_deferred { "TRUE" } else { "FALSE" }),
            ];
            if !is_all {
                new.push(Token::Comma);
            }
            let end = if is_all { last } else { third };
            let new = new.into_iter().map(TokenWithSpan::wrap);
            let names = tokens[start + end..start + last].to_vec();
            tokens.splice(start + second..=start + last, new.chain(names));
        }
        let rest = tokens[start..].iter();
        start += 1 + rest.take_while(|t| t.token != Token::SemiColon).count();
    }
    tokens
}

/// `COMMENT ON CONSTRAINT a ON b …` becomes `COMMENT ON COLUMN <this>.a.b …`. No text can have such a character.
pub(super) const OF_CONSTRAINT: &str = "\0constraint";

/// Makes something out of `COMMENT ON CONSTRAINT` that the parser knows, see [`OF_CONSTRAINT`].
fn with_comments(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is_word = |token: &Token, word: &str| matches!(token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word));
    if !tokens.iter().any(|t| is_word(&t.token, "comment")) {
        return tokens;
    }
    let mut start = 0;
    while start < tokens.len() {
        let statement = tokens[start..].iter().enumerate();
        let statement = statement.take_while(|(_, t)| t.token != Token::SemiColon);
        let mut words = statement.filter(|(_, t)| !matches!(t.token, Token::Whitespace(_)));
        let places: Vec<_> = words.by_ref().take(5).map(|(i, _)| start + i).collect();
        if let [comment, on, constraint, _, of] = places[..]
            && is_word(&tokens[comment].token, "comment")
            && is_word(&tokens[on].token, "on")
            && is_word(&tokens[constraint].token, "constraint")
            && is_word(&tokens[of].token, "on")
        {
            let mark = Word {
                value: OF_CONSTRAINT.into(),
                quote_style: Some('"'),
                keyword: Keyword::NoKeyword,
            };
            tokens[of].token = Token::Period;
            tokens[constraint].token = Token::make_keyword("COLUMN");
            let new = [Token::Word(mark), Token::Period].map(TokenWithSpan::wrap);
            tokens.splice(constraint + 1..constraint + 1, new);
        }
        let rest = tokens[start..].iter();
        start += 1 + rest.take_while(|t| t.token != Token::SemiColon).count();
    }
    tokens
}

/// `ALTER SEQUENCE a …` becomes a `CREATE SEQUENCE` with this and how it starts again before the name, see
/// [`plan_sequence`](super::sequence::plan_sequence). No text can have such a character.
pub(super) const ALTERED: &str = "\0altered";

/// `ALTER SEQUENCE a RENAME TO b` becomes an `ALTER TABLE` with this before the name, and so does `OWNER TO`.
pub(super) const ONLY_SEQUENCE: &str = "\0sequence";
/// The same for `ALTER VIEW … OWNER TO` and `ALTER TYPE … OWNER TO`.
pub(super) const ONLY_VIEW: &str = "\0view";
pub(super) const ONLY_TYPE: &str = "\0type";

/// `ALTER … SET SCHEMA s` becomes an `ALTER TABLE … RENAME TO` with this before the name of the schema.
pub(super) const IN_SCHEMA: &str = "\0schema";

/// In the number after `CACHE`, comes before the name of the sequence of an identity column.
pub(super) const NAMED: char = '\0';

/// Makes something out of `ALTER SEQUENCE`, `OWNER TO`, `SET SCHEMA` and `SEQUENCE NAME` that the parser knows, see [`ALTERED`],
/// [`ONLY_SEQUENCE`], [`IN_SCHEMA`] and [`NAMED`].
fn with_sequences(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    fn is(token: &TokenWithSpan, word: &str) -> bool {
        matches!(&token.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word))
    }
    let words = ["sequence", "owner", "schema"];
    if !(tokens.iter()).any(|t| words.iter().any(|word| is(t, word))) {
        return tokens;
    }
    let mut result = Vec::with_capacity(tokens.len());
    while !tokens.is_empty() {
        let mut ends = tokens.iter();
        let end = ends.position(|t| t.token == Token::SemiColon);
        let rest = tokens.split_off(end.map_or(tokens.len(), |end| end + 1));
        // The tokens of one statement, without spaces.
        let mut words = std::mem::replace(&mut tokens, rest);
        let mut first = words.iter();
        let first = first.find(|t| !matches!(t.token, Token::Whitespace(_)));
        if !first.is_some_and(|t| is(t, "alter")) {
            result.append(&mut words);
            continue;
        }
        words.retain(|t| !matches!(t.token, Token::Whitespace(_)));
        let has = |place: usize, word: &str| words.get(place).is_some_and(|t| is(t, word));
        let last = words.iter().rposition(|t| t.token != Token::SemiColon);
        let last = last.expect("it begins with ALTER");
        let is_owner = last > 3 && has(last - 2, "owner") && has(last - 1, "to");
        let is_renamed = last > 3 && has(last - 2, "rename") && has(last - 1, "to");
        let is_moved = last > 3 && has(last - 2, "set") && has(last - 1, "schema");
        if is_moved {
            words[last - 2].token = Token::make_keyword("RENAME");
            words[last - 1].token = Token::make_keyword("TO");
            let mark = Word {
                value: IN_SCHEMA.into(),
                quote_style: Some('"'),
                keyword: Keyword::NoKeyword,
            };
            let new = [Token::Word(mark), Token::Period];
            words.splice(last..last, new.map(TokenWithSpan::wrap));
        }
        let has = |place: usize, word: &str| words.get(place).is_some_and(|t| is(t, word));
        let can_be_owned = ["view", "sequence", "type", "index"];
        if (is_owner || is_moved) && can_be_owned.iter().any(|what| has(1, what))
            || is_renamed && has(1, "sequence")
        {
            let marks = [
                ("sequence", ONLY_SEQUENCE),
                ("view", ONLY_VIEW),
                ("type", ONLY_TYPE),
            ];
            if let Some((_, mark)) = marks.iter().find(|(what, _)| has(1, what)) {
                let name = if has(2, "if") && has(3, "exists") {
                    4
                } else {
                    2
                };
                let mark = Word {
                    value: (*mark).into(),
                    quote_style: Some('"'),
                    keyword: Keyword::NoKeyword,
                };
                let new = [Token::Word(mark), Token::Period];
                words.splice(name..name, new.map(TokenWithSpan::wrap));
            }
            words[1].token = Token::make_keyword("TABLE");
        } else if has(1, "sequence") {
            alter_as_create(&mut words);
        } else {
            name_sequence(&mut words);
        }
        result.append(&mut words);
    }
    result
}

/// See [`ALTERED`].
fn alter_as_create(words: &mut Vec<TokenWithSpan>) {
    let is = |token: Option<&TokenWithSpan>, word: &str| matches!(token.map(|t| &t.token), Some(Token::Word(w)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word));
    words[0].token = Token::make_keyword("CREATE");
    let mut name = 2;
    if is(words.get(2), "if") && is(words.get(3), "exists") {
        words.insert(3, TokenWithSpan::wrap(Token::make_keyword("NOT")));
        name = 5;
    }
    let mut mark = ALTERED.to_string();
    let restart = (name + 1..words.len()).find(|i| is(words.get(*i), "restart"));
    if let Some(start) = restart {
        let mut end = start + 1;
        if is(words.get(end), "with") {
            end += 1;
        }
        let is_minus = words.get(end).is_some_and(|t| t.token == Token::Minus);
        let number = words.get(end + usize::from(is_minus));
        if let Some(Token::Number(number, _)) = number.map(|t| &t.token) {
            mark += if is_minus { "-" } else { "" };
            mark += number;
            end += 1 + usize::from(is_minus);
        } else {
            mark += "start";
        }
        words.drain(start..end);
    }
    let mark = Word {
        value: mark,
        quote_style: Some('"'),
        keyword: Keyword::NoKeyword,
    };
    let name = name.min(words.len());
    let new = [Token::Word(mark), Token::Period];
    words.splice(name..name, new.map(TokenWithSpan::wrap));
}

/// See [`NAMED`].
fn name_sequence(words: &mut Vec<TokenWithSpan>) {
    let is = |token: &TokenWithSpan, word: &str| matches!(&token.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word));
    let found = words
        .windows(3)
        .position(|w| w[0].token == Token::LParen && is(&w[1], "sequence") && is(&w[2], "name"));
    let Some(start) = found.map(|found| found + 1) else {
        return;
    };
    let name = words[start + 2..].iter().map(|t| &t.token);
    let is_name = |token: &&Token| matches!(token, Token::Word(_));
    // With a schema, the name comes after the point.
    let mut end = start + 3;
    let mut last = name.clone().next().filter(is_name);
    if name.clone().nth(1) == Some(&Token::Period) {
        last = name.clone().nth(2).filter(is_name);
        end += 2;
    }
    let Some(Token::Word(last)) = last else {
        return;
    };
    let last = match last.quote_style {
        Some(_) => last.value.clone(),
        None => last.value.to_lowercase(),
    };
    words.drain(start..end);
    let mut rest = (start..words.len()).take_while(|i| words[*i].token != Token::RParen);
    let cache = rest.find(|i| is(&words[*i], "cache"));
    if let Some(cache) = cache
        && let Some(Token::Number(size, _)) = words.get_mut(cache + 1).map(|t| &mut t.token)
    {
        size.push(NAMED);
        size.push_str(&last);
        return;
    }
    let size = Token::Number(format!("1{NAMED}{last}"), false);
    let new = [Token::make_keyword("CACHE"), size];
    words.splice(start..start, new.map(TokenWithSpan::wrap));
}

/// `SET a[1] = 5` becomes `SET a = put(5, a[1])` with this as the name of the function. No text can have such a character.
pub(super) const PUT: &str = "\0put";

/// Whether these tokens end with `UPDATE` and nothing but the name of a table after it. `set` can also be the name of a
/// column in a query.
fn is_update(tokens: &[TokenWithSpan]) -> bool {
    // `UPDATE ONLY public.items * AS i` has 7.
    const MOST: usize = 8;
    let tokens = tokens.iter().rev().map(|t| &t.token);
    let mut tokens = tokens.filter(|token| !matches!(token, Token::Whitespace(_)));
    let is_part = |token: &&Token| matches!(token, Token::Word(_) | Token::Period | Token::Mul);
    let mut tokens = tokens.by_ref().take(MOST).take_while(is_part);
    tokens.any(|token| matches!(token, Token::Word(w) if w.quote_style.is_none() && w.keyword == Keyword::UPDATE))
}

/// Makes something out of each item after `SET` that the parser knows, see [`PUT`].
fn with_items(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |token: &TokenWithSpan, word: Keyword| matches!(&token.token, Token::Word(w) if w.quote_style.is_none() && w.keyword == word);
    if !tokens.iter().any(|t| t.token == Token::LBracket) {
        return tokens;
    }
    let mut result = Vec::with_capacity(tokens.len());
    // How many of the tokens are in the result already.
    let mut done = 0;
    let mut start = 0;
    while start < tokens.len() {
        start += 1;
        let mut has_more = is(&tokens[start - 1], Keyword::SET) && is_update(&tokens[..start - 1]);
        while has_more {
            // One assignment, up to the comma or whatever comes after the last one.
            let (mut depth, mut last, mut equals, mut end) = (0, None, None, start);
            let (mut name, mut bracket) = (None, None);
            while let Some(token) = tokens.get(end) {
                match &token.token {
                    Token::Whitespace(_) => {
                        end += 1;
                        continue;
                    }
                    Token::Comma | Token::RParen | Token::SemiColon if depth == 0 => break,
                    Token::LParen | Token::LBracket => depth += 1,
                    Token::RParen | Token::RBracket => depth -= 1,
                    Token::Eq if depth == 0 && equals.is_none() => equals = Some(end),
                    _ if depth == 0 => {
                        let is_operator = last.is_some_and(|i| is(&tokens[i], Keyword::DISTINCT));
                        let is_from = is(token, Keyword::FROM) && !is_operator;
                        let ends = [Keyword::WHERE, Keyword::RETURNING];
                        if is_from || ends.into_iter().any(|word| is(token, word)) {
                            break;
                        }
                    }
                    _ => {}
                }
                if last.is_none() {
                    name = matches!(token.token, Token::Word(_)).then_some(end);
                } else if last == name && token.token == Token::LBracket {
                    bracket = Some(end);
                }
                last = Some(end);
                end += 1;
            }
            has_more = tokens.get(end).is_some_and(|t| t.token == Token::Comma);
            if let (Some(name), Some(_), Some(equals)) = (name, bracket, equals) {
                let put = Word {
                    value: PUT.into(),
                    quote_style: Some('"'),
                    keyword: Keyword::NoKeyword,
                };
                let wrap = |token| TokenWithSpan::new(token, tokens[name].span);
                result.extend_from_slice(&tokens[done..=name]);
                result.push(tokens[equals].clone());
                result.extend([Token::Word(put), Token::LParen].map(wrap));
                result.extend_from_slice(&tokens[equals + 1..end]);
                result.push(wrap(Token::Comma));
                result.extend_from_slice(&tokens[name..equals]);
                result.push(wrap(Token::RParen));
                done = end;
            }
            start = end + 1;
        }
    }
    result.extend_from_slice(&tokens[done..]);
    result
}

/// Makes `ALTER ICEBERG TABLE …` out of each `ALTER VIEW … RENAME …`, which the parser doesn't know. There are such tables
/// only in other databases, so this stands for views here.
fn with_views(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |token: &Token, word: Keyword| matches!(token, Token::Word(w) if w.quote_style.is_none() && w.keyword == word);
    if !tokens.iter().any(|t| is(&t.token, Keyword::VIEW)) {
        return tokens;
    }
    let mut result = Vec::with_capacity(tokens.len() + 1);
    for statement in tokens.split_inclusive(|t| t.token == Token::SemiColon) {
        let words = statement.iter().enumerate();
        let mut words = words.filter(|(_, t)| !matches!(t.token, Token::Whitespace(_)));
        let start = result.len();
        result.extend_from_slice(statement);
        if let (Some((_, alter)), Some((place, view))) = (words.next(), words.next())
            && is(&alter.token, Keyword::ALTER)
            && is(&view.token, Keyword::VIEW)
            && words.any(|(_, t)| is(&t.token, Keyword::RENAME))
        {
            let new = ["ICEBERG", "TABLE"].map(Token::make_keyword);
            let new = new.map(|token| TokenWithSpan::new(token, view.span));
            result.splice(start + place..=start + place, new);
        }
    }
    result
}

/// Leaves out the options of `VACUUM` and `ANALYZE`, most of which the parser doesn't know.
fn with_vacuums(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |token: &Token, words: &[Keyword]| matches!(token, Token::Word(w) if w.quote_style.is_none() && words.contains(&w.keyword));
    const VERBS: [Keyword; 2] = [Keyword::VACUUM, Keyword::ANALYZE];
    let mut left_out = HashSet::new();
    let mut start = 0;
    while start < tokens.len() {
        let rest = tokens[start..].iter();
        let end = start + rest.take_while(|t| t.token != Token::SemiColon).count();
        let mut words = (start..end)
            .filter(|i| !matches!(tokens[*i].token, Token::Whitespace(_)))
            .peekable();
        if words.next().is_some_and(|i| is(&tokens[i].token, &VERBS)) {
            let is_list = |i: &usize| tokens[*i].token == Token::LParen;
            if words.peek().is_some_and(is_list) {
                for i in words {
                    left_out.insert(i);
                    if tokens[i].token == Token::RParen {
                        break;
                    }
                }
            } else {
                let options = [
                    Keyword::FULL,
                    Keyword::FREEZE,
                    Keyword::VERBOSE,
                    Keyword::ANALYZE,
                ];
                left_out.extend(words.take_while(|i| is(&tokens[*i].token, &options)));
            }
        }
        start = end + 1;
    }
    if !left_out.is_empty() {
        let mut place = 0..;
        tokens.retain(|_| !left_out.contains(&place.next().expect("it has no end")));
    }
    tokens
}

/// Leaves out `DEFERRABLE` and `NOT DEFERRABLE` after `BEGIN` and the like, which the parser doesn't know. In Postgres, such
/// a transaction waits until it can read without ever being refused, and here that is always so.
fn with_modes(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |token: &Token, keyword: Keyword| matches!(token, Token::Word(w) if w.quote_style.is_none() && w.keyword == keyword);
    let mut left_out: HashSet<usize> = HashSet::new();
    let mut start = 0;
    while start < tokens.len() {
        let rest = tokens[start..].iter();
        let end = start + rest.take_while(|t| t.token != Token::SemiColon).count();
        let words: Vec<_> = (start..end)
            .filter(|i| !matches!(tokens[*i].token, Token::Whitespace(_)))
            .collect();
        start = end + 1;
        let has = |i: usize, keyword| {
            let place = words.get(i);
            place.is_some_and(|place| is(&tokens[*place].token, keyword))
        };
        let has_modes = has(0, Keyword::BEGIN)
            || has(0, Keyword::START)
            || has(0, Keyword::SET)
                && (has(1, Keyword::TRANSACTION)
                    || has(1, Keyword::SESSION) && has(2, Keyword::CHARACTERISTICS));
        if !has_modes {
            continue;
        }
        // The places of the words so far that stay.
        let mut left: Vec<usize> = Vec::new();
        for i in 0..words.len() {
            if left_out.contains(&words[i]) {
                continue;
            }
            left.push(words[i]);
            if i == 0 || !has(i, Keyword::DEFERRABLE) {
                continue;
            }
            let first = i - usize::from(has(i - 1, Keyword::NOT));
            let is_comma = |place: &&usize| tokens[**place].token == Token::Comma;
            left.truncate(left.len() - (i + 1 - first));
            // One comma goes too: that before it, or that after it if it is the first of those that are left.
            let comma = left.pop_if(|place| tokens[*place].token == Token::Comma);
            let comma = comma.or_else(|| words.get(i + 1).filter(is_comma).copied());
            left_out.extend(words[first..=i].iter().copied().chain(comma));
        }
    }
    if !left_out.is_empty() {
        let mut place = 0..;
        tokens.retain(|_| !left_out.contains(&place.next().expect("it has no end")));
    }
    tokens
}

/// Reads `OPERATOR(pg_catalog.=) ANY (…)` as `= ANY (…)`, because the parser knows only one of both at a time.
fn with_operators(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let word = |token: &Token| match token {
        Token::Word(w) if w.quote_style.is_none() => w.value.to_ascii_lowercase(),
        _ => String::new(),
    };
    if !tokens.iter().any(|t| word(&t.token) == "operator") {
        return tokens;
    }
    let is_space = |t: &TokenWithSpan| matches!(t.token, Token::Whitespace(_));
    let places = (0..tokens.len()).filter(|i| !is_space(&tokens[*i]));
    let places: Vec<_> = places.collect();
    let mut left_out = HashSet::new();
    for found in places.windows(7) {
        let token = |i: usize| &tokens[found[i]].token;
        if word(token(0)) == "operator"
            && *token(1) == Token::LParen
            && word(token(2)) == "pg_catalog"
            && *token(3) == Token::Period
            && *token(5) == Token::RParen
            && ["any", "some", "all"].contains(&word(token(6)).as_str())
        {
            left_out.extend([0, 1, 2, 3, 5].map(|i| found[i]));
        }
    }
    let mut place = 0..;
    tokens.retain(|_| !left_out.contains(&place.next().expect("it has no end")));
    tokens
}

/// The token's keyword, if it isn't a name in quotes.
pub(super) fn keyword(token: &Token) -> Keyword {
    match token {
        Token::Word(w) if w.quote_style.is_none() => w.keyword,
        _ => Keyword::NoKeyword,
    }
}

/// Writes `FOR NO KEY UPDATE` as `FOR UPDATE` and `FOR KEY SHARE` as `FOR SHARE`, which the parser knows. These let nobody change more
/// than what they stand for.
fn with_locks(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is_word = |t: &TokenWithSpan| !matches!(t.token, Token::Whitespace(_));
    let words: Vec<_> = (0..tokens.len()).filter(|i| is_word(&tokens[*i])).collect();
    let at = |place: usize| {
        words
            .get(place)
            .map_or(Keyword::NoKeyword, |i| keyword(&tokens[*i].token))
    };
    let mut extra: HashSet<usize> = HashSet::new();
    for place in 0..words.len() {
        if at(place) != Keyword::FOR {
            continue;
        }
        let count = match (at(place + 1), at(place + 2), at(place + 3)) {
            (Keyword::NO, Keyword::KEY, Keyword::UPDATE) => 2,
            (Keyword::KEY, Keyword::SHARE, _) => 1,
            _ => continue,
        };
        extra.extend(&words[place + 1..=place + count]);
    }
    if !extra.is_empty() {
        let mut place = 0;
        tokens.retain(|_| {
            place += 1;
            !extra.contains(&(place - 1))
        });
    }
    tokens
}

/// Writes `ROLLUP ((a + b) * 2, (SELECT 1))` as `ROLLUP (((a + b) * 2), ((SELECT 1)))`, also for `CUBE` and `GROUPING SETS`.
/// The parser takes a parenthesis at the start for that of a list of keys.
fn with_sets(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    use Keyword::{CUBE, GROUPING, NoKeyword, ROLLUP, SELECT, SETS, VALUES, WITH};
    /// What is between parentheses or brackets.
    #[derive(Default)]
    struct List {
        has_sets: bool,
        /// Whether there was something of the current item.
        is_begun: bool,
        /// Where the current item begins, if that is with a parenthesis.
        begin: Option<usize>,
        /// Whether this parenthesis isn't that of a list of keys.
        is_other: bool,
    }
    if !(tokens.iter()).any(|t| matches!(keyword(&t.token), ROLLUP | CUBE | SETS)) {
        return tokens;
    }
    let mut added = HashMap::new();
    let mut open: Vec<List> = Vec::new();
    let (mut before_last, mut last) = (NoKeyword, NoKeyword);
    for (place, token) in tokens.iter().enumerate() {
        let now = keyword(&token.token);
        match &token.token {
            Token::Whitespace(_) => continue,
            Token::Comma | Token::RParen | Token::RBracket => {
                if let Some(list) = open.last_mut() {
                    if let Some(begin) = list.begin.filter(|_| list.is_other) {
                        added.insert(begin, Token::LParen);
                        added.insert(place, Token::RParen);
                    }
                    (list.is_begun, list.begin, list.is_other) = (false, None, false);
                }
            }
            token => {
                let is_query = matches!(now, SELECT | VALUES | WITH);
                if let [.., around, list] = &mut open[..] {
                    around.is_other |= is_query && !list.is_begun;
                }
                if let Some(list) = open.last_mut() {
                    if !list.is_begun && list.has_sets && *token == Token::LParen {
                        list.begin = Some(place);
                    } else {
                        list.is_other = true;
                    }
                    list.is_begun = true;
                }
            }
        }
        match &token.token {
            Token::LParen => open.push(List {
                has_sets: matches!(last, ROLLUP | CUBE) || last == SETS && before_last == GROUPING,
                ..List::default()
            }),
            Token::LBracket => open.push(List::default()),
            Token::RParen | Token::RBracket => drop(open.pop()),
            _ => {}
        }
        (before_last, last) = (last, now);
    }
    let mut new = Vec::with_capacity(tokens.len() + added.len());
    for (place, token) in tokens.into_iter().enumerate() {
        if let Some(parenthesis) = added.remove(&place) {
            new.push(TokenWithSpan::new(parenthesis, token.span));
        }
        new.push(token);
    }
    new
}

/// Writes `LIKE ANY (…)` as `~~ ANY (…)`, which means the same and which the parser knows.
fn with_patterns(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    use Keyword::{ALL, ANY, ILIKE, LIKE, NOT, SOME};
    if !tokens
        .iter()
        .any(|t| matches!(keyword(&t.token), LIKE | ILIKE))
    {
        return tokens;
    }
    let mut result: Vec<TokenWithSpan> = Vec::with_capacity(tokens.len());
    let is_space = |t: &TokenWithSpan| matches!(t.token, Token::Whitespace(_));
    for (place, token) in tokens.iter().enumerate() {
        let like = keyword(&token.token);
        let mut next = tokens[place + 1..].iter().filter(|t| !is_space(t));
        let is_quantified = matches!(like, LIKE | ILIKE)
            && next
                .next()
                .is_some_and(|t| matches!(keyword(&t.token), ANY | ALL | SOME))
            && next.next().is_some_and(|t| t.token == Token::LParen);
        if !is_quantified {
            result.push(token.clone());
            continue;
        }
        let before = result.iter().rposition(|t| !is_space(t));
        let not = before.filter(|place| keyword(&result[*place].token) == NOT);
        if let Some(not) = not {
            result.truncate(not);
        }
        let operator = match (not.is_some(), like) {
            (false, LIKE) => Token::DoubleTilde,
            (false, _) => Token::DoubleTildeAsterisk,
            (true, LIKE) => Token::ExclamationMarkDoubleTilde,
            (true, _) => Token::ExclamationMarkDoubleTildeAsterisk,
        };
        result.push(TokenWithSpan::new(operator, token.span));
    }
    result
}

/// Writes `TABLE t` as `SELECT * FROM t`, which means the same.
fn with_whole_tables(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    use Keyword::{
        ALL, ANALYZE, AS, DISTINCT, EXCEPT, EXPLAIN, FETCH, FOR, FROM, GROUP, HAVING, INSERT,
        INTERSECT, INTO, LIMIT, OFFSET, ON, ORDER, TABLE, UNION, VERBOSE, WHERE, WINDOW,
    };
    // These are behind a column with the name `table`, as in `SELECT 1 AS table FROM t`. None of them can be a table without
    // quotes.
    const BEHIND_COLUMN: [Keyword; 15] = [
        EXCEPT, FETCH, FOR, FROM, GROUP, HAVING, INTERSECT, INTO, LIMIT, OFFSET, ON, ORDER, UNION,
        WHERE, WINDOW,
    ];
    if !tokens.iter().any(|t| keyword(&t.token) == TABLE) {
        return tokens;
    }
    let mut result: Vec<TokenWithSpan> = Vec::with_capacity(tokens.len());
    // The first word of the statement, whether it has an INSERT so far, and the token before this one.
    let (mut first, mut last) = (Keyword::NoKeyword, Token::SemiColon);
    let mut inserts = false;
    let mut place = 0;
    while let Some(token) = tokens.get(place) {
        place += 1;
        if matches!(token.token, Token::Whitespace(_)) {
            result.push(token.clone());
            continue;
        }
        let now = keyword(&token.token);
        let begins = last == Token::SemiColon;
        if begins {
            first = now;
            inserts = false;
        }
        inserts |= now == INSERT;
        let has_name = tokens[place..]
            .iter()
            .find(|t| !matches!(t.token, Token::Whitespace(_)))
            .is_some_and(|t| {
                matches!(t.token, Token::Word(_)) && !BEHIND_COLUMN.contains(&keyword(&t.token))
            });
        let is_query = begins
            || matches!(last, Token::LParen | Token::RParen)
            || matches!(
                keyword(&last),
                UNION | EXCEPT | INTERSECT | ALL | DISTINCT | AS | FOR
            )
            || inserts
            || first == EXPLAIN && matches!(keyword(&last), EXPLAIN | ANALYZE | VERBOSE);
        last = token.token.clone();
        if now == TABLE && has_name && is_query {
            let words = [
                Token::make_keyword("SELECT"),
                Token::Mul,
                Token::make_keyword("FROM"),
            ];
            result.extend(words.map(|word| TokenWithSpan::new(word, token.span)));
            continue;
        }
        result.push(token.clone());
    }
    result
}

/// Puts parentheses around the `SELECT 1` of `INSERT INTO t SELECT 1 ON CONFLICT …`, because the parser takes the `ON` for the
/// name of the column. If there is anything behind the columns, such as `FROM`, it doesn't.
fn with_conflicts(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    const CLAUSES: [Keyword; 10] = [
        Keyword::FROM,
        Keyword::WHERE,
        Keyword::GROUP,
        Keyword::HAVING,
        Keyword::WINDOW,
        Keyword::ORDER,
        Keyword::LIMIT,
        Keyword::OFFSET,
        Keyword::FETCH,
        Keyword::VALUES,
    ];
    if !tokens
        .iter()
        .any(|t| keyword(&t.token) == Keyword::CONFLICT)
    {
        return tokens;
    }
    // For each parenthesis that is open, where the columns of a query begin that has nothing else yet.
    let mut starts = vec![None];
    let (mut last, mut last_place) = (Keyword::NoKeyword, 0);
    let mut around = Vec::new();
    for (place, token) in tokens.iter().enumerate() {
        let now = keyword(&token.token);
        match &token.token {
            Token::Whitespace(_) => continue,
            Token::LParen => starts.push(None),
            Token::RParen if starts.len() > 1 => {
                starts.pop();
            }
            Token::SemiColon => starts = vec![None],
            _ => {}
        }
        let start = starts.last_mut().expect("the first one stays");
        match now {
            Keyword::SELECT => *start = Some(place),
            // It is part of an expression.
            Keyword::FROM if last == Keyword::DISTINCT => {}
            Keyword::CONFLICT if last == Keyword::ON => {
                if let Some(start) = start.take() {
                    around.push((start, last_place));
                }
            }
            _ if CLAUSES.contains(&now) => *start = None,
            _ => {}
        }
        (last, last_place) = (now, place);
    }
    // There can be many of them in a script, so this doesn't move the rest for each.
    let mut signs: Vec<_> = around
        .into_iter()
        .flat_map(|(start, end)| [(start, Token::LParen), (end, Token::RParen)])
        .collect();
    signs.sort_by_key(|(place, _)| *place);
    let mut signs = signs.into_iter().peekable();
    let mut all = Vec::with_capacity(tokens.len() + signs.len());
    for (place, token) in tokens.into_iter().enumerate() {
        while let Some((_, sign)) = signs.next_if(|(before, _)| *before == place) {
            all.push(TokenWithSpan::new(sign, Span::empty()));
        }
        all.push(token);
    }
    all
}

/// The column that `ON CONFLICT` has instead of expressions, and the same if there is a `WHERE`.
pub(super) const KEYS: &str = "\0keys";
pub(super) const KEYS_WHERE: &str = "\0keys where";

/// Makes `ON CONFLICT ("\0keys") WHERE ARRAY[lower(a), b]` out of `ON CONFLICT (lower(a), b)`, because the parser only knows
/// columns there. A condition becomes the last item.
fn with_targets(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |t: &TokenWithSpan, word| keyword(&t.token) == word;
    if !tokens.iter().any(|t| is(t, Keyword::CONFLICT)) {
        return tokens;
    }
    let mut result = Vec::with_capacity(tokens.len());
    let mut rest = tokens.as_slice();
    while let Some((token, after)) = rest.split_first() {
        rest = after;
        result.push(token.clone());
        if is(token, Keyword::CONFLICT)
            && let Some((new, after)) = target_with_expressions(after)
        {
            result.extend(new.into_iter().map(|t| TokenWithSpan::new(t, token.span)));
            rest = after;
        }
    }
    result
}

/// What stands for the target at the beginning of `tokens`, and what comes after it. `None` if it only has columns.
fn target_with_expressions(tokens: &[TokenWithSpan]) -> Option<(Vec<Token>, &[TokenWithSpan])> {
    let is_space = |t: &&TokenWithSpan| matches!(t.token, Token::Whitespace(_));
    let start = tokens.iter().position(|t| !is_space(&t))?;
    if tokens[start].token != Token::LParen {
        return None;
    }
    let mut depth = 0;
    let length = tokens[start..].iter().position(|t| {
        match t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ => {}
        }
        depth == 0
    })?;
    let (keys, after) = tokens[start + 1..].split_at(length - 1);
    let after = &after[1..];
    if keys
        .iter()
        .all(|t| matches!(t.token, Token::Word(_) | Token::Comma) || is_space(&t))
    {
        return None;
    }
    let mut depth = 0;
    let end = after.iter().position(|t| {
        match t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ => {}
        }
        depth == 0 && keyword(&t.token) == Keyword::DO
    })?;
    let (condition, after) = after.split_at(end);
    let mut words = condition.iter().skip_while(is_space);
    let has_condition = match words.next() {
        None => false,
        Some(t) if keyword(&t.token) == Keyword::WHERE => true,
        Some(_) => return None,
    };
    let mark = Word {
        value: if has_condition { KEYS_WHERE } else { KEYS }.into(),
        quote_style: Some('"'),
        keyword: Keyword::NoKeyword,
    };
    let mut new = vec![Token::LParen, Token::Word(mark), Token::RParen];
    new.extend([Token::make_keyword("WHERE"), Token::make_keyword("ARRAY")]);
    new.push(Token::LBracket);
    new.extend(keys.iter().map(|t| t.token.clone()));
    if has_condition {
        new.push(Token::Comma);
        new.extend(words.map(|t| t.token.clone()));
    }
    new.push(Token::RBracket);
    Some((new, after))
}

/// The columns and expressions of `ON CONFLICT`, and its condition.
pub(super) fn conflict_target<'a>(
    columns: &'a [ast::Ident],
    predicate: Option<&'a Ast>,
) -> (Vec<Ast>, Option<&'a Ast>) {
    match (columns, predicate) {
        ([mark], Some(Ast::Array(all))) if mark.value == KEYS => (all.elem.clone(), None),
        ([mark], Some(Ast::Array(all))) if mark.value == KEYS_WHERE => {
            let (condition, keys) = all.elem.split_last().expect("it has one");
            (keys.to_vec(), Some(condition))
        }
        _ => {
            let columns = columns.iter().cloned().map(Ast::Identifier);
            (columns.collect(), predicate)
        }
    }
}

/// Puts an option that changes nothing into `EXPLAIN (SELECT …) …`, because the parser takes the query for a list of
/// options.
fn with_explained(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    const QUERIES: [Keyword; 4] = [
        Keyword::SELECT,
        Keyword::WITH,
        Keyword::VALUES,
        Keyword::TABLE,
    ];
    let mut result = Vec::with_capacity(tokens.len());
    // How many tokens of the statement there were, and where the query can begin.
    let mut count = 0;
    let mut place = None;
    for token in tokens {
        if matches!(token.token, Token::Whitespace(_)) {
            result.push(token);
            continue;
        }
        match (count, &token.token) {
            (0, Token::Word(w)) if w.quote_style.is_none() && w.keyword == Keyword::EXPLAIN => {}
            (1, Token::LParen) if place.is_none() => place = Some(result.len()),
            (2, first) if let Some(place) = place => {
                let is_query = match first {
                    Token::LParen => true,
                    Token::Word(w) => w.quote_style.is_none() && QUERIES.contains(&w.keyword),
                    _ => false,
                };
                if is_query {
                    let option = [
                        Token::LParen,
                        Token::make_word("costs", None),
                        Token::RParen,
                    ];
                    let option = option.map(|token| TokenWithSpan::new(token, Span::empty()));
                    result.splice(place..place, option);
                }
            }
            // Another statement, which has nothing to look for.
            (0, _) => count = 2,
            _ => {}
        }
        count += 1;
        if token.token == Token::SemiColon {
            (count, place) = (0, None);
        }
        result.push(token);
    }
    result
}

/// Writes the options of `COPY` as the parser knows them: `HEADER ON` as `HEADER TRUE`, and `FORCE_QUOTE *` as a list
/// with a column of the name `*`.
fn with_copies(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |token: &Token, word: Keyword| matches!(token, Token::Word(w) if w.quote_style.is_none() && w.keyword == word);
    if !tokens.iter().any(|t| is(&t.token, Keyword::COPY)) {
        return tokens;
    }
    let mut result = Vec::with_capacity(tokens.len() + 2);
    // The words of the statement so far that aren't spaces: whether it is a COPY, and the last one.
    let mut is_copy = None;
    let mut last = Token::EOF;
    for mut token in tokens {
        if matches!(token.token, Token::Whitespace(_)) {
            result.push(token);
            continue;
        }
        let is_first = is_copy.is_none();
        if is_first {
            is_copy = Some(is(&token.token, Keyword::COPY));
        }
        let original = token.token.clone();
        if is_copy == Some(true) {
            if is(&last, Keyword::HEADER) || is(&last, Keyword::FREEZE) {
                let text = match &token.token {
                    Token::Word(word) => word.value.to_lowercase(),
                    Token::Number(number, _) => number.clone(),
                    Token::SingleQuotedString(text) => text.to_lowercase(),
                    _ => String::new(),
                };
                match text.as_str() {
                    "on" | "1" | "true" => token.token = Token::make_keyword("TRUE"),
                    "off" | "0" | "false" => token.token = Token::make_keyword("FALSE"),
                    _ => {}
                }
            } else if token.token == Token::Mul && is(&last, Keyword::QUOTE) {
                token.token = Token::make_word("*", Some('"'));
            } else if token.token == Token::Mul && is(&last, Keyword::FORCE_QUOTE) {
                let at = |token| TokenWithSpan::new(token, Span::empty());
                result.push(at(Token::LParen));
                result.push(at(Token::make_word("*", Some('"'))));
                token.token = Token::RParen;
            }
        }
        if original == Token::SemiColon {
            is_copy = None;
        }
        last = original;
        result.push(token);
    }
    result
}

/// Makes a `CREATE ROLE … LOGIN` out of each `CREATE USER`, and `ALTER ROLE` out of `ALTER USER`. The parser only knows
/// `USER` from other databases. It also doesn't know `ENCRYPTED PASSWORD`, which says nothing more.
fn with_users(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |token: &Token, word: Keyword| matches!(token, Token::Word(w) if w.quote_style.is_none() && w.keyword == word);
    if !(tokens.iter()).any(|t| is(&t.token, Keyword::USER) || is(&t.token, Keyword::ROLE)) {
        return tokens;
    }
    // Moving the rest of a long script for each user would take too long, so these places only count at the end.
    let (mut left_out, mut logins) = (HashSet::new(), HashSet::new());
    let mut start = 0;
    while start < tokens.len() {
        // `SET role TO a` is the same as `SET ROLE a`.
        let words = start..tokens.len();
        let words = words.filter(|i| !matches!(tokens[*i].token, Token::Whitespace(_)));
        let words: Vec<_> = words.take(4).collect();
        let is_at = |place: usize, word| {
            words
                .get(place)
                .is_some_and(|i| is(&tokens[*i].token, word))
        };
        if is_at(0, Keyword::SET)
            && let Some(role) = (1..3).find(|place| is_at(*place, Keyword::ROLE))
            && is_at(role + 1, Keyword::TO)
        {
            left_out.insert(words[role + 1]);
        }
        let rest = tokens[start..].iter();
        let length = rest.take_while(|t| t.token != Token::SemiColon).count();
        let mut words =
            (start..start + length).filter(|i| !matches!(tokens[*i].token, Token::Whitespace(_)));
        let first = (words.next(), words.next());
        let words: Vec<_> = words.collect();
        let end = start + length;
        if let (Some(verb), Some(object)) = first
            && let is_create = is(&tokens[verb].token, Keyword::CREATE)
            && (is_create || is(&tokens[verb].token, Keyword::ALTER))
            && let is_user = is(&tokens[object].token, Keyword::USER)
            && (is_user || is(&tokens[object].token, Keyword::ROLE))
        {
            if is_user {
                tokens[object].token = Token::make_keyword("ROLE");
            }
            // The first one is the name.
            let options = || words.iter().skip(1).map(|i| &tokens[*i].token);
            let says_login = options().any(|t| is(t, Keyword::LOGIN) || is(t, Keyword::NOLOGIN));
            for pair in words[1.min(words.len())..].windows(2) {
                if matches!(&tokens[pair[0]].token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("encrypted"))
                    && is(&tokens[pair[1]].token, Keyword::PASSWORD)
                {
                    left_out.insert(pair[0]);
                }
            }
            if is_create && is_user && !says_login && !words.is_empty() {
                logins.insert(end);
            }
        }
        start = end + 1;
    }
    let login = || TokenWithSpan::wrap(Token::make_keyword("LOGIN"));
    let mut new = Vec::with_capacity(tokens.len() + logins.len());
    let len = tokens.len();
    for (i, token) in tokens.into_iter().enumerate() {
        if logins.contains(&i) {
            new.push(login());
        }
        if !left_out.contains(&i) {
            new.push(token);
        }
    }
    // The last statement can end without a semicolon.
    if logins.contains(&len) {
        new.push(login());
    }
    new
}

/// Refuses expressions such as `1+1+1+…` with thousands of terms.
///
/// The parser nests each term in the next. Handling one takes stack space for every level, and
/// running out would end the whole process. [`MAX_NESTED`] is for parentheses, but not for this.
///
/// Returns how many parts are within each other at most, and how many queries the last statement has.
fn check_depth<'a>(tokens: impl Iterator<Item = &'a Token>) -> Result<(usize, usize), SqlError> {
    const MAX_DEPTH: usize = 2_000;
    // One level of these takes far more stack space.
    // `SELECT 1, 1 UNION SELECT 1, 1 UNION …` nests too, and commas don't end that.
    const MAX_SELECTS: usize = 100;

    /// How deep a list in parentheses can be nested. One token adds at most one level.
    #[derive(Default)]
    struct List {
        /// Of the item that is being read, including what is in parentheses in it.
        item: usize,
        /// Of the deepest item before it.
        deepest: usize,
    }
    let mut open = vec![List::default()];
    let mut depth = 0; // The sum of the items that are being read.
    let mut selects = 0;
    let mut deepest = 0;
    for token in tokens {
        let mut levels = 1;
        match token {
            Token::Whitespace(_) => continue,
            Token::LParen | Token::LBracket => open.push(List::default()),
            Token::RParen | Token::RBracket if open.len() > 1 => {
                // In `(1+1)+1`, what was in the parentheses is nested in what follows.
                let list = open.pop().expect("just checked");
                depth -= list.item;
                levels += list.item.max(list.deepest);
            }
            Token::Comma => {
                let list = open.last_mut().expect("never empty");
                depth -= list.item;
                list.deepest = list.deepest.max(std::mem::take(&mut list.item));
            }
            Token::SemiColon => {
                open = vec![List::default()];
                (depth, selects) = (0, 0);
            }
            // `TABLE t` can be a query too, see [`with_whole_tables`].
            token if matches!(keyword(token), Keyword::SELECT | Keyword::TABLE) => selects += 1,
            _ => {}
        }
        open.last_mut().expect("never empty").item += levels;
        depth += levels;
        deepest = deepest.max(depth);
        if selects > MAX_SELECTS {
            let message = format!("a statement has more than {MAX_SELECTS} queries");
            return Err(SqlError::new(code::TOO_COMPLEX, message));
        }
        if depth > MAX_DEPTH {
            let message = format!("an expression has more than {MAX_DEPTH} parts");
            return Err(SqlError::new(code::TOO_COMPLEX, message)
                .hint("Use IN with a list instead of many conditions with OR."));
        }
    }
    Ok((deepest, selects))
}
