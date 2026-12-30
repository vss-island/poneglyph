//! Reads SQL text: splits it into statements, and finds `BACKUP TO`, `SET CONSTRAINTS`, `ALTER SEQUENCE` and
//! `CREATE USER`, which the parser doesn't know.

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::path::PathBuf;

use sqlparser::ast::{
    self, BinaryOperator, Expr as Ast, Statement as Sql, UnaryOperator, VisitMut,
    visit_expressions_mut,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer, Word};

use super::Plan;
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
    parse_with(sql, |parser| parser.parse_statements())
}

/// Parses an expression that is stored by itself.
pub(super) fn parse_expression(sql: &str) -> Result<Ast, SqlError> {
    parse_with(sql, |parser| {
        let expression = parser.parse_expr()?;
        parser.expect_token(&Token::EOF)?;
        Ok(expression)
    })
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
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| syntax(e.to_string()))?;
    check_depth(tokens.iter().map(|t| &t.token))?;
    let has_complement = tokens.iter().any(|t| t.token == Token::Tilde);
    let tokens = with_users(with_sequences(with_constraints(tokens)));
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
    Ok(found)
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

/// `ALTER SEQUENCE a AS bigint` becomes an `ALTER TABLE a` that gives this column the type. No text can have such a
/// character.
pub(super) const SEQUENCE: &str = "\0sequence";

/// Makes something out of each `ALTER SEQUENCE … AS` that the parser knows, see [`SEQUENCE`].
fn with_sequences(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |token: &TokenWithSpan, word: Keyword| matches!(&token.token, Token::Word(w) if w.quote_style.is_none() && w.keyword == word);
    if !tokens.iter().any(|t| is(t, Keyword::SEQUENCE)) {
        return tokens;
    }
    let mut start = 0;
    while start < tokens.len() {
        let end = tokens[start..]
            .iter()
            .position(|t| t.token == Token::SemiColon)
            .map_or(tokens.len(), |length| start + length);
        let mut words = (start..end).filter(|i| !matches!(tokens[*i].token, Token::Whitespace(_)));
        let first = [words.next(), words.next()];
        let of = words.find(|i| is(&tokens[*i], Keyword::AS));
        start = end + 1;
        if let ([Some(alter), Some(sequence)], Some(of)) = (first, of)
            && is(&tokens[alter], Keyword::ALTER)
            && is(&tokens[sequence], Keyword::SEQUENCE)
        {
            tokens[sequence].token = Token::make_keyword("TABLE");
            let column = Word {
                value: SEQUENCE.into(),
                quote_style: Some('"'),
                keyword: Keyword::NoKeyword,
            };
            let new = [
                Token::make_keyword("ALTER"),
                Token::Word(column),
                Token::make_keyword("TYPE"),
            ];
            tokens.splice(of..=of, new.map(TokenWithSpan::wrap));
            start += 2;
        }
    }
    tokens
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
fn check_depth<'a>(tokens: impl Iterator<Item = &'a Token>) -> Result<(), SqlError> {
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
            Token::Word(word) if word.keyword == Keyword::SELECT => selects += 1,
            _ => {}
        }
        open.last_mut().expect("never empty").item += levels;
        depth += levels;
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
    Ok(())
}
