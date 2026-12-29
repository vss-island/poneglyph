//! Reads SQL text: splits it into statements, and finds `BACKUP TO`, which the parser doesn't know.

use std::path::PathBuf;

use sqlparser::ast::{Expr as Ast, Statement as Sql};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, Tokenizer};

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

fn parse_with<T>(
    sql: &str,
    read: impl FnOnce(&mut Parser) -> Result<T, ParserError>,
) -> Result<T, SqlError> {
    let syntax = |message: String| SqlError::new(code::SYNTAX, message);
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| syntax(e.to_string()))?;
    check_depth(tokens.iter().map(|t| &t.token))?;
    let mut parser = Parser::new(&dialect).with_tokens_with_locations(tokens);
    read(&mut parser).map_err(|e| syntax(e.to_string().replacen("sql parser error: ", "", 1)))
}

/// Refuses expressions such as `1+1+1+…` with thousands of terms.
///
/// The parser nests each term in the next. Handling one takes stack space for every level, and
/// running out would end the whole process. It limits parentheses itself, but not this.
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
