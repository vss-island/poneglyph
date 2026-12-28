//! Turns an INSERT into writes for the ledger.

use bigdecimal::{BigDecimal, ToPrimitive, Zero};

use super::catalog::{Table, TableId, encode_row};
use super::error::{SqlError, code};
use super::plan::Insert;
use super::value::{Type, Value, out_of_range};
use crate::types::{Account, BalanceLimit, LedgerCode, Transfer, Write};

/// A write with the row it came from.
pub(crate) struct NewRow {
    pub write: Write,
    /// The values of all columns. Those that the database fills in are null.
    pub values: Vec<Value>,
}

const LIMITS: [(&str, BalanceLimit); 3] = [
    ("none", BalanceLimit::None),
    ("debits_within_credits", BalanceLimit::DebitsWithinCredits),
    ("credits_within_debits", BalanceLimit::CreditsWithinDebits),
];

pub(crate) fn limit_name(limit: BalanceLimit) -> &'static str {
    let found = LIMITS.iter().find(|(_, l)| *l == limit);
    found.expect("all limits are listed").0
}

pub(crate) fn rows(
    insert: &Insert,
    params: &[Value],
    now: &Value,
) -> Result<Vec<NewRow>, SqlError> {
    let table = &insert.table;
    let mut rows = Vec::new();
    for exprs in &insert.rows {
        let mut values = Vec::new();
        for expr in exprs {
            let Some(expr) = expr else {
                values.push(Value::Null);
                continue;
            };
            let mut expr = expr.clone();
            expr.fill(params, now);
            let value = expr.eval(&|_| unreachable!("VALUES has no columns"))?;
            let value = table.check(values.len(), value).map_err(|e| {
                let is_id = table.id == TableId::Transfers && values.is_empty();
                if is_id && e.code == code::NOT_NULL {
                    e.hint(
                        "Make the id in your application, so that sending the transfer again can't \
                         post it twice. Or use uuidv7().",
                    )
                } else {
                    e
                }
            })?;
            values.push(value);
        }
        rows.push(NewRow {
            write: write(table, &values)?,
            values,
        });
    }
    Ok(rows)
}

fn write(table: &Table, values: &[Value]) -> Result<Write, SqlError> {
    Ok(match (table.id, values) {
        (TableId::Accounts, [Value::Uuid(id), Value::Int(ledger), Value::Text(limit), ..]) => {
            let ledger = u32::try_from(*ledger).map_err(|_| {
                let message = format!("ledger must be from 0 to {}", u32::MAX);
                SqlError::new(code::OUT_OF_RANGE, message)
            })?;
            let limit = LIMITS.iter().find(|(name, _)| name == limit);
            let (_, limit) = limit.ok_or_else(|| {
                let names: Vec<_> = LIMITS.iter().map(|(name, _)| *name).collect();
                let message = format!("balance_limit must be one of: {}", names.join(", "));
                SqlError::new(code::CHECK, message)
            })?;
            Write::OpenAccount(Account {
                id: (*id).into(),
                ledger: LedgerCode(ledger),
                limit: *limit,
            })
        }
        (
            TableId::Transfers,
            [
                Value::Uuid(id),
                Value::Uuid(debit),
                Value::Uuid(credit),
                Value::Numeric(amount),
                ..,
            ],
        ) => Write::Transfer(Transfer {
            id: (*id).into(),
            debit: (*debit).into(),
            credit: (*credit).into(),
            amount: amount_of(amount)?,
        }),
        (TableId::User(number), values) => Write::InsertRow {
            key: table.row_key(number, values),
            value: encode_row(values),
        },
        (id, values) => unreachable!("a row of {id:?} with {values:?}"),
    })
}

fn amount_of(amount: &BigDecimal) -> Result<u128, SqlError> {
    let check = |message: String| SqlError::new(code::CHECK, message);
    if *amount <= BigDecimal::zero() {
        return Err(
            check(format!("amount must be more than zero, not {amount}"))
                .hint("To move money the other way, swap the debit and credit accounts."),
        );
    }
    if !amount.is_integer() {
        return Err(
            check(format!("amount must be a whole number, not {amount}"))
                .hint("Count in the smallest unit, such as cents."),
        );
    }
    amount.to_u128().ok_or_else(|| out_of_range(Type::Numeric))
}

/// Describes a row for an error message, by its table and key.
pub(crate) fn describe_key(table: &Table, values: &[Value]) -> String {
    let names: Vec<_> = table.key.iter().map(|i| &*table.columns[*i].name).collect();
    let values: Vec<_> = table.key.iter().map(|i| values[*i].to_string()).collect();
    let (names, values) = (names.join(", "), values.join(", "));
    format!("\"{}\" ({names})=({values})", table.name)
}
