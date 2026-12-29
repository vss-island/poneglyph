//! A small ledger on ordinary tables, as an application would build it.

use std::collections::BTreeMap;
use std::sync::Arc;

use poneglyph::{Connection, Database, SqlError, Uuid, Value};

/// `lowest` is what the balance can go down to.
const TABLES: &str = "
    CREATE TABLE accounts (
        id uuid PRIMARY KEY, debits bigint NOT NULL, credits bigint NOT NULL, lowest bigint
    );
    CREATE TABLE transfers (
        id uuid PRIMARY KEY, debit uuid NOT NULL, credit uuid NOT NULL, amount bigint NOT NULL
    );
    CREATE INDEX ON transfers (credit, amount);
    CREATE INDEX ON accounts (lowest)";

/// The last 16 bits decide the shard.
pub fn id(shard: u16, local: u64) -> Uuid {
    Uuid::from_u128(u128::from(local) << 16 | u128::from(shard))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Transfer {
    pub id: Uuid,
    pub debit: Uuid,
    pub credit: Uuid,
    pub amount: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Paid {
    Now,
    /// One of the transfers was already there.
    Before,
    /// This account doesn't have enough.
    TooLittle(Uuid),
}

/// The debits and credits of each account.
pub type Balances = BTreeMap<Uuid, (i64, i64)>;

pub struct Book(pub Connection);

impl Book {
    pub fn new(database: &Arc<Database>) -> Self {
        Self(database.connect().unwrap())
    }

    pub fn create(&mut self) {
        self.0.run(TABLES).unwrap();
    }

    pub fn open_account(&mut self, id: Uuid, lowest: Option<i64>) {
        let sql = "INSERT INTO accounts VALUES ($1, 0, 0, $2)";
        let lowest = lowest.map_or(Value::Null, Value::Int);
        self.0.query(sql, &[Value::Uuid(id), lowest]).unwrap();
    }

    pub fn pay(&mut self, transfer: Transfer) -> Paid {
        self.try_pay(&[transfer]).unwrap()
    }

    /// Makes all of the transfers or none. An account may be part of several, and then only its balance
    /// after all of them counts.
    pub fn try_pay(&mut self, transfers: &[Transfer]) -> Result<Paid, SqlError> {
        loop {
            let result = self.pay_once(transfers);
            if !matches!(result, Ok(Paid::Now)) {
                self.0.run("ROLLBACK").unwrap();
            }
            match result {
                Err(e) if e.code == "40001" => {} // Somebody else has changed an account.
                Err(e) if e.code == "23505" => return Ok(Paid::Before),
                result => return result,
            }
        }
    }

    fn pay_once(&mut self, transfers: &[Transfer]) -> Result<Paid, SqlError> {
        self.0.run("BEGIN")?;
        let mut changes = Balances::new();
        for t in transfers {
            let [id, debit, credit] = [t.id, t.debit, t.credit].map(Value::Uuid);
            let row = [id, debit, credit, Value::Int(t.amount)];
            let sql = "INSERT INTO transfers VALUES ($1, $2, $3, $4)";
            self.0.query(sql, &row)?;
            changes.entry(t.debit).or_default().0 += t.amount;
            changes.entry(t.credit).or_default().1 += t.amount;
        }
        for (id, (debits, credits)) in changes {
            let sql = "UPDATE accounts SET debits = debits + $2, credits = credits + $3
                       WHERE id = $1 RETURNING credits - debits < lowest";
            let params = [Value::Uuid(id), Value::Int(debits), Value::Int(credits)];
            let changed = self.0.query(sql, &params)?;
            assert_eq!(changed.count, 1, "there is no account {id}");
            if changed.rows[0][0] == Value::Bool(true) {
                return Ok(Paid::TooLittle(id));
            }
        }
        self.0.run("COMMIT")?;
        Ok(Paid::Now)
    }

    pub fn balances(&mut self) -> Result<Balances, SqlError> {
        let rows = self.0.run("SELECT id, debits, credits FROM accounts")?.rows;
        let balances = rows.iter().map(|row| match row[..] {
            [Value::Uuid(id), Value::Int(debits), Value::Int(credits)] => (id, (debits, credits)),
            _ => panic!("{row:?}"),
        });
        Ok(balances.collect())
    }

    pub fn balance(&mut self, id: Uuid) -> (i64, i64) {
        let sql = "SELECT debits, credits FROM accounts WHERE id = $1";
        match self.0.query(sql, &[Value::Uuid(id)]).unwrap().rows[0][..] {
            [Value::Int(debits), Value::Int(credits)] => (debits, credits),
            ref row => panic!("{row:?}"),
        }
    }

    pub fn transfers(&mut self) -> Result<BTreeMap<Uuid, Transfer>, SqlError> {
        self.transfers_where("true")
    }

    fn transfers_where(&mut self, filter: &str) -> Result<BTreeMap<Uuid, Transfer>, SqlError> {
        let sql = format!("SELECT id, debit, credit, amount FROM transfers WHERE {filter}");
        let rows = self.0.run(&sql)?.rows;
        let transfers = rows.iter().map(|row| match row[..] {
            [
                Value::Uuid(id),
                Value::Uuid(debit),
                Value::Uuid(credit),
                Value::Int(amount),
            ] => {
                let transfer = Transfer {
                    id,
                    debit,
                    credit,
                    amount,
                };
                (id, transfer)
            }
            _ => panic!("{row:?}"),
        });
        Ok(transfers.collect())
    }

    /// Fails unless the balances are what the transfers come to.
    pub fn check(&mut self) {
        let found = self.balances().unwrap();
        let mut balances: Balances = found.keys().map(|id| (*id, (0, 0))).collect();
        let transfers = self.transfers().unwrap();
        // All of them again, but found with an index.
        let lowest = Uuid::nil();
        let by_index = self.transfers_where(&format!("credit >= '{lowest}'"));
        assert_eq!(by_index.unwrap(), transfers);
        for t in transfers.values() {
            balances.get_mut(&t.debit).unwrap().0 += t.amount;
            balances.get_mut(&t.credit).unwrap().1 += t.amount;
        }
        assert_eq!(found, balances);
    }
}
