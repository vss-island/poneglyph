//! Random scripts, which must do the same whether they are planned and run in a quick way or not.

use super::*;
use crate::sim::Rng;

const COLUMNS: [&str; 17] = [
    "id", "s", "i", "b", "n", "p", "v", "t", "d", "o", "r", "f", "ts", "tm", "y", "l", "j",
];
/// What each column but the first can be set to in most cases, besides sums.
const LITERALS: [&str; 47] = [
    "1",
    "2",
    "3",
    "0",
    "5",
    "-1",
    "-5",
    "1.5",
    "1.005",
    "1.",
    "1.0",
    "007",
    "40000",
    "100000",
    "2147483648",
    "-2147483648",
    "9223372036854775808",
    "-9223372036854775808",
    "99999999.99",
    "'1'",
    "'2'",
    "'3'",
    "'01'",
    "' 1 '",
    "'1.0'",
    "''",
    "'abc'",
    "'it''s'",
    "'toolong'",
    "'2024-02-29'",
    "'2024-13-01'",
    "'2024-02-29 12:34:56.789'",
    "'12:34:56.789'",
    "'\\x00ff'",
    "'-0'",
    "'NaN'",
    "'1e400'",
    "16777217",
    "'t'",
    "'1 day -02:00'",
    "'24:00:00'",
    "'1 mon'",
    "'{\"a\": [1.0]}'",
    "'{\"a\":[1]}'",
    "'[1,'",
    "true",
    "NULL",
];

struct Generator(Rng);

impl Generator {
    fn below(&mut self, n: u64) -> u64 {
        self.0.below(n)
    }

    fn pick(&mut self, list: &[&'static str]) -> &'static str {
        list[self.below(list.len() as u64) as usize]
    }

    fn literal(&mut self) -> &'static str {
        self.pick(&LITERALS)
    }

    /// Most of these are nonsense, because the types are left to luck. The errors have to be the same too.
    fn expression(&mut self, depth: usize) -> String {
        if depth == 0 || self.below(4) == 0 {
            return match self.below(2) {
                0 => self.pick(&COLUMNS).into(),
                _ => self.literal().into(),
            };
        }
        let depth = depth - 1;
        let a = self.expression(depth);
        match self.below(11) {
            0..5 => {
                let op = self.pick(&["+", "-", "*", "/", "%", "||"]);
                format!("{a} {op} {}", self.expression(depth))
            }
            5 => format!("({a})"),
            6 => {
                let condition = self.condition(depth);
                format!("CASE WHEN {condition} THEN {a} ELSE {} END", self.literal())
            }
            7 => format!(
                "CASE {a} WHEN {} THEN {} END",
                self.literal(),
                self.literal()
            ),
            8 => {
                let types = [
                    "int",
                    "bigint",
                    "text",
                    "numeric",
                    "date",
                    "varchar(3)",
                    "real",
                    "float8",
                    "timestamp(0)",
                    "interval",
                    "jsonb",
                ];
                format!("CAST({a} AS {})", self.pick(&types))
            }
            9 => {
                let types = [
                    "int", "bigint", "text", "numeric", "date", "uuid", "real", "float8", "time",
                    "bytea", "interval", "json", "jsonb",
                ];
                format!("{}::{}", self.literal(), self.pick(&types))
            }
            _ => format!("- {a}"),
        }
    }

    fn condition(&mut self, depth: usize) -> String {
        let a = self.expression(depth);
        match self.below(10) {
            0..4 => {
                let op = self.pick(&["=", "=", "<", ">", "<>", ">="]);
                format!("{a} {op} {}", self.expression(depth))
            }
            4 => format!("{a} IN ({}, {})", self.literal(), self.literal()),
            5 => format!("{a} BETWEEN {} AND {}", self.literal(), self.literal()),
            6 => format!("{a} IS NULL"),
            7 if depth > 0 => {
                let (a, b) = (self.condition(depth - 1), self.condition(depth - 1));
                format!("({a} OR NOT ({b}))")
            }
            _ => format!("{} = {}", self.pick(&COLUMNS), self.literal()),
        }
    }

    /// A condition with the complete key, for up to two rows. Only the first three are there at the start.
    fn key(&mut self) -> String {
        let id = 1 + self.below(6);
        match self.below(8) {
            0..4 => format!("id = {id}"),
            4 => format!("id = '{id}'"),
            5 => format!("id IN ({id}, {})", 1 + self.below(4)),
            6 => format!("id = {id} + 1"),
            _ => format!("id = {id} AND {}", self.condition(1)),
        }
    }

    fn assignment(&mut self) -> String {
        if self.below(15) == 0 {
            return format!("id = {}", 1 + self.below(8));
        }
        let column = self.pick(&COLUMNS[1..]);
        let value = match (column, self.below(6)) {
            (_, 0) => self.expression(2),
            ("o", _) => self.pick(&["1", "2", "9", "NULL"]).into(),
            ("d", 1..4) => self.pick(&["'2024-01-01'", "d + 1"]).into(),
            ("ts", 1..4) => self
                .pick(&[
                    "'2024-01-01 10:00:00.5'",
                    "d",
                    "'2024-12-31 23:59:59.96'",
                    "d + tm",
                ])
                .into(),
            ("tm", 1..4) => self.pick(&["'10:00:00.125'", "ts::time"]).into(),
            ("y", 1..4) => self.pick(&["'\\x01'", "y || '\\xff'"]).into(),
            ("s" | "i" | "b" | "n" | "p" | "r" | "f", 1..3) => {
                format!("{column} + {}", self.below(4))
            }
            ("s" | "i" | "b" | "n" | "p" | "r" | "f", 3) => {
                format!("{column} - {}", self.below(60))
            }
            _ => self.literal().into(),
        };
        format!("{column} = {value}")
    }

    fn statement(&mut self) -> String {
        let table = self.pick(&["a", "a", "c"]);
        match self.below(12) {
            0..6 => {
                let mut set = self.assignment();
                if self.below(2) == 0 {
                    set += &format!(", {}", self.assignment());
                }
                format!("UPDATE {table} SET {set} WHERE {}", self.key())
            }
            6..9 => {
                let column = self.pick(&COLUMNS[1..]);
                let mut row = || format!("({}, {})", 1 + self.below(8), self.literal());
                let mut rows = row();
                if rows.len() % 2 == 0 {
                    rows += &format!(", {}", row());
                }
                let end = match self.below(5) {
                    0 => " ON CONFLICT DO NOTHING".into(),
                    1 => format!(
                        " ON CONFLICT (id) DO UPDATE SET i = {table}.i + {}",
                        self.below(3)
                    ),
                    2 => " RETURNING id, 1".into(),
                    _ => String::new(),
                };
                format!("INSERT INTO {table} (id, {column}) VALUES {rows}{end}")
            }
            9 => format!("DELETE FROM {table} WHERE {}", self.key()),
            10 => format!(
                "SELECT * FROM {table} WHERE {} ORDER BY id",
                self.condition(2)
            ),
            _ => format!("UPDATE {table} SET i = i + 1 WHERE {}", self.condition(2)),
        }
    }
}

/// With a comment, nobody looks for a plan that is known, and in a transaction every UPDATE reads its rows first.
#[test]
fn quick_ways_do_the_same_as_the_slow_one() {
    let number = |name| std::env::var(name).map_or(0, |n| n.parse::<u64>().unwrap());
    let scale = number("PONEGLYPH_TEST_SCALE").max(1);
    let seeds = number("PONEGLYPH_TEST_SEED")..;
    let (mut quick, mut slow) = (Client::new(), Client::new());
    for client in [&mut quick, &mut slow] {
        client.ok("CREATE TABLE r (id int PRIMARY KEY); INSERT INTO r VALUES (1), (2)");
        for (table, limit) in [("a", "REFERENCES r"), ("c", "UNIQUE")] {
            client.ok(&format!(
                "CREATE TABLE {table} (id int PRIMARY KEY, s smallint, i int CHECK (i > -100), b bigint, n numeric, \
                 p numeric(8, 2), v varchar(5), t text, d date, o int {limit}, \
                 r real, f double precision, ts timestamp(1), tm time, y bytea, \
                 l interval(1), j jsonb)"
            ));
        }
        client.ok("CREATE INDEX ON a (i)");
    }
    let (mut succeeded, mut known, mut guessed) = (0, 0, 0);
    let rounds = 500 * scale;
    for seed in seeds.take(rounds as usize) {
        let mut generator = Generator(Rng(seed));
        let count = [1, 1, 2, 3, 4][generator.below(5) as usize];
        let sql: Vec<_> = (0..count).map(|_| generator.statement()).collect();
        let sql = sql.join("; ");
        // The first time, nothing is known about the text. The second time its plan is made, and then it is used.
        for _ in 0..3 {
            for client in [&mut quick, &mut slow] {
                for table in ["a", "c"] {
                    client.ok(&format!("DELETE FROM {table}"));
                    client.ok(&format!(
                        "INSERT INTO {table} VALUES (1, 1, 1, 1, 1, 1, '1', '1', '2024-01-01'), \
                         (2, 2, 20, 3000000000, 1.5, 2.25, 'abc', 'it''s', NULL), (3)"
                    ));
                }
            }
            quick.session.has_guessed = false;
            let answer = answers(&mut quick, &sql);
            guessed += usize::from(quick.session.has_guessed);
            let expected = answers(&mut slow, &format!("BEGIN; {sql}; COMMIT -- slow"));
            slow.ok("ROLLBACK");
            let expected = expected.map(|list| list[1..list.len() - 1].to_vec());
            // In a transaction, the client hears how many rows there are before anybody knows which are skipped.
            let is_unsure = sql.contains("DO NOTHING") && answer.is_ok() && expected.is_ok();
            assert!(
                answer == expected || is_unsure,
                "seed {seed}: {sql}\n{answer:?}\n{expected:?}"
            );
            succeeded += u64::from(answer.is_ok());
            for table in ["a", "c"] {
                let rows = format!("SELECT * FROM {table} ORDER BY id");
                assert_eq!(quick.ok(&rows), slow.ok(&rows), "seed {seed}: {sql}");
            }
        }
        let catalog = quick.session.catalog();
        let search = quick.session.db.templates.find(&sql, &catalog);
        known += u64::from(matches!(search, Search::Found(..)));
    }
    let counts = (succeeded, known, guessed);
    assert!(
        succeeded > rounds / 2 && known > rounds / 5 && guessed as u64 > rounds / 5,
        "of {rounds}: {counts:?}"
    );
}
