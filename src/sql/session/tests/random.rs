//! Random scripts, which must do the same whether they are planned and run in a quick way or not.

use super::*;
use crate::sim::Rng;

const COLUMNS: [&str; 18] = [
    "id", "s", "i", "b", "n", "p", "v", "t", "d", "o", "r", "f", "ts", "tm", "y", "l", "j", "u",
];
/// What each column but the first can be set to in most cases, besides sums.
const LITERALS: [&str; 49] = [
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
    "'{1,2}'",
    "ARRAY[3, NULL]",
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

    /// A change or a search in the tables of [`going_back_to_a_savepoint_undoes_everything`].
    fn change_of_related_rows(&mut self) -> String {
        let mut number = || self.below(6);
        let (id, a, b, n) = (number(), number(), number(), number());
        let table = ["g", "p", "c"][number() as usize % 3];
        match number() * 6 + number() {
            0..3 => format!("INSERT INTO g VALUES ({id}, {n})"),
            3..6 => format!("INSERT INTO p VALUES ({id}, {a}, {n})"),
            6..9 => format!("INSERT INTO c VALUES ({id}, {a}, {b}, {n})"),
            9 => format!("INSERT INTO p VALUES ({id}, {a}, {n}) ON CONFLICT DO NOTHING"),
            10 => format!("INSERT INTO c VALUES ({id}, {a}, {b}, {n}) ON CONFLICT (id) DO NOTHING"),
            11..14 => format!(
                "INSERT INTO p VALUES ({id}, {a}, {n}) ON CONFLICT (id) DO UPDATE SET n = p.n + 1"
            ),
            14 => format!(
                "INSERT INTO p VALUES ({id}, {a}, {n}) ON CONFLICT (u) DO UPDATE SET n = p.n + 20"
            ),
            15..18 => format!("UPDATE {table} SET n = n + {n} WHERE id = {id}"),
            18 => format!("UPDATE {table} SET n = n + {n}"),
            19..21 => format!("UPDATE p SET u = {a} WHERE id = {id}"),
            21 => format!("UPDATE c SET p = {a}, g = {b}, u = {n} WHERE id = {id}"),
            22 => format!("UPDATE {table} SET id = {a} WHERE id = {id}"),
            23..28 => format!("DELETE FROM {table} WHERE id = {id}"),
            28 => format!("SELECT n FROM {table} WHERE id = {id}"),
            29 => format!("SELECT n FROM {table} WHERE id = {id} FOR UPDATE"),
            30 => format!("UPDATE {table} SET n = {n} WHERE id = {id} RETURNING *"),
            31 => "SET CONSTRAINTS ALL IMMEDIATE".into(),
            32 => "SET CONSTRAINTS ALL DEFERRED".into(),
            33 => format!(
                "WITH d AS (DELETE FROM c WHERE id = {id} RETURNING n) INSERT INTO g SELECT {a}, n FROM d"
            ),
            34 => {
                format!("CREATE TABLE new{id} (id int PRIMARY KEY); INSERT INTO new{id} VALUES (1)")
            }
            _ => "SELECT count(*) FROM c JOIN p ON c.p = p.id".into(),
        }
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
                    "int[]",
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
        if column == "u" && self.below(3) == 0 {
            let item = self.pick(&["1", "2", "1:2", "id", "0"]);
            return format!("u[{item}] = {}", self.pick(&["5", "i", "u", "'{8,9}'"]));
        }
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
            ("u", 1..4) => (self.pick(&["u || 7", "array_prepend(i, u)", "'{4,NULL}'"])).into(),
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
                 l interval(1), j jsonb, u int[])"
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
            assert_eq!(answer, expected, "seed {seed}: {sql}");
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
    // Usually 60, 20 and 35 of 100.
    assert!(
        succeeded > rounds / 2 && known > rounds / 8 && guessed as u64 > rounds / 5,
        "of {rounds}: {counts:?}"
    );
}

/// The entries of an index have all values that some queries need, and then nobody reads the rows.
#[test]
fn an_index_alone_gives_the_same_as_the_rows() {
    let number = |name| std::env::var(name).map_or(0, |n| n.parse::<u64>().unwrap());
    let scale = number("PONEGLYPH_TEST_SCALE").max(1);
    let first = number("PONEGLYPH_TEST_SEED");
    let columns = "p int, id uuid, a int, b text, c boolean, d date, e timestamptz, f bigint, g numeric, \
                   i timestamp, j time, k bytea, l double precision, m interval, PRIMARY KEY (p, id)";
    let indexes = [
        "(a)",
        "(b, a)",
        "(c, d, e)",
        "(p, f, b)",
        "(d, g)",
        "(i, j, k)",
        "(a, l)",
        "(a, m)",
    ];
    for seed in first..first + 12 * scale {
        let mut generator = Generator(Rng(seed));
        let mut client = Client::new();
        // The second table has no indexes.
        for table in ["x", "y"] {
            client.ok(&format!("CREATE TABLE {table} ({columns})"));
        }
        for index in &indexes[..3] {
            client.ok(&format!("CREATE INDEX ON x {index}"));
        }
        for step in 0..150 {
            match step {
                40 => {
                    for index in &indexes[3..] {
                        client.ok(&format!("CREATE INDEX ON x {index}"));
                    }
                }
                60 => {
                    for table in ["x", "y"] {
                        client.ok(&format!("ALTER TABLE {table} ADD COLUMN h int DEFAULT 5"));
                    }
                    client.ok("CREATE INDEX ON x (h, a)");
                }
                // The rest are rows that no other transaction sees.
                120 => _ = client.ok("BEGIN"),
                _ => {}
            }
            let change = generator.change_of_all_types();
            let done = ["x", "y"].map(|table| client.ok(&change.replace("$t", table)));
            assert_eq!(done[0], done[1], "seed {seed}: {change}");
            for _ in 0..3 {
                let sql = generator.search_by_index(step > 60);
                let rows = ["x", "y"].map(|table| {
                    let rows = client.ok(&sql.replace("$t", table));
                    let mut rows: Vec<_> = rows.split(", ").map(String::from).collect();
                    // Otherwise the order says nothing.
                    if !sql.contains("ORDER BY") {
                        rows.sort();
                    }
                    rows
                });
                assert_eq!(rows[0], rows[1], "seed {seed}, step {step}: {sql}");
            }
        }
    }
}

impl Generator {
    fn value_for(&mut self, column: &str) -> String {
        if column != "p" && column != "id" && self.below(6) == 0 {
            return "NULL".into();
        }
        match column {
            "p" => self.below(4).to_string(),
            "id" => format!("'00000000-0000-0000-0000-0000000000{:02x}'", self.below(12)),
            "a" => self
                .pick(&["-2147483648", "-1", "0", "1", "2", "2147483647"])
                .into(),
            // The longest don't fit into an entry.
            "b" => match self.below(6) {
                0 => format!("'{}{}'", "é".repeat(700), self.below(3)),
                1 => format!("'{}'", "b".repeat(1_000 + self.below(40) as usize)),
                _ => self.pick(&["''", "'a'", "'ab'", "'b'", "'ß'"]).into(),
            },
            "c" => self.pick(&["true", "false"]).into(),
            "d" => self
                .pick(&["'2024-02-29'", "'1969-12-31'", "'0001-01-01'"])
                .into(),
            "e" => {
                let times = ["'2024-02-29 12:00:00.000001Z'", "'1969-12-31 23:59:59Z'"];
                self.pick(&times).into()
            }
            "f" => self
                .pick(&["-9223372036854775808", "-1", "0", "9223372036854775807"])
                .into(),
            "g" => self.pick(&["1", "1.0", "1.50", "-0.001"]).into(),
            "i" => self
                .pick(&["'2024-02-29 12:00:00.000001'", "'1969-12-31 23:59:59'"])
                .into(),
            "j" => self
                .pick(&["'00:00'", "'23:59:59.999999'", "'24:00'"])
                .into(),
            "k" => match self.below(6) {
                0 => format!("'\\x{}'", "00ff".repeat(20)),
                _ => self
                    .pick(&[r"'\x'", r"'\x00'", r"'\x0000ff'", r"'\xff00'", r"'\xc3'"])
                    .into(),
            },
            // The two zeros are equal, but don't look the same.
            "l" => self
                .pick(&["'0'", "'-0'", "1.5", "'-Infinity'", "'NaN'"])
                .into(),
            "m" => self
                .pick(&["'1 mon'", "'30 days'", "'720:00'", "'-1 day'"])
                .into(),
            "h" => self.below(7).to_string(),
            _ => unreachable!(),
        }
    }

    fn change_of_all_types(&mut self) -> String {
        const ALL: [&str; 14] = [
            "p", "id", "a", "b", "c", "d", "e", "f", "g", "i", "j", "k", "l", "m",
        ];
        let key = format!(
            "p = {} AND id >= {}",
            self.value_for("p"),
            self.value_for("id")
        );
        match self.below(8) {
            0 => format!("DELETE FROM $t WHERE {key} AND a <> 1"),
            1..4 => {
                let column = self.pick(&ALL[2..]);
                format!(
                    "UPDATE $t SET {column} = {} WHERE {key}",
                    self.value_for(column)
                )
            }
            4 => format!("UPDATE $t SET a = a + 1 WHERE {key} AND a < 5"),
            _ => {
                let values = ALL.map(|column| self.value_for(column));
                format!(
                    "INSERT INTO $t ({}) VALUES ({}) ON CONFLICT (p, id) DO UPDATE SET b = excluded.b",
                    ALL.join(", "),
                    values.join(", ")
                )
            }
        }
    }

    /// Most of these need no more than an index has.
    fn search_by_index(&mut self, has_new_column: bool) -> String {
        let indexes: [&[&str]; 9] = [
            &["a"],
            &["b", "a"],
            &["c", "d", "e"],
            &["p", "f", "b"],
            &["d", "g"],
            &["i", "j", "k"],
            &["a", "l"],
            &["a", "m"],
            &["h", "a"],
        ];
        let index = indexes[self.below(8 + u64::from(has_new_column)) as usize];
        let equal = 1 + self.below(index.len() as u64) as usize;
        let mut conditions = Vec::new();
        for (i, column) in index[..equal].iter().enumerate() {
            let op = match i + 1 == equal {
                true => self.pick(&["=", "=", "<", ">="]),
                false => "=",
            };
            conditions.push(match self.value_for(column) {
                value if value == "NULL" => format!("{column} IS NULL"),
                value => format!("{column} {op} {value}"),
            });
        }
        if self.below(3) == 0 {
            conditions.push(format!("id > {}", self.value_for("id")));
        }
        if self.below(6) == 0 {
            conditions.push(format!("f <> {}", self.below(2)));
        }
        let conditions = conditions.join(" AND ");
        let all = format!("{}, p, id", index.join(", "));
        match self.below(4) {
            0 => format!(
                "SELECT count(*), count({}), min(id::text) FROM $t WHERE {conditions}",
                index[0]
            ),
            1 => format!("SELECT {all} FROM $t WHERE {conditions}"),
            2 => {
                let direction = self.pick(&["", " DESC"]);
                let order: Vec<_> = all.split(", ").map(|c| format!("{c}{direction}")).collect();
                let order = order.join(", ");
                let most = 1 + self.below(6);
                format!("SELECT {all} FROM $t WHERE {conditions} ORDER BY {order} LIMIT {most}")
            }
            _ => format!(
                "SELECT {0}, sum(p) FROM $t WHERE {conditions} GROUP BY {0}",
                index[0]
            ),
        }
    }
}

/// Going back to a savepoint must leave everything as if nothing had happened since. [`Open::state`] compares what the
/// transaction knows, and this what comes of it.
#[test]
fn going_back_to_a_savepoint_undoes_everything() {
    let number = |name| std::env::var(name).map_or(0, |n| n.parse::<u64>().unwrap());
    let scale = number("PONEGLYPH_TEST_SCALE").max(1);
    let first = number("PONEGLYPH_TEST_SEED");
    let (mut back, mut committed, mut failed) = (0, 0, 0);
    // The second one never sees what the first one undoes.
    let mut clients = [Client::new(), Client::new()];
    for client in &mut clients {
        client.ok("CREATE TABLE g (id int PRIMARY KEY, n int)");
        client.ok("CREATE TABLE p (id int PRIMARY KEY, u int UNIQUE, n int CHECK (n < 50))");
        client.ok(
            "CREATE TABLE c (id int PRIMARY KEY, p int REFERENCES p ON DELETE CASCADE, \
             g int REFERENCES g DEFERRABLE INITIALLY DEFERRED, n int, \
             u int REFERENCES p (u) ON DELETE SET NULL ON UPDATE CASCADE)",
        );
    }
    for seed in first..first + 300 * scale {
        let mut random = Generator(Rng(seed));
        for client in &mut clients {
            for id in 0..6 {
                client.ok(&format!("DROP TABLE IF EXISTS new{id}"));
            }
            client.ok("DELETE FROM c; DELETE FROM p; DELETE FROM g");
            client.ok("INSERT INTO g VALUES (1, 1), (2, 2), (3, 3)");
            client.ok("INSERT INTO p VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)");
            client.ok("INSERT INTO c VALUES (1, 1, 1, 1, 2), (2, 2, 2, 2, NULL)");
        }
        let [first, second] = &mut clients;
        // What still counts, with the savepoints. If there is one, each statement checks more.
        let mut kept = vec!["BEGIN".to_string()];
        for _ in 0..random.below(4) {
            kept.push(random.change_of_related_rows());
        }
        kept.push("SAVEPOINT s0".into());
        if kept.iter().any(|sql| first.run(sql).is_err()) {
            first.ok("ROLLBACK");
            continue;
        }
        let mut savepoints = vec![kept.len()];
        for _ in 0..4 + random.below(16) {
            let last = savepoints.len() - 1;
            match random.below(8) {
                0 => {
                    let sql = format!("SAVEPOINT s{}", savepoints.len());
                    first.ok(&sql);
                    kept.push(sql);
                    savepoints.push(kept.len());
                }
                1 if last > 0 => {
                    let to = 1 + random.below(last as u64) as usize;
                    let sql = format!("RELEASE s{to}");
                    first.ok(&sql);
                    kept.push(sql);
                    savepoints.truncate(to);
                }
                2 | 3 => {
                    let to = random.below(savepoints.len() as u64) as usize;
                    first.ok(&format!("ROLLBACK TO s{to}"));
                    savepoints.truncate(to + 1);
                    kept.truncate(savepoints[to]);
                    back += 1;
                }
                _ => {
                    let sql = random.change_of_related_rows();
                    if first.run(&sql).is_ok() {
                        kept.push(sql);
                    } else {
                        first.ok(&format!("ROLLBACK TO s{last}"));
                        kept.truncate(savepoints[last]);
                        failed += 1;
                    }
                }
            }
        }
        for sql in &kept {
            second.ok(sql);
        }
        for table in ["g", "p", "c"] {
            let rows = format!("SELECT * FROM {table} ORDER BY id");
            assert_eq!(first.run(&rows), second.run(&rows), "seed {seed}: {kept:?}");
        }
        let results = [first.run("COMMIT"), second.run("COMMIT")];
        assert_eq!(results[0], results[1], "seed {seed}: {kept:?}");
        committed += u64::from(results[0].is_ok());
        for table in ["g", "p", "c"] {
            let rows = format!("SELECT * FROM {table} ORDER BY id");
            assert_eq!(first.ok(&rows), second.ok(&rows), "seed {seed}: {kept:?}");
        }
        first.run("ROLLBACK").unwrap();
        second.run("ROLLBACK").unwrap();
    }
    let counts = (back, committed, failed);
    println!("{counts:?}");
    assert!(
        back > 300 * scale && committed > 100 * scale && failed > 100 * scale,
        "{counts:?}"
    );
}
