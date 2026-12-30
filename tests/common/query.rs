//! Makes random tables and random queries.
//!
//! An expression is built from the type that it must have, so most queries are valid and get past
//! the type checks to the code behind them. Columns hold the values at the limits of their types.

use super::Rng;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ty {
    Bool,
    Int2,
    Int4,
    Int8,
    Numeric,
    Text,
    Uuid,
    Timestamptz,
    Date,
}

use Ty::*;

const TYPES: [Ty; 9] = [
    Bool,
    Int2,
    Int4,
    Int8,
    Numeric,
    Text,
    Uuid,
    Timestamptz,
    Date,
];
const INTEGERS: [Ty; 3] = [Int2, Int4, Int8];

impl Ty {
    pub fn name(self) -> &'static str {
        match self {
            Bool => "boolean",
            Int2 => "smallint",
            Int4 => "integer",
            Int8 => "bigint",
            Numeric => "numeric",
            Text => "text",
            Uuid => "uuid",
            Timestamptz => "timestamptz",
            Date => "date",
        }
    }

    /// The column of the random tables that has this type.
    fn column(self) -> &'static str {
        match self {
            Bool => "b",
            Int2 => "i2",
            Int4 => "i4",
            Int8 => "i8",
            Numeric => "n",
            Text => "s",
            Uuid => "u",
            Timestamptz => "ts",
            Date => "d",
        }
    }

    fn values(self) -> &'static [&'static str] {
        match self {
            Bool => &["true", "false"],
            Int2 => &["-32768", "-7", "-1", "0", "1", "2", "3", "10", "32767"],
            Int4 => &[
                "-2147483648",
                "-40000",
                "-1",
                "0",
                "1",
                "2",
                "3",
                "2147483647",
            ],
            Int8 => &[
                "-9223372036854775808",
                "-3000000000",
                "-1",
                "0",
                "1",
                "2",
                "3",
                "9223372036854775807",
            ],
            Numeric => &[
                "-99999999999999999999",
                "-2.50",
                "-1",
                "0",
                "0.00",
                "0.001",
                "0.5",
                "1",
                "1.0",
                "2",
                "3",
                "10000",
                "123456.789",
            ],
            Text => &[
                "", "a", "A", "ab", "aB%", "b_", "é", "É☃", "x y", "10", "zz",
            ],
            Uuid => &[
                "00000000-0000-0000-0000-000000000000",
                "00000000-0000-0000-0000-000000000001",
                "01941f29-7c00-7aaa-bfff-ffffffffffff",
                "01941f29-7c00-7aaa-bfff-fffffffffffe",
                "ffffffff-ffff-ffff-ffff-ffffffffffff",
            ],
            Timestamptz => &[
                "1969-12-31 23:59:59.999999+00",
                "1970-01-01 00:00:00+00",
                "2026-12-28 05:55:38.5+00",
                "2026-12-28 05:55:39+00",
                "9999-12-31 23:59:59.999999+00",
            ],
            Date => &[
                "1969-12-31",
                "1970-01-01",
                "2024-02-29",
                "2026-12-28",
                "9999-12-31",
            ],
        }
    }
}

/// How to write the constants of a query. The answers have to be the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Constants {
    Literals,
    /// `$1`, `$2` and so on, with the values sent apart from the statement
    Parameters,
}

#[derive(Clone, Debug)]
pub struct Query {
    pub sql: String,
    /// The text of each parameter.
    pub params: Vec<String>,
    /// The order of the rows is not defined.
    pub unordered: bool,
    /// Something in it can overflow, divide by zero or be text that isn't a value. Databases may
    /// compute the parts of a query in any order, or not at all, so one can fail and another not.
    pub can_fail: bool,
}

pub struct Generator<'a> {
    rng: &'a mut Rng,
    constants: Constants,
    params: Vec<String>,
    can_fail: bool,
    /// Whether to use operations that can fail.
    risky: bool,
    /// Whether to use the wrong type now and then.
    nonsense: bool,
    table: Option<&'a str>,
    /// How many times the table is in the query. The first is `t0`. With only one, names have no
    /// table in front.
    joined: usize,
    /// Whether a function in FROM can make several rows with the same keys.
    repeats: bool,
    /// What its only table is called.
    name: String,
    /// The tables of the queries around this one, whose columns it can use.
    around: Vec<String>,
    /// Whether queries within this one can use its columns.
    can_look_around: bool,
    /// How many queries this one is in.
    depth: usize,
    /// The names from `WITH` that it can use. Each has all columns of the table.
    with: Vec<String>,
    /// How many of these there were so far.
    named: usize,
}

/// How deep expressions are nested.
const DEPTH: usize = 3;

impl<'a> Generator<'a> {
    pub fn new(rng: &'a mut Rng, table: &'a str, constants: Constants) -> Self {
        let risky = rng.one_in(3);
        Self {
            rng,
            constants,
            params: Vec::new(),
            can_fail: false,
            risky,
            nonsense: false,
            table: Some(table),
            joined: 1,
            repeats: false,
            name: table.into(),
            around: Vec::new(),
            can_look_around: true,
            depth: 0,
            with: Vec::new(),
            named: 0,
        }
    }

    pub fn with_nonsense(mut self) -> Self {
        self.nonsense = true;
        self.can_fail = true;
        self
    }

    fn finish(&mut self, sql: String, unordered: bool) -> Query {
        Query {
            sql,
            params: std::mem::take(&mut self.params),
            unordered,
            can_fail: self.can_fail,
        }
    }

    fn constant(&mut self, value: &str, ty: Ty) -> String {
        let ty = ty.name();
        match self.constants {
            Constants::Literals => format!("CAST('{value}' AS {ty})"),
            Constants::Parameters => {
                self.params.push(value.into());
                format!("CAST(${} AS {ty})", self.params.len())
            }
        }
    }

    fn column(&mut self, name: &str) -> String {
        if !self.around.is_empty() && self.rng.one_in(4) {
            return format!("{}.{name}", self.rng.pick(&self.around));
        }
        match self.joined {
            1 => name.into(),
            n => format!("t{}.{name}", self.rng.below(n)),
        }
    }

    /// What comes after FROM, sometimes with several tables.
    fn from(&mut self) -> String {
        let table = self.table.unwrap();
        self.joined = 1;
        self.repeats = false;
        if !self.rng.one_in(2) {
            return match self.source() {
                source if source == table => {
                    self.name = source.clone();
                    source
                }
                source => {
                    self.name = "t".into();
                    format!("{source} AS t")
                }
            };
        }
        let mut from = format!("{} AS t0", self.source());
        // Three tables without equal values between them are too many rows for a subquery that depends on all
        // of them, because it runs again for each.
        let more = match self.rng.one_in(4) {
            true => 3,
            false => 1 + self.rng.below(2),
        };
        for n in 1..=more {
            let table = self.source();
            let kind = self
                .rng
                .pick(&["JOIN", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]);
            let other = self.rng.below(n);
            let pairs = [
                "k = i4", "i4 = k", "k = k", "i2 = k", "s = s", "u = u", "n = n", "b = b",
            ];
            let count = 1 + usize::from(self.rng.one_in(3));
            let mut on: Vec<_> = (0..count)
                .map(|_| {
                    let pair = self.rng.pick(&pairs);
                    let (a, b) = pair.split_once(" = ").unwrap();
                    format!("t{other}.{a} = t{n}.{b}")
                })
                .collect();
            self.joined = n + 1;
            match self.rng.below(8) {
                // Without the table's name, `k` would be ambiguous after another join.
                0 if n == 1 => {
                    let columns = self.rng.pick(&["k", "k, s", "i4"]);
                    from += &format!(" {kind} {table} AS t{n} USING ({columns})");
                    from += &self.function_of_rows(n);
                    continue;
                }
                1 if more < 2 => {
                    from += &format!(", {table} AS t{n}");
                    if self.rng.one_in(3) {
                        let of = self.rng.below(n + 1);
                        self.repeats = true;
                        from += &format!(", generate_series(-1, t{of}.k % 3) AS f{n}");
                    }
                    continue;
                }
                // Postgres can only do full joins on equal values.
                2 | 3 if kind != "FULL JOIN" => {
                    // Poneglyph can't check a condition of an outer join with a subquery for each row.
                    let condition = self.alone(|g| g.condition(1));
                    // Once in a while without any equal values.
                    if more < 2 && self.rng.one_in(4) {
                        on.clear();
                    }
                    on.push(condition);
                }
                _ => {}
            }
            let mut right = format!("{table} AS t{n}");
            if self.rng.one_in(6) {
                // Nothing else uses the inner one, but it can be in the way of rows, or repeat them.
                let (inner, kind) = (
                    self.source(),
                    self.rng.pick(&["JOIN", "LEFT JOIN", "FULL JOIN"]),
                );
                right = format!("({right} {kind} {inner} AS x{n} ON x{n}.k = t{n}.k)");
                // Rows that only the inner one has are alike to the others: no key tells them apart.
                self.repeats |= kind == "FULL JOIN";
            }
            from += &format!(" {kind} {right} ON {}", on.join(" AND "));
            from += &self.function_of_rows(n);
            if self.rng.one_in(6) {
                from = format!("({from})");
            }
        }
        from
    }

    /// Once in a while, a join with a function of the columns of one of the tables up to `t{n}`.
    fn function_of_rows(&mut self, n: usize) -> String {
        if !self.rng.one_in(5) {
            return String::new();
        }
        self.repeats = true;
        let (of, other) = (self.rng.below(n + 1), self.rng.below(n + 1));
        match self.rng.below(4) {
            0 => format!(
                " JOIN unnest(ARRAY[t{of}.k, t{of}.i4]) AS f{n}(item) ON f{n}.item = t{other}.k"
            ),
            1 => format!(
                " LEFT JOIN unnest(CASE WHEN t{of}.b THEN ARRAY[t{of}.k, 1] END) AS f{n} ON true"
            ),
            2 => format!(" CROSS JOIN LATERAL generate_series(t{of}.k % 3, 1) AS f{n}"),
            _ => {
                let table = self.any_table();
                let count = format!("SELECT count(*) FROM {table} AS i WHERE i.i4 = t{of}.k");
                format!(" CROSS JOIN LATERAL generate_series(0, ({count})) AS f{n}")
            }
        }
    }

    /// What a query within another one reads. Its columns hide those of the query around it.
    fn inner_rows(&mut self) -> String {
        let mut sql = format!(" FROM {}", self.inner_table());
        let mut conditions = Vec::new();
        if !self.around.is_empty() && self.rng.one_in(2) {
            // This is what most of them compare in practice.
            let column = self.rng.pick(&["k", "k", "i4", "i2", "s", "u", "n", "b"]);
            let other = match column {
                "k" => self.rng.pick(&["k", "i4", "i2"]),
                "i4" | "i2" => self.rng.pick(&["k", "i4"]),
                other => other,
            };
            let around = self.rng.pick(&self.around);
            conditions.push(match self.rng.one_in(2) {
                true => format!("{column} = {around}.{other}"),
                false => format!("{around}.{other} = {column}"),
            });
        }
        if self.rng.one_in(2) {
            conditions.push(self.condition(1));
        }
        if !conditions.is_empty() {
            sql += &format!(" WHERE {}", conditions.join(" AND "));
        }
        sql
    }

    fn inner_table(&mut self) -> String {
        format!("{} AS q{}", self.any_table(), self.depth)
    }

    /// The table, or a name from `WITH`.
    fn any_table(&mut self) -> String {
        match self.with.is_empty() || self.rng.one_in(3) {
            true => self.table.unwrap().into(),
            false => self.rng.pick(&self.with),
        }
    }

    /// Puts a `WITH` before a query once in a while.
    fn with(&mut self, make: impl FnOnce(&mut Self) -> String) -> String {
        let count = self.with.len();
        let mut names = Vec::new();
        if self.table.is_some() && self.rng.one_in(5) {
            for _ in 0..1 + self.rng.below(2) {
                let query = self.all_columns();
                let hint = self
                    .rng
                    .pick(&["", "", "MATERIALIZED ", "NOT MATERIALIZED "]);
                let name = format!("c{}", self.named);
                self.named += 1;
                names.push(format!("{name} AS {hint}{query}"));
                self.with.push(name);
            }
        }
        let sql = make(self);
        self.with.truncate(count);
        match names.is_empty() {
            true => sql,
            false => format!("WITH {} {sql}", names.join(", ")),
        }
    }

    /// Makes a query within another one, which can use the columns of that one.
    fn within(&mut self, make: impl FnOnce(&mut Self) -> String) -> String {
        let count = self.around.len();
        // Without any, this one can't use them either.
        if self.can_look_around {
            match self.joined {
                1 => self.around.push(self.name.clone()),
                n => self.around.extend((0..n).map(|n| format!("t{n}"))),
            }
        }
        let sql = self.within_from(make);
        self.around.truncate(count);
        sql
    }

    /// Makes a query for FROM, which can't use what stands beside it.
    fn within_from(&mut self, make: impl FnOnce(&mut Self) -> String) -> String {
        self.depth += 1;
        let joined = std::mem::replace(&mut self.joined, 1);
        let name = std::mem::replace(&mut self.name, format!("q{}", self.depth));
        let sql = self.with(make);
        self.name = name;
        self.joined = joined;
        self.depth -= 1;
        format!("({sql})")
    }

    /// Makes something without columns of the queries around it.
    fn alone<T>(&mut self, make: impl FnOnce(&mut Self) -> T) -> T {
        let around = std::mem::take(&mut self.around);
        let could = std::mem::replace(&mut self.can_look_around, false);
        let made = make(self);
        self.can_look_around = could;
        self.around = around;
        made
    }

    /// One value from a query.
    fn value_of_query(&mut self, ty: Ty) -> String {
        self.within(|g| {
            let can_compare = !matches!(ty, Bool | Uuid | Numeric);
            if can_compare && g.rng.one_in(2) {
                let f = g.rng.pick(&["min", "max"]);
                // An aggregate of only such columns would be one of the query around it.
                let of = g.alone(|g| g.sensible(ty, 1));
                return format!("SELECT {f}({of}){}", g.inner_rows());
            }
            let (e, k) = (g.sensible(ty, 1), g.rng.below(ROWS));
            let table = g.inner_table();
            match g.rng.below(3) {
                0 => format!("SELECT {e} FROM {table} WHERE k = {k}"),
                1 => format!("SELECT {e} FROM {table} ORDER BY k LIMIT 1 OFFSET {k}"),
                _ => format!("SELECT {e}{} ORDER BY k DESC LIMIT 1", g.inner_rows()),
            }
        })
    }

    /// The values to look for with `IN`.
    fn values_of_query(&mut self, ty: Ty) -> String {
        self.within(|g| {
            if ty != Numeric && g.rng.one_in(4) {
                let (column, rows) = (ty.column(), g.inner_rows());
                return format!("SELECT {column}{rows} GROUP BY {column} HAVING count(*) > 1");
            }
            let e = g.sensible(ty, 1);
            let rows = g.inner_rows();
            if g.rng.one_in(4) {
                let op = g.operator();
                let other = g.sensible(ty, 1);
                return format!("SELECT {e}{rows} {op} SELECT {other}{}", g.inner_rows());
            }
            match g.rng.one_in(3) {
                true => format!("SELECT {e}{rows} ORDER BY k LIMIT {}", g.rng.below(5)),
                false => format!("SELECT {e}{rows}"),
            }
        })
    }

    /// The table, or a query that has all of its columns.
    fn source(&mut self) -> String {
        if !self.rng.one_in(6) {
            return self.any_table();
        }
        self.all_columns()
    }

    /// A query that has all columns of the table.
    fn all_columns(&mut self) -> String {
        self.within_from(|g| {
            let kind = g.rng.below(10);
            if kind == 5 {
                let k = g.rng.below(ROWS);
                let mut half = |op| {
                    let condition = g.condition(1);
                    let table = g.inner_table();
                    format!("SELECT * FROM {table} WHERE {condition} AND k {op} {k}")
                };
                return format!("{} UNION ALL {}", half("<"), half(">="));
            }
            let rows = g.inner_rows();
            match kind {
                9 => {
                    let columns = |of: &str| {
                        let columns = TYPES.iter().map(|ty| format!("{of}{}", ty.column()));
                        format!("{of}k, {}", columns.collect::<Vec<_>>().join(", "))
                    };
                    // With `UNION ALL`, a circle would never end.
                    let (all, next) = (columns(""), columns("n."));
                    let other = g.rng.pick(&["i4", "i2"]);
                    let table = g.any_table();
                    let steps = format!("SELECT {all}{rows} UNION SELECT {next} FROM steps JOIN {table} AS n ON n.k = steps.{other}");
                    format!("SELECT {all} FROM (WITH RECURSIVE steps AS ({steps}) SELECT * FROM steps) AS found")
                }
                8 => {
                    let columns: Vec<_> = TYPES.iter().map(|ty| ty.column()).collect();
                    let columns = columns.join(", ");
                    let sets = "unnest(ARRAY[k, i2, NULL, -1]) AS item, generate_series(1, 6) AS nth";
                    let n = 1 + g.rng.below(6);
                    let sets = format!("SELECT *, {sets}{rows}");
                    format!("SELECT k, {columns} FROM ({sets}) AS sets WHERE nth = {n} AND (item = k OR item IS NULL)")
                }
                6 => {
                    let column = g.rng.pick(&["k", "b", "i4", "s", "d"]);
                    let direction = g.direction();
                    format!("SELECT DISTINCT ON ({column}) *{rows} ORDER BY {column}, k{direction}")
                }
                7 => {
                    let columns: Vec<_> = TYPES.iter().map(|ty| ty.column()).collect();
                    let columns = columns.join(", ");
                    let f = g.rng.pick(&["row_number()", "count(*)", "lag(k)"]);
                    let by = g.rng.pick(&["b", "s", "i2", "n"]);
                    let (direction, n) = (g.direction(), g.rng.below(4));
                    let windows = format!(
                        "SELECT *, {f} OVER (PARTITION BY {by} ORDER BY k{direction}) AS w{rows}"
                    );
                    format!("SELECT k, {columns} FROM ({windows}) AS w WHERE w > {n}")
                }
                3 => format!("SELECT DISTINCT *{rows}"),
                4 => {
                    // Each `k` is still there only once.
                    let op = g.rng.pick(&[
                        "UNION",
                        "INTERSECT",
                        "INTERSECT ALL",
                        "EXCEPT",
                        "EXCEPT ALL",
                    ]);
                    format!("SELECT *{rows} {op} SELECT *{}", g.inner_rows())
                }
                0 => {
                    let (limit, offset) = (g.rng.below(ROWS), g.rng.below(3));
                    format!("SELECT *{rows} ORDER BY k LIMIT {limit} OFFSET {offset}")
                }
                1 => {
                    let columns: Vec<_> = TYPES.iter().map(|ty| ty.column()).collect();
                    let columns = columns.join(", ");
                    format!("SELECT k, {columns}{rows} GROUP BY k, {columns}")
                }
                _ => format!("SELECT *{rows}"),
            }
        })
    }

    fn leaf(&mut self, ty: Ty) -> String {
        if self.table.is_some() && !self.rng.one_in(3) {
            return self.column(ty.column());
        }
        if self.rng.one_in(10) {
            return format!("CAST(NULL AS {})", ty.name());
        }
        let value = self.rng.pick(ty.values());
        self.constant(value, ty)
    }

    /// For where a wrong type is valid here but not in Postgres, or makes the result ambiguous.
    fn sensible(&mut self, ty: Ty, depth: usize) -> String {
        let nonsense = std::mem::replace(&mut self.nonsense, false);
        let e = self.expression(ty, depth);
        self.nonsense = nonsense;
        e
    }

    /// Marks the query, if operations that can fail are allowed.
    fn risk(&mut self) -> bool {
        self.can_fail |= self.risky;
        self.risky
    }

    pub fn expression(&mut self, ty: Ty, depth: usize) -> String {
        let ty = if self.nonsense && self.rng.one_in(20) {
            self.rng.pick(&TYPES)
        } else {
            ty
        };
        if depth == 0 || self.rng.one_in(5) {
            return self.leaf(ty);
        }
        let depth = depth - 1;
        if self.table.is_some() && self.rng.one_in(25) {
            return self.value_of_query(ty);
        }
        match self.rng.below(30) {
            27 => {
                let array = self.array(ty, depth);
                return match self.rng.one_in(2) {
                    true => format!("({array})[{}]", self.rng.below(4)),
                    false => format!("({array})[{}]", self.expression(Int2, depth)),
                };
            }
            // This is a query with columns from outside.
            28 if self.can_look_around && !matches!(ty, Bool | Uuid | Numeric) => {
                let f = self.rng.pick(&["min", "max"]);
                let array = self.array(ty, depth);
                return format!("(SELECT {f}(x) FROM unnest({array}) AS x)");
            }
            29 if ty == Int4 => return format!("cardinality({})", self.array(Text, depth)),
            0..3 => {
                let c = self.expression(Bool, depth);
                let (a, b) = (self.expression(ty, depth), self.expression(ty, depth));
                return format!("CASE WHEN {c} THEN {a} ELSE {b} END");
            }
            3..6 => {
                let (a, b) = (self.expression(ty, depth), self.expression(ty, depth));
                return format!("coalesce({a}, {b})");
            }
            6..9 => {
                let of = self.rng.pick(&TYPES);
                let (x, y) = (self.expression(of, depth), self.expression(of, depth));
                let (a, b) = (self.expression(ty, depth), self.expression(ty, depth));
                return format!("CASE {x} WHEN {y} THEN {a} WHEN {x} THEN {b} END");
            }
            _ => {}
        }
        match ty {
            Bool => self.condition(depth),
            Int2 | Int4 | Int8 => self.integer(ty, depth),
            Numeric => self.numeric(depth),
            Text => match self.rng.below(5) {
                4 => {
                    let of = self.rng.pick(&TYPES);
                    let array = self.array(of, depth);
                    match self.rng.below(3) {
                        0 => format!("CAST({array} AS text)"),
                        1 => format!("array_to_string({array}, ',')"),
                        _ => {
                            let null = self.expression(Text, depth);
                            format!("array_to_string({array}, '+', {null})")
                        }
                    }
                }
                0 => format!("lower({})", self.expression(Text, depth)),
                1 => format!("upper({})", self.expression(Text, depth)),
                2 => {
                    let of = self.rng.pick(&TYPES);
                    let e = self.expression(of, depth);
                    format!("CAST({e} AS text)")
                }
                _ => {
                    let a = self.expression(Text, depth);
                    let b = self.expression(Text, depth);
                    format!("({a} || {b})")
                }
            },
            Uuid => self.leaf(ty),
            Timestamptz => match self.rng.below(2) {
                0 => format!("CAST({} AS timestamptz)", self.expression(Date, depth)),
                _ => self.leaf(ty),
            },
            // Small numbers of days, so that this can't fail.
            Date => match self.rng.below(4) {
                0 => format!("CAST({} AS date)", self.expression(Timestamptz, depth)),
                1 => format!("({} + {})", self.leaf(ty), self.rng.below(400)),
                2 => format!("({} - {})", self.leaf(ty), self.rng.below(400)),
                _ => self.leaf(ty),
            },
        }
    }

    /// An array with items of this type.
    fn array(&mut self, ty: Ty, depth: usize) -> String {
        let name = ty.name();
        if self.rng.one_in(10) {
            let value = self.rng.pick(&["NULL", "ARRAY[]", "'{}'", "'{NULL}'"]);
            return format!("CAST({value} AS {name}[])");
        }
        if self.table.is_some() && self.rng.one_in(8) {
            return self.within(|g| {
                let (e, k) = (g.sensible(ty, 1), g.rng.below(ROWS));
                let rows = g.inner_rows();
                format!("SELECT ARRAY(SELECT {e}{rows} ORDER BY k LIMIT {k})")
            });
        }
        let count = 1 + self.rng.below(3);
        let items: Vec<_> = (0..count).map(|_| self.sensible(ty, depth)).collect();
        let array = format!("ARRAY[{}]", items.join(", "));
        match self.rng.below(8) {
            0 => format!("({array} || {})", self.sensible(ty, depth)),
            1 => format!("({array} || {})", self.array(ty, 0)),
            _ => array,
        }
    }

    fn integer(&mut self, ty: Ty, depth: usize) -> String {
        if ty == Int4 && self.rng.one_in(3) {
            return match self.rng.below(3) {
                0 => {
                    let (a, b) = (self.expression(Date, depth), self.expression(Date, depth));
                    format!("({a} - {b})")
                }
                1 => format!("length({})", self.expression(Text, depth)),
                _ => format!("CAST({} AS integer)", self.expression(Bool, depth)),
            };
        }
        if !self.risk() {
            // From a smaller type nothing can go wrong.
            let smaller = INTEGERS.iter().position(|t| *t == ty).unwrap();
            if smaller == 0 {
                return self.leaf(ty);
            }
            let from = INTEGERS[self.rng.below(smaller)];
            let op = self.rng.pick(&["+", "-"]);
            let (a, b) = (self.leaf(from), self.leaf(from));
            let name = ty.name();
            return format!("(CAST({a} AS {name}) {op} {b})");
        }
        match self.rng.below(5) {
            0 => format!("abs({})", self.expression(ty, depth)),
            1 => format!("(- {})", self.expression(ty, depth)),
            2 => {
                let from = self.rng.pick(&[Int2, Int4, Int8, Numeric, Text]);
                let e = self.expression(from, depth);
                format!("CAST({e} AS {})", ty.name())
            }
            3 => {
                // Which of these comes first is another question than for other operators.
                let op = self.rng.pick(&["&", "|", "#"]);
                let sum = self.rng.pick(&["+", "-", "*", op]);
                let (a, b) = (self.leaf(ty), self.leaf(ty));
                let c = self.expression(ty, depth);
                match self.rng.below(3) {
                    0 => format!("(~{a} {sum} {b} {op} {c})"),
                    1 => format!("({a} {sum} ~{b} {sum} {c})"),
                    _ => format!("({a} {op} {b} {sum} {c})"),
                }
            }
            _ => {
                let op = self.rng.pick(&["+", "-", "*", "/", "%"]);
                let (a, b) = (self.expression(ty, depth), self.expression(ty, depth));
                format!("({a} {op} {b})")
            }
        }
    }

    fn numeric(&mut self, depth: usize) -> String {
        match self.rng.below(5) {
            0 => format!("abs({})", self.expression(Numeric, depth)),
            1 => format!("(- {})", self.expression(Numeric, depth)),
            2 => {
                let from = self.rng.pick(&INTEGERS);
                format!("CAST({} AS numeric)", self.expression(from, depth))
            }
            _ => {
                let mut ops = vec!["+", "-", "*"];
                let other = self.rng.pick(&[Numeric, Numeric, Int4]);
                if self.rng.one_in(3) && self.risk() {
                    ops = vec!["/", "%"];
                }
                let op = self.rng.pick(&ops);
                let a = self.expression(Numeric, depth);
                let b = self.expression(other, depth);
                format!("({a} {op} {b})")
            }
        }
    }

    pub fn condition(&mut self, depth: usize) -> String {
        if self.table.is_some() && self.rng.one_in(30) {
            let rows = self.within(|g| {
                let sql = format!("SELECT 1{}", g.inner_rows());
                match g.rng.one_in(5) {
                    true => format!("{sql} {} SELECT 1{}", g.operator(), g.inner_rows()),
                    false => sql,
                }
            });
            return format!("EXISTS {rows}");
        }
        if self.rng.one_in(12) {
            return self.about_rows(depth);
        }
        match self.rng.below(14) {
            12 => {
                let ty = self.rng.pick(&TYPES);
                let value = self.expression(ty, depth);
                let op = self.rng.pick(&["=", "=", "<>", "<", "<=", ">", ">="]);
                let quantifier = self.rng.pick(&["ANY", "ALL"]);
                let array = match self.table.is_some() && self.rng.one_in(3) {
                    true => self.values_of_query(ty),
                    // Without the cast, an array from a query would be read as the query.
                    false => format!("(CAST({} AS {}[]))", self.array(ty, depth), ty.name()),
                };
                format!("({value} {op} {quantifier} {array})")
            }
            13 if self.rng.one_in(2) => {
                let ty = self.rng.pick(&TYPES);
                let op = self.rng.pick(&["=", "<>", "<", ">="]);
                let (a, b) = (self.array(ty, depth), self.array(ty, depth));
                format!("({a} {op} {b})")
            }
            13 if self.rng.one_in(3) => {
                let text = self.expression(Text, depth);
                let patterns = ["(a|ab)(b*)", "(a*?)b?", "^(.)|b$", "((é)|a?)+", "\\s*"];
                let pattern = self.rng.pick(&patterns);
                match self.rng.below(3) {
                    0 => format!("(regexp_match({text}, '{pattern}') IS NULL)"),
                    1 => format!("(regexp_replace({text}, '{pattern}', '<\\1>', 'g') < 'b')"),
                    _ => format!("(substring({text} FROM '{pattern}') = 'a')"),
                }
            }
            13 => {
                let op = self.rng.pick(&["~", "~*", "!~", "!~*"]);
                let text = self.expression(Text, depth);
                let patterns = [
                    "", "a", "^a", "b$", "^[ab]+$", "^.$", "é|z", "\\d", "\\s", "[^a]", "a?B", "%",
                ];
                let pattern = self.rng.pick(&patterns);
                let pattern = self.constant(pattern, Text);
                format!("({text} {op} {pattern})")
            }
            0 | 1 => {
                let (a, b) = (self.expression(Bool, depth), self.expression(Bool, depth));
                let op = self.rng.pick(&["AND", "OR"]);
                format!("({a} {op} {b})")
            }
            2 => format!("(NOT {})", self.expression(Bool, depth)),
            3 => {
                let ty = self.rng.pick(&TYPES);
                let not = self.rng.pick(&["", "NOT "]);
                format!("({} IS {not}NULL)", self.expression(ty, depth))
            }
            4 => {
                let truth = self.rng.pick(&["TRUE", "NOT TRUE", "FALSE", "NOT FALSE"]);
                format!("({} IS {truth})", self.expression(Bool, depth))
            }
            5 => {
                let not = self.rng.pick(&["", "NOT "]);
                let like = self.rng.pick(&["LIKE", "ILIKE"]);
                let text = self.expression(Text, depth);
                let patterns = ["%", "a%", "%B%", "_", "", "%é", "\\%", "1_", "É%", "a\\_%"];
                let pattern = self.rng.pick(&patterns);
                let pattern = self.constant(pattern, Text);
                let mut escape = self.rng.pick(&["", "", "", " ESCAPE ''"]);
                if self.rng.one_in(8) && self.risk() {
                    escape = " ESCAPE '%'"; // It must not be the last character of a pattern.
                }
                format!("({text} {not}{like} {pattern}{escape})")
            }
            6 => {
                let ty = self.rng.pick(&TYPES);
                let not = self.rng.pick(&["", "NOT "]);
                let value = self.expression(ty, depth);
                if self.table.is_some() && self.rng.one_in(3) {
                    return format!("({value} {not}IN {})", self.values_of_query(ty));
                }
                let count = 1 + self.rng.below(3);
                let list: Vec<_> = (0..count).map(|_| self.expression(ty, depth)).collect();
                format!("({value} {not}IN ({}))", list.join(", "))
            }
            7 => {
                let ty = self.rng.pick(&TYPES);
                let not = self.rng.pick(&["", "NOT "]);
                let e = self.expression(ty, depth);
                let (low, high) = (self.expression(ty, depth), self.expression(ty, depth));
                format!("({e} {not}BETWEEN {low} AND {high})")
            }
            8 => {
                let ty = self.rng.pick(&TYPES);
                let not = self.rng.pick(&["", "NOT "]);
                let (a, b) = (self.expression(ty, depth), self.expression(ty, depth));
                format!("({a} IS {not}DISTINCT FROM {b})")
            }
            _ => {
                let ty = self.rng.pick(&TYPES);
                // Different number types can be compared.
                let other = match ty {
                    Int2 | Int4 | Int8 | Numeric if self.rng.one_in(3) => {
                        self.rng.pick(&[Int2, Int4, Int8, Numeric])
                    }
                    _ => ty,
                };
                let op = self.rng.pick(&["=", "<>", "<", "<=", ">", ">="]);
                let (a, b) = (self.expression(ty, depth), self.expression(other, depth));
                format!("({a} {op} {b})")
            }
        }
    }

    /// A comparison of rows with several items.
    fn about_rows(&mut self, depth: usize) -> String {
        let types: Vec<_> = (0..2 + self.rng.below(2))
            .map(|_| self.rng.pick(&TYPES))
            .collect();
        let row = |g: &mut Self| {
            let items = types.iter().map(|ty| g.expression(*ty, depth));
            let items = items.collect::<Vec<_>>().join(", ");
            format!("{}({items})", g.rng.pick(&["", "ROW"]))
        };
        let not = self.rng.pick(&["", "NOT "]);
        let value = row(self);
        match self.rng.below(8) {
            0 => format!("({value} IS {not}NULL)"),
            1 => format!("({value} IS {not}DISTINCT FROM {})", row(self)),
            2 => format!("({value} {not}BETWEEN {} AND {})", row(self), row(self)),
            3 | 4 => {
                // Many constants are looked up in another way.
                let most = self.rng.pick(&[3, 10]);
                let count = 1 + self.rng.below(most);
                let list: Vec<_> = (0..count).map(|_| row(self)).collect();
                format!("({value} {not}IN ({}))", list.join(", "))
            }
            5 if self.table.is_some() => {
                let rows = self.within(|g| {
                    let items = types.iter().map(|ty| g.expression(*ty, 1));
                    let items = items.collect::<Vec<_>>().join(", ");
                    format!("SELECT {items}{}", g.inner_rows())
                });
                format!("({value} {not}IN {rows})")
            }
            _ => {
                let op = self.rng.pick(&["=", "<>", "<", "<=", ">", ">="]);
                format!("({value} {op} {})", row(self))
            }
        }
    }

    /// A condition that often asks for one row by its key, which takes a shorter way than a scan.
    pub fn filter(&mut self) -> String {
        let condition = self.condition(DEPTH);
        if !self.rng.one_in(4) {
            return condition;
        }
        let k = self.rng.below(ROWS + 2).to_string();
        let k = self.constant(&k, Int4);
        let column = self.column("k");
        let by_key = if self.rng.one_in(2) {
            format!("{column} = {k}")
        } else {
            format!("{k} = {column}")
        };
        match self.rng.below(4) {
            0 => format!("{by_key} OR {condition}"),
            1 => by_key,
            2 => format!("{condition} AND {by_key}"),
            _ => format!("{by_key} AND {condition}"),
        }
    }

    /// Rows with a filter, an order and a limit.
    pub fn rows_query(&mut self) -> Query {
        let from = self.from();
        let keys: Vec<_> = match self.joined {
            1 => vec!["k".into()],
            n => (0..n).map(|n| format!("t{n}.k")).collect(),
        };
        let count = 1 + self.rng.below(3);
        let output: Vec<_> = (0..count)
            .map(|_| {
                if self.rng.one_in(5) {
                    return self.window_call(&keys);
                }
                let ty = self.rng.pick(&TYPES);
                self.expression(ty, DEPTH)
            })
            .collect();
        let mut output = output;
        let has_sets = self.joined == 1 && self.rng.one_in(6);
        if has_sets {
            for _ in 0..1 + self.rng.below(2) {
                let set = self.set_call();
                output.insert(self.rng.below(output.len() + 1), set);
            }
            // No array has more items, so this numbers the rows of each key.
            output.push(format!("generate_series(1, {ROWS})"));
        }
        let last = keys.len() + output.len();
        let mut sql = format!(
            "SELECT {}, {} FROM {from}",
            keys.join(", "),
            output.join(", ")
        );
        if !self.rng.one_in(4) {
            sql += &format!(" WHERE {}", self.filter());
        }
        if self.rng.one_in(4) {
            return self.finish(sql, true);
        }
        // The keys at the end leave only one possible order.
        sql += " ORDER BY ";
        for _ in 0..self.rng.below(3) {
            let ty = self.rng.pick(&TYPES);
            let by = match self.rng.below(3) {
                0 => self.expression(ty, 2),
                1 => self.column(ty.column()),
                _ => (1 + keys.len() + self.rng.below(count)).to_string(),
            };
            sql += &format!("{by}{}, ", self.direction());
        }
        let keys: Vec<_> = keys
            .iter()
            .map(|k| format!("{k}{}", self.direction()))
            .collect();
        sql += &keys.join(", ");
        if has_sets {
            sql += &format!(", {last}{}", self.direction());
        }
        if self.rng.one_in(3) {
            sql += &format!(" LIMIT {}", self.rng.below(ROWS + 3));
        }
        if self.rng.one_in(3) {
            sql += &format!(" OFFSET {}", self.rng.below(ROWS + 3));
        }
        self.finish(sql, false)
    }

    /// A function that returns rows, for the output of a query.
    fn set_call(&mut self) -> String {
        let ty = self.rng.pick(&TYPES);
        let set = match self.rng.below(4) {
            0 => format!(
                "generate_series({}, {})",
                self.rng.below(4),
                self.rng.below(8)
            ),
            1 => format!("generate_subscripts({}, 1)", self.array(ty, 1)),
            _ => format!("unnest({})", self.array(ty, 1)),
        };
        match self.rng.one_in(4) {
            true => format!("CAST({set} AS text) || {}", self.sensible(Text, 1)),
            false => set,
        }
    }

    fn direction(&mut self) -> String {
        let direction = self.rng.pick(&["", " ASC", " DESC"]);
        let nulls = self.rng.pick(&["", " NULLS FIRST", " NULLS LAST"]);
        format!("{direction}{nulls}")
    }

    /// Groups and aggregates.
    pub fn groups_query(&mut self) -> Query {
        let from = self.from();
        let mut keys: Vec<_> = (0..self.rng.below(3))
            .map(|_| {
                let ty = self.rng.pick(&TYPES);
                // Whether 1 or 1.0 stands for the group is not defined, but as text they differ.
                match ty {
                    Numeric => format!("CAST({} AS text)", self.column("n")),
                    ty if self.rng.one_in(2) => self.column(ty.column()),
                    ty => self.sensible(ty, 2),
                }
            })
            // Without a column, a key looks like a constant, which Postgres refuses in places.
            .filter(|k: &String| k.contains(|c: char| c.is_ascii_lowercase()))
            .collect();
        let mut output = keys.clone();
        // With the key of the table, its other columns have one value in each group.
        if self.joined == 1 && Some(self.name.as_str()) == self.table && self.rng.one_in(3) {
            keys.push("k".into());
            output.push("k".into());
            let ty = self.rng.pick(&TYPES);
            let name = self.name.clone();
            output.push(format!("{name}.{}", ty.column()));
        }
        for _ in 0..1 + self.rng.below(3) {
            output.push(self.aggregate());
        }
        if self.rng.one_in(4) {
            output.push(self.window_of_groups(&keys));
        }
        let has_sets = self.rng.one_in(8);
        if has_sets {
            let (value, n) = (self.sensible(Int4, 1), self.rng.below(4));
            // Each row of the set repeats the other results. With one that has all values of a group, that took up to 80 GB.
            let is_long = |s: &String| s.contains("array_agg(") || s.contains("string_agg(");
            let has_long = output.iter().any(is_long);
            output.push(match self.rng.one_in(2) {
                _ if has_long => format!("generate_series({n}, count({value}) % 7)"),
                true => format!("unnest(array_agg({value} ORDER BY {value}))"),
                false => format!("generate_series({n}, count({value}))"),
            });
        }
        let mut sql = format!("SELECT {} FROM {from}", output.join(", "));
        if self.rng.one_in(2) {
            sql += &format!(" WHERE {}", self.filter());
        }
        if !keys.is_empty() {
            let positions: Vec<_> = (1..=keys.len()).map(|n| n.to_string()).collect();
            sql += &format!(" GROUP BY {}", positions.join(", "));
        }
        if self.rng.one_in(3) {
            let of = self.expression(Int4, 1);
            let n = self.rng.below(5);
            sql += &format!(" HAVING count({of}) > {n}");
        }
        let unordered = keys.is_empty() || has_sets || self.rng.one_in(2);
        if !unordered {
            let positions: Vec<_> = (1..=keys.len())
                .map(|n| format!("{n}{}", self.direction()))
                .collect();
            sql += &format!(" ORDER BY {}", positions.join(", "));
            if self.rng.one_in(3) {
                sql += &format!(" LIMIT {}", self.rng.below(5));
            }
        }
        self.finish(sql, unordered)
    }

    fn operator(&mut self) -> &'static str {
        self.rng.pick(&[
            "UNION",
            "UNION",
            "UNION ALL",
            "UNION ALL",
            "INTERSECT",
            "INTERSECT ALL",
            "EXCEPT",
            "EXCEPT ALL",
        ])
    }

    /// A value for a result in which equal rows are compared. Which one of 1 and 1.0 stays isn't defined.
    fn compared(&mut self, ty: Ty, depth: usize) -> String {
        let e = self.sensible(ty, depth);
        match ty {
            Numeric => format!("CAST({e} AS text)"),
            _ => e,
        }
    }

    /// `ORDER BY` all of the columns, so that there is only one possible order.
    fn order_by_all(&mut self, columns: usize) -> String {
        let mut positions: Vec<_> = (1..=columns).collect();
        let mut order = Vec::new();
        while !positions.is_empty() {
            let position = positions.swap_remove(self.rng.below(positions.len()));
            order.push(format!("{position}{}", self.direction()));
        }
        let mut sql = format!(" ORDER BY {}", order.join(", "));
        if self.rng.one_in(3) {
            sql += &format!(" LIMIT {}", self.rng.below(ROWS));
        }
        if self.rng.one_in(4) {
            sql += &format!(" OFFSET {}", self.rng.below(10));
        }
        sql
    }

    /// The first row for each value of something.
    pub fn distinct_on_query(&mut self) -> Query {
        let from = self.from();
        let keys: Vec<_> = match self.joined {
            1 => vec!["k".into()],
            n => (0..n).map(|n| format!("t{n}.k")).collect(),
        };
        let mut on: Vec<_> = (0..1 + self.rng.below(2))
            .map(|_| {
                let ty = self.rng.pick(&TYPES);
                match self.rng.one_in(3) {
                    // Constants are something else in ORDER BY, and a subquery is only the same as itself.
                    true => format!("(coalesce({0}, {0}) IS NULL)", self.column(ty.column())),
                    false => self.column(ty.column()),
                }
            })
            .collect();
        let ty = self.rng.pick(&TYPES);
        let mut output = keys.clone();
        output.push(match self.rng.one_in(4) {
            true => self.window_call(&keys),
            false => self.expression(ty, 2),
        });
        let mut sql = format!(
            "SELECT DISTINCT ON ({}) {}",
            on.join(", "),
            output.join(", ")
        );
        sql += &format!(" FROM {from}");
        if self.rng.one_in(2) {
            sql += &format!(" WHERE {}", self.filter());
        }
        if self.rng.one_in(2) {
            on.reverse();
        }
        let mut order = on;
        if self.rng.one_in(2) {
            order.push(self.expression(ty, 1));
        }
        order.extend(keys);
        let order = order
            .iter()
            .map(|by| format!("{by}{}", self.direction()))
            .collect::<Vec<_>>();
        sql += &format!(" ORDER BY {}", order.join(", "));
        if self.rng.one_in(3) {
            sql += &format!(" LIMIT {}", self.rng.below(10));
        }
        if self.rng.one_in(4) {
            sql += &format!(" OFFSET {}", self.rng.below(5));
        }
        self.finish(sql, false)
    }

    /// Different rows, or different results of groups.
    pub fn distinct_query(&mut self) -> Query {
        let from = self.from();
        let count = 1 + self.rng.below(3);
        let is_grouped = self.rng.one_in(3);
        let output: Vec<_> = (0..count)
            .map(|_| {
                let ty = self.rng.pick(&TYPES);
                match is_grouped {
                    true => {
                        let f = self.rng.pick(&["count", "min", "max"]);
                        let ty = self.rng.pick(&[Int2, Int4, Int8, Text, Timestamptz, Date]);
                        format!("{f}({})", self.sensible(ty, 1))
                    }
                    false => self.compared(ty, 2),
                }
            })
            .collect();
        let mut sql = format!("SELECT DISTINCT {} FROM {from}", output.join(", "));
        if self.rng.one_in(2) {
            sql += &format!(" WHERE {}", self.filter());
        }
        if is_grouped {
            let ty = self.rng.pick(&TYPES);
            sql += &format!(" GROUP BY {}", self.column(ty.column()));
        }
        let unordered = self.rng.one_in(3);
        if !unordered {
            sql += &self.order_by_all(count);
        }
        self.finish(sql, unordered)
    }

    /// `UNION`, `INTERSECT` and `EXCEPT` of a few queries.
    pub fn operation_query(&mut self) -> Query {
        let count = 1 + self.rng.below(3);
        let types: Vec<_> = (0..count).map(|_| self.rng.pick(&TYPES)).collect();
        let mut sql = self.operand(&types);
        for _ in 0..1 + self.rng.below(3) {
            let (op, other) = (self.operator(), self.operand(&types));
            sql = match self.rng.below(5) {
                0 => format!("({sql}) {op} {other}"),
                1 => format!("{other} {op} ({sql})"),
                2 => format!("({sql}{}) {op} {other}", self.order_by_all(count)),
                _ => format!("{sql} {op} {other}"),
            };
        }
        let unordered = self.rng.one_in(3);
        if !unordered {
            sql += &self.order_by_all(count);
        }
        self.finish(sql, unordered)
    }

    fn operand(&mut self, types: &[Ty]) -> String {
        let from = self.from();
        let output: Vec<_> = types
            .iter()
            .map(|ty| {
                // Columns have equal values more often.
                let ty = match ty {
                    Int2 | Int4 | Int8 => self.rng.pick(&INTEGERS),
                    ty => *ty,
                };
                match self.rng.below(12) {
                    0 => "NULL".into(),
                    1..=6 if ty != Numeric => self.column(ty.column()),
                    _ => self.compared(ty, 2),
                }
            })
            .collect();
        let distinct = self.rng.pick(&["", "", "", "DISTINCT "]);
        let sql = format!("SELECT {distinct}{} FROM {from}", output.join(", "));
        match self.rng.one_in(3) {
            true => sql,
            false => format!("{sql} WHERE {}", self.filter()),
        }
    }

    fn aggregate(&mut self) -> String {
        let aggregate = match self.rng.one_in(6) {
            true => {
                let (f, ty) = match self.rng.below(3) {
                    0 => (self.rng.pick(&["sum", "avg"]), self.rng.pick(&INTEGERS)),
                    1 => ("max", self.rng.pick(&INTEGERS)),
                    _ => ("count", self.rng.pick(&TYPES)),
                };
                format!("{f}(DISTINCT {})", self.sensible(ty, 1))
            }
            false if self.rng.one_in(5) => self.list_aggregate(),
            false => self.aggregate_of_all(),
        };
        match self.rng.one_in(8) {
            true => format!("{aggregate} FILTER (WHERE {})", self.condition(1)),
            false => aggregate,
        }
    }

    /// An aggregate that puts values together, in an order that doesn't leave a choice.
    fn list_aggregate(&mut self) -> String {
        // Equal numbers can look different.
        let ty = self
            .rng
            .pick(&[Bool, Int2, Int4, Int8, Text, Uuid, Timestamptz, Date]);
        let value = self.sensible(ty, 1);
        let distinct = self.rng.pick(&["", "", "DISTINCT "]);
        let direction = self.direction();
        match ty {
            Text => format!("string_agg({distinct}{value}, '; ' ORDER BY {value}{direction})"),
            _ => format!("array_agg({distinct}{value} ORDER BY {value}{direction})"),
        }
    }

    /// A window function of the rows with these keys.
    fn window_call(&mut self, keys: &[String]) -> String {
        let ty = self.rng.pick(&TYPES);
        // Without all keys in its order, only these are well defined.
        let is_whole = !self.repeats && self.rng.one_in(2);
        let call = match self.rng.below(if is_whole { 8 } else { 3 }) {
            0 => self.rng.pick(&["rank()", "dense_rank()"]).into(),
            1 | 2 => {
                let aggregate = self.aggregate_of_all();
                match self.rng.one_in(6) {
                    true => format!("{aggregate} FILTER (WHERE {})", self.condition(1)),
                    false => aggregate,
                }
            }
            3 => "row_number()".into(),
            4 => format!("ntile({})", 1 + self.rng.below(5)),
            5 => {
                let f = self.rng.pick(&["lag", "lead"]);
                let value = self.sensible(ty, 1);
                match self.rng.below(3) {
                    0 => format!("{f}({value})"),
                    1 => format!("{f}({value}, {})", self.rng.below(4)),
                    _ => {
                        let (away, other) = (self.sensible(Int2, 0), self.sensible(ty, 1));
                        format!("{f}({value}, {away}, {other})")
                    }
                }
            }
            6 => {
                let f = self.rng.pick(&["first_value", "last_value"]);
                format!("{f}({})", self.sensible(ty, 1))
            }
            _ => {
                let n = 1 + self.rng.below(4);
                format!("nth_value({}, {n})", self.sensible(ty, 1))
            }
        };
        let mut over = Vec::new();
        if self.rng.one_in(2) {
            let ty = self.rng.pick(&[Bool, Int2, Int4, Text, Date, Numeric]);
            let by = match self.rng.one_in(3) {
                true => self.sensible(ty, 1),
                false => self.column(ty.column()),
            };
            over.push(format!("PARTITION BY {by}"));
        }
        let mut order = Vec::new();
        if !is_whole && self.rng.one_in(4) {
            let ty = self.rng.pick(&[Int2, Int4, Int8, Numeric]);
            order.push(format!("{}{}", self.column(ty.column()), self.direction()));
            over.push(format!("ORDER BY {}", order.join(", ")));
            over.push(self.frame("RANGE"));
            return format!("{call} OVER ({})", over.join(" "));
        }
        for _ in 0..self.rng.below(3) {
            let ty = self.rng.pick(&TYPES);
            let by = match self.rng.one_in(3) {
                true => self.sensible(ty, 1),
                false => self.column(ty.column()),
            };
            order.push(format!("{by}{}", self.direction()));
        }
        if is_whole {
            order.extend_from_slice(keys);
        }
        if !order.is_empty() {
            over.push(format!("ORDER BY {}", order.join(", ")));
        }
        if self.rng.one_in(2) {
            match self.rng.one_in(2) {
                true if is_whole => over.push(self.frame("ROWS")),
                _ if !order.is_empty() => over.push(self.frame("GROUPS")),
                _ => {}
            }
        }
        format!("{call} OVER ({})", over.join(" "))
    }

    fn frame(&mut self, units: &str) -> String {
        let far = "9223372036854775807";
        let distance = |g: &mut Self| match g.rng.one_in(12) {
            true => far.to_string(),
            false => g.rng.below(5).to_string(),
        };
        let (a, b) = (distance(self), distance(self));
        let frames = [
            format!("{a} PRECEDING"),
            format!("BETWEEN {a} PRECEDING AND {b} FOLLOWING"),
            format!("BETWEEN {a} PRECEDING AND {b} PRECEDING"),
            format!("BETWEEN {a} FOLLOWING AND {b} FOLLOWING"),
            format!("BETWEEN {a} PRECEDING AND UNBOUNDED FOLLOWING"),
            format!("BETWEEN UNBOUNDED PRECEDING AND {b} FOLLOWING"),
            format!("BETWEEN UNBOUNDED PRECEDING AND {b} PRECEDING"),
            "BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING".into(),
            "UNBOUNDED PRECEDING".into(),
            "CURRENT ROW".into(),
        ];
        format!("{units} {}", self.rng.pick(&frames.each_ref()))
    }

    /// A window function of the groups with these keys.
    fn window_of_groups(&mut self, keys: &[String]) -> String {
        let ty = self.rng.pick(&[Int4, Text, Date]);
        let value = match self.rng.one_in(2) {
            true => "count(*)".into(),
            false => format!("max({})", self.sensible(ty, 1)),
        };
        let call = match self.rng.below(5) {
            0 => "row_number()".into(),
            1 => "rank()".into(),
            2 => format!("lag({value})"),
            3 => format!("first_value({value})"),
            _ => "sum(count(*))".into(),
        };
        let mut order = vec![format!("{value}{}", self.direction())];
        order.extend_from_slice(keys);
        let partition = match keys.first() {
            Some(key) if self.rng.one_in(3) => format!("PARTITION BY {key} "),
            _ => String::new(),
        };
        format!("{call} OVER ({partition}ORDER BY {})", order.join(", "))
    }

    fn aggregate_of_all(&mut self) -> String {
        match self.rng.below(6) {
            5 => {
                let f = self.rng.pick(&["bool_and", "bool_or", "every"]);
                format!("{f}({})", self.expression(Bool, 2))
            }
            0 => "count(*)".into(),
            1 => {
                let ty = self.rng.pick(&TYPES);
                format!("count({})", self.expression(ty, 2))
            }
            2 | 3 => {
                let f = self.rng.pick(&["sum", "avg"]);
                let ty = self.rng.pick(&[Int2, Int4, Int8, Numeric]);
                format!("{f}({})", self.expression(ty, 2))
            }
            _ => {
                let f = self.rng.pick(&["min", "max"]);
                let ty = self.rng.pick(&[Int2, Int4, Int8, Text, Timestamptz, Date]);
                format!("{f}({})", self.sensible(ty, 2))
            }
        }
    }

    /// An expression without a table.
    pub fn plain_query(&mut self) -> Query {
        let table = self.table.take();
        self.joined = 1;
        let ty = self.rng.pick(&TYPES);
        let sql = format!("SELECT {}", self.expression(ty, DEPTH + 1));
        self.table = table;
        self.finish(sql, false)
    }

    /// Changes, deletes or adds some rows, and returns them. `alone` if it is a transaction by itself.
    pub fn change(&mut self, alone: bool) -> Query {
        let table = self.table.unwrap();
        self.joined = 1;
        self.name = table.into();
        let mut sql = match self.rng.below(6) {
            5 => return self.copy(table, alone),
            0 => {
                let k = self.rng.below(ROWS + 10);
                let row = random_row(self.rng, k);
                if self.rng.one_in(2) {
                    return self.upsert(table, k, row);
                }
                let skip = match alone && self.rng.one_in(2) {
                    true => " ON CONFLICT DO NOTHING",
                    false => "",
                };
                return self.finish(format!("INSERT INTO {table} VALUES {row}{skip}"), false);
            }
            1 => format!("DELETE FROM {table}"),
            _ => {
                let mut set = self.assignments();
                if self.rng.one_in(4) {
                    let by = self.rng.pick(&["- 1", "+ 1", "+ 20", "* -1"]);
                    set.push(format!("k = k {by}"));
                }
                format!("UPDATE {table} SET {}", set.join(", "))
            }
        };
        // Without a condition once in a while. Otherwise the table would soon be empty.
        if !self.rng.one_in(30) {
            sql += &format!(" WHERE {}", self.filter());
            if self.rng.one_in(2) {
                let k = self.rng.below(ROWS);
                sql += &format!(" AND k BETWEEN {k} AND {}", k + 5);
            }
        }
        sql += " RETURNING *";
        self.finish(sql, true)
    }

    /// Inserts rows that a query has found.
    fn copy(&mut self, table: &str, alone: bool) -> Query {
        let source = self.source();
        self.name = "t".into();
        let mut output = vec![format!("k + {}", self.rng.pick(&[1, 20, 60]))];
        for ty in TYPES {
            output.push(match self.rng.one_in(3) {
                true => self.expression(ty, 2),
                false => ty.column().into(),
            });
        }
        let k = self.rng.below(ROWS);
        let filter = self.filter();
        let sql = format!(
            "INSERT INTO {table} AS t0 SELECT {} FROM {source} AS t WHERE {filter} AND k BETWEEN {k} AND {}",
            output.join(", "),
            k + 5
        );
        let end = match self.rng.below(3) {
            0 if alone => " ON CONFLICT DO NOTHING".into(),
            1 => self.on_conflict(),
            _ => String::new(),
        };
        self.finish(format!("{sql}{end} RETURNING *"), true)
    }

    /// What comes after `SET`.
    fn assignments(&mut self) -> Vec<String> {
        let mut types = TYPES.to_vec();
        let mut set = Vec::new();
        for _ in 0..1 + self.rng.below(3) {
            let ty = types.swap_remove(self.rng.below(types.len()));
            let value = match self.rng.below(6) {
                0 => "DEFAULT".into(),
                // It has the value from before, wherever it is in the list.
                _ => self.expression(ty, 2),
            };
            set.push(format!("{} = {value}", ty.column()));
        }
        set
    }

    /// Inserts this row and maybe another one, or changes those that are there.
    fn upsert(&mut self, table: &str, k: usize, row: String) -> Query {
        let mut rows = row;
        if self.rng.one_in(2) {
            // Once in a while it is the same key, which is an error.
            let other = (k + self.rng.below(ROWS)) % (ROWS + 10);
            rows += &format!(", {}", random_row(self.rng, other));
        }
        let update = self.on_conflict();
        let returning = self.rng.pick(&["", " RETURNING *"]);
        let sql = format!("INSERT INTO {table} AS t0 VALUES {rows}{update}{returning}");
        self.finish(sql, true)
    }

    /// Changes the rows that are there. The table has to be called `t0`.
    fn on_conflict(&mut self) -> String {
        // Its expressions name `t0` and `t1`, so the row that is there has to be one of them.
        self.joined = 2;
        // Poneglyph can't run a subquery for each of these rows.
        let (set, filter) = self.alone(|g| {
            let set = g.assignments().join(", ");
            let filter = match g.rng.one_in(2) {
                true => format!(" WHERE {}", g.filter()),
                false => String::new(),
            };
            (set, filter)
        });
        let update = format!("{set}{filter}").replace("t1.", "excluded.");
        format!(" ON CONFLICT (k) DO UPDATE SET {update}")
    }

    pub fn query(&mut self) -> Query {
        if self.rng.one_in(5) {
            return self.plain_query();
        }
        self.whole(|g| match g.rng.below(6) {
            0 | 1 => g.groups_query(),
            2 if g.rng.one_in(3) => g.distinct_on_query(),
            2 => g.distinct_query(),
            3 => g.operation_query(),
            _ => g.rows_query(),
        })
    }

    /// Puts a `WITH` before a whole statement once in a while.
    fn whole(&mut self, make: impl FnOnce(&mut Self) -> Query) -> Query {
        let mut query = None;
        let sql = self.with(|g| {
            let made = query.insert(make(g));
            std::mem::take(&mut made.sql)
        });
        Query {
            sql,
            ..query.expect("it was just made")
        }
    }
}

const ROWS: usize = 40;

/// The statements that make and fill a random table. Its key is `k`, and one value in five of its
/// other columns is null. It can have indexes, which must not change any answer.
pub fn random_table(rng: &mut Rng, name: &str) -> Vec<String> {
    let columns: Vec<_> = TYPES
        .iter()
        .map(|ty| format!("{} {}", ty.column(), ty.name()))
        .collect();
    let columns = columns.join(", ");
    let create = format!("CREATE TABLE {name} (k integer PRIMARY KEY, {columns})");
    let mut rows = Vec::new();
    for k in 0..rng.below(ROWS + 1) {
        rows.push(random_row(rng, k));
    }
    let mut statements = vec![create];
    // Several statements, so that the rows are in several transactions.
    for part in rows.chunks(7) {
        statements.push(format!("INSERT INTO {name} VALUES {}", part.join(", ")));
    }
    for _ in 0..rng.below(4) {
        let columns = (0..1 + rng.below(3)).map(|_| match rng.one_in(6) {
            true => "k",
            false => rng.pick(&TYPES).column(),
        });
        let columns = columns.collect::<Vec<_>>().join(", ");
        let index = format!("CREATE INDEX ON {name} ({columns})");
        // Before the rows, between them or after them.
        statements.insert(1 + rng.below(statements.len()), index);
    }
    statements
}

fn random_row(rng: &mut Rng, k: usize) -> String {
    let mut row = vec![k.to_string()];
    for ty in TYPES {
        row.push(if rng.one_in(5) {
            "NULL".into()
        } else {
            format!("'{}'", rng.pick(ty.values()))
        });
    }
    format!("({})", row.join(", "))
}

/// Changes of a random table and queries in between, without BEGIN and COMMIT. A single one must run
/// without them.
pub fn random_transaction(rng: &mut Rng, table: &str) -> Vec<Query> {
    let count = 1 + rng.below(6);
    let statements = (0..count).map(|_| {
        let wants_query = rng.one_in(3);
        let mut generator = Generator::new(rng, table, Constants::Literals);
        match wants_query {
            true => generator.query(),
            false => generator.whole(|g| g.change(count == 1)),
        }
    });
    statements.collect()
}
