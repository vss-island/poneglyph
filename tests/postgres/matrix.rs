//! Every operation with every combination of interesting values.
//!
//! Code that handles two ordinary numbers can still be wrong for the largest, the smallest, zero or
//! null. So each group takes the values at and next to every limit and tries all pairs.

/// Statements that belong together. They run in order.
pub struct Group {
    pub name: &'static str,
    pub about: &'static str,
    pub statements: Vec<String>,
}

const INT2: &[&str] = &["-32768", "-32767", "-1", "0", "1", "2", "32767"];
const INT4: &[&str] = &[
    "-2147483648",
    "-2147483647",
    "-1",
    "0",
    "1",
    "3",
    "2147483647",
];
const INT8: &[&str] = &[
    "-9223372036854775808",
    "-9223372036854775807",
    "-1",
    "0",
    "1",
    "10",
    "3037000500", // Its square is just too large.
    "9223372036854775807",
];
const NUMERIC: &[&str] = &[
    "-9223372036854775809",
    "-1.50",
    "-1",
    "-0.0001",
    "0",
    "0.000",
    "0.00000000000000000001",
    "0.5",
    "1",
    "1.000",
    "3",
    "9999",
    "10000",
    "99999999.99999999",
    "340282366920938463463374607431768211455",
];
const TEXT: &[&str] = &[
    "", " ", "A", "a", "a ", "ab", "b", "Z", "é", "É", "z", "☃", "10", "9",
];
const UUID: &[&str] = &[
    "00000000-0000-0000-0000-000000000000",
    "00000000-0000-0000-0000-000000000001",
    "01941f29-7c00-7aaa-bfff-ffffffffffff",
    "80000000-0000-0000-0000-000000000000",
    "ffffffff-ffff-ffff-ffff-ffffffffffff",
];
const TIMESTAMPTZ: &[&str] = &[
    "1969-12-31 23:59:59.999999+00",
    "1970-01-01 00:00:00+00",
    "2000-01-01 00:00:00+00",
    "2000-02-29 12:00:00.5+00",
    "9999-12-31 23:59:59.999999+00",
];
const DATE: &[&str] = &[
    "0001-01-01",
    "1969-12-31",
    "1970-01-01",
    "2000-02-29",
    "9999-12-31",
    "10000-01-01",
];

const REAL: &[&str] = &[
    "-Infinity",
    "-3.4028235e38",
    "-1.5",
    "-1e-45",
    "-0",
    "0",
    "0.1",
    "1",
    "16777216",
    "3.4028235e38",
    "Infinity",
    "NaN",
];
const DOUBLE: &[&str] = &[
    "-Infinity",
    "-1.7976931348623157e308",
    "-1.5",
    "-5e-324",
    "-0",
    "0",
    "0.1",
    "1",
    "9007199254740992",
    "1.7976931348623157e308",
    "Infinity",
    "NaN",
];
const TIMESTAMP: &[&str] = &[
    "0001-01-01 00:00:00",
    "1969-12-31 23:59:59.999999",
    "1970-01-01 00:00:00",
    "2000-02-29 12:00:00.5",
    "9999-12-31 23:59:59.999999",
];
const TIME: &[&str] = &[
    "00:00:00",
    "00:00:00.000001",
    "12:30:00.5",
    "23:59:59.999999",
    "24:00:00",
];
const BYTEA: &[&str] = &[
    "\\x", "\\x00", "\\x0000", "\\x00ff", "\\x01", "\\x61", "\\xff",
];

const INTERVAL: &[&str] = &[
    "-1 days",
    "-00:00:00.000001",
    "00:00:00",
    "04:05:06.7",
    "1 day",
    "1 mon -1 days",
    "1 mon",
    "1 year 2 mons 3 days",
];

const JSONB: &[&str] = &[
    "[]",
    "null",
    r#""""#,
    r#""a\"b""#,
    "0",
    "1.50",
    "false",
    "true",
    r#"[1, "a"]"#,
    "{}",
    r#"{"a": 1}"#,
    r#"{"b": null, "aa": [{}]}"#,
];

const TYPES: &[(&str, &[&str])] = &[
    ("boolean", &["false", "true"]),
    ("smallint", INT2),
    ("integer", INT4),
    ("bigint", INT8),
    ("numeric", NUMERIC),
    ("text", TEXT),
    ("uuid", UUID),
    ("timestamptz", TIMESTAMPTZ),
    ("date", DATE),
    ("real", REAL),
    ("double precision", DOUBLE),
    ("timestamp", TIMESTAMP),
    ("time", TIME),
    ("bytea", BYTEA),
    ("interval", INTERVAL),
    ("jsonb", JSONB),
];

fn numbers() -> impl Iterator<Item = &'static (&'static str, &'static [&'static str])> {
    let names = [
        "smallint",
        "integer",
        "bigint",
        "numeric",
        "real",
        "double precision",
    ];
    TYPES.iter().filter(move |(name, _)| names.contains(name))
}

fn cast(value: &str, ty: &str) -> String {
    match value {
        "NULL" => format!("CAST(NULL AS {ty})"),
        _ => format!("CAST('{value}' AS {ty})"),
    }
}

/// The values of a type, and null.
fn all(ty: &str, values: &[&str]) -> Vec<String> {
    values
        .iter()
        .chain(&["NULL"])
        .map(|v| cast(v, ty))
        .collect()
}

pub fn groups() -> Vec<Group> {
    vec![
        arithmetic(),
        mixed_arithmetic(),
        dates(),
        comparison(),
        text_to_value(),
        casts(),
        logic(),
        like(),
        functions(),
        lists(),
        aggregates(),
        sorting(),
        limits(),
        columns(),
    ]
}

fn arithmetic() -> Group {
    let mut statements = Vec::new();
    for (ty, values) in numbers() {
        let values = all(ty, values);
        for a in &values {
            statements.push(format!("SELECT -{a}, +{a}"));
            statements.push(format!("SELECT abs({a})"));
            for b in &values {
                for op in ["+", "-", "*", "/", "%"] {
                    statements.push(format!("SELECT {a} {op} {b}"));
                }
            }
        }
    }
    Group {
        name: "arithmetic",
        about: "Arithmetic on every pair of values at and near the limits of each type.",
        statements,
    }
}

fn mixed_arithmetic() -> Group {
    let mut statements = Vec::new();
    for (a, values_a) in numbers() {
        for (b, values_b) in numbers().filter(|(b, _)| b != a) {
            for (x, y) in [(0, 0), (0, values_b.len() - 1), (values_a.len() - 1, 2)] {
                let (x, y) = (cast(values_a[x], a), cast(values_b[y], b));
                for op in ["+", "-", "*", "/", "%"] {
                    statements.push(format!("SELECT {x} {op} {y}"));
                }
                statements.push(format!("SELECT {x} < {y}, {x} = {y}, {x} > {y}"));
                statements.push(format!("SELECT coalesce({x}, {y})"));
                statements.push(format!("SELECT {x} IN ({y}, {x})"));
            }
        }
    }
    // The parser decides the type of a plain number by its size.
    for n in [
        "2147483647",
        "2147483648",
        "9223372036854775807",
        "9223372036854775808",
        "0.10",
        ".5",
        "1e3",
        "1.5e-3",
    ] {
        for op in ["+", "-", "*", "/"] {
            statements.push(format!("SELECT {n} {op} 2"));
        }
        statements.push(format!("SELECT -{n}, {n} + '1'"));
    }
    Group {
        name: "mixed_arithmetic",
        about: "Operations on two different number types, and the types of plain numbers.",
        statements,
    }
}

/// Dates with numbers of days, with each other and with times.
fn dates() -> Group {
    let mut statements = Vec::new();
    for a in all("date", DATE) {
        for n in ["0", "1", "-1", "31", "2147483647", "-2147483648"] {
            let n = cast(n, "integer");
            // Postgres has the years before 1, which are for another test.
            if !a.contains("0001") && !n.contains("-2147483648") {
                statements.push(format!("SELECT {a} + {n}, {n} + {a}"));
            }
        }
        statements.push(format!("SELECT {a} - 0, {a} - CAST(-1 AS smallint)"));
        for b in all("date", DATE) {
            statements.push(format!("SELECT {a} - {b}"));
        }
        for time in all("timestamptz", TIMESTAMPTZ) {
            statements.push(format!(
                "SELECT {a} < {time}, {a} = {time}, {time} <= {a}, coalesce({a}, {time})"
            ));
        }
    }
    let day = cast("2026-01-31", "date");
    for sql in [
        "{} - '2026-01-01'",
        "'2026-03-01' - {}",
        "{} - NULL",
        "{} + '1'",
        "'1' + {}",
        "{} + NULL",
        "{} + CAST(1 AS bigint)",
        "{} + 1.0",
        "1 - {}",
        "{} + {}",
        "{} * 2",
        "{} / 2",
        "{} % 2",
        "- {}",
        "+ {}",
        "{} = 5",
        "{} = 'x'",
        "{} LIKE '2026%'",
        "abs({})",
        "current_date - current_date",
        "current_date = CAST(now() AS date)",
        // Each is compared with the first one alone, so this text is a day and not a time.
        "{} BETWEEN '2026-01-31 12:00' AND timestamptz '2026-02-01 00:00:00+00'",
        "{} BETWEEN timestamptz '2026-01-01 00:00:00+00' AND '2026-01-31 12:00'",
        "CASE {} WHEN '2026-01-31 12:00' THEN 1 WHEN timestamptz '2026-02-01 00:00:00+00' THEN 2 END",
        "{} IN ('2026-01-31 12:00', timestamptz '2026-02-01 00:00:00+00')",
    ] {
        statements.push(format!("SELECT {}", sql.replace("{}", &day)));
    }
    Group {
        name: "dates",
        about: "Dates with numbers of days, with each other and with times.",
        statements,
    }
}

fn comparison() -> Group {
    let mut statements = Vec::new();
    for (ty, values) in TYPES {
        let values = all(ty, values);
        for a in &values {
            for b in &values {
                statements.push(format!(
                    "SELECT {a} = {b}, {a} <> {b}, {a} < {b}, {a} <= {b}, {a} > {b}, {a} >= {b}, \
                     {a} IS DISTINCT FROM {b}, {a} IS NOT DISTINCT FROM {b}"
                ));
            }
        }
    }
    Group {
        name: "comparison",
        about: "Every comparison of every pair of values, for each type.",
        statements,
    }
}

/// Text that is, almost is, or isn't a value.
fn text_to_value() -> Group {
    let integers = [
        "",
        " ",
        "0",
        "-0",
        "+0",
        " 7 ",
        "\t7",
        "+7",
        "-7",
        "--7",
        "+-7",
        "- 7",
        "007",
        "7.0",
        "7.",
        "1e1",
        "7a",
        "a7",
        "32767",
        "32768",
        "-32768",
        "-32769",
        "2147483647",
        "2147483648",
        "-2147483648",
        "-2147483649",
        "9223372036854775807",
        "9223372036854775808",
        "-9223372036854775808",
        "-9223372036854775809",
        "99999999999999999999999999",
        "٣",
    ];
    let numerics = [
        "",
        ".",
        "-",
        "+",
        "0",
        "-0",
        "-0.00",
        ".5",
        "5.",
        "-.5",
        "+.5",
        "1.50",
        "0001.50",
        " 1.5 ",
        "1e3",
        "1E3",
        "1e+3",
        "1e-3",
        "1.5e1",
        "1e",
        "e1",
        "1e1.5",
        "1..5",
        "1.5.5",
        "1,000",
        "1 000",
        "1e-16383",
        "1e-16384",
        "1e131071",
        "1e131072",
        "1e99999999999",
        "1e-99999999999",
    ];
    let booleans = [
        "", "t", "T", "true", "TRUE", " true ", "yes", "y", "on", "1", "f", "false", "no", "n",
        "off", "0", "o", "2", "truee", "null", "01",
    ];
    let uuids = [
        "",
        "01941f29-7c00-7aaa-bfff-ffffffffffff",
        "01941F29-7C00-7AAA-BFFF-FFFFFFFFFFFF",
        "01941f297c007aaabfffffffffffffff",
        "{01941f29-7c00-7aaa-bfff-ffffffffffff}",
        "01941f29-7c00-7aaa-bfff-fffffffffff",
        "01941f29-7c00-7aaa-bfff-fffffffffffff",
        "01941f29-7c00-7aaa-bfff-ffffffffffyg",
        "urn:uuid:01941f29-7c00-7aaa-bfff-ffffffffffff",
        "{01941f29-7c00-7aaa-bfff-ffffffffffff",
    ];
    let timestamps = [
        "",
        "2026-12-28",
        "2026-12-28 05:55",
        "2026-12-28 05:55:38",
        "2026-12-28T05:55:38Z",
        "2026-12-28 05:55:38.123456+00",
        "2026-12-28 05:55:38.1234564+00",
        "2026-12-28 05:55:38.1234565+00",
        "2026-12-28 05:55:38.1234567+00",
        "2026-12-28 05:55:38.9999999+00",
        "2026-12-28 05:55:38+05:30",
        "2026-12-28 05:55:38-08",
        "2026-12-28 05:55:38 +02:00",
        "2026-12-28 05:55:60",
        "2026-12-28 05:60:00",
        "2026-12-28 24:00:00",
        "2026-12-28 24:00:00+05:30",
        "2026-12-28 24:00:00-08",
        "2026-12-28 24:00:01",
        "2026-12-28 24:01:00+00",
        "2026-12-28 25:00:00",
        "2026-02-29",
        "2024-02-29",
        "1900-02-29",
        "2000-02-29",
        "2026-13-01",
        "2026-00-01",
        "2026-01-32",
        "2026-01-00",
        "0001-01-01",
        "0000-01-01",
        "not a date",
    ];
    let mut statements = Vec::new();
    let mut add = |ty: &str, texts: &[&str]| {
        for text in texts {
            statements.push(format!("SELECT CAST('{text}' AS {ty})"));
            // This one is converted when it runs, not when the statement is read.
            statements.push(format!("SELECT CAST(CAST('{text}' AS text) AS {ty})"));
        }
    };
    for ty in ["smallint", "integer", "bigint"] {
        add(ty, &integers);
    }
    add("numeric", &numerics);
    add("boolean", &booleans);
    add("uuid", &uuids);
    add("timestamptz", &timestamps);
    add("date", &timestamps);
    let dates = [
        " 2026-12-28 ",
        "2026-1-5",
        "2026-12-28T23:55:38-08",
        "2026-12-28 05:55",
        "2026-12-28 05:55:38 foo",
        "2026-12-28 24:00",
        "2026-02-30 24:00:01",
        "262142-12-31 24:00:00",
        "262142-12-31 23:00:00-05",
        "0001-01-01 00:00:00+05",
        "262142-12-31 24:00:01",
        "2026-12-28x",
        "2026-02-29x",
        "2026-12",
        "26-12-28",
        "10000-02-29",
        "",
    ];
    add("date", &dates);
    Group {
        name: "text_to_value",
        about: "Text that is, almost is, or isn't a value of each type.",
        statements,
    }
}

fn casts() -> Group {
    let mut statements = Vec::new();
    for (from, values) in TYPES {
        for (to, _) in TYPES {
            for value in all(from, values) {
                // Poneglyph has no such numerics.
                if *to == "numeric" && (value.contains("NaN") || value.contains("Infinity")) {
                    continue;
                }
                statements.push(format!("SELECT CAST({value} AS {to})"));
            }
        }
    }
    // Halves are rounded away from zero, and rounding can leave the range.
    for n in ["0.4", "0.5", "1.5", "2.5", "-0.4", "-0.5", "-1.5", "-2.5"] {
        statements.push(format!("SELECT CAST({n} AS integer)"));
    }
    for (n, ty) in [
        ("32767.4", "smallint"),
        ("32767.5", "smallint"),
        ("-32768.4", "smallint"),
        ("-32768.5", "smallint"),
        ("2147483647.4", "integer"),
        ("2147483647.5", "integer"),
        ("-2147483648.5", "integer"),
        ("9223372036854775807.4", "bigint"),
        ("9223372036854775807.5", "bigint"),
        ("-9223372036854775808.5", "bigint"),
    ] {
        statements.push(format!("SELECT CAST({n} AS {ty})"));
    }
    Group {
        name: "casts",
        about: "Every value cast to every type.",
        statements,
    }
}

fn logic() -> Group {
    let values = ["true", "false", "CAST(NULL AS boolean)"];
    let mut statements = Vec::new();
    for a in values {
        statements.push(format!(
            "SELECT NOT {a}, {a} IS TRUE, {a} IS NOT TRUE, {a} IS FALSE, {a} IS NOT FALSE, \
             {a} IS NULL, {a} IS NOT NULL"
        ));
        for b in values {
            statements.push(format!("SELECT {a} AND {b}, {a} OR {b}"));
            statements.push(format!("SELECT NOT ({a} AND {b}), NOT {a} OR NOT {b}"));
            for c in values {
                statements.push(format!(
                    "SELECT {a} AND {b} OR {c}, {a} OR {b} AND {c}, ({a} OR {b}) AND {c}, \
                     CASE WHEN {a} THEN {b} ELSE {c} END, CASE WHEN {a} THEN {b} WHEN {b} THEN {c} END"
                ));
            }
        }
    }
    Group {
        name: "logic",
        about: "Truth tables with null.",
        statements,
    }
}

fn like() -> Group {
    let texts = [
        "", "a", "A", "ab", "aab", "abab", "a%b", "a_b", "a\\b", "é", "É☃", "aXbXc",
    ];
    let patterns = [
        "", "%", "%%", "_", "__", "a", "a%", "%b", "%a%", "%ab", "a_b", "a\\%b", "a\\_b", "a\\\\b",
        "_%_", "%a%b%", "é", "É%", "%X%c", "\\a", "a\\", "%\\",
    ];
    let mut statements = Vec::new();
    for text in texts {
        for pattern in patterns {
            for op in ["LIKE", "ILIKE", "NOT LIKE"] {
                statements.push(format!("SELECT '{text}' {op} '{pattern}'"));
            }
        }
    }
    for (a, b) in [("NULL", "'a'"), ("'a'", "NULL"), ("NULL", "NULL")] {
        statements.push(format!("SELECT {a} LIKE {b}, {a} NOT ILIKE {b}"));
    }
    Group {
        name: "like",
        about: "Every text against every pattern.",
        statements,
    }
}

fn functions() -> Group {
    let mut statements = Vec::new();
    for text in all("text", TEXT) {
        statements.push(format!(
            "SELECT lower({text}), upper({text}), length({text})"
        ));
        for other in all("text", &["", "x", "☃"]) {
            statements.push(format!("SELECT {text} || {other}"));
        }
        statements.push(format!("SELECT {text} || 5, 5 || {text}, {text} || NULL"));
    }
    for (ty, values) in TYPES {
        let value = cast(values[1], ty);
        let null = cast("NULL", ty);
        statements.push(format!(
            "SELECT coalesce({value}), coalesce({null}, {value}), coalesce({null}, {null})"
        ));
        statements.push(format!("SELECT coalesce({value}, {null}) IS NULL"));
        statements.push(format!("SELECT {value} || 'x'"));
        for call in ["lower", "upper", "length", "abs"] {
            statements.push(format!("SELECT {call}({value})"));
        }
    }
    for call in [
        "abs()",
        "abs(1, 2)",
        "lower()",
        "upper('a', 'b')",
        "nope(1)",
    ] {
        statements.push(format!("SELECT {call}"));
    }
    Group {
        name: "functions",
        about: "Functions with every type, with null and with the wrong number of arguments.",
        statements,
    }
}

/// IN, BETWEEN and CASE compare one value with several.
fn lists() -> Group {
    let mut statements = Vec::new();
    let null = "CAST(NULL AS integer)"; // Postgres takes a plain null for text here.
    let values = [null, "1", "2", "3"];
    for a in values {
        for b in values {
            for c in values {
                statements.push(format!(
                    "SELECT {a} IN ({b}, {c}), {a} NOT IN ({b}, {c}), \
                     CASE {a} WHEN {b} THEN 'b' WHEN {c} THEN 'c' ELSE 'none' END"
                ));
                statements.push(format!(
                    "SELECT {a} BETWEEN {b} AND {c}, {a} NOT BETWEEN {b} AND {c}"
                ));
            }
        }
    }
    // What isn't needed must not fail.
    for sql in [
        "SELECT CASE WHEN true THEN 1 ELSE 1 / CAST('1' AS integer) END",
        "SELECT CASE 1 WHEN 1 THEN 'one' WHEN 2 THEN 'two' END",
        "SELECT CASE 3 WHEN 1 THEN 'one' WHEN 2 THEN 'two' END",
        "SELECT CASE WHEN false THEN 1 END IS NULL",
        "SELECT CASE WHEN true THEN 1 ELSE 2.50 END",
        "SELECT CASE WHEN false THEN 1 ELSE 2.50 END",
        "SELECT CASE WHEN 1 THEN 2 END",
        "SELECT CASE 1 WHEN 'a' THEN 2 END",
        "SELECT CASE WHEN true THEN 1 ELSE 'a' END",
        "SELECT 1 IN (1, 2.5)",
        "SELECT 1 IN ('1', '2')",
        "SELECT 1 IN ('x')",
        "SELECT 1 IN (true)",
        "SELECT 1 BETWEEN '0' AND 2.5",
    ] {
        statements.push(sql.into());
    }
    Group {
        name: "lists",
        about: "IN, BETWEEN and CASE with every combination of equal, different and null.",
        statements,
    }
}

fn aggregates() -> Group {
    let mut statements = Vec::new();
    for (index, (ty, values)) in TYPES.iter().enumerate() {
        let number = numbers().any(|(name, _)| name == ty);
        let ty_name = ty.split(' ').next().unwrap();
        let table = format!("agg_{ty_name}");
        statements.push(format!(
            "CREATE TABLE {table} (k integer PRIMARY KEY, g integer, v {ty})"
        ));
        // Four groups: every value, one value several times, only nulls, and nulls with a value.
        // Which one of 0 and -0 stands for both is not defined.
        let is_one = |value: &&str| !numbers().any(|(name, _)| name == ty) || **value != *"-0";
        let values: Vec<_> = values.iter().copied().filter(is_one).collect();
        let mut rows: Vec<String> = (0..)
            .zip(all(ty, &values))
            .map(|(k, v)| format!("({k}, 1, {v})"))
            .collect();
        let one = cast(values[1], ty);
        rows.extend((100..103).map(|k| format!("({k}, 2, {one})")));
        rows.extend((200..202).map(|k| format!("({k}, 3, NULL)")));
        rows.push(format!("(300, NULL, {one})"));
        rows.push("(301, NULL, NULL)".into());
        statements.push(format!("INSERT INTO {table} VALUES {}", rows.join(", ")));

        let mut calls = vec!["count(*)", "count(v)"];
        // Postgres 16 has no min and max of these.
        if !["boolean", "uuid", "bytea"].contains(ty) {
            calls.extend(["min(v)", "max(v)"]);
        }
        if number {
            calls.extend(["sum(v)", "avg(v)"]);
        } else if index % 2 == 0 {
            statements.push(format!("SELECT sum(v) FROM {table}"));
        }
        let calls = calls.join(", ");
        for filter in [
            "",
            "WHERE g = 2",
            "WHERE g = 3",
            "WHERE g = 4",
            "WHERE v IS NOT NULL",
        ] {
            statements.push(format!("SELECT {calls} FROM {table} {filter}"));
            statements.push(format!(
                "SELECT g, {calls} FROM {table} {filter} GROUP BY g ORDER BY g"
            ));
        }
        statements.push(format!(
            "SELECT g IS NULL, count(v) FROM {table} GROUP BY g IS NULL ORDER BY 1"
        ));
        // Which one of 1 and 1.000 stands for both is not defined.
        let v = if *ty == "numeric" {
            "v + 0.00000000000000000000"
        } else {
            "v"
        };
        statements.push(format!(
            "SELECT {v}, count(*) FROM {table} GROUP BY {v} ORDER BY {v}"
        ));
        statements.push(format!(
            "SELECT g FROM {table} GROUP BY g HAVING count(v) > 1 ORDER BY g"
        ));
    }
    for sql in [
        "SELECT count(*), sum(v) FROM agg_integer HAVING count(*) > 1000",
        "SELECT sum(v) + 1, -min(v), max(g) FROM agg_smallint",
        "SELECT sum(v + 1) FROM agg_smallint WHERE k < 3",
        "SELECT g + 1, count(*) FROM agg_text GROUP BY g + 1 ORDER BY g + 1",
        "SELECT g AS x, count(*) FROM agg_text GROUP BY x ORDER BY x DESC",
        "SELECT g, count(*) FROM agg_text GROUP BY 1 ORDER BY 2, 1",
        "SELECT v FROM agg_text GROUP BY g",
        "SELECT g FROM agg_text HAVING count(*) > 1",
        "SELECT count(count(*)) FROM agg_text",
        "SELECT g FROM agg_text WHERE count(*) > 1",
        "SELECT count(*)",
        "SELECT sum(1), max('a')",
    ] {
        statements.push(sql.into());
    }
    Group {
        name: "aggregates",
        about: "Aggregates over extreme values, equal values, nulls and nothing at all.",
        statements,
    }
}

fn sorting() -> Group {
    let mut statements = vec![
        "CREATE TABLE s (k integer PRIMARY KEY, a integer, b text)".to_string(),
        "INSERT INTO s VALUES (1, 2, 'x'), (2, NULL, 'y'), (3, 1, NULL), (4, 2, 'X'), \
         (5, 1, 'é'), (6, NULL, NULL), (7, -5, ''), (8, 2, 'x')"
            .into(),
    ];
    let orders = [
        "",
        " ASC",
        " DESC",
        " NULLS FIRST",
        " NULLS LAST",
        " ASC NULLS FIRST",
        " DESC NULLS LAST",
    ];
    for a in orders {
        for b in orders {
            statements.push(format!("SELECT k, a, b FROM s ORDER BY a{a}, b{b}, k"));
        }
        statements.push(format!("SELECT k FROM s ORDER BY a + k{a}, k DESC"));
        statements.push(format!(
            "SELECT a, count(*) FROM s GROUP BY a ORDER BY a{a}"
        ));
        statements.push(format!(
            "SELECT a FROM s GROUP BY a ORDER BY count(*){a}, a"
        ));
        for (ty, values) in TYPES {
            let table = format!("sort_{}", ty.replace(' ', "_"));
            if a.is_empty() {
                statements.push(format!(
                    "CREATE TABLE {table} (k integer PRIMARY KEY, v {ty})"
                ));
                let rows: Vec<_> = all(ty, values)
                    .iter()
                    .enumerate()
                    .map(|(k, v)| format!("({}, {v})", k * 7 % 16))
                    .collect();
                statements.push(format!("INSERT INTO {table} VALUES {}", rows.join(", ")));
            }
            statements.push(format!("SELECT v FROM {table} ORDER BY v{a}, k"));
        }
    }
    for sql in [
        "SELECT a AS b, b AS a FROM s ORDER BY a NULLS FIRST, k",
        "SELECT k AS x, a AS x FROM s ORDER BY x",
        "SELECT k FROM s ORDER BY 2",
        "SELECT k FROM s ORDER BY 0",
        "SELECT k FROM s ORDER BY nope",
        "SELECT k, -k FROM s ORDER BY 2",
    ] {
        statements.push(sql.into());
    }
    Group {
        name: "sorting",
        about: "Every direction and place for nulls, on two keys and on each type.",
        statements,
    }
}

fn limits() -> Group {
    let mut statements = vec![
        "CREATE TABLE l (k integer PRIMARY KEY)".to_string(),
        "INSERT INTO l VALUES (1), (2), (3), (4), (5)".into(),
    ];
    let counts = ["0", "1", "4", "5", "6", "NULL", "9223372036854775807", "-1"];
    for limit in counts {
        statements.push(format!("SELECT k FROM l ORDER BY k LIMIT {limit}"));
        statements.push(format!("SELECT k FROM l ORDER BY k OFFSET {limit}"));
        statements.push(format!("SELECT count(*) FROM l LIMIT {limit}"));
        for offset in counts {
            statements.push(format!(
                "SELECT k FROM l ORDER BY k DESC LIMIT {limit} OFFSET {offset}"
            ));
        }
    }
    for limit in [
        "1 + 1",
        "ALL",
        "'2'",
        "'x'",
        "1.5",
        "2.5",
        "9223372036854775808",
        "1/0",
    ] {
        statements.push(format!("SELECT k FROM l ORDER BY k LIMIT {limit}"));
    }
    Group {
        name: "limits",
        about: "LIMIT and OFFSET at zero, at the number of rows, next to it and far beyond.",
        statements,
    }
}

/// What a column accepts and what it stores.
fn columns() -> Group {
    let mut statements = Vec::new();
    let mut key = 0;
    let mut try_values = |name: &str, ty: &str, values: &[&str]| {
        statements.push(format!(
            "CREATE TABLE {name} (k integer PRIMARY KEY, v {ty})"
        ));
        for value in values {
            key += 1;
            statements.push(format!("INSERT INTO {name} VALUES ({key}, {value})"));
        }
        statements.push(format!("SELECT v FROM {name} ORDER BY k"));
        statements.push(format!("SELECT count(*) FROM {name} WHERE v IS NULL"));
    };
    let letters = [
        "''",
        "'a'",
        "'abc'",
        "'abcd'",
        "'abc '",
        "'abc  '",
        "'é☃é'",
        "'é☃éx'",
        "NULL",
        "123",
    ];
    try_values("varchar3", "varchar(3)", &letters);
    try_values("varchar1", "varchar(1)", &letters);
    try_values("varchar_any", "varchar", &letters);
    let decimals = [
        "0", "0.004", "0.005", "-0.005", "9.99", "9.994", "9.995", "-9.995", "10", "999.99",
        "999.994", "999.995", "1000", "'1e2'", "NULL", "'x'", "true",
    ];
    try_values("numeric_5_2", "numeric(5, 2)", &decimals);
    try_values("numeric_3_2", "numeric(3, 2)", &decimals);
    try_values("numeric_4", "numeric(4)", &decimals);
    try_values("numeric_any", "numeric", &decimals);
    let integers = [
        "32767",
        "32768",
        "-32768",
        "-32769",
        "2147483647",
        "2147483648",
        "0.5",
        "1.5",
        "'7'",
        "'7.5'",
        "true",
        "NULL",
        "9223372036854775807",
        "9223372036854775808",
    ];
    try_values("int2_column", "smallint", &integers);
    try_values("int4_column", "integer", &integers);
    try_values("int8_column", "bigint", &integers);
    try_values(
        "bool_column",
        "boolean",
        &["true", "'yes'", "1", "'2'", "NULL"],
    );
    try_values(
        "not_null",
        "integer NOT NULL DEFAULT 5",
        &["1", "NULL", "DEFAULT"],
    );
    Group {
        name: "columns",
        about: "Values that just fit into a column, and values that just don't.",
        statements,
    }
}
