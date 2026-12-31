use super::super::error::code;
use super::super::expr::Function;
use super::super::testing::{catalog, insert, no_tables, plan, plan_with, refusal, select, shop};
use super::super::value::Value;
use super::from::MAX_TABLES;
use super::parse::after_comments;
use super::query::MAX_OUTPUT;
use super::*;

#[test]
fn comments_before_a_statement_are_skipped() {
    for (sql, rest) in [
        ("SELECT", "SELECT"),
        (" \n\tSELECT", "SELECT"),
        ("-- a\n-- b\nSELECT -- c", "SELECT -- c"),
        ("-- only a comment", ""),
        ("/* a */SELECT", "SELECT"),
        ("/* a /* b */ c */ SELECT", "SELECT"),
        ("/* a */ -- b\n /* c */ SELECT", "SELECT"),
        ("/* ☃ */ SELECT", "SELECT"),
        ("/* never closed /* */", ""),
        ("- 1", "- 1"),
        ("", ""),
    ] {
        assert_eq!(after_comments(sql), rest, "{sql}");
    }
}

#[test]
fn a_backup_needs_an_absolute_folder_and_nothing_else() {
    for sql in [
        "BACKUP TO '/a b'",
        "backup to '/a b';;",
        "/* x */ Backup\nTo -- y\n '/a b' ;",
    ] {
        match backup(sql) {
            Some(Ok(Plan::Backup(folder))) => assert_eq!(folder, PathBuf::from("/a b"), "{sql}"),
            other => panic!("{sql}: {other:?}"),
        }
    }
    for (sql, code) in [
        ("BACKUP TO 'a'", code::INVALID_PARAMETER),
        ("BACKUP TO ''", code::INVALID_PARAMETER),
        ("BACKUP", code::SYNTAX),
        ("BACKUP '/a'", code::SYNTAX),
        ("BACKUP TO /a", code::SYNTAX),
        ("BACKUP TO \"/a\"", code::SYNTAX),
        ("BACKUP \"to\" '/a'", code::SYNTAX),
        ("BACKUP TO '/a'; SELECT 1", code::SYNTAX),
        ("BACKUPS TO '/a'", code::SYNTAX),
    ] {
        match backup(sql) {
            Some(Err(e)) => assert_eq!(e.code, code, "{sql}"),
            other => panic!("{sql}: {other:?}"),
        }
    }
    for sql in ["", "SELECT 1", "☃☃☃", "SELECT 'BACKUP TO'", "BACKUP TO '/a"] {
        assert!(backup(sql).is_none(), "{sql}");
    }
}

/// Everything here would take a level of the stack for each part, or doesn't although it is long.
#[test]
fn only_deep_nesting_is_refused() {
    let depth = |sql: &str| parse(sql).map(|_| ()).map_err(|e| e.code);
    let too_complex = Err(code::TOO_COMPLEX.into());
    let sum = |terms: usize| vec!["1"; terms].join("+");
    assert_eq!(depth(&format!("SELECT {}", sum(900))), Ok(()));
    assert_eq!(depth(&format!("SELECT {}", sum(1_100))), too_complex);
    // Parts of a list are next to each other, but a deep one counts for what comes after the list.
    let list = vec![sum(200); 50].join(", ");
    assert_eq!(depth(&format!("SELECT {list}")), Ok(()));
    assert_eq!(depth(&format!("SELECT 1 IN ({list})")), Ok(()));
    let deep = sum(700);
    assert_eq!(
        depth(&format!("SELECT coalesce({deep}, 1) + {deep}")),
        too_complex
    );
    assert_eq!(
        depth(&format!("SELECT coalesce({deep}, 1), {deep}")),
        Ok(())
    );
    // Statements are separate.
    assert_eq!(depth(&vec!["SELECT 1+1"; 1_000].join(";")), Ok(()));
    let unions = |count| vec!["SELECT 1"; count].join(" UNION ");
    assert_eq!(depth(&unions(100)), Ok(()));
    assert_eq!(depth(&unions(101)), too_complex);
    let tables = |count| vec!["TABLE t"; count].join(" UNION ");
    assert_eq!(depth(&tables(100)), Ok(()));
    assert_eq!(depth(&tables(101)), too_complex);
    let nested =
        |start: &str, count| format!("SELECT {}1{}", start.repeat(count), ")".repeat(count));
    assert_eq!(depth(&nested("(", 290)), Ok(()));
    assert_eq!(depth(&nested("(", 310)), too_complex);
    assert_eq!(depth(&nested("1 IN (SELECT ", 99)), Ok(()));
}

#[test]
fn columns_are_named_as_in_postgres() {
    let shop = shop();
    for (list, names) in [
        ("id, items.name, \"id\"", "id name id"),
        (
            "1, 'a', id + 1, NOT true",
            "?column? ?column? ?column? ?column?",
        ),
        ("id AS \"Id\", id AS ID, id one", "Id id one"),
        ("lower(name), pg_catalog.upper(name)", "lower upper"),
        (
            "1::int, 1::bigint, 1::int2, '1'::bool",
            "int4 int8 int2 bool",
        ),
        ("1::text, 1::varchar, 1::numeric", "text varchar numeric"),
        ("id::text, (id)::text, lower(name)::text", "id id lower"),
        ("CASE WHEN true THEN 1 END", "case"),
        ("CASE WHEN true THEN 1 ELSE id END", "id"),
        (
            "now()::timestamptz, timestamptz '2026-01-01'",
            "now timestamptz",
        ),
        ("*, id", "id name price stock id"),
        ("items.*", "id name price stock"),
    ] {
        let select = select(&format!("SELECT {list} FROM items"), &shop);
        let found: Vec<_> = select.columns.iter().map(|c| &*c.name).collect();
        assert_eq!(found.join(" "), names, "{list}");
    }
}

#[test]
fn a_star_shows_merged_columns_once_and_first() {
    let shop = shop();
    for (from, names) in [
        (
            "items i, sales s",
            "id name price stock shop day id item count",
        ),
        (
            "sales JOIN items USING (id)",
            "id shop day item count name price stock",
        ),
        (
            "items JOIN items b USING (stock, id)",
            "stock id name price name price",
        ),
        ("items JOIN sales USING (id) JOIN people USING (id)", ""),
    ] {
        let sql = format!("SELECT * FROM {from}");
        if names.is_empty() {
            // An integer and a uuid.
            assert_eq!(refusal(&sql, &shop).0, code::TYPE_MISMATCH);
            continue;
        }
        let select = select(&sql, &shop);
        let found: Vec<_> = select.columns.iter().map(|c| &*c.name).collect();
        assert_eq!(found.join(" "), names, "{from}");
    }
}

#[test]
fn the_order_uses_what_the_output_has_already() {
    let shop = shop();
    let order = |sql: &str| -> Vec<String> {
        let order = select(sql, &shop).order.into_iter();
        let order = order.map(|o| {
            let by = match o.by {
                SortKey::Output(i) => format!("output {i}"),
                SortKey::Expr(e) => format!("{e:?}"),
            };
            let direction = if o.descending { "down" } else { "up" };
            let nulls = if o.nulls_first { "first" } else { "last" };
            format!("{by} {direction} {nulls}")
        });
        order.collect()
    };
    assert_eq!(
        order("SELECT name, id FROM items ORDER BY id, 1 DESC, stock"),
        [
            "output 1 up last",
            "output 0 down first",
            "Column(3) up last"
        ]
    );
    assert_eq!(
        order("SELECT id FROM items ORDER BY id NULLS FIRST, id DESC NULLS LAST"),
        ["output 0 up first", "output 0 down last"]
    );
    // An alias goes before a column, but only if it stands alone.
    assert_eq!(
        order("SELECT stock AS id FROM items ORDER BY id, id + 0"),
        [
            "output 0 up last",
            "Arith(Add, Column(0), Const(Int(0)), Int4) up last"
        ]
    );
    assert_eq!(
        refusal("SELECT id AS a, stock AS a FROM items ORDER BY a", &shop).0,
        code::AMBIGUOUS
    );
    // The same column twice is no question.
    order("SELECT id AS a, id AS a FROM items ORDER BY a");
    for position in ["0", "2", "99999999999999999999"] {
        let sql = format!("SELECT id FROM items ORDER BY {position}");
        assert_eq!(refusal(&sql, &shop).0, code::BAD_REFERENCE, "{sql}");
    }
}

#[test]
fn groups_can_be_named_in_several_ways() {
    let shop = shop();
    let keys = |sql: &str| select(sql, &shop).grouping.map(|g| g.keys);
    let column = |i| Some(vec![Expr::Column(i)]);
    assert_eq!(keys("SELECT id FROM items"), None);
    assert_eq!(keys("SELECT count(*) FROM items"), Some(Vec::new()));
    assert_eq!(keys("SELECT 1 FROM items HAVING true"), Some(Vec::new()));
    assert_eq!(
        keys("SELECT 1 FROM items ORDER BY count(*)"),
        Some(Vec::new())
    );
    assert_eq!(keys("SELECT name, 1 FROM items GROUP BY 1"), column(1));
    assert_eq!(keys("SELECT name AS n FROM items GROUP BY n"), column(1));
    // Unlike in ORDER BY, a column of the table goes before an alias.
    assert_eq!(
        keys("SELECT count(*) AS stock FROM items GROUP BY stock"),
        column(3)
    );
    assert_eq!(
        refusal("SELECT name FROM items GROUP BY stock", &shop).0,
        code::GROUPING
    );
}

/// Nothing may be ignored, because the answer would be wrong.
#[test]
fn what_is_not_understood_is_refused() {
    let shop = shop();
    for sql in [
        "SELECT id FROM items UNION BY NAME SELECT id FROM items",
        "(SELECT id FROM items FOR UPDATE) UNION SELECT 1",
        "SELECT id FROM items UNION SELECT 1 FETCH FIRST 1 ROW ONLY",
        "WITH RECURSIVE a AS (SELECT 1 FROM b), b AS (SELECT 1) SELECT 1",
        "WITH a AS (SELECT 1) SELECT 1 FETCH FIRST 1 ROW ONLY",
        "SELECT id FROM items FOR UPDATE NOWAIT",
        "SELECT id FROM items FETCH FIRST 1 ROW ONLY",
        "SELECT id FROM items TABLESAMPLE SYSTEM (1)",
        "SELECT id FROM items QUALIFY rank() OVER () = 1",
        "SELECT id FROM items GROUP BY ROLLUP (id)",
        "SELECT min(id) WITHIN GROUP (ORDER BY id) FROM items",
        "SELECT rank() FILTER (WHERE true) OVER () FROM items",
        "SELECT count(DISTINCT id) OVER () FROM items",
        "SELECT lag(id) IGNORE NULLS OVER () FROM items",
        "SELECT cume_dist() OVER () FROM items",
        "SELECT sum(id) OVER (ORDER BY name RANGE 1 PRECEDING) FROM items",
        "SELECT (SELECT id FROM items FOR UPDATE)",
        "SELECT id FROM LATERAL (SELECT 1 AS id) t",
        "SELECT 1 FROM items JOIN (sales a JOIN sales b USING (id)) ON true",
        "SELECT 1 FROM items i (a)",
        "VALUES (1) FETCH FIRST 1 ROW ONLY",
        "SELECT ARRAY[ARRAY[1]]",
        "SELECT (ARRAY[1, 2])[1][1:2]",
        "SELECT unnest(ARRAY[unnest(ARRAY[id])]) FROM items",
        "SELECT id FROM items LEFT JOIN unnest(ARRAY[items.id]) u ON u > 1",
        "SELECT array_agg(id) OVER () FROM items",
        "CREATE TABLE t (id int PRIMARY KEY, a int[][])",
        "ALTER TABLE items ADD a int[][]",
        "INSERT INTO items SELECT id FROM items FOR UPDATE",
        "INSERT INTO items VALUES (1) ON CONFLICT ON CONSTRAINT items_pkey DO UPDATE SET stock = 1",
        "WITH RECURSIVE a AS (SELECT 1 UNION SELECT 1 FROM a ORDER BY 1) SELECT 1",
        "UPDATE items SET items.stock = 1",
        "DELETE FROM information_schema.tables",
        "INSERT INTO information_schema.tables VALUES ('a')",
        "CREATE TABLE t (id int PRIMARY KEY) WITH (a = 1)",
        "CREATE TABLE t (id int PRIMARY KEY, a int UNIQUE DEFERRABLE)",
        "CREATE TABLE t (id int PRIMARY KEY, a int REFERENCES items MATCH FULL)",
        "CREATE TABLE t (id int PRIMARY KEY, a int, UNIQUE NULLS NOT DISTINCT (a))",
        "CREATE TABLE t (id int PRIMARY KEY) PARTITION BY RANGE (id)",
        "CREATE TABLE t (id int PRIMARY KEY, a int DEFAULT (SELECT 1))",
        "CREATE UNIQUE INDEX i ON items (id) WHERE id > 1",
        "DROP MATERIALIZED VIEW items",
        "TRUNCATE TABLE IF EXISTS items",
        "COMMIT AND CHAIN",
        "ROLLBACK AND CHAIN",
        "BEGIN ISOLATION LEVEL SERIALIZABLE",
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
        "EXPLAIN (FORMAT JSON) SELECT 1",
    ] {
        let (code, message) = refusal(sql, &shop);
        assert_eq!(code, code::UNSUPPORTED, "{sql}: {message}");
        assert!(
            message.ends_with("is not supported") || message.starts_with("cannot "),
            "{message}"
        );
    }
}

fn windowed_of(select: &Select) -> &Windowed {
    let [Relation::Windowed(windowed)] = &select.tables[..] else {
        panic!("{select:?}");
    };
    windowed
}

/// A condition on what every window function divides the rows by leaves out whole partitions. Every other one would
/// change what the functions see.
#[test]
fn only_conditions_on_partitions_go_below_window_functions() {
    let shop = shop();
    let by = |partition: &str| format!("count(*) OVER (PARTITION BY {partition})");
    for (functions, condition, goes) in [
        (by("stock"), "stock = 1", true),
        (by("stock"), "id = 1", false),
        (by("stock"), "stock = 1 AND id = 1", true),
        (by("stock"), "stock = 1 OR id = 1", false),
        (by("stock, id"), "id = 1", true),
        (format!("{}, {}", by("stock"), by("id")), "id = 1", false),
        (
            format!("{}, {}", by("stock"), by("id, stock")),
            "stock = 1",
            true,
        ),
        (
            format!("{}, row_number() OVER ()", by("stock")),
            "stock = 1",
            false,
        ),
        // Some of the equal numbers would be left out.
        (by("price"), "price::text = '1.0'", false),
        (by("stock"), "true", false),
        // Without a window function, each row is alone.
        ("generate_series(1, id)".into(), "id = 1", true),
        (
            format!("{}, unnest(ARRAY[id])", by("stock")),
            "id = 1",
            false,
        ),
        (
            format!("{}, unnest(ARRAY[id])", by("stock")),
            "stock = 1",
            true,
        ),
    ] {
        let sql = format!("SELECT stock, id, price, {functions} FROM items");
        let mut planned = select(&sql, &shop);
        let names = ["stock", "id", "price"];
        let mut condition = condition.to_string();
        for (index, name) in names.iter().enumerate() {
            condition = condition.replace(name, &format!("c{index}"));
        }
        let outer = format!("SELECT 1 FROM ({sql}) x (c0, c1, c2) WHERE {condition}");
        let outer = select(&outer, &shop);
        planned.add_conditions(outer.filter.as_ref());
        let rows = windowed_of(&planned).rows_for(planned.filter.as_ref());
        assert_eq!(rows.filter.is_some(), goes, "{functions}: {condition}");
        if goes {
            assert_eq!(rows.filter.unwrap().conditions().len(), 1, "{condition}");
        }
    }
}

/// The same for the values of `DISTINCT ON`.
#[test]
fn only_conditions_on_its_values_go_into_distinct_on() {
    let shop = shop();
    for (sql, columns) in [
        (
            "SELECT DISTINCT ON (stock) stock, id FROM items",
            vec![true, false],
        ),
        (
            "SELECT DISTINCT ON (stock) stock, id FROM items ORDER BY stock, id",
            vec![true, false],
        ),
        (
            "SELECT DISTINCT ON (2, name) name, stock, id FROM items",
            vec![true, true, false],
        ),
        ("SELECT DISTINCT ON (price) price FROM items", vec![false]),
        (
            "SELECT DISTINCT ON (stock) stock FROM items LIMIT 1",
            vec![false],
        ),
        (
            "SELECT DISTINCT ON (stock + 1) stock FROM items",
            vec![false],
        ),
    ] {
        let select = select(sql, &shop);
        let goes = (0..columns.len()).map(|column| select.origin(column).is_some());
        assert_eq!(goes.collect::<Vec<_>>(), columns, "{sql}");
    }
}

fn operation_of(select: &Select) -> &Operation {
    let [Relation::Operation(operation)] = &select.tables[..] else {
        panic!("{select:?}");
    };
    operation
}

/// So a long list of them isn't one query within another for each.
#[test]
fn operations_are_put_together_where_that_changes_nothing() {
    let shop = shop();
    for (sql, inputs) in [
        ("SELECT 1 UNION SELECT 2 UNION SELECT 3", 3),
        ("SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3", 3),
        ("SELECT 1 UNION ALL SELECT 2 UNION SELECT 3", 3),
        ("SELECT 1 UNION SELECT 2 UNION ALL SELECT 3", 2),
        ("SELECT 1 UNION ALL (SELECT 2 UNION ALL SELECT 3)", 3),
        ("SELECT 1 UNION ALL (SELECT 2 UNION SELECT 3)", 2),
        ("SELECT 1 UNION (SELECT 2 UNION SELECT 3 LIMIT 1)", 2),
        ("SELECT 1 UNION (SELECT 2 UNION SELECT 3 ORDER BY 1)", 2),
        ("SELECT 1 EXCEPT SELECT 2 EXCEPT SELECT 3", 3),
        ("SELECT 1 EXCEPT ALL SELECT 2 EXCEPT ALL SELECT 3", 3),
        ("SELECT 1 EXCEPT ALL SELECT 2 EXCEPT SELECT 3", 2),
        ("SELECT 1 EXCEPT SELECT 2 EXCEPT ALL SELECT 3", 2),
        ("SELECT 1 EXCEPT (SELECT 2 EXCEPT SELECT 3)", 2),
        ("SELECT 1 INTERSECT SELECT 2 INTERSECT SELECT 3", 3),
        ("SELECT 1 INTERSECT (SELECT 2 INTERSECT SELECT 3)", 3),
        ("SELECT 1 INTERSECT ALL SELECT 2 INTERSECT SELECT 3", 2),
        ("SELECT 1 UNION SELECT 2 EXCEPT SELECT 3", 2),
    ] {
        let select = select(sql, &shop);
        assert_eq!(operation_of(&select).inputs.len(), inputs, "{sql}");
    }
}

/// The types are found for two queries at a time, from the left.
#[test]
fn operations_convert_all_of_their_queries() {
    let shop = shop();
    for (sql, ty) in [
        ("SELECT 1 UNION SELECT 2 UNION SELECT 3.5", Type::Numeric),
        ("SELECT 1 EXCEPT (SELECT 2 UNION SELECT 3.5)", Type::Numeric),
        ("SELECT NULL UNION SELECT 1", Type::Int4),
        ("SELECT $1 UNION SELECT 1", Type::Int4),
        ("SELECT NULL UNION SELECT NULL", Type::Text),
        ("SELECT count(*) FROM items UNION SELECT 1", Type::Int8),
    ] {
        let select = select(sql, &shop);
        assert_eq!(select.columns[0].ty, ty, "{sql}");
        let operation = operation_of(&select);
        assert_eq!(operation.columns[0].ty, ty, "{sql}");
        for input in &operation.inputs {
            assert_eq!(input.columns[0].ty, ty, "{sql}");
        }
    }
    let (code, message) = refusal("SELECT NULL UNION SELECT NULL UNION SELECT 1", &shop);
    assert_eq!(code, code::TYPE_MISMATCH);
    assert_eq!(message, "UNION types text and integer cannot be matched");
}

#[test]
fn joins_keep_their_shape() {
    fn shape(joined: &Joined) -> String {
        match joined {
            Joined::Table(index) => index.to_string(),
            Joined::Join {
                kind,
                left,
                right,
                on,
            } => {
                let on = if on.is_some() { " on" } else { "" };
                format!("({} {kind:?}{on} {})", shape(left), shape(right))
            }
        }
    }
    let shop = shop();
    for (from, expected) in [
        ("items", "0"),
        ("items, sales", "(0 Inner 1)"),
        ("items a CROSS JOIN items b", "(0 Inner 1)"),
        (
            "items a JOIN items b ON true LEFT JOIN items c ON a.id = c.id, items d",
            "(((0 Inner on 1) Left on 2) Inner 3)",
        ),
        (
            "items a RIGHT JOIN items b USING (id) FULL JOIN items c USING (id)",
            "((0 Right on 1) Full on 2)",
        ),
    ] {
        let joined = select(&format!("SELECT 1 FROM {from}"), &shop).joined;
        assert_eq!(shape(&joined.unwrap()), expected, "{from}");
    }
    for (from, code) in [
        ("items, items", code::DUPLICATE_ALIAS),
        ("items a JOIN items b", code::SYNTAX),
        ("items a JOIN items b USING (nope)", code::NO_COLUMN),
        (
            "items a JOIN items b USING (id, id)",
            code::DUPLICATE_COLUMN,
        ),
        (
            "items a JOIN items b ON true JOIN items c USING (id)",
            code::AMBIGUOUS,
        ),
        // The comma binds less than JOIN.
        (
            "items a, items b JOIN items c ON a.id = c.id",
            code::NO_TABLE,
        ),
        ("nope", code::NO_TABLE),
        ("pg_nope", code::NO_TABLE),
        ("generate_series(1)", code::NO_FUNCTION),
    ] {
        assert_eq!(
            refusal(&format!("SELECT 1 FROM {from}"), &shop).0,
            code,
            "{from}"
        );
    }
    let many = |count| {
        let tables: Vec<_> = (0..count).map(|i| format!("items t{i}")).collect();
        plan(&format!("SELECT 1 FROM {}", tables.join(", ")), &shop)
    };
    assert!(many(MAX_TABLES).is_ok());
    assert_eq!(many(MAX_TABLES + 1).unwrap_err().code, code::TOO_COMPLEX);
}

#[test]
fn an_insert_fills_in_the_other_columns() {
    let shop = shop();
    let null = Expr::Const(Value::Null);
    let int = |n| Expr::Const(Value::Int(n));
    let new = insert("INSERT INTO items (stock, id) VALUES (5, 1), (6, 2)", &shop);
    assert_eq!(
        new.values.unwrap(),
        [1, 2].map(|id| vec![int(id), null.clone(), null.clone(), int(id + 4)])
    );
    let new = insert("INSERT INTO people (name) VALUES (DEFAULT)", &shop);
    let call = |f| Expr::Call(f, Vec::new());
    assert_eq!(
        new.values.unwrap(),
        [vec![
            call(Function::UuidV7),
            null,
            call(Function::Now),
            Expr::Const(Value::Bool(false)),
        ]]
    );
    // Without a list of columns, the last ones can be left out.
    assert_eq!(
        insert("INSERT INTO items VALUES (1)", &shop)
            .values
            .unwrap()[0]
            .len(),
        4
    );
    for (sql, code) in [
        ("INSERT INTO items VALUES (1, 'a', 2, 3, 4)", code::SYNTAX),
        ("INSERT INTO items (id, name) VALUES (1)", code::SYNTAX),
        (
            "INSERT INTO items (id, id) VALUES (1, 1)",
            code::DUPLICATE_COLUMN,
        ),
        ("INSERT INTO items (nope) VALUES (1)", code::NO_COLUMN),
        ("INSERT INTO items (id) VALUES (true)", code::TYPE_MISMATCH),
        ("INSERT INTO items (id) VALUES (stock)", code::NO_COLUMN),
        ("INSERT INTO nope VALUES (1)", code::NO_TABLE),
        (
            "INSERT INTO items VALUES (1) ON CONFLICT (name) DO NOTHING",
            code::BAD_REFERENCE,
        ),
    ] {
        assert_eq!(refusal(sql, &shop).0, code, "{sql}");
    }
    for conflict in ["", "(id, shop, day)", "(shop, day, id)"] {
        let sql = format!("INSERT INTO sales VALUES (1, 2, 3) ON CONFLICT {conflict} DO NOTHING");
        assert!(matches!(
            insert(&sql, &shop).on_conflict,
            OnConflict::Skip(_)
        ));
    }
}

#[test]
fn a_change_reads_whole_rows_and_then_the_new_values() {
    let shop = shop();
    let change = |sql: &str| match plan(sql, &shop) {
        Ok(Plan::Change(change)) => Change::clone(&change),
        other => panic!("{sql}: {other:?}"),
    };
    let update = change("UPDATE items i SET stock = i.stock - 1, name = DEFAULT WHERE id = 1");
    assert_eq!(
        (update.command(), &update.set),
        ("UPDATE", &Some(vec![3, 1]))
    );
    // The column after the last one is the posting time.
    let all: Vec<_> = (0..=4).map(Expr::Column).collect();
    assert_eq!(update.rows.output[..5], all);
    assert_eq!(update.rows.output.len(), 7);
    assert!(update.rows.filter.is_some());
    let delete = change("DELETE FROM items RETURNING *, 1 AS one");
    assert_eq!((delete.command(), &delete.set), ("DELETE", &None));
    assert_eq!(delete.rows.output, all);
    assert_eq!(delete.returning.unwrap().columns.len(), 5);
    for (sql, code) in [
        ("UPDATE items SET nope = 1", code::NO_COLUMN),
        ("UPDATE items SET id = 1, id = 2", code::SYNTAX),
        ("UPDATE items SET id = 'x'", code::INVALID_TEXT),
        ("UPDATE items SET id = false", code::TYPE_MISMATCH),
        ("UPDATE items SET id = count(*)", code::GROUPING),
        ("UPDATE items SET id = 1 WHERE id", code::TYPE_MISMATCH),
        ("DELETE FROM items WHERE sales.id = 1", code::NO_TABLE),
        ("DELETE FROM items a WHERE items.id = 1", code::NO_TABLE),
    ] {
        assert_eq!(refusal(sql, &shop).0, code, "{sql}");
    }
}

#[test]
fn a_table_gets_its_key_and_its_place() {
    let shape = |rest: &str| {
        let catalog = catalog(&[&format!(
            "CREATE TABLE t (a int, b int, c int NOT NULL, {rest}"
        )]);
        let table = catalog.table(&"t".into()).unwrap();
        let not_null = table.columns.iter().map(|c| c.not_null).collect::<Vec<_>>();
        (
            table.key.clone(),
            table.placed_by.clone().unwrap(),
            not_null,
        )
    };
    assert_eq!(
        shape("PRIMARY KEY (b, a))"),
        (vec![1, 0], vec![1], vec![true, true, true])
    );
    assert_eq!(
        shape("d int PRIMARY KEY)"),
        (vec![3], vec![3], vec![false, false, true, true])
    );
    assert_eq!(
        shape("PRIMARY KEY (b, a, c)) PARTITION BY HASH (c, b, c)").1,
        [2, 1]
    );
    let none = no_tables();
    for (sql, code) in [
        (
            "CREATE TABLE t (a int) PARTITION BY HASH (a)",
            code::BAD_TABLE,
        ),
        (
            "CREATE TABLE t (a int PRIMARY KEY, b int PRIMARY KEY)",
            code::BAD_TABLE,
        ),
        (
            "CREATE TABLE t (a int PRIMARY KEY, PRIMARY KEY (a))",
            code::BAD_TABLE,
        ),
        ("CREATE TABLE t (a int, PRIMARY KEY (b))", code::NO_COLUMN),
        (
            "CREATE TABLE t (a int, PRIMARY KEY (a, a))",
            code::DUPLICATE_COLUMN,
        ),
        (
            "CREATE TABLE t (a int PRIMARY KEY, A int)",
            code::DUPLICATE_COLUMN,
        ),
        ("CREATE TABLE t (a int NULL PRIMARY KEY)", code::SYNTAX),
        (
            "CREATE TABLE t (a int PRIMARY KEY DEFAULT 1 DEFAULT 2)",
            code::SYNTAX,
        ),
        (
            "CREATE TABLE t (a int PRIMARY KEY DEFAULT 'x')",
            code::INVALID_TEXT,
        ),
        (
            "CREATE TABLE t (a int2 PRIMARY KEY DEFAULT 40000)",
            code::OUT_OF_RANGE,
        ),
        (
            "CREATE TABLE t (a varchar(2) PRIMARY KEY DEFAULT 'abc')",
            code::TOO_LONG,
        ),
        ("CREATE TABLE \"\" (a int PRIMARY KEY)", "42622"),
        (
            "CREATE TABLE t (a int PRIMARY KEY, b int) PARTITION BY HASH (b)",
            code::UNSUPPORTED,
        ),
        (
            "CREATE TABLE t (a int PRIMARY KEY) PARTITION BY HASH (b)",
            code::NO_COLUMN,
        ),
        (
            "CREATE TABLE t (a int PRIMARY KEY) PARTITION BY HASH ()",
            code::UNSUPPORTED,
        ),
    ] {
        assert_eq!(refusal(sql, &none).0, code, "{sql}");
    }
    // Names are counted in bytes.
    let named = |name: &str| plan(&format!("CREATE TABLE {name} (a int PRIMARY KEY)"), &none);
    assert!(named(&"n".repeat(63)).is_ok());
    assert!(named(&"n".repeat(64)).is_err());
    assert!(named(&format!("\"{}\"", "é".repeat(32))).is_err());
}

/// A real Postgres has given all of these names.
#[test]
fn checks_have_the_names_of_postgres() {
    let names = |sql: &str| {
        let catalog = catalog(&[sql]);
        let table = catalog
            .table(&sql.split(' ').nth(2).unwrap().into())
            .unwrap();
        let checks = table.checks.iter();
        let checks = checks.map(|check| format!("{}: {}", check.name, check.sql));
        checks.collect::<Vec<_>>()
    };
    assert_eq!(
        names(
            "CREATE TABLE t (a int PRIMARY KEY CHECK (a > 0) CHECK (a < 9), \
             b int CONSTRAINT t_a_check2 CHECK (b > a), CHECK (a < 10), CHECK (a <> b), \
             CHECK (1 > 0), CONSTRAINT \"Z\" CHECK (b = b), CHECK (b > 1 AND b < 100))"
        ),
        [
            "Z: b = b",
            "t_a_check: a > 0",
            "t_a_check1: a < 9",
            "t_a_check2: b > a",
            "t_a_check3: a < 10",
            "t_b_check: b > 1 AND b < 100",
            "t_check: a <> b",
            "t_check1: 1 > 0",
        ]
    );
    let table = "a23456789012345678901234567890123456789é";
    let column = "b234567890123456789012345678901234567890123456789é";
    assert_eq!(
        names(&format!(
            "CREATE TABLE {table} (id int PRIMARY KEY, {column} int CHECK ({column} > 0), \
             CHECK (id > {column}))"
        )),
        [
            format!("{table}_check: id > {column}"),
            format!("{}_{}_check: {column} > 0", &table[..28], &column[..28]),
        ]
    );
}

/// What a check can't have, because its result would not depend on the row alone.
#[test]
fn a_check_is_only_about_the_row() {
    let none = no_tables();
    for (condition, code) in [
        ("a = $1", code::NO_PARAMETER),
        ("b < now()", code::UNSUPPORTED),
        ("(b < now()) IS NULL", code::UNSUPPORTED),
        ("c <> uuidv7()", code::UNSUPPORTED),
        ("c <> gen_random_uuid()", code::UNSUPPORTED),
        ("uuidv7_beside(c) <> c", code::UNSUPPORTED),
        ("count(*) > 0", code::GROUPING),
        ("a + 1", code::TYPE_MISMATCH),
    ] {
        let sql = format!(
            "CREATE TABLE t (a int PRIMARY KEY, b timestamptz, c uuid, CHECK ({condition}))"
        );
        assert_eq!(refusal(&sql, &none).0, code, "{sql}");
    }
}

#[test]
fn most_settings_only_take_the_value_that_they_have() {
    let none = no_tables();
    for sql in [
        "SET client_encoding TO 'UTF8'",
        "SET client_encoding = unicode",
        "SET NAMES 'utf-8'",
        "SET timezone = 'UTC'",
        "SET TIME ZONE 'Etc/UTC'",
        "SET application_name = 'anything'",
        "SET extra_float_digits = 3",
        "SET datestyle = 'ISO, DMY'",
        "SET search_path = \"$user\", public",
        "SET search_path TO DEFAULT",
        "SET search_path = public, other",
        "SET standard_conforming_strings = on",
        "SET transaction_isolation = 'read committed'",
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
    ] {
        let is_set = match plan(sql, &none) {
            Ok(Plan::Accepted(tag) | Plan::Set { tag, .. }) => tag == "SET",
            _ => false,
        };
        assert!(is_set, "{sql}");
    }
    for (sql, code) in [
        ("SET client_encoding = latin1", code::UNSUPPORTED),
        ("SET NAMES 'latin1'", code::UNSUPPORTED),
        ("SET timezone = 'Europe/Berlin'", code::UNSUPPORTED),
        ("SET datestyle = 'German'", code::UNSUPPORTED),
        ("SET standard_conforming_strings = off", code::UNSUPPORTED),
        (
            "SET transaction_isolation = 'serializable'",
            code::UNSUPPORTED,
        ),
        ("SET nope = 1", code::NO_SETTING),
        ("SET poneglyph.nope = 1", code::NO_SETTING),
        ("SET statement_timeout = '1 week'", code::INVALID_PARAMETER),
        ("SET statement_timeout = 1, 2", code::INVALID_PARAMETER),
        ("RESET nope", code::NO_SETTING),
    ] {
        assert_eq!(refusal(sql, &none).0, code, "{sql}");
    }
    for (sql, expected) in [
        ("SHOW server_version", "server_version"),
        ("SHOW TIME ZONE", "timezone"),
        ("SHOW TRANSACTION ISOLATION LEVEL", "transaction_isolation"),
        ("SHOW a.b", "a.b"),
    ] {
        match plan(sql, &none) {
            Ok(Plan::Show(name)) => assert_eq!(name, expected, "{sql}"),
            other => panic!("{sql}: {other:?}"),
        }
    }
}

#[test]
fn a_transaction_can_be_read_only() {
    let none = no_tables();
    for (sql, expected) in [
        ("BEGIN", false),
        ("START TRANSACTION READ ONLY", true),
        ("BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY", true),
        ("BEGIN READ ONLY, READ WRITE", false),
        ("BEGIN ISOLATION LEVEL READ UNCOMMITTED", false),
    ] {
        match plan(sql, &none) {
            Ok(Plan::Begin(modes)) => {
                assert_eq!(modes.read_only.unwrap_or(false), expected, "{sql}");
            }
            other => panic!("{sql}: {other:?}"),
        }
    }
    for (sql, expected) in [
        ("SET TRANSACTION READ ONLY", Some(true)),
        ("SET TRANSACTION READ WRITE", Some(false)),
        ("SET TRANSACTION ISOLATION LEVEL READ COMMITTED", None),
    ] {
        match plan(sql, &none) {
            Ok(Plan::SetTransaction(modes)) => assert_eq!(modes.read_only, expected, "{sql}"),
            other => panic!("{sql}: {other:?}"),
        }
    }
}

#[test]
fn a_transaction_can_be_repeatable() {
    let none = no_tables();
    for (sql, expected) in [
        ("BEGIN", None),
        (
            "BEGIN ISOLATION LEVEL READ COMMITTED",
            Some("read committed"),
        ),
        (
            "START TRANSACTION READ ONLY, ISOLATION LEVEL REPEATABLE READ",
            Some("repeatable read"),
        ),
        (
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            Some("repeatable read"),
        ),
    ] {
        match plan(sql, &none) {
            Ok(Plan::Begin(modes) | Plan::SetTransaction(modes)) => {
                assert_eq!(modes.isolation.as_deref(), expected, "{sql}");
            }
            other => panic!("{sql}: {other:?}"),
        }
    }
}

#[test]
fn a_limit_is_a_number_of_its_own() {
    let shop = shop();
    let mut params = Vec::new();
    let sql = "SELECT id FROM items LIMIT $2 OFFSET $1";
    plan_with(sql, &shop, &mut params).unwrap();
    assert_eq!(params, [Some(Type::Int8); 2]);
    let limit = |text: &str| select(&format!("SELECT 1 FROM items LIMIT {text}"), &shop).limit;
    assert_eq!(limit("ALL"), None);
    assert_eq!(limit("NULL"), Some(Expr::Const(Value::Null)));
    assert_eq!(limit("2.5"), Some(Expr::Const(Value::Int(3))));
    for text in ["id", "(SELECT items.id)"] {
        let (code, _) = refusal(&format!("SELECT id FROM items LIMIT {text}"), &shop);
        assert_eq!(code, code::BAD_REFERENCE);
    }
}

#[test]
fn a_result_has_at_most_as_many_columns_as_the_protocol_can_count() {
    let shop = shop();
    let stars = |count| {
        let list = vec!["*"; count].join(", ");
        plan(&format!("SELECT {list} FROM items"), &shop)
    };
    assert!(stars(MAX_OUTPUT / 4).is_ok());
    assert_eq!(
        stars(MAX_OUTPUT / 4 + 1).unwrap_err().code,
        code::TOO_MANY_COLUMNS
    );
    let values = |count| plan(&format!("VALUES ({})", vec!["1"; count].join(", ")), &shop);
    assert!(values(MAX_OUTPUT).is_ok());
    assert_eq!(
        values(MAX_OUTPUT + 1).unwrap_err().code,
        code::TOO_MANY_COLUMNS
    );
}

/// What the query in FROM keeps from its table, with the conditions of the query around it.
#[test]
fn conditions_go_into_a_query_only_if_that_changes_nothing() {
    for (within, condition, inside) in [
        ("SELECT id, name FROM items", "id = 1", 1),
        (
            "SELECT id, name FROM items",
            "id = 1 AND name > 'a' AND id < 5",
            3,
        ),
        ("SELECT id AS name, name AS id FROM items", "id = 'a'", 1),
        ("SELECT id FROM items ORDER BY name", "id = 1", 1),
        (
            "SELECT id FROM items WHERE stock = 1",
            "id = 1 OR id IS NULL",
            2,
        ),
        (
            "SELECT item, sum(count) AS sum FROM sales GROUP BY item",
            "item = 1",
            1,
        ),
        (
            "SELECT item, sum(count) AS sum FROM sales GROUP BY item",
            "sum = 1",
            0,
        ),
        (
            "SELECT item, sum(count) AS sum FROM sales GROUP BY item",
            "sum = item",
            0,
        ),
        (
            "SELECT item, sum(count) AS sum FROM sales GROUP BY item",
            "item = 1 AND sum = 1",
            1,
        ),
        ("SELECT a.item FROM sales a, sales b", "item = 1", 1),
        // These would find other rows.
        ("SELECT id FROM items ORDER BY name LIMIT 5", "id = 1", 0),
        ("SELECT id FROM items ORDER BY name OFFSET 5", "id = 1", 0),
        ("SELECT id FROM people", "id > uuidv4()", 0),
        (
            "SELECT id FROM people",
            "'01941f29-7c00-7aaa-bfff-ffffffffffff' > uuidv4()",
            0,
        ),
        // Repeating what a column is made of could get very long.
        ("SELECT id + 1 AS id FROM items", "id = 1", 0),
    ] {
        let sql = format!("SELECT 1 FROM ({within}) x WHERE {condition}");
        let select = select(&sql, &shop());
        let Relation::Query(query) = &select.tables[0] else {
            panic!("{sql}");
        };
        let mut inner = query.select.clone();
        inner.add_conditions(select.filter.as_ref());
        let mut conditions: Vec<_> = inner.filter.into_iter().collect();
        let mut count = 0;
        while let Some(condition) = conditions.pop() {
            match condition {
                Expr::And(a, b) => conditions.extend([*a, *b]),
                _ => count += 1,
            }
        }
        assert_eq!(count, inside, "{sql}");
    }
}

/// Only those that are read once become a part of what reads them.
#[test]
fn a_query_with_a_name_runs_once_if_it_has_to() {
    for (sql, once) in [
        ("WITH a AS (SELECT id FROM items) SELECT id FROM a", false),
        (
            "WITH a AS (SELECT id FROM items) SELECT 1 FROM a, a b",
            true,
        ),
        (
            "WITH a AS (SELECT id FROM items) SELECT 1 FROM a WHERE id = (SELECT max(id) FROM a)",
            true,
        ),
        (
            "WITH a AS (SELECT id FROM items) SELECT 1 FROM a ORDER BY (SELECT max(id) FROM a)",
            true,
        ),
        (
            "WITH a AS (SELECT id FROM items) SELECT 1 FROM a LIMIT (SELECT max(id) FROM a)",
            true,
        ),
        (
            "WITH a AS (SELECT id FROM items), b AS (SELECT id FROM a) SELECT 1 FROM a, b",
            true,
        ),
        ("WITH a AS (SELECT id FROM items) SELECT 1", false),
        (
            "WITH items AS (SELECT id FROM items) SELECT 1 FROM items",
            false,
        ),
        (
            "WITH a AS (SELECT id FROM items) SELECT 1 FROM public.items, a",
            false,
        ),
        // Only `a` itself is read, or not even that.
        (
            "WITH a AS MATERIALIZED (SELECT id FROM items), b AS (SELECT id FROM a) SELECT 1",
            false,
        ),
        (
            "WITH a AS (SELECT id FROM items), b AS (SELECT id FROM a) SELECT id FROM a",
            false,
        ),
        // Another query has the same name.
        (
            "WITH a AS (SELECT id FROM items) SELECT 1 FROM a WHERE EXISTS (WITH a AS (SELECT 1) SELECT 1 FROM a, a b)",
            false,
        ),
        (
            "WITH a AS (SELECT id FROM items) SELECT 1 FROM a WHERE EXISTS (WITH a AS (SELECT 1 FROM a) SELECT 1 FROM a)",
            true,
        ),
        (
            "WITH a AS (SELECT id FROM items) SELECT 1 FROM a WHERE EXISTS (WITH b AS (SELECT 1 FROM a), a AS (SELECT 1) SELECT 1 FROM b)",
            true,
        ),
        (
            "WITH a AS MATERIALIZED (SELECT id FROM items) SELECT id FROM a",
            true,
        ),
        (
            "WITH a AS NOT MATERIALIZED (SELECT id FROM items) SELECT id FROM a",
            false,
        ),
        (
            "WITH a AS (SELECT uuidv7() FROM items) SELECT 1 FROM a",
            true,
        ),
        (
            "WITH a AS (SELECT id FROM items WHERE id = (SELECT 1 WHERE uuidv4() IS NULL)) SELECT 1 FROM a",
            true,
        ),
    ] {
        assert_eq!(!select(sql, &shop()).with.is_empty(), once, "{sql}");
    }
    // Not too many within each other.
    for (count, once) in [(7, 0), (8, 1), (16, 1), (17, 2)] {
        let next = |i| format!(", a{i} AS (SELECT n FROM a{})", i - 1);
        let names: String = (1..=count).map(next).collect();
        let sql = format!("WITH a0 AS (SELECT 1 AS n){names} SELECT n FROM a{count}");
        assert_eq!(select(&sql, &shop()).with.len(), once, "{count}");
    }
    let sql = "SELECT (WITH a AS (SELECT items.id) SELECT 1 FROM a) FROM items";
    assert_eq!(select(sql, &shop()).subqueries[0].select.with.len(), 1);
}

/// `INSERT … SELECT` gives them to columns, and everything else has no better type than text.
#[test]
fn a_parameter_takes_the_type_of_its_column() {
    for (sql, expected) in [
        (
            "INSERT INTO items SELECT $1, $2, $3",
            vec![Type::Int4, Type::Text, Type::Numeric],
        ),
        (
            "INSERT INTO items (stock, id) SELECT $1, $2 WHERE $2 > 0",
            vec![Type::Int8, Type::Int4],
        ),
        (
            "INSERT INTO items (stock, id) (SELECT $1, $2)",
            vec![Type::Int8, Type::Int4],
        ),
        (
            "WITH a AS (SELECT $1 AS a) INSERT INTO items (name, id) SELECT a, $2 FROM a",
            vec![Type::Text, Type::Int4],
        ),
    ] {
        let mut params = Vec::new();
        plan_with(sql, &shop(), &mut params).unwrap();
        assert_eq!(
            params,
            expected.into_iter().map(Some).collect::<Vec<_>>(),
            "{sql}"
        );
    }
}

/// The numbers of the columns that each query hands to the one within it.
#[test]
fn a_query_gets_only_what_it_needs_from_the_row_around_it() {
    let args = |select: &Select| -> Vec<Expr> {
        let args = select.subqueries.iter().flat_map(|s| s.args.clone());
        args.collect()
    };
    let sql = "SELECT id FROM items WHERE EXISTS (SELECT 1 FROM sales WHERE item = items.id AND count > items.price
               AND EXISTS (SELECT 1 FROM people WHERE items.id = items.id AND sales.count > 1))";
    let outer = select(sql, &shop());
    let place = |select: &Select, name: &str| {
        let mut columns = select.tables[0].columns().iter();
        columns.position(|c| c.name == name).unwrap()
    };
    let expected = ["id", "price"]
        .map(|name| place(&outer, name))
        .map(Expr::Column);
    assert_eq!(args(&outer), expected);
    let within = &outer.subqueries[0].select;
    let count = place(within, "count");
    assert_eq!(args(within), [Expr::Outer(0), Expr::Column(count)]);
}

#[test]
fn a_merge_has_no_columns() {
    let on = "MERGE INTO items i USING items s ON i.id = s.id WHEN MATCHED";
    for action in ["DELETE", "DO NOTHING"] {
        let plan = plan(&format!("{on} THEN {action}"), &shop()).unwrap();
        assert_eq!(plan.columns(), None, "{action}");
    }
}
