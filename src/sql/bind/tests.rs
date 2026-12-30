use super::super::testing::{plan_with, refusal, select, shop, text};
use super::*;

/// Plans `SELECT <sql> FROM items`. Returns the expression, its type and those of the parameters.
fn bind(sql: &str) -> (Expr, Type, Vec<Option<Type>>) {
    let sql = format!("SELECT {sql} FROM items");
    let mut params = Vec::new();
    match plan_with(&sql, &shop(), &mut params) {
        Ok(super::super::plan::Plan::Select(select)) => {
            (select.output[0].clone(), select.columns[0].ty, params)
        }
        other => panic!("{sql}: {other:?}"),
    }
}

fn failure(sql: &str) -> (String, String) {
    refusal(&format!("SELECT {sql} FROM items"), &shop())
}

#[test]
fn literals_take_the_smallest_type_that_fits() {
    for (sql, ty) in [
        ("1", Type::Int4),
        ("2147483647", Type::Int4),
        ("2147483648", Type::Int8),
        ("9223372036854775807", Type::Int8),
        ("9223372036854775808", Type::Numeric),
        ("1.0", Type::Numeric),
        ("1e2", Type::Numeric),
        ("true", Type::Bool),
        ("'a'", Type::Text),
        ("$$a$$", Type::Text),
        ("NULL", Type::Text),
        ("uuid '00000000-0000-0000-0000-000000000001'", Type::Uuid),
    ] {
        assert_eq!(bind(sql).1, ty, "{sql}");
    }
}

#[test]
fn numbers_meet_in_the_wider_type() {
    let small = "1::int2";
    let big = "1::int8";
    for (sql, ty) in [
        (format!("{small} + {small}"), Type::Int2),
        (format!("{small} + id"), Type::Int4),
        (format!("id + {big}"), Type::Int8),
        (format!("{big} * price"), Type::Numeric),
        (format!("coalesce({small}, id, {big})"), Type::Int8),
        (format!("CASE WHEN true THEN id ELSE {big} END"), Type::Int8),
        (format!("-({small})"), Type::Int2),
        (format!("abs({small})"), Type::Int2),
        ("id / 2".into(), Type::Int4),
        ("'5' + id".into(), Type::Int4),
        ("length(name)".into(), Type::Int4),
        ("name || id".into(), Type::Text),
    ] {
        assert_eq!(bind(&sql).1, ty, "{sql}");
    }
}

#[test]
fn parameters_take_the_type_of_their_surroundings() {
    use Type::*;
    for (sql, types) in [
        ("id = $1", vec![Int4]),
        ("$1 = id", vec![Int4]),
        ("$1 < price", vec![Numeric]),
        ("name LIKE $1", vec![Text]),
        ("$1 AND $2", vec![Bool, Bool]),
        ("$2::uuid", vec![Uuid]),
        ("id IN ($1, $2, 3)", vec![Int4, Int4]),
        ("id IN ($1, 3000000000)", vec![Int8]),
        ("stock BETWEEN $1 AND $2", vec![Int8, Int8]),
        ("coalesce($1, price)", vec![Numeric]),
        ("CASE id WHEN $1 THEN $2 ELSE 1.5 END", vec![Int4, Numeric]),
        ("uuidv7_beside($1)", vec![Uuid]),
        ("lower($1)", vec![Text]),
        ("date '2026-01-01' + $1::int", vec![Int4]),
        ("date '2026-01-01' - $1", vec![Date]),
        ("$1 - date '2026-01-01'", vec![Date]),
        ("date '2026-01-01' < $1", vec![Date]),
        ("now() < $1", vec![Timestamptz]),
        ("current_date BETWEEN $1 AND now()", vec![Date]),
        (
            "CASE current_date WHEN now() THEN 1 WHEN $1 THEN 2 END",
            vec![Date],
        ),
        // The client sends the name.
        ("$1 = 'items'::regclass", vec![Text]),
        ("$1", vec![Text]),
        ("$1 = $2", vec![Text, Text]),
        // The first use decides, if the other one can take that type too.
        ("id = $1 AND stock = $1", vec![Int4]),
    ] {
        let found: Vec<_> = bind(sql).2.into_iter().flatten().collect();
        assert_eq!(found, types, "{sql}");
    }
    assert_eq!(
        failure("stock = $1 AND id + $1 IN ($1, 'x')").0,
        code::INVALID_TEXT
    );
    assert_eq!(failure("$1 = true AND name = $1").0, code::NO_FUNCTION);
    assert_eq!(failure("$0").0, code::NO_PARAMETER);
    assert_eq!(failure("$65536").0, code::NO_PARAMETER);
}

/// A type that the client announced isn't changed.
#[test]
fn a_parameter_keeps_the_type_that_the_client_gave() {
    let shop = shop();
    let bind = |given: Type, sql: &str| {
        let mut params = vec![Some(given)];
        let result = plan_with(sql, &shop, &mut params);
        assert_eq!(params, [Some(given)], "{sql}");
        result.map(drop).map_err(|e| e.code)
    };
    let by_id = "SELECT 1 FROM items WHERE id = $1";
    assert_eq!(bind(Type::Int8, by_id), Ok(()));
    assert_eq!(bind(Type::Text, by_id), Err(code::NO_FUNCTION.into()));
    let new = "INSERT INTO items (id) VALUES ($1)";
    assert_eq!(bind(Type::Int8, new), Ok(()));
    assert_eq!(bind(Type::Uuid, new), Err(code::TYPE_MISMATCH.into()));
}

#[test]
fn text_becomes_a_value_when_its_type_is_known() {
    let equal = |value| {
        Expr::Compare(
            CompareOp::Equal,
            Box::new(Expr::Column(0)),
            Box::new(Expr::Const(value)),
        )
    };
    assert_eq!(bind("id = ' 5 '").0, equal(Value::Int(5)));
    assert_eq!(bind("id = NULL").0, equal(Value::Null));
    assert_eq!(bind("'5'").0, Expr::Const(text("5")));
    let (code, message) = failure("id = 'five'");
    assert_eq!(code, code::INVALID_TEXT);
    assert!(message.contains("\"five\""), "{message}");
}

#[test]
fn literals_are_computed_once() {
    assert_eq!(bind("-5").0, Expr::Const(Value::Int(-5)));
    assert_eq!(bind("-(-5)").0, Expr::Const(Value::Int(5)));
    assert_eq!(bind("5::text").0, Expr::Const(text("5")));
    // It only fails if it runs.
    assert!(matches!(bind("300000::int2").0, Expr::Cast(..)));
    assert!(matches!(bind("-id").0, Expr::Arith(..)));
}

#[test]
fn operators_need_types_that_fit() {
    for (sql, message) in [
        ("id = name", "integer = text"),
        ("id = true", "integer = boolean"),
        ("name + 1", "text + integer"),
        ("'a' + 'b'", "unknown + unknown"),
        ("true + 1", "boolean + integer"),
        ("+name", "+ text"),
        ("id LIKE 'a'", "integer LIKE unknown"),
        ("id || 1", "integer || integer"),
        ("id IN (1, true)", "integer = boolean"),
        ("lower(id)", "function lower(integer)"),
        ("nope(id, 'a')", "function nope(integer, unknown)"),
        ("lower()", "function lower()"),
        ("other.lower(name)", "function other.lower(text)"),
        ("sum(name)", "function sum(text)"),
        ("avg('1')", "function avg(text)"),
    ] {
        let (code, found) = failure(sql);
        assert_eq!(code, code::NO_FUNCTION, "{sql}: {found}");
        assert!(found.contains(message), "{sql}: {found}");
    }
    for (sql, code) in [
        ("NOT id", code::TYPE_MISMATCH),
        ("id AND true", code::TYPE_MISMATCH),
        ("coalesce(id, name)", code::TYPE_MISMATCH),
        ("CASE WHEN id THEN 1 END", code::TYPE_MISMATCH),
        ("id::uuid", "42846"),
        ("id::varchar(0)", code::INVALID_PARAMETER),
        ("id ~ 'a'", code::NO_FUNCTION),
        ("price << 1", code::NO_FUNCTION),
        ("price & 1", code::NO_FUNCTION),
        ("count(id, id)", code::NO_FUNCTION),
    ] {
        let found = failure(sql).0;
        assert_eq!(found, code, "{sql}");
    }
}

#[test]
fn names_find_their_column() {
    assert_eq!(bind("ID").0, Expr::Column(0));
    assert_eq!(bind("\"id\"").0, Expr::Column(0));
    assert_eq!(bind("Items.stock").0, Expr::Column(3));
    assert_eq!(bind("public.items.stock").0, Expr::Column(3));
    for (sql, code) in [
        ("\"ID\"", code::NO_COLUMN),
        ("items.nope", code::NO_COLUMN),
        ("sales.id", code::NO_TABLE),
        ("information_schema.items.id", code::NO_TABLE),
        ("a.public.items.id", code::UNSUPPORTED),
    ] {
        assert_eq!(failure(sql).0, code, "{sql}");
    }
    let shop = shop();
    let two = "FROM items i JOIN sales s ON i.id = s.item";
    assert_eq!(
        refusal(&format!("SELECT id {two}"), &shop).0,
        code::AMBIGUOUS
    );
    assert_eq!(
        select(&format!("SELECT s.id, day {two}"), &shop).output,
        [Expr::Column(6), Expr::Column(5)]
    );
}

/// What `USING` merges is the side that can't be null, or the first one that isn't.
#[test]
fn a_merged_column_has_the_value_of_the_right_side() {
    let shop = shop();
    let output = |join: &str| {
        let sql = format!("SELECT id FROM items a {join} JOIN items b USING (id)");
        select(&sql, &shop).output.remove(0)
    };
    let (left, right) = (Expr::Column(0), Expr::Column(4));
    assert_eq!(output(""), left);
    assert_eq!(output("LEFT"), left);
    assert_eq!(output("RIGHT"), right);
    assert_eq!(output("FULL"), Expr::Coalesce(vec![left, right]));
}

/// Each full join doubles what the short name stands for.
#[test]
fn a_name_cannot_grow_without_end() {
    let shop = shop();
    let tables: Vec<_> = (1..100)
        .map(|i| format!("FULL JOIN items t{i} USING (id)"))
        .collect();
    let from = format!("FROM items t0 {}", tables.join(" "));
    let ids = |count| format!("SELECT {} {from}", vec!["id"; count].join(", "));
    assert_eq!(select(&ids(1), &shop).output.len(), 1);
    assert_eq!(refusal(&ids(1_600), &shop).0, code::TOO_COMPLEX);
}

#[test]
fn aggregates_are_computed_once_and_see_rows() {
    let shop = shop();
    let select = select(
        "SELECT name, count(*), sum(stock) + 1, sum(stock) FROM items \
         GROUP BY name HAVING count(*) > 1 ORDER BY max(price)",
        &shop,
    );
    let aggregates = select.grouping.unwrap().aggregates;
    let kinds: Vec<_> = aggregates.iter().map(|a| (a.kind, a.ty)).collect();
    assert_eq!(
        kinds,
        [
            (AggregateKind::Count, Type::Int8),
            (AggregateKind::Sum, Type::Numeric),
            (AggregateKind::Max, Type::Numeric),
        ]
    );
    // The key comes first, then the aggregates.
    assert_eq!(select.output[..2], [Expr::Column(0), Expr::Column(1)]);
    assert_eq!(select.output[3], Expr::Column(2));
    assert_eq!(bind("sum(id)").1, Type::Int8);
    assert_eq!(bind("avg(id)").1, Type::Numeric);
    assert_eq!(bind("min(name)").1, Type::Text);
    assert_eq!(failure("sum(sum(id))").0, code::GROUPING);
    assert_eq!(failure("count(*), id").0, code::GROUPING);
    let filter = "SELECT 1 FROM items WHERE count(*) > 1";
    assert_eq!(refusal(filter, &shop).0, code::GROUPING);
}
