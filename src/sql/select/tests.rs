//! Finding rows and putting results together, without shards. `Everything` is always right but slow,
//! so these say which places a query may leave out.

use std::cell::Cell;

use futures::executor::block_on;

use super::super::catalog::{Catalog, NewIndex, encode_row};
use super::super::expr::ArithOp;
use super::super::testing::{catalog, line, select, shop};
use super::access::*;
use super::subquery::Answer;
use super::*;
use crate::indexes::{self, Index};
use crate::sql::plan::FirstOfEach;

/// A `UNION ALL` reads no more rows of a query than it can need.
#[test]
fn queries_of_a_union_stop_early() {
    const SOLD: &str = "SELECT shop, day FROM sales";
    for (sql, most, order) in [
        (
            format!("{SOLD} UNION ALL {SOLD} LIMIT 5 OFFSET 2"),
            Some(7),
            0,
        ),
        (
            format!("{SOLD} UNION ALL {SOLD} ORDER BY day, 1 LIMIT 5"),
            Some(5),
            2,
        ),
        (format!("{SOLD} UNION ALL {SOLD} ORDER BY day"), None, 0),
        // It has to find the rows that differ.
        (format!("{SOLD} UNION {SOLD} LIMIT 5"), None, 0),
        // Which rows it has is decided already, but not how many of them are needed.
        (
            format!("({SOLD} LIMIT 9) UNION ALL {SOLD} ORDER BY day LIMIT 5"),
            None,
            0,
        ),
        (
            format!("({SOLD} OFFSET 9) UNION ALL {SOLD} LIMIT 5"),
            Some(5),
            0,
        ),
    ] {
        let select = select(&sql, &shop());
        let Relation::Operation(operation) = &select.tables[0] else {
            panic!("{sql}");
        };
        let count = |e: &Option<Expr>| match e {
            Some(Expr::Const(Value::Int(n))) => *n as usize,
            _ => 0,
        };
        let needed = select.limit.is_some();
        let needed = needed.then(|| count(&select.limit) + count(&select.offset));
        let part = Part::new(&select, needed, None);
        let mut input = operation.inputs[0].clone();
        assert_eq!(operation::most_of(&part, &mut input), most, "{sql}");
        assert_eq!(input.order.len(), order, "{sql}");
    }
}

/// The caller can have more to do with the rows than `UNION ALL` itself says.
#[test]
fn a_union_knows_which_rows_its_reader_needs() {
    let sql = "SELECT shop, day FROM sales UNION ALL SELECT 1, 2 ORDER BY day LIMIT 5";
    let mut select = select(sql, &shop());
    let Relation::Operation(operation) = select.tables[0].clone() else {
        panic!("{select:?}");
    };
    select.output.swap(0, 1);
    select.order[0].by = SortKey::Output(0);
    let mut input = operation.inputs[0].clone();
    let part = Part::new(&select, Some(5), None);
    assert_eq!(operation::most_of(&part, &mut input), Some(5));
    assert!(matches!(input.order[0].by, SortKey::Output(1)));

    let is_true = Expr::Const(Value::Bool(true));
    let is_first = Expr::IsNull(Expr::Column(1).into());
    select.filter = Some(Expr::And(is_true.into(), is_first.into()));
    let mut input = operation::input_for(&operation, &operation.inputs[0], select.filter.as_ref());
    // The day is the second column of the table too.
    assert!(matches!(&input.filter, Some(Expr::IsNull(e)) if **e == Expr::Column(1)));
    let part = Part::new(&select, Some(5), None);
    assert_eq!(operation::most_of(&part, &mut input), None);
}

#[test]
fn only_what_can_have_equal_rows_is_made_distinct() {
    for (sql, can_have) in [
        ("SELECT shop FROM sales", true),
        (
            "SELECT id, day, stock, shop FROM sales JOIN items USING (id)",
            true,
        ),
        ("SELECT id FROM items", false),
        ("SELECT id + 1 FROM items", true),
        ("SELECT id FROM items LIMIT 3", false),
        ("SELECT stock FROM items GROUP BY stock", false),
        ("SELECT DISTINCT ON (id) stock FROM items", false),
        ("SELECT 1", false),
    ] {
        let select = select(sql, &shop());
        assert_eq!(select.can_have_equal_rows(), can_have, "{sql}");
    }
}

/// If any of the different rows will do, the others don't have to be read.
#[test]
fn enough_groups_are_enough() {
    for (sql, read) in [
        ("SELECT DISTINCT stock FROM items LIMIT 3", 3),
        ("SELECT DISTINCT stock FROM items ORDER BY 1 LIMIT 3", 10),
        ("SELECT DISTINCT stock FROM items", 10),
        (
            "SELECT stock, count(*) FROM items GROUP BY stock LIMIT 3",
            10,
        ),
        (
            "SELECT stock FROM items GROUP BY stock HAVING stock > 1 LIMIT 3",
            10,
        ),
    ] {
        let select = select(sql, &shop());
        let needed = select.limit.is_some().then_some(3);
        let mut part = Part::new(&select, needed, None);
        let added = (0..10).position(|n| part.add(&|_| Value::Int(n)).unwrap().is_full());
        assert_eq!(added.map_or(10, |index| index + 1), read, "{sql}");
    }
}

/// The first table that a query reads.
fn table_of(select: &Select) -> &Arc<Table> {
    let Relation::Table(table) = &select.tables[0] else {
        panic!("it reads from information_schema");
    };
    table
}

fn places(sql: &str, catalog: &Catalog) -> Vec<Access> {
    let select = select(sql, catalog);
    choose_places(table_of(&select), &select, None, None).accesses
}

/// How many single rows and ranges, and how many of the ranges are on one shard.
fn count(sql: &str) -> (usize, usize, usize) {
    let found = places(sql, &shop());
    if found == [Access::Everything] {
        return (0, usize::MAX, 0);
    }
    let rows = found.iter().filter(|a| !a.is_large()).count();
    let placed = found
        .iter()
        .filter(|a| a.is_large() && a.shard(ShardCount::new(7).unwrap()).is_some());
    (rows, found.len() - rows, placed.count())
}

#[test]
fn conditions_on_the_key_leave_out_the_rest() {
    const ALL: (usize, usize, usize) = (0, usize::MAX, 0);
    for (condition, expected) in [
        ("shop = 1 AND day = 2 AND id = 3", (1, 0, 0)),
        ("3 = id AND 2 = day AND 1 = shop", (1, 0, 0)),
        ("shop IN (1, 2) AND day = 2 AND id IN (3, 4, 4)", (4, 0, 0)),
        ("shop = 1", (0, 1, 1)),
        ("shop = 1 AND day = 2", (0, 1, 1)),
        ("shop = 1 AND id = 3", (0, 1, 1)),
        ("shop IN (1, 2, 3) AND day < 5", (0, 3, 3)),
        ("shop > 1", (0, 1, 0)),
        ("shop BETWEEN 1 AND 3 AND day = 1", (0, 1, 0)),
        // Nothing can match.
        ("shop = 1 AND day > 5 AND day < 5", (0, 0, 0)),
        ("shop IN (NULL)", (0, 0, 0)),
        // Nothing is known about the first column.
        ("day = 2 AND id = 3", ALL),
        ("shop <> 1", ALL),
        ("shop = 1 OR shop = 2", ALL),
        ("NOT shop = 1", ALL),
        ("shop = day", ALL),
        ("shop + 0 = 1", ALL),
        ("shop = 1 / 0", ALL),
        ("shop = NULL", ALL),
        ("count = 1", ALL),
        // A smaller type has the same order.
        ("shop = 3000000000", (0, 1, 1)),
    ] {
        let sql = format!("SELECT 1 FROM sales WHERE {condition}");
        assert_eq!(count(&sql), expected, "{condition}");
    }
    assert_eq!(count("SELECT 1 FROM sales"), ALL);
}

#[test]
fn the_values_of_a_subquery_leave_out_the_rest() {
    let select = select(
        "SELECT 1 FROM items WHERE id IN (SELECT item FROM sales) AND price > 1",
        &shop(),
    );
    let rows = |values: Vec<Value>| {
        let mut select = select.clone();
        let set = Answer::Set(Arc::new(values.into_iter().collect()));
        let answers = Answers::of(vec![set]);
        select.visit(|e| e.answer(&answers));
        let found = choose_places(table_of(&select), &select, None, None).accesses;
        (found != [Access::Everything]).then_some(found.len())
    };
    let numbers = |count: usize| (0..count).map(|n| Value::Int(n as i64)).collect::<Vec<_>>();
    assert_eq!(rows(Vec::new()), Some(0));
    assert_eq!(rows(vec![Value::Null]), Some(0));
    assert_eq!(rows([numbers(3), numbers(2)].concat()), Some(3));
    assert_eq!(rows(numbers(MAX_ACCESSES)), Some(MAX_ACCESSES));
    assert_eq!(rows(numbers(MAX_ACCESSES + 1)), None);
}

#[test]
fn places_next_to_each_other_become_one() {
    let catalog = catalog(&[
        "CREATE TABLE t (id bigint PRIMARY KEY, a bigint, b text)",
        "CREATE INDEX by_a ON t (a, b)",
        "CREATE TABLE lines (page int, line int, PRIMARY KEY (page, line)) PARTITION BY HASH (page)",
    ]);
    for (conditions, expected) in [
        ("t WHERE a IN (3, 1, 2, 1)", 1),
        // The end of -1 is written in a shorter way than the start of 0.
        ("t WHERE a IN (-1, 0, 1, 9223372036854775807)", 3),
        ("t WHERE a IN (6, 4, 2)", 3),
        ("t WHERE a IN (4, 3, 4, 4, 3, 5, 5)", 1),
        // Between them are those with another text.
        ("t WHERE a IN (1, 2) AND b = 'x'", 2),
        ("t WHERE a IN (1, 2) AND b > 'x'", 2),
        ("t WHERE id IN (1, 2, 3)", 3),
        // They are on different shards.
        ("lines WHERE page IN (1, 2, 3)", 3),
    ] {
        let sql = format!("SELECT * FROM {conditions}");
        let found = places(&sql, &catalog);
        assert_eq!(found.len(), expected, "{sql}: {found:?}");
        assert!(found.is_sorted_by_key(|access| match access {
            Access::Row(key) => key.key.to_vec(),
            Access::Rows { range, .. } | Access::Index { range, .. } => range.start.clone(),
            Access::Everything => panic!("{sql}"),
        }));
    }
}

#[test]
fn too_many_places_are_worse_than_the_whole_table() {
    let ids = |count: usize| {
        let list: Vec<_> = (0..count).map(|i| i.to_string()).collect();
        format!("SELECT 1 FROM items WHERE id IN ({})", list.join(", "))
    };
    assert_eq!(count(&ids(MAX_ACCESSES)).0, MAX_ACCESSES);
    assert_eq!(count(&ids(MAX_ACCESSES + 1)).1, usize::MAX);
}

/// Compares the places with a look at every row, for conditions of every kind.
#[test]
fn no_row_that_matches_is_left_out() {
    let (mut found, mut by_index) = (0, 0);
    for (partition, indexes) in [
        ("", &[][..]),
        (" PARTITION BY HASH (c)", &[]),
        (" PARTITION BY HASH (b, a)", &[]),
        ("", &["d", "b, d"]),
        (" PARTITION BY HASH (c)", &["d, c"]),
        (" PARTITION BY HASH (b, a)", &["c, b", "d, a, b"]),
    ] {
        let table = "CREATE TABLE t (a int, b bigint, c text, d int, PRIMARY KEY (a, b, c))";
        let mut definitions = vec![format!("{table}{partition}")];
        definitions.extend(indexes.iter().map(|i| format!("CREATE INDEX ON t ({i})")));
        let definitions: Vec<_> = definitions.iter().map(|d| &**d).collect();
        let catalog = catalog(&definitions);
        let table = catalog.table(&"t".into()).unwrap().clone();
        let mut rows = Vec::new();
        for n in 0..5 * 5 * 4 {
            let row = [
                Value::Int(n % 5 - 2),
                Value::Int(n / 5 % 5 - 2),
                Value::Text(["", "a", "a\0", "b"][n as usize / 25].into()),
                match n % 7 {
                    0 => Value::Null,
                    _ => Value::Int(n % 3),
                },
            ];
            rows.push((table.row_key(&row), row));
        }
        let mut seed = 1u64;
        let mut random = |n: usize| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (seed >> 40) as usize % n
        };
        for _ in 0..3_000 {
            let mut conditions = Vec::new();
            for _ in 0..1 + random(4) {
                let column = ["a", "b", "c", "d"][random(4)];
                let mut value = || match column {
                    "c" => ["''", "'a'", "'b'", "'aa'"][random(4)].to_string(),
                    _ => (random(7) as i64 - 3).to_string(),
                };
                let (x, y) = (value(), value());
                conditions.push(match random(8) {
                    0 => format!("{column} IN ({x}, {y}, NULL)"),
                    1 => format!("{column} BETWEEN {x} AND {y}"),
                    2 => format!("({column} = {x} OR {column} = {y})"),
                    n => {
                        let op = ["=", "=", "<", "<=", ">", ">="][n - 2 - usize::from(n > 7)];
                        match random(4) {
                            0 => format!("{x} {op} {column}"),
                            _ => format!("{column} {op} {x}"),
                        }
                    }
                });
            }
            let sql = format!("SELECT 1 FROM t WHERE {}", conditions.join(" AND "));
            let select = select(&sql, &catalog);
            let places = choose_places(&table, &select, None, None).accesses;
            let filter = select.filter.unwrap();
            for (key, row) in &rows {
                let times = places.iter().filter(|place| match place {
                    Access::Row(k) => k == key,
                    Access::Rows { place, range } => {
                        place.is_none_or(|p| p == key.place) && range.contains(&key.key)
                    }
                    Access::Everything => true,
                    Access::Index {
                        index: number,
                        place,
                        range,
                    } => {
                        by_index += 1;
                        let index = table.indexes.iter().find(|i| i.number == *number).unwrap();
                        let columns = index.columns.iter().map(|i| *i as u16);
                        let index = Index {
                            number: *number,
                            table: table.number,
                            columns: columns.collect(),
                            known: crate::indexes::Known::from_bytes([].into()),
                            usable_from: Time::ZERO,
                            progress: indexes::Progress::Ready,
                        };
                        let entry = index.entry(&key.key, &encode_row(row)).unwrap().unwrap();
                        place.is_none_or(|p| p == key.place) && range.contains(&entry.key)
                    }
                });
                let times = times.count();
                assert!(times <= 1, "{sql}{partition} reads {row:?} {times} times");
                if filter.holds(&|i: usize| row[i].clone()).unwrap() {
                    assert_eq!(times, 1, "{sql}{partition} misses {row:?}");
                    found += 1;
                }
            }
        }
    }
    assert!(found > 10_000, "only {found} rows matched");
    assert!(by_index > 10_000, "{by_index} looks at an entry");
}

#[test]
fn a_join_looks_up_only_the_keys_that_it_needs() {
    let shop = shop();
    let table = shop.table(&"sales".into()).unwrap();
    let look_up = |filter: &str, columns: &[usize], keys: &[&[i64]]| {
        let select = select(&format!("SELECT 1 FROM sales WHERE {filter}"), &shop);
        let to_values = |key: &&[i64]| key.iter().map(|n| Value::Int(*n)).collect();
        let lookup = Lookup {
            columns: columns.into(),
            keys: keys.iter().map(to_values).collect(),
            _memory: None,
        };
        choose_places(table, &select, None, Some(&lookup)).accesses
    };
    // Each row once, although two keys lead to the same one.
    let found = look_up("day = 1", &[0, 2], &[&[1, 1], &[1, 2], &[1, 1]]);
    assert_eq!(found.len(), 2);
    assert!(found.iter().all(|a| matches!(a, Access::Row(_))));
    // Without the first column, a lookup is no help.
    assert_eq!(look_up("true", &[1], &[&[1]]), [Access::Everything]);
    // The filter finds a single row by itself.
    let found = look_up("shop = 1 AND day = 1 AND id = 1", &[0], &[&[7]]);
    let row = [1, 1, 1].map(Value::Int);
    assert_eq!(found, [Access::Row(table.row_key(&row))]);
    assert!(look_up("true", &[0], &[]).is_empty());

    let can = |filter: Option<&str>, columns: &[usize]| {
        let filter = filter.map(|f| format!("SELECT 1 FROM sales WHERE {f}"));
        let filter = filter.and_then(|sql| select(&sql, &shop).filter);
        can_look_up(&Relation::Table(table.clone()), filter.as_ref(), columns)
    };
    assert!(can(None, &[0]) && can(None, &[0, 3]) && can(Some("shop = 1"), &[1]));
    assert!(!can(None, &[1, 2]) && !can(None, &[3]));
    // The column has to be next to those that are known.
    assert!(!can(Some("shop = 1"), &[2]) && !can(Some("shop > 1"), &[1]));
}

#[test]
fn a_better_place_to_look_costs_less() {
    let shop = shop();
    let costs = [
        "shop = 1 AND day = 1 AND id = 1",
        "shop = 1 AND day > 1",
        "shop > 1",
        "count = 1",
    ]
    .map(|condition| {
        let select = select(&format!("SELECT 1 FROM sales WHERE {condition}"), &shop);
        cost(&select.tables[0], select.filter.as_ref())
    });
    let all = cost(&shop.find(None, "sales").unwrap(), None);
    assert!(
        costs.is_sorted_by(|a, b| a < b) && costs[3] < all,
        "{costs:?}"
    );
}

#[test]
fn a_range_ends_after_its_prefix() {
    assert_eq!(after_all(vec![1, 2]), Some(vec![1, 3]));
    assert_eq!(after_all(vec![1, 255, 255]), Some(vec![2]));
    assert_eq!(after_all(vec![255, 255]), None);
    assert_eq!(after_all(Vec::new()), None);
}

#[test]
fn rows_in_the_order_of_the_key_need_no_sorting() {
    let shop = shop();
    let direction = |rest: &str| {
        let select = select(&format!("SELECT * FROM sales {rest}"), &shop);
        choose_places(table_of(&select), &select, None, None).direction
    };
    use Direction::*;
    for (rest, expected) in [
        ("", None),
        ("ORDER BY shop", Some(Ascending)),
        ("ORDER BY 1, day, id", Some(Ascending)),
        ("ORDER BY shop DESC, day DESC", Some(Descending)),
        ("ORDER BY shop, day DESC", None),
        ("ORDER BY day", None),
        ("ORDER BY shop + 0", None),
        ("ORDER BY shop::bigint", Some(Ascending)),
        ("ORDER BY shop::numeric, day DESC", None),
        ("ORDER BY shop::numeric, day", Some(Ascending)),
        ("ORDER BY shop::text", None),
        ("ORDER BY count", None),
        // Nothing after a whole key matters.
        ("ORDER BY shop, day, id, count DESC", Some(Ascending)),
        // A column with a single value doesn't matter either.
        ("WHERE shop = 1 ORDER BY day DESC", Some(Descending)),
        ("WHERE shop = 1 ORDER BY shop, day DESC", Some(Descending)),
        ("WHERE shop IN (1, 2) ORDER BY day", None),
        (
            "WHERE shop = 1 AND day = 1 AND id = 1 ORDER BY id",
            Some(Ascending),
        ),
    ] {
        assert_eq!(direction(rest), expected, "{rest}");
    }
    let grouped = select("SELECT shop FROM sales GROUP BY shop ORDER BY shop", &shop);
    let places = choose_places(table_of(&grouped), &grouped, None, None);
    assert_eq!(places.direction, None);
}

const ITEMS: [(i64, Option<&str>, Option<&str>, i64); 7] = [
    (1, Some("a"), Some("1.50"), 5),
    (2, Some("b"), None, 6),
    (3, None, Some("1.5"), 7),
    (4, Some("a"), Some("-2"), 8),
    (5, Some("c"), Some("100"), i64::MAX),
    (6, None, None, 1),
    (7, Some("b"), Some("0.001"), -3),
];

/// Computes a query on [`ITEMS`] as so many shards would. Goes through bytes, as between nodes.
fn answer(sql: &str, shards: usize) -> Result<Vec<String>, SqlError> {
    let select = Arc::new(select(sql, &shop()));
    let number = |e: &Option<Expr>| match e {
        Some(Expr::Const(Value::Int(n))) => Some(*n as usize),
        _ => None,
    };
    let needed = number(&select.limit);
    let mut parts: Vec<_> = (0..shards)
        .map(|_| Part::new(select.clone(), needed, None))
        .collect();
    for (id, name, price, stock) in ITEMS {
        let row = [
            Value::Int(id),
            name.map_or(Value::Null, |n| Value::Text(n.into())),
            price.map_or(Value::Null, |p| Value::parse(p, Type::Numeric).unwrap()),
            Value::Int(stock),
        ];
        let part = &mut parts[id as usize * 5 % shards];
        part.add_stored(table_of(&select), &encode_row(&row), Some(Time::new(9)))?;
    }
    let parts = parts.into_iter().map(|part| {
        let bytes = postcard::to_stdvec(&part.finish()).unwrap();
        postcard::from_bytes(&bytes).unwrap()
    });
    let rows = merge(&select, parts.collect(), needed)?;
    Ok(rows.iter().map(|row| line(row)).collect())
}

#[test]
fn the_number_of_shards_changes_no_answer() {
    for (sql, expected) in [
        (
            "SELECT id FROM items ORDER BY id DESC LIMIT 3",
            &["7", "6", "5"][..],
        ),
        (
            "SELECT name, id FROM items ORDER BY name, id DESC",
            &["a 4", "a 1", "b 7", "b 2", "c 5", "NULL 6", "NULL 3"],
        ),
        (
            "SELECT id FROM items ORDER BY price DESC NULLS LAST, stock DESC",
            &["5", "3", "1", "7", "4", "2", "6"],
        ),
        (
            "SELECT id FROM items WHERE stock > 6 ORDER BY 1",
            &["3", "4", "5"],
        ),
        // Null is neither true nor false.
        (
            "SELECT id FROM items WHERE price > 0 ORDER BY 1",
            &["1", "3", "5", "7"],
        ),
        ("SELECT id FROM items WHERE NOT price > 0", &["4"]),
        (
            "SELECT count(*), count(price), min(price), max(name) FROM items",
            &["7 5 -2 c"],
        ),
        // Decimal places come from all of the values, on whatever shard they are.
        ("SELECT sum(price) FROM items", &["101.001"]),
        ("SELECT avg(id) FROM items", &["4.0000000000000000"]),
        (
            "SELECT name, count(*), sum(id) FROM items GROUP BY name ORDER BY name",
            &["a 2 5", "b 2 9", "c 1 5", "NULL 2 9"],
        ),
        (
            "SELECT name FROM items GROUP BY name HAVING sum(id) = 5 ORDER BY 1 LIMIT 1",
            &["a"],
        ),
        // Without rows there is one group, unless there is a key.
        (
            "SELECT count(*), sum(id), min(name), avg(id) FROM items WHERE false",
            &["0 NULL NULL NULL"],
        ),
        ("SELECT count(*) FROM items WHERE false GROUP BY id", &[]),
        // The sum doesn't fit in a bigint on the way, and does in the end.
        ("SELECT sum(stock) FROM items", &["9223372036854775831"]),
        ("SELECT id FROM items LIMIT 0", &[]),
    ] {
        for shards in 1..=8 {
            let found = answer(sql, shards).unwrap();
            assert_eq!(found, expected, "{sql} on {shards} shards");
        }
    }
}

#[test]
fn an_error_counts_only_if_its_row_is_in_the_result() {
    let good = "SELECT 1 / (id - 1) FROM items ORDER BY id DESC LIMIT 6";
    let bad = "SELECT 1 / (id - 1) FROM items ORDER BY id DESC LIMIT 7";
    let filtered = "SELECT 1 / (id - 1) FROM items WHERE id > 1 ORDER BY id";
    for shards in 1..=8 {
        assert_eq!(answer(good, shards).unwrap().len(), 6);
        assert_eq!(answer(filtered, shards).unwrap().len(), 6);
        assert_eq!(
            answer(bad, shards).unwrap_err().code,
            code::DIVISION_BY_ZERO
        );
    }
}

/// Once there are twice as many rows as needed, the last ones are dropped, and never a wrong one.
#[test]
fn a_part_keeps_the_first_rows_of_many() {
    let select = Arc::new(select(
        "SELECT id FROM items ORDER BY id LIMIT 1500",
        &shop(),
    ));
    let mut part = Part::new(select.clone(), Some(1_500), None);
    let mut most = 0;
    for n in 0..20_000i64 {
        // Every number from 0 to 19,999, in some order.
        let id = n * 7_919 % 20_000;
        assert!(!part.add(&|_| Value::Int(id)).unwrap().is_full());
        most = most.max(part.len());
    }
    assert!(most <= 3_002, "{most}");
    let part = part.finish();
    assert_eq!(part.rows.len(), 1_500);
    let rows = merge(&select, vec![part], Some(1_500)).unwrap();
    let want = (0..1_500).map(|id| vec![Value::Int(id)]);
    assert!(rows.into_iter().eq(want));
}

#[test]
fn rows_that_come_in_order_stop_the_scan() {
    let select = Arc::new(select("SELECT id FROM items ORDER BY id LIMIT 2", &shop()));
    let mut part = Part::new(select, Some(2), None);
    part.is_ordered = true;
    assert!(!part.add(&|_| Value::Int(1)).unwrap().is_full());
    assert!(part.add(&|_| Value::Int(2)).unwrap().is_full());
    assert!(part.add(&|_| Value::Int(3)).unwrap().is_full());
    assert_eq!(part.len(), 2);
}

/// Some shards give their rows in order and others don't, and one of them after another adds its rows.
#[test]
fn shards_can_add_their_rows_one_after_another() {
    let mut read = 0;
    for order in ["stock, id", "stock DESC, id DESC", "stock % 7, stock, id"] {
        for limit in [1, 20, 150, 5_000] {
            let text = format!("SELECT id, stock FROM items ORDER BY {order} LIMIT {limit}");
            let select = Arc::new(select(&text, &shop()));
            let mut part = Part::new(select.clone(), Some(limit), None);
            let mut want = Vec::<(i64, i64)>::new();
            for shard in 0..4 {
                let ids = (0..500_i64).map(|n| n * 4 + shard);
                let mut rows: Vec<_> = ids.map(|id| (id * 7_919 % 1_009, id)).collect();
                part.is_ordered = shard != 2;
                if part.is_ordered {
                    match order {
                        "stock, id" => rows.sort(),
                        "stock DESC, id DESC" => rows.sort_by(|a, b| b.cmp(a)),
                        _ => rows.sort_by_key(|(stock, id)| (stock % 7, *stock, *id)),
                    }
                }
                want.extend(&rows);
                for (stock, id) in rows {
                    let row = |i: usize| Value::Int(if i == 0 { id } else { stock });
                    read += usize::from(limit == 20 && shard == 3);
                    if part.add(&row).unwrap().is_full() {
                        break;
                    }
                }
                part.end_shard();
            }
            match order {
                "stock, id" => want.sort(),
                "stock DESC, id DESC" => want.sort_by(|a, b| b.cmp(a)),
                _ => want.sort_by_key(|(stock, id)| (stock % 7, *stock, *id)),
            }
            let want = want.into_iter().take(limit);
            let want = want.map(|(stock, id)| vec![Value::Int(id), Value::Int(stock)]);
            let rows = merge(&select, vec![part.finish()], Some(limit)).unwrap();
            assert!(rows.into_iter().eq(want), "{order} {limit}");
        }
    }
    assert!(read < 40, "it read {read} rows of the last shard");
}

/// Rows that come after the needed ones so far are left out without computing their output, and then it must
/// still be the same rows, whatever they are sorted by.
#[test]
fn the_first_rows_are_those_of_the_whole_order() {
    for order in [
        "stock, id",
        "stock DESC, id DESC",
        "name, stock DESC, id",
        "-stock, id",
        "stock % 7, stock, id",
    ] {
        let text = format!("SELECT id, stock FROM items ORDER BY {order}");
        let all = Arc::new(select(&text, &shop()));
        let first = Arc::new(select(&format!("{text} LIMIT 20"), &shop()));
        let (mut whole, mut part) = (
            Part::new(all.clone(), None, None),
            Part::new(first.clone(), Some(20), None),
        );
        for id in 0..5_000_i64 {
            let stock = id * 7_919 % 1_009;
            let row = |i: usize| match i {
                0 => Value::Int(id),
                _ if id % 97 == 0 => Value::Null,
                1 => Value::Text((stock % 3).to_string()),
                _ => Value::Int(stock),
            };
            whole.add(&row).unwrap();
            part.add(&row).unwrap();
        }
        assert!(part.len() < 300);
        let mut want = merge(&all, vec![whole.finish()], None).unwrap();
        want.truncate(20);
        assert_eq!(
            merge(&first, vec![part.finish()], Some(20)).unwrap(),
            want,
            "{order}"
        );
    }
}

/// A row that comes late in the table must not have to be lucky twice.
#[test]
fn every_row_is_as_likely_in_a_random_order() {
    let select = Arc::new(select(
        "SELECT id FROM items ORDER BY random() LIMIT 10",
        &shop(),
    ));
    let mut late = 0;
    for _ in 0..100 {
        let mut part = Part::new(select.clone(), Some(10), None);
        for id in 0..4_000 {
            part.add(&|_: usize| Value::Int(id)).unwrap();
        }
        let rows = merge(&select, vec![part.finish()], Some(10)).unwrap();
        late += rows
            .iter()
            .filter(|row| matches!(row[0], Value::Int(2_000..)))
            .count();
    }
    // About 500 of the 1,000. Being so far off is less likely than one in a million million.
    assert!((380..620).contains(&late), "{late}");
}

#[test]
fn a_filter_is_checked_before_anything_else_is_computed() {
    let select = Arc::new(select("SELECT name FROM items WHERE id = 1", &shop()));
    let mut part = Part::new(select, None, None);
    let asked = Cell::new(0);
    let row = |id| {
        let asked = &asked;
        move |i| {
            asked.set(asked.get() | 1 << i);
            Value::Int(id)
        }
    };
    part.add(&row(2)).unwrap();
    assert_eq!((part.len(), asked.take()), (0, 0b01));
    part.add(&row(1)).unwrap();
    assert_eq!((part.len(), asked.take()), (1, 0b11));
}

#[test]
fn a_stored_row_that_is_cut_off_is_refused() {
    // A query only decodes a row up to the last column that it reads.
    let select = Arc::new(select("SELECT * FROM items", &shop()));
    let table = table_of(&select);
    let row = [1, 2, 3, 4].map(Value::Int);
    let bytes = encode_row(&row);
    for len in 0..bytes.len() {
        let mut part = Part::new(select.clone(), None, None);
        let result = part.add_stored(table, &bytes[..len], None);
        assert_eq!(result.err().unwrap().code, code::CORRUPT, "{len} bytes");
    }
}

#[test]
fn a_join_counts_the_memory_of_its_groups() {
    let meter = Meter::default();
    // Another join uses all of the GiB but 4 MiB.
    let _other = meter.reserve((1 << 30) - (4 << 20)).unwrap();
    let grouped = "SELECT name, max(name) FROM items GROUP BY name";
    let select = Arc::new(select(grouped, &shop()));
    let memory = meter.reserve(0).unwrap();
    let mut part = Part::new(select, None, Some(memory));
    let mut failed = None;
    for n in 0..5_000 {
        let name = format!("{n:0>10000}");
        if let Err(e) = part.add(&|_| Value::Text(name.clone())) {
            failed = Some((n, e.code));
            break;
        }
    }
    // Twice 10,000 bytes for each group.
    let (groups, code) = failed.expect("it has no limit");
    assert_eq!(code, code::OUT_OF_MEMORY);
    assert!((150..250).contains(&groups), "{groups}");
}

#[test]
fn values_with_distinct_count_as_memory() {
    let meter = Meter::default();
    let _other = meter.reserve((1 << 30) - (4 << 20)).unwrap();
    let select = Arc::new(select("SELECT count(DISTINCT name) FROM items", &shop()));
    let mut part = Part::new(select, None, Some(meter.reserve(0).unwrap()));
    let mut add = |n: usize| part.add(&|_| Value::Text(format!("{n:0>10000}")));
    // Equal ones are only there once.
    for n in 0..2_000 {
        add(n % 7).unwrap();
    }
    let failed = (0..2_000).find_map(|n| Some((n, add(n).err()?.code)));
    let (values, code) = failed.expect("it has no limit");
    assert_eq!(code, code::OUT_OF_MEMORY);
    assert!((350..450).contains(&values), "{values}");
}

#[test]
fn distinct_on_keeps_one_row_for_each_value() {
    let meter = Meter::default();
    let sql = "SELECT DISTINCT ON (stock) stock, id FROM items ORDER BY stock DESC, id";
    let select = select(sql, &shop());
    for is_ordered in [false, true] {
        let mut part = Part::new(&select, None, Some(meter.reserve(0).unwrap()));
        part.is_ordered = is_ordered;
        for n in 0..60 {
            // In order, the stock goes down and the id up.
            let (stock, id) = match is_ordered {
                true => (2 - n / 20, n),
                false => (n % 3, (n * 7) % 60),
            };
            let progress = part.add(&|i| Value::Int(if i == 3 { stock } else { id }));
            assert!(!progress.unwrap().is_full());
        }
        let part = part.finish();
        assert_eq!(part.len(), 3, "{is_ordered}");
        let rows = merge(&select, vec![part], None).unwrap();
        let ids = match is_ordered {
            true => [0, 20, 40],
            false => [2, 1, 0],
        };
        let expected: Vec<_> = (0..3)
            .map(|n| vec![Value::Int(2 - n), Value::Int(ids[n as usize])])
            .collect();
        assert_eq!(rows, expected);
    }
    // With an order, it can stop at the first row that isn't needed.
    let mut part = Part::new(&select, Some(2), None);
    part.is_ordered = true;
    let mut add = |stock: i64, id: i64| {
        let progress = part.add(&|i| Value::Int(if i == 3 { stock } else { id }));
        progress.unwrap().is_full()
    };
    assert!(!add(5, 1) && !add(5, 2) && add(4, 3));
}

#[test]
fn the_long_numbers_of_sums_count() {
    let meter = Meter::default();
    let _other = meter.reserve((1 << 30) - (4 << 20)).unwrap();
    let grouped = "SELECT id, sum(price) FROM items GROUP BY id";
    let select = Arc::new(select(grouped, &shop()));
    let mut part = Part::new(select, None, Some(meter.reserve(0).unwrap()));
    let long = |sign: &str| Value::parse(&format!("{sign}1e30000"), Type::Numeric).unwrap();
    let (more, less) = (long(""), long("-"));
    let mut add = |id: i64, n: &Value| {
        part.add(&|i| match i {
            0 => Value::Int(id),
            _ => n.clone(),
        })
    };
    // One sum that grows and shrinks takes no more than its largest value.
    for _ in 0..500 {
        add(0, &more).unwrap();
        add(0, &less).unwrap();
    }
    // Each of these has about 12,500 bytes.
    let failed = (1..2_000).find_map(|id| Some((id, add(id, &more).err()?.code)));
    let (groups, code) = failed.expect("it has no limit");
    assert_eq!(code, code::OUT_OF_MEMORY);
    assert!((250..350).contains(&groups), "{groups}");
}

#[test]
fn columns_are_only_compared_by_value_if_their_order_stays() {
    let column = || Box::new(Expr::Column(3));
    let cast = |from, to| Expr::Cast(column(), from, to);
    assert_eq!(column_of(&cast(Type::Int2, Type::Int8)), Some(3));
    assert_eq!(column_of(&cast(Type::Int4, Type::Int8)), Some(3));
    assert_eq!(column_of(&cast(Type::Int2, Type::Int4)), Some(3));
    assert_eq!(column_of(&cast(Type::Int8, Type::Int4)), None);
    assert_eq!(column_of(&cast(Type::Int8, Type::Numeric)), None);
    let one = Box::new(Expr::Const(Value::Int(1)));
    let sum = Expr::Arith(ArithOp::Add, column(), one, Type::Int4);
    assert_eq!(column_of(&sum), None);
}

/// Tries again if a busy machine made it take too long.
fn fetch_now(db: &Database, query: &Arc<Select>, own: &OwnRows) -> Vec<PartResult> {
    let start = std::time::Instant::now();
    loop {
        match fetch(db, query, None, None, None, own, Reading::Now) {
            Err(e) if e.code == code::SERIALIZATION && start.elapsed().as_secs() < 30 => {}
            parts => return parts.unwrap(),
        }
    }
}

/// A node can stop after it has made an index and before all shards know it.
#[test]
fn a_shard_that_has_not_heard_of_an_index_is_told_again() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path(), 3).unwrap());
    let mut connection = db.connect().unwrap();
    let rows = (0..100).map(|id| format!("({id}, {})", id % 5));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let sql = format!("CREATE TABLE t (id int PRIMARY KEY, a int); INSERT INTO t VALUES {rows}");
    connection.run(&sql).unwrap();
    let index = NewIndex {
        only: None,
        table: "t".into(),
        columns: vec![1],
        unique: None,
        is_filled: true,
    };
    let write = crate::types::Write::CreateTable {
        number: None,
        name: "i".into(),
        definition: index.encode(),
        needs: Vec::new(),
    };
    let transaction = crate::types::Transaction {
        writes: vec![write],
        ..crate::types::Transaction::new()
    };
    block_on(db.ledger.commit(transaction, true)).unwrap();
    db.reload_catalog().unwrap();

    let query = "SELECT id FROM t WHERE a = 3";
    let query = Arc::new(select(query, &db.catalog()));
    let parts = || {
        let own = OwnRows::default();
        let parts = fetch_now(&db, &query, &own);
        assert_eq!(parts.iter().map(|p| p.len()).sum::<usize>(), 20);
        parts.iter().filter(|p| p.lacks_index).count()
    };
    // The shards give one part together, or one each if one of them was busy.
    assert!([1, 3].contains(&parts()));
    let start = std::time::Instant::now();
    while parts() > 0 {
        assert!(start.elapsed().as_secs() < 30);
    }
}

/// The columns that decide the shard don't have to be in an index, or can be cut off in it. Then rows with
/// different places have the same entries to look at.
#[test]
fn a_shard_reads_the_same_part_of_an_index_only_once() {
    let catalog = catalog(&[
        "CREATE TABLE t (id int, b int, a int, s text, PRIMARY KEY (id, b)) PARTITION BY HASH (b)",
        "CREATE INDEX by_a ON t (a)",
        "CREATE INDEX by_s ON t (s, b)",
    ]);
    let looked_at = |sql: &str, lookup: Option<&Lookup>, shards| {
        let query = Arc::new(select(sql, &catalog));
        let count = ShardCount::new(shards).unwrap();
        let own = OwnRows::default();
        let table = table_of(&query);
        let places = Places::find(table, &query, None, lookup, None, &own, count).unwrap();
        for accesses in places.shards.values() {
            let ranges = accesses.iter().map(|access| match access {
                Access::Index { range, .. } => range,
                other => panic!("{other:?}"),
            });
            let mut ranges: Vec<_> = ranges.collect();
            ranges.sort_by_key(|range| &range.start);
            let is_before = |pair: &[&RowRange]| *pair[0].end.as_ref().unwrap() <= pair[1].start;
            assert!(ranges.windows(2).all(is_before), "{ranges:?}");
        }
        let first = places.shards.get(&ShardId(0));
        (places.shards.len(), first.map_or(0, Vec::len))
    };
    let keys = |values: &[i64]| Lookup {
        columns: vec![2, 1],
        keys: (0..50)
            .flat_map(|b| {
                values
                    .iter()
                    .map(move |a| vec![Value::Int(*a), Value::Int(b)])
            })
            .collect(),
        _memory: None,
    };
    for shards in [1, 3] {
        // One place has 7 and 8, the other only 7. Which of them comes first depends on their hashes.
        for both in [0, 1] {
            let mut some = keys(&[7, 8]);
            some.keys.retain(|key| match key[..] {
                [Value::Int(a), Value::Int(b)] => b == both || (a, b) == (7, 1 - both),
                _ => unreachable!(),
            });
            assert_eq!(some.keys.len(), 3);
            looked_at("SELECT id FROM t", Some(&some), shards);
        }
        let of_all = usize::from(shards);
        let found = looked_at("SELECT id FROM t", Some(&keys(&[7])), shards);
        assert_eq!(found, (of_all, 1));
        let found = looked_at("SELECT id FROM t", Some(&keys(&[7, 8])), shards);
        assert_eq!(found, (of_all, 2));
        let list = (0..50)
            .map(|b| b.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let long = "x".repeat(2 * indexes::MAX_VALUES);
        let sql = format!("SELECT id FROM t WHERE s = '{long}' AND b IN ({list})");
        assert_eq!(looked_at(&sql, None, shards), (of_all, 1));
    }
}

/// What it has found in the first shard is not lost if it pauses in the second one, and then the index is dropped or the shard
/// moves to another node.
#[test]
fn a_scan_of_several_shards_can_pause() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path(), 2).unwrap());
    let mut connection = db.connect().unwrap();
    let rows = (0..200).map(|id| format!("({id}, {})", id % 5));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let sql = "CREATE TABLE t (id int PRIMARY KEY, a int); CREATE INDEX i ON t (a)";
    connection.run(sql).unwrap();
    let insert = format!("INSERT INTO t VALUES {rows}");
    connection.run(&insert).unwrap();
    let query = "SELECT a, count(*) FROM t WHERE a IN (1, 3) GROUP BY a";
    let query = Arc::new(select(query, &db.catalog()));
    let own = OwnRows::default();
    let count = db.ledger.shard_count();
    let mut places = Places::find(table_of(&query), &query, None, None, None, &own, count).unwrap();
    let scans = places.scans(&query, None, ReadAt::Latest, None, false);
    let [(first, one), (second, other)] = &scans[..] else {
        panic!("both have some");
    };
    let look = |shard, running: &mut Running, pace: Pace| {
        looked_up(30_000, || {
            let look = |state: &State, _| running.look(state, &pace);
            db.ledger.look_at(shard, &Scope::All, look).ok()
        })
        .expect("a shard can only be busy for a moment")
    };
    let mut alone = Running::new(one.clone());
    assert!(look(*first, &mut alone, Pace::rows(3)).is_none());
    assert!(alone.begin_again().is_ok());
    for (has_moved, is_dropped) in [(true, false), (false, false), (false, true)] {
        let mut running = Running::new(one.clone());
        let found = look(*first, &mut running, Pace::to_the_end());
        assert!(found.unwrap().is_ok());
        running.go_to(other.clone());
        assert!(look(*second, &mut running, Pace::rows(3)).is_none());
        if has_moved {
            let error = running.begin_again().err().unwrap();
            assert_eq!(error.code, code::SERIALIZATION);
            continue;
        }
        if is_dropped {
            connection.run("DROP INDEX i").unwrap();
        }
        let found = look(*second, &mut running, Pace::to_the_end()).unwrap();
        if is_dropped {
            assert_eq!(found.unwrap_err().code, code::SERIALIZATION);
            continue;
        }
        found.unwrap();
        let bounds = Bounds {
            offset: 0,
            limit: None,
        };
        let parts = vec![running.end().unwrap()];
        let (mut rows, _) = bounds.finish(&query, parts, None).unwrap();
        rows.sort_by_key(|row| line(row));
        assert_eq!(
            rows.iter().map(|r| line(r)).collect::<Vec<_>>(),
            ["1 40", "3 40"]
        );
    }
}

/// The first rows for each of several values come from the places where they are first, and nothing after them is read.
#[test]
fn a_scan_stops_after_the_first_rows_of_each_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path(), 2).unwrap());
    let mut connection = db.connect().unwrap();
    let long = "x".repeat(2 * indexes::MAX_VALUES);
    let rows = (0..300).map(|id| {
        let (a, b) = (id % 7, id * 37 % 101);
        // Some entries of the last index are cut off.
        let text = if a == 3 { &long[..] } else { "x" };
        match id % 10 {
            0 => format!("({id}, {a}, NULL, '{text}{b}')"),
            _ => format!("({id}, {a}, {b}, '{text}{b}')"),
        }
    });
    let rows = rows.collect::<Vec<_>>().join(", ");
    // With the second key, all rows with the same value are on one shard.
    for (table, key) in [("t", "id"), ("u", "a, id")] {
        let sql = format!(
            "CREATE TABLE {table} (id int, a int, b int, s text, PRIMARY KEY ({key})); \
             CREATE INDEX {table}_b ON {table} (a, b); CREATE INDEX {table}_s ON {table} (a, s); \
             INSERT INTO {table} VALUES {rows}"
        );
        connection.run(&sql).unwrap();
    }
    let before = db.ledger.time_to_read().unwrap();
    let count = db.ledger.shard_count();
    let own = OwnRows::default();
    // The values that are next to each other must not become one place.
    let query = |table: &str, rest: &str| {
        let sql = format!("SELECT a, id, b, s FROM {table} WHERE a IN (1, 2, 3, 5) {rest}");
        select(&sql, &db.catalog())
    };
    for (table, rest, order, most, places) in [
        ("t", "", "a, b DESC, id DESC", 3, Some(4)),
        ("t", "", "b, id", 2, Some(4)),
        ("t", "AND id % 2 = 0", "b DESC, id DESC", 4, Some(4)),
        ("t", "AND b < 50", "b DESC", 3, Some(4)),
        ("t", "", "id DESC", 5, None),
        ("u", "", "id DESC", 5, Some(4)),
        ("u", "", "b DESC, id DESC", 3, Some(4)),
        ("t", "", "s DESC, id DESC", 3, Some(4)),
        ("t", "", "", 1, Some(4)),
        ("t", "", "b, id DESC", 3, None),
        ("t", "", "b NULLS FIRST", 3, None),
        ("t", "", "b + 1", 3, None),
    ] {
        let of_all = query(table, rest);
        let sorted = match order {
            "" => query(table, rest),
            order => query(table, &format!("{rest} ORDER BY {order}")),
        };
        let columns = sorted.order.iter().map(|o| Order {
            by: SortKey::Expr(match &o.by {
                SortKey::Output(index) => sorted.output[*index].clone(),
                SortKey::Expr(e) => e.clone(),
            }),
            ..o.clone()
        });
        let first = Arc::new(Select {
            first_of_each: Some(Arc::new(FirstOfEach {
                columns: vec![1],
                order: columns.collect(),
                most,
            })),
            ..of_all.clone()
        });
        let choice = choose_places(table_of(&first), &first, None, None);
        let found = choice.first_of_each.map(|_| choice.accesses.len());
        assert_eq!(found, places, "{order}");
        if places.is_none() {
            continue;
        }
        let of_all = Arc::new(of_all);
        for (at, step) in [
            (ReadAt::Latest, 1_000),
            (ReadAt::AsOf(before), 1_000),
            (ReadAt::AsOf(before), 1),
            (ReadAt::AsOf(before), 7),
        ] {
            if let ReadAt::AsOf(_) = at {
                // So this has to look at what was there before.
                let sql = format!("UPDATE {table} SET b = b + 1 WHERE id % 5 = 1");
                connection.run(&sql).unwrap();
            }
            let read = |select: &Arc<Select>| {
                let places = Places::find(table_of(select), select, None, None, None, &own, count);
                let scans = places.unwrap().scans(select, None, at, None, false);
                let of_shard = |(shard, scan): &(ShardId, Arc<Scan>)| {
                    let mut running = Running::new(scan.clone());
                    let look = |running: &mut Running| {
                        looked_up(30_000, || {
                            let look = |state: &State, _| running.look(state, &Pace::rows(step));
                            db.ledger.look_at(*shard, &Scope::All, look).ok()
                        })
                    };
                    loop {
                        if let Some(result) = look(&mut running).expect("it is only busy") {
                            break result.unwrap();
                        }
                    }
                    let rows = merge(select, vec![running.end().unwrap()], None);
                    rows.unwrap()
                };
                scans.iter().map(of_shard).collect::<Vec<_>>()
            };
            let expected = read(&of_all);
            assert!(
                expected.iter().any(|rows| !rows.is_empty()),
                "{order} {step}"
            );
            for (mut all, mut found) in expected.into_iter().zip(read(&first)) {
                // What decides about the order, without those that have to be read because their entries are cut off.
                let keys = |rows: &mut Vec<Vec<Value>>| {
                    let mut keys = Vec::new();
                    for a in [1, 2, 3, 5] {
                        let mut own: Vec<_> =
                            rows.iter().filter(|r| r[0] == Value::Int(a)).collect();
                        own.sort_by(|x, y| {
                            let differ = sorted.order.iter().map(|o| {
                                let by = match &o.by {
                                    SortKey::Output(index) => *index,
                                    SortKey::Expr(Expr::Column(column)) => [1, 0, 2, 3][*column],
                                    SortKey::Expr(_) => unreachable!("it is no column"),
                                };
                                part::compare(&x[by], &y[by], o.descending, o.nulls_first)
                            });
                            differ.fold(Ordering::Equal, Ordering::then)
                        });
                        keys.push(own.into_iter().take(most).cloned().collect::<Vec<_>>());
                    }
                    keys
                };
                let len = found.len();
                let values = all.iter().map(|row| row[0].to_text(Type::Int4));
                let values = values.collect::<HashSet<_>>().len();
                let (all, found) = (keys(&mut all), keys(&mut found));
                match order {
                    "" => {}
                    "b DESC" => {
                        let values = |rows: Vec<Vec<Vec<Value>>>| -> Vec<_> {
                            rows.into_iter()
                                .flatten()
                                .map(|row| row[2].clone())
                                .collect()
                        };
                        assert_eq!(values(found), values(all), "{order} {step}");
                    }
                    _ => assert_eq!(found, all, "{order} {step}"),
                }
                match order.starts_with('s') {
                    true => assert!(len < 55),
                    false => assert_eq!(len, values * most, "{order} {step}"),
                }
            }
        }
    }
}

/// What `OFFSET` has left out by an index isn't known without it.
#[test]
fn rows_after_an_offset_are_not_read_without_their_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path(), 2).unwrap());
    let mut connection = db.connect().unwrap();
    let rows = (0..60).map(|id| format!("({id}, {})", id % 5));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let sql = "CREATE TABLE t (id int PRIMARY KEY, a int); CREATE INDEX i ON t (a)";
    connection.run(sql).unwrap();
    connection
        .run(&format!("INSERT INTO t VALUES {rows}"))
        .unwrap();
    let query = select(
        "SELECT id FROM t ORDER BY a, id LIMIT 30 OFFSET 30",
        &db.catalog(),
    );
    let query = Arc::new(query);
    let table = table_of(&query);
    let own = OwnRows::default();
    let count = db.ledger.shard_count();
    let skipped = || {
        let mut places = Places::find(table, &query, Some(60), None, None, &own, count).unwrap();
        let mut scans = places.scans(&query, Some(60), ReadAt::Latest, None, false);
        let at = db.ledger.time_to_read().unwrap();
        // A shard can't be looked at as of a time that it hasn't promised to keep yet. Asking it changes that.
        fetch(&db, &query, None, None, None, &own, Reading::AsOf(at)).unwrap();
        let skipped = in_order::skip(&db, &query, &mut scans, 30, at).unwrap()?;
        for (_, scan) in &mut scans {
            Arc::make_mut(scan).at = ReadAt::AsOf(at);
        }
        Some((skipped, scans))
    };
    let start = std::time::Instant::now();
    let (skipped, scans) = loop {
        // A shard can be busy.
        match skipped() {
            Some((30, scans)) => break (30, scans),
            _ => assert!(start.elapsed().as_secs() < 30),
        }
    };
    let read = || {
        let (parts, _) = db.ledger.scan_each(scans.clone()).unwrap();
        let parts = parts.into_iter().collect::<Result<Vec<_>, _>>()?;
        Ok::<_, SqlError>(parts.iter().map(PartResult::len).sum::<usize>())
    };
    assert_eq!(read().unwrap(), 60 - skipped);
    connection.run("DROP INDEX i").unwrap();
    assert_eq!(read().unwrap_err().code, code::SERIALIZATION);
}

/// Entries of an index are cut off, and then their order says nothing about the rows.
#[test]
fn long_values_come_in_their_order_too() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path(), 2).unwrap());
    let mut connection = db.connect().unwrap();
    let start = "x".repeat(2 * indexes::MAX_VALUES);
    // The keys have the opposite order of the texts.
    let rows = (0..60).map(|id| match id % 3 {
        0 => format!("({id}, 'a{:02}')", 60 - id),
        _ => format!("({id}, '{start}{:02}')", 60 - id),
    });
    let rows = rows.collect::<Vec<_>>().join(", ");
    let sql = "CREATE TABLE t (id int PRIMARY KEY, a text); CREATE INDEX i ON t (a)";
    connection.run(sql).unwrap();
    let sql = format!("INSERT INTO t VALUES {rows}");
    connection.run(&sql).unwrap();
    let query = "SELECT id FROM t WHERE a < 'b'";
    let query = Arc::new(select(query, &db.catalog()));
    let is_ready = || {
        let own = OwnRows::default();
        let parts = fetch_now(&db, &query, &own);
        parts.iter().all(|part| !part.lacks_index)
    };
    let started = std::time::Instant::now();
    while !is_ready() {
        assert!(started.elapsed().as_secs() < 30);
    }
    for (direction, limit) in [("", 3), ("", 25), ("DESC", 5), ("DESC", 45)] {
        // Only the first one can use the index.
        let answers = ["a", "coalesce(a, '')"].map(|value| {
            let sql = format!("SELECT id FROM t ORDER BY {value} {direction} LIMIT {limit}");
            let query = select(&sql, &db.catalog());
            let access = choose_places(table_of(&query), &query, Some(limit), None).accesses;
            assert_eq!(matches!(access[..], [Access::Index { .. }]), value == "a");
            format!("{:?}", connection.run(&sql).unwrap())
        });
        assert_eq!(answers[0], answers[1], "{direction} {limit}");
    }
}

/// The direct way to a row gives the same as the general one, and is only taken where it can be.
#[test]
fn a_row_that_is_looked_up_by_its_key_is_the_same() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path(), 3).unwrap());
    let mut connection = db.connect().unwrap();
    let sql = "CREATE TABLE t (a int, b text, n numeric, d int, PRIMARY KEY (b, a)); \
        CREATE TABLE f (x numeric PRIMARY KEY, y int); \
        CREATE TABLE c (k char(5) PRIMARY KEY, y int); \
        INSERT INTO c VALUES ('ab', 1); \
        INSERT INTO t VALUES (1, 'x', 1.50, NULL), (2, 'x', NULL, 7), (1, 'y', 3, 8); \
        INSERT INTO f VALUES (1.50, 1)";
    connection.run(sql).unwrap();
    let old = select("SELECT * FROM t WHERE a = 1 AND b = 'x'", &db.catalog());
    let own = OwnRows::default();
    let params = [Value::Int(1), Value::Text("x".into()), Value::Null];
    let now = Value::Timestamptz(5);
    let is_direct = |sql: &str| {
        let query = select(sql, &db.catalog());
        let rows = run_in_general(&db, &query, &params, &now, None, &own);
        let rows = rows.map(|output| output.rows);
        let start = std::time::Instant::now();
        loop {
            let found = by_key::look(&db, &query, &params, &now, &own);
            if let Some(found) = found {
                assert_eq!(Ok(found), rows, "{sql}");
                return true;
            }
            // The shard can be busy for a moment.
            if start.elapsed().as_millis() > 300 {
                return false;
            }
        }
    };
    for (rest, want) in [
        ("* FROM t WHERE a = 1 AND b = 'x'", true),
        ("n, a, d FROM t WHERE 'x' = b AND 1 = a", true),
        ("n, a, n FROM t WHERE a = 1 AND b = 'x'", true),
        ("n, b FROM t WHERE a = $1 AND b = $2", true),
        ("n FROM t WHERE a = 5 AND b = 'x'", true),
        ("d FROM t WHERE a = 1 AND b = 'x' ORDER BY d", true),
        ("d FROM t WHERE a = $3 AND b = 'x'", false),
        ("d FROM t WHERE a = 1", false),
        ("d FROM t WHERE a = 1 AND a = 2 AND b = 'x'", true),
        ("d FROM t WHERE a = 1 AND b = 'x' AND d = 1", true),
        ("d FROM t WHERE a = 1 AND b = 'x' LIMIT 0", false),
        ("d FROM t WHERE a = 1 AND b = 'x' LIMIT 1", true),
        ("d FROM t WHERE a = 1 AND b = 'x' LIMIT $1", true),
        ("d FROM t WHERE a = 1 AND b = 'x' LIMIT $3", false),
        ("d + 1 FROM t WHERE a = 1 AND b = 'x'", true),
        (
            "d + 1, n, n FROM t WHERE b = 'x' AND n IS NULL AND 2 = a AND d + a > 8",
            true,
        ),
        ("d FROM t WHERE a = 2 AND b = 'x' AND n = 1", true),
        ("d FROM t WHERE a = 2 AND (b = 'x' OR d = 7)", false),
        (
            "d FROM t WHERE a = 2 AND b = 'x' AND (d = 7 OR 1 / (a - 2) = 1)",
            true,
        ),
        // The general way says what is wrong.
        (
            "d FROM t WHERE a = 2 AND b = 'x' AND 1 / (a - 2) = 1",
            false,
        ),
        ("1 / (a - 2) FROM t WHERE a = 2 AND b = 'x'", false),
        ("1 / (a - 2) FROM t WHERE a = 2 AND b = 'x' AND d = 8", true),
        ("repeat(b, 100000) FROM t WHERE a = 2 AND b = 'x'", false),
        ("(SELECT 1) FROM t WHERE a = 2 AND b = 'x'", false),
        ("count(*) FROM t WHERE a = 1 AND b = 'z'", false),
        ("1 FROM t WHERE a = 1 AND b = 'x'", true),
        ("y FROM f WHERE x = 1.5", false),
        ("k, y FROM c WHERE k = 'ab'", true),
        ("k, y FROM c WHERE k = 'ab   '", true),
        ("y FROM c WHERE k = 'ab'::text", true),
        ("y FROM c WHERE k = 'ab  '::text", true),
        ("d FROM t WHERE a = 1.0 AND b = 'x'", false),
        ("d FROM t WHERE a = 1.5 AND b = 'x'", false),
        ("d FROM t WHERE a = 1::double precision AND b = 'x'", false),
        ("n FROM t WHERE a = 1 AND b = 'x' ORDER BY a + 1", false),
    ] {
        assert_eq!(is_direct(&format!("SELECT {rest}")), want, "{rest}");
    }

    // A transaction that reads everything as of one time finds the row as it was then, and notes that it has looked.
    let query = select("SELECT n FROM t WHERE a = 1 AND b = 'x'", &db.catalog());
    let at = db.ledger.lasting_snapshot(false).unwrap();
    connection.run("UPDATE t SET n = 2 WHERE a = 1").unwrap();
    let mut past = OwnRows::default();
    past.as_of = Some(Pin::new(at).into());
    past.looks = Some(Arc::default());
    let found = looked_up(300, || by_key::look(&db, &query, &params, &now, &past));
    assert_eq!(past.looks.as_ref().unwrap().writes(at).len(), 1);
    let general = run_in_general(&db, &query, &params, &now, None, &past).unwrap();
    assert_eq!(found.as_ref(), Some(&general.rows));
    let new = run(&db, &query, &params, &now, &own).unwrap();
    assert_ne!(found, Some(new));
    connection
        .run("UPDATE t SET n = 1.50 WHERE a = 1 AND b = 'x'")
        .unwrap();

    // This can't be computed, although there is nothing to sort.
    let query = "SELECT d FROM t WHERE a = 1 AND b = 'x' ORDER BY 1 / (a - 1)";
    let query = select(query, &db.catalog());
    assert!(run(&db, &query, &params, &Value::Null, &own).is_err());
    assert!(by_key::look(&db, &query, &params, &now, &own).is_none());

    // An old plan doesn't know the new column, and must not be used for what is there now.
    connection.run("ALTER TABLE t DROP COLUMN d").unwrap();
    assert!(by_key::look(&db, &old, &params, &now, &own).is_none());
    assert!(is_direct("SELECT * FROM t WHERE a = 1 AND b = 'x'"));
    let old = select("SELECT * FROM t WHERE a = 1 AND b = 'x'", &db.catalog());
    connection.run("DROP TABLE t").unwrap();
    assert!(by_key::look(&db, &old, &params, &now, &own).is_none());
}

/// The same for rows with a value in an index.
#[test]
fn rows_that_are_looked_up_by_an_index_are_the_same() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path(), 3).unwrap());
    let mut connection = db.connect().unwrap();
    let sql = "CREATE TABLE t (id int PRIMARY KEY, a int, b int, s text, n numeric); \
        CREATE INDEX t_ab ON t (a, b); CREATE INDEX t_s ON t (s); CREATE INDEX t_n ON t (n); \
        INSERT INTO t SELECT i, nullif(i % 7, 0), nullif(i % 5, 1), \
            CASE WHEN i < 5 THEN repeat('x', 100) ELSE 'y' || i % 50 END, i % 3 \
            FROM generate_series(1, 300) i; \
        CREATE TABLE p (a int, b int, c int, PRIMARY KEY (a, b)); CREATE INDEX p_c ON p (c, a); \
        INSERT INTO p SELECT i % 4, i, i % 6 FROM generate_series(1, 200) i; \
        INSERT INTO t SELECT i, 100, i, 'z', 0 FROM generate_series(1001, 1100) i; \
        INSERT INTO t SELECT i, 101, i, 'z', 0 FROM generate_series(2001, 2101) i";
    connection.run(sql).unwrap();
    let own = OwnRows::default();
    let params = [Value::Int(3), Value::Text("y7".into()), Value::Null];
    let now = Value::Timestamptz(5);
    // The indexes are made in the background.
    let query = select("SELECT n FROM t WHERE n = 1", &db.catalog());
    let started = std::time::Instant::now();
    while fetch_now(&db, &Arc::new(query.clone()), &own)
        .iter()
        .any(|part| part.lacks_index)
    {
        assert!(started.elapsed().as_secs() < 30);
    }
    let is_direct = |sql: &str, patience: u128| {
        let query = select(sql, &db.catalog());
        let rows = run_in_general(&db, &query, &params, &now, None, &own);
        let rows = rows.map(|output| output.rows);
        let start = std::time::Instant::now();
        loop {
            if let Some(mut found) = by_key::look(&db, &query, &params, &now, &own) {
                let mut rows = rows.unwrap();
                if query.order.is_empty() {
                    let sort = |rows: &mut Vec<Vec<Value>>| {
                        rows.sort_by_key(|row| format!("{row:?}"));
                    };
                    if query.limit.is_some() {
                        // Any of all that fit will do.
                        assert_eq!(found.len(), rows.len(), "{sql}");
                        let mut all = query.clone();
                        all.limit = None;
                        let all = run_in_general(&db, &all, &params, &now, None, &own);
                        let mut all = all.unwrap().rows;
                        for row in found {
                            let place = all.iter().position(|other| *other == row);
                            all.swap_remove(place.unwrap_or_else(|| panic!("{sql}: {row:?}")));
                        }
                        return true;
                    }
                    sort(&mut found);
                    sort(&mut rows);
                }
                assert_eq!(found, rows, "{sql}");
                return true;
            }
            if start.elapsed().as_millis() > patience {
                return false;
            }
        }
    };
    for (rest, want) in [
        ("* FROM t WHERE a = 3", true),
        ("* FROM t WHERE a = $1 AND b = 2", true),
        ("id FROM t WHERE a = 3 AND b = 2", true),
        ("id, a FROM t WHERE a = 3", true),
        ("n FROM t WHERE s = $2", true),
        ("n FROM t WHERE s = $3", false),
        ("id FROM t WHERE s = repeat('x', 100)", false),
        ("id FROM t WHERE n = 1", false),
        ("id FROM t WHERE b = 2", false),
        ("id FROM t WHERE a = 77", true),
        ("id FROM t WHERE a = 100", true),
        ("id FROM t WHERE a = 101", false), // One too many.
        ("id FROM t WHERE a = 101 LIMIT 5", true),
        ("id FROM t WHERE a = 101 ORDER BY b DESC LIMIT 5", true),
        ("id FROM t WHERE a = 101 ORDER BY b DESC", false),
        (
            "id FROM t WHERE a = 3 AND b = 2 ORDER BY id DESC LIMIT 4",
            true,
        ),
        ("id, n FROM t WHERE s = 'y7' ORDER BY id LIMIT 4", true),
        ("id, b FROM t WHERE a = 3 ORDER BY b, id", true),
        (
            "id, b FROM t WHERE a = 3 ORDER BY b DESC, id DESC, n LIMIT 9",
            true,
        ),
        (
            "id, b FROM t WHERE a = 3 ORDER BY b DESC NULLS LAST, id",
            false,
        ),
        ("id, b FROM t WHERE a = 3 ORDER BY b, id DESC", false),
        ("id, b FROM t WHERE a = 3 ORDER BY id", false),
        ("id, b FROM t WHERE a = 3 ORDER BY a, b, a, id", true),
        ("id FROM t WHERE a = 3 AND b = 2 AND n > 1", true),
        (
            "id FROM t WHERE a = 3 AND b = 2 AND n > 1 ORDER BY id LIMIT 2",
            true,
        ),
        ("id FROM t WHERE a = 3 AND b > 2", false),
        ("id FROM t WHERE a = 3 AND a = 4", false),
        ("id FROM t WHERE a = 3 AND b = 2 AND a = 4", true),
        ("id + 1, n FROM t WHERE a = 3", true),
        ("1 / (id - 3) FROM t WHERE a = 3", false),
        ("DISTINCT ON (a) id FROM t WHERE a = 3 ORDER BY a, b", false),
        ("DISTINCT b FROM t WHERE a = 3", false),
        ("count(*) FROM t WHERE a = 3", false),
        ("id FROM t WHERE a = 3 OFFSET 1", false),
        ("* FROM p WHERE c = 2", true),
        ("* FROM p WHERE c = 2 AND a = 0", true),
        ("* FROM p WHERE c = 2 AND a = 0 AND b = 8", true),
        ("* FROM p WHERE c = 2 ORDER BY a DESC, b DESC LIMIT 7", true),
        ("b FROM p WHERE c = 2 AND a = 0 ORDER BY b LIMIT 7", true),
    ] {
        let patience = if want { 5_000 } else { 100 };
        assert_eq!(
            is_direct(&format!("SELECT {rest}"), patience),
            want,
            "{rest}"
        );
    }

    let mut seed = 7_u64;
    let mut below = |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    let mut direct = 0;
    for _ in 0..3_000 {
        let mut one = |of: &[&str]| of[below(of.len() as u64) as usize].to_string();
        let output = one(&[
            "*",
            "id",
            "b, id",
            "s, a",
            "id * 2, b",
            "a, b, id, n",
            "b, b",
        ]);
        let first = one(&[
            "a = 0",
            "a = 1",
            "a = 5",
            "a = 6",
            "s = 'y3'",
            "s = 'y49'",
            "id = 9",
        ]);
        let more = one(&[
            "",
            "",
            " AND b = 0",
            " AND b = 3",
            " AND n = 1",
            " AND id > 99",
        ]);
        let by = one(&["b", "id", "b, id", "a, b, id", "n, id", "s, id", "id, b"]);
        let descending = one(&["", " DESC"]);
        // Only complete orders, or else ties could be in any order.
        let order = match by.contains("id") {
            true => format!(" ORDER BY {}", by.replace(", ", &format!("{descending}, "))),
            false => String::new(),
        };
        let order = if order.is_empty() {
            order
        } else {
            order + &descending
        };
        let limit = one(&["", " LIMIT 1", " LIMIT 3", " LIMIT 20"]);
        let sql = format!("SELECT {output} FROM t WHERE {first}{more}{order}{limit}");
        direct += usize::from(is_direct(&sql, 0));
    }
    assert!(direct > 1_000, "{direct}");

    // What the transaction has changed itself isn't in the index.
    let sql = "SELECT id FROM t WHERE a = 3";
    let before = connection.run(sql).unwrap().count;
    let change = "BEGIN; UPDATE t SET a = 3 WHERE id = 1; DELETE FROM t WHERE id IN (3, 10)";
    connection.run(change).unwrap();
    assert_eq!(connection.run(sql).unwrap().count, before - 1);
    connection.run("COMMIT").unwrap();
    assert_eq!(connection.run(sql).unwrap().count, before - 1);

    // An old plan can use new indexes, but it must not be used for another definition of the table.
    let old = select("SELECT a, b FROM p WHERE c = 2 AND a = 0", &db.catalog());
    let found = |patience| looked_up(patience, || by_key::look(&db, &old, &params, &now, &own));
    let before = found(30_000).unwrap();
    assert!(!before.is_empty());
    // This also has more columns than the plan knows.
    let sql = "ALTER TABLE p ADD COLUMN n int DEFAULT 0; CREATE INDEX p_n ON p (n)";
    connection.run(sql).unwrap();
    assert_eq!(found(100), None);
    connection
        .run("ALTER TABLE p DROP COLUMN b CASCADE")
        .unwrap_err();
    connection.run("ALTER TABLE p DROP COLUMN n").unwrap();
    assert_eq!(found(100), None);
}

/// A few large rows aren't a small result.
#[test]
fn large_rows_are_not_looked_up_by_an_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path(), 1).unwrap());
    let mut connection = db.connect().unwrap();
    let sql = "CREATE TABLE t (id int PRIMARY KEY, a int, s text); CREATE INDEX t_a ON t (a); \
        INSERT INTO t SELECT i, i / 2, repeat('x', 40000) FROM generate_series(1, 3) i";
    connection.run(sql).unwrap();
    let own = OwnRows::default();
    let count = |sql: &str, patience| {
        let query = select(sql, &db.catalog());
        let look = || by_key::look(&db, &query, &[], &Value::Null, &own);
        looked_up(patience, look).map(|rows| rows.len())
    };
    // The index is made in the background, so this one waits for it.
    assert_eq!(count("SELECT id FROM t WHERE a = 1", 30_000), Some(2));
    assert_eq!(count("SELECT s FROM t WHERE a = 0", 30_000), Some(1));
    assert_eq!(count("SELECT s FROM t WHERE a = 1", 100), None);
    let one = "SELECT s FROM t WHERE a = 1 LIMIT 1";
    assert_eq!(count(one, 30_000), Some(1));
}

/// Tries again for so many milliseconds, because a busy machine or an index that isn't ready can be in the way.
fn looked_up<T>(patience: u128, mut look: impl FnMut() -> Option<T>) -> Option<T> {
    let start = std::time::Instant::now();
    loop {
        let found = look();
        if found.is_some() || start.elapsed().as_millis() > patience {
            return found;
        }
    }
}

/// What comes after the last shard has answered can take long too, even without another row to read.
#[test]
fn putting_the_result_together_can_be_ended() {
    for sql in [
        "SELECT day FROM sales ORDER BY day",
        "SELECT day, count(*) FROM sales GROUP BY day",
    ] {
        let select = select(sql, &shop());
        block_on(interrupt::to_the_end(async {
            assert!(merge(&select, Vec::new(), None).is_ok());
        }));
        let canceled = Interrupt::new(None, Some(interrupt::Reason::Canceled));
        block_on(interrupt::with(canceled, async {
            let error = merge(&select, Vec::new(), None).unwrap_err();
            assert_eq!(error.code, code::CANCELED, "{sql}");
        }));
    }
}

#[test]
fn putting_many_groups_together_can_be_ended() {
    // The condition fails for each group, but it is only looked at when all groups are there.
    let sql = "SELECT id FROM items GROUP BY id HAVING 1 / (count(*) - 1) = 1";
    let select = select(sql, &shop());
    let part = |groups| {
        let mut part = Part::new(&select, None, None);
        for n in 0..groups {
            part.add(&|_| Value::Int(n)).unwrap();
        }
        part.finish()
    };
    let code_of = |part| merge(&select, vec![part], None).unwrap_err().code;
    // The second number ends it at the first group whose condition would be looked at.
    for groups in [100, 63] {
        let (one, other) = (part(groups), part(groups));
        assert_eq!(code_of(one), code::DIVISION_BY_ZERO);
        let canceled = Interrupt::new(None, Some(interrupt::Reason::Canceled));
        let ended = block_on(interrupt::with(canceled, async { code_of(other) }));
        assert_eq!(ended, code::CANCELED, "{groups}");
    }
}

/// Somebody else can add a column to a table after a query was planned, also a hidden one for an index. Then the
/// query has to be planned again.
#[test]
fn a_query_never_mixes_up_the_columns_of_an_older_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path().join("db"), 2).unwrap());
    let mut connection = db.connect().unwrap();
    let tables = "CREATE TABLE t (id int PRIMARY KEY, n int); INSERT INTO t VALUES (1, 7), (2, 8)";
    connection.run(tables).unwrap();
    let old = db.catalog();
    let queries = [
        "SELECT a.n, b.n FROM t a JOIN t b ON a.id = b.id AND b.n = 8",
        "SELECT * FROM t WHERE n = 8",
        "SELECT a.*, b.* FROM t a LEFT JOIN t b ON a.n + 1 = b.n ORDER BY a.id",
    ];
    let run_old = |sql| {
        let query = select(sql, &old);
        run(&db, &query, &[], &Value::Null, &OwnRows::default())
    };
    let before = queries.map(|sql| run_old(sql).unwrap());
    for change in [
        "ALTER TABLE t ADD COLUMN more bool DEFAULT true",
        "CREATE INDEX ON t ((n + 1))",
        "CREATE INDEX ON t (n) WHERE n > 7",
        "INSERT INTO t VALUES (3, 1, false)",
        "DELETE FROM t WHERE id = 3",
    ] {
        connection.run(change).unwrap();
        if !change.starts_with("INSERT") {
            for (sql, before) in queries.iter().zip(&before) {
                match run_old(sql) {
                    Ok(rows) => assert_eq!(rows, *before, "{change}: {sql}"),
                    Err(e) => assert_eq!(e.code, code::NO_TABLE, "{change}: {sql}"),
                }
            }
        }
    }
}
