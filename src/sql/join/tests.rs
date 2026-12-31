//! Where each condition of a join is checked. Too early gives wrong answers with outer joins, and too
//! late reads more rows than needed.

use super::super::testing::{catalog, select};
use super::*;

const TABLES: [&str; 3] = [
    "CREATE TABLE a (id int PRIMARY KEY, x int)",
    "CREATE TABLE b (id int PRIMARY KEY, x int)",
    "CREATE TABLE c (id int PRIMARY KEY, x int)",
];

/// A table is its name and the number of conditions that its shards check. An inner join is in
/// braces, an outer join in brackets, and the numbers in them are the conditions that are left.
fn describe(node: &Node) -> String {
    match node {
        Node::Table { index, filter } => format!("{}{}", ["a", "b", "c"][*index], filter.len()),
        Node::Inner { inputs, conditions } => {
            let inputs: Vec<_> = inputs.iter().map(describe).collect();
            format!("{{{} {}}}", inputs.join(" "), conditions.len())
        }
        Node::Outer {
            left,
            right,
            kind,
            on,
            after,
        } => {
            let kind = match kind {
                Kind::Inner => "inner",
                Kind::Left => "left",
                Kind::Full => "full",
                Kind::Semi => "semi",
                Kind::Anti => "anti",
            };
            let (left, right) = (describe(left), describe(right));
            format!(
                "[{left} {kind} {right} on {} after {}]",
                on.len(),
                after.len()
            )
        }
    }
}

/// Gives `f` a join of the tables in a query that starts with these words.
fn with_join<T>(rest: &str, f: impl FnOnce(&mut Join, Joined, Vec<Condition>) -> T) -> T {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path(), 1).unwrap();
    let mut select = select(&format!("SELECT 1 FROM {rest}"), &catalog(&TABLES));
    if let Some(joined) = crate::sql::select::with_partners(&select) {
        select = joined;
    }
    let own = OwnRows::default();
    let mut join = Join::new(&db, select.tables, &own, Reading::Now).unwrap();
    let mut conditions = Vec::new();
    if let Some(filter) = select.filter.take() {
        join.split(filter, &mut conditions);
    }
    f(&mut join, select.joined.unwrap(), conditions)
}

fn arrange(rest: &str) -> String {
    with_join(rest, |join, joined, conditions| {
        describe(&join.arrange(joined, conditions))
    })
}

#[test]
fn conditions_are_checked_as_early_as_they_may() {
    for (rest, expected) in [
        ("a, b", "{a0 b0 0}"),
        (
            "a, b WHERE a.id = b.id AND a.x = 1 AND b.x = 2 AND b.x > 0",
            "{a1 b2 1}",
        ),
        ("a JOIN b ON a.id = b.id AND a.x = 1", "{a1 b0 1}"),
        // All inner joins are one, whatever their order.
        (
            "a JOIN b USING (id) JOIN c USING (id) WHERE c.x = 1",
            "{a0 b0 c1 2}",
        ),
        // What a subquery asks for.
        (
            "a WHERE x = 1 AND EXISTS (SELECT 1 FROM b WHERE b.id = a.id AND b.x = 2 AND a.x < 5)",
            "[a2 semi b1 on 1 after 0]",
        ),
        (
            "a WHERE x = 1 AND NOT EXISTS (SELECT 1 FROM b WHERE b.id = a.id AND b.x = 2 AND a.x < 5)",
            "[a1 anti b1 on 2 after 0]",
        ),
        (
            "a, b WHERE a.x = b.x AND a.id IN (SELECT id FROM c WHERE c.x = b.x)",
            "[{a0 b0 1} semi c0 on 2 after 0]",
        ),
        // OR can't be split.
        ("a, b WHERE a.x = 1 OR b.x = 1", "{a0 b0 1}"),
        ("a, b WHERE a.x = 1 OR a.id = 1", "{a1 b0 0}"),
        // What the condition of an outer join says about the left side only decides about partners.
        (
            "a LEFT JOIN b ON a.id = b.id AND a.x = 1 AND b.x = 1",
            "[a0 left b1 on 2 after 0]",
        ),
        // What WHERE says about the right side also goes for rows without a partner.
        (
            "a LEFT JOIN b USING (id) WHERE a.x = 1 AND b.x = 1",
            "[a1 left b0 on 1 after 1]",
        ),
        (
            "a RIGHT JOIN b USING (id) WHERE a.x = 1 AND b.x = 1",
            "[b1 left a0 on 1 after 1]",
        ),
        // With a full join, neither side can leave out anything.
        (
            "a FULL JOIN b ON a.id = b.id AND a.x = 1 WHERE a.x = 1 AND b.x = 1",
            "[a0 full b0 on 2 after 2]",
        ),
        (
            "a LEFT JOIN b USING (id) JOIN c ON c.id = b.id AND a.x = 1 WHERE b.x = 1",
            "{[a1 left b0 on 1 after 1] c0 1}",
        ),
        (
            "a JOIN b USING (id) LEFT JOIN c ON c.id = b.id WHERE b.x = 1",
            "[{a0 b1 1} left c0 on 1 after 0]",
        ),
    ] {
        assert_eq!(arrange(rest), expected, "{rest}");
    }
}

/// A condition without any table can't be left to a table, because then there may be no row at all to
/// check it for.
#[test]
fn a_condition_without_tables_is_kept() {
    assert_eq!(arrange("a, b WHERE false"), "{a0 b0 1}");
    assert_eq!(
        arrange("a LEFT JOIN b USING (id) WHERE false"),
        "[a1 left b0 on 1 after 0]"
    );
}

#[test]
fn equal_values_are_found_on_either_side() {
    let condition = |rest: &str| {
        with_join(rest, |_, _, conditions| {
            let [condition] = <[_; 1]>::try_from(conditions).ok().unwrap();
            condition
        })
    };
    let (a, b, c) = (1, 2, 4);
    let same = condition("a, b, c WHERE a.id = b.x");
    let (left, right) = (Expr::Column(0), Expr::Column(3));
    assert_eq!(same.equal(a, b), Some((&left, &right)));
    assert_eq!(same.equal(b, a), Some((&right, &left)));
    assert_eq!(same.equal(a | c, b), Some((&left, &right)));
    assert_eq!(same.equal(a, c), None);
    assert_eq!(same.equal(a | b, c), None);
    for other in [
        "a, b WHERE a.id < b.id",
        "a, b WHERE a.id = 1",
        "a, b WHERE a.id = a.x",
        "a, b WHERE a.id + b.id = 1",
    ] {
        assert_eq!(condition(other).equal(a, b), None, "{other}");
    }
    // A side can be computed from several tables, if all of them are there.
    let sum = condition("a, b, c WHERE a.id + b.id = c.id");
    assert!(sum.equal(a | b, c).is_some());
    assert!(sum.equal(a, b | c).is_none());
}

#[test]
fn only_columns_that_somebody_needs_are_fetched() {
    let rest = "a JOIN b ON a.id = b.id WHERE a.x = 1 AND a.x + b.x = 3";
    with_join(rest, |join, joined, conditions| {
        join.arrange(joined, conditions);
        // `a.x = 1` alone would not need it here, because the shards check that.
        let needed = join.tables.iter().map(|t| t.places.clone());
        let is_needed: Vec<Vec<_>> = needed
            .map(|places| places.iter().map(Option::is_some).collect())
            .collect();
        assert_eq!(is_needed, [[true, true], [true, true]]);
    });
    with_join("a, b WHERE a.x = 1", |join, joined, conditions| {
        join.arrange(joined, conditions);
        assert!(
            join.tables
                .iter()
                .all(|t| t.places.iter().all(Option::is_none))
        );
        join.need(&mut Expr::Column(3));
        assert_eq!(join.tables[1].places, [None, Some(0)]);
        join.need(&mut Expr::Column(2));
        join.need(&mut Expr::Column(3));
        assert_eq!(join.tables[1].places, [Some(1), Some(0)]);
    });
}

#[test]
fn a_filter_for_a_shard_counts_the_columns_of_its_table() {
    let rest = "a, b WHERE b.x = 1 AND b.id = 2";
    with_join(rest, |join, _, conditions| {
        let filter = join.tables[1].own_filter(conditions.into_iter().map(|c| c.expr));
        let alone = select("SELECT 1 FROM b WHERE x = 1 AND id = 2", &catalog(&TABLES));
        assert_eq!(filter, alone.filter);
        assert_eq!(join.tables[1].own_filter(std::iter::empty()), None);
    });
}
