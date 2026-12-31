//! What goes between the protocol and a session. `tests/sql.rs` has whole conversations.

use bytes::Bytes;

use super::*;
use crate::sql::plan::OutputColumn;

fn session() -> (tempfile::TempDir, Session) {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path(), 1).unwrap());
    (dir, Session::new(database))
}

#[test]
fn each_type_has_one_of_postgres() {
    for ty in Type::ALL {
        assert_eq!(parameter_type(Some(&pg_type(ty))), Ok(Some(ty)));
    }
    for other in [PgType::VARCHAR, PgType::NAME] {
        assert_eq!(parameter_type(Some(&other)), Ok(Some(Type::Text)));
    }
    let char = parameter_type(Some(&PgType::BPCHAR));
    assert_eq!(char, Ok(Some(Type::Char(0))));
    assert_eq!(parameter_type(None), Ok(None));
    assert_eq!(parameter_type(Some(&PgType::UNKNOWN)), Ok(None));
    let error = parameter_type(Some(&PgType::TIMETZ)).unwrap_err();
    assert_eq!(error.code, code::UNSUPPORTED);
}

#[test]
fn there_is_a_format_for_every_value() {
    use FieldFormat::{Binary, Text};
    let list = |formats: &[i16]| Format::Individual(formats.into());
    assert_eq!(formats(&Format::UnifiedText, 2), Ok(vec![Text; 2]));
    assert_eq!(formats(&Format::UnifiedBinary, 3), Ok(vec![Binary; 3]));
    assert_eq!(formats(&Format::UnifiedBinary, 0), Ok(vec![]));
    assert_eq!(formats(&list(&[1, 0]), 2), Ok(vec![Binary, Text]));
    for count in [0, 1, 3] {
        let error = formats(&list(&[1, 0]), count).unwrap_err();
        assert_eq!(error.code, code::PROTOCOL);
    }
}

#[test]
fn parameters_are_read_in_their_format() {
    let (_dir, mut session) = session();
    let sql = "SELECT $1::int, $2::text, $3::bool";
    let prepared = Shared::new(session.prepare(sql, &[]).unwrap());
    let read = |values: &[Option<&[u8]>], format: Format| {
        let len = sql.len();
        let prepared = prepared.clone();
        let statement = StoredStatement::new(String::new(), Statement { prepared, len }, vec![]);
        let mut portal = Portal::new_cursor(String::new(), Arc::new(statement));
        let values = values.iter().map(|v| v.map(Bytes::copy_from_slice));
        portal.parameters = values.collect();
        portal.parameter_format = format;
        parameters(&portal, &portal.statement.statement.prepared.params)
            .map_err(|e| e.code.to_string())
    };
    let expected = Ok(vec![Value::Int(258), Value::Text("a".into()), Value::Null]);
    let text = [Some(&b"258"[..]), Some(b"a"), None];
    let binary = [Some(&[0, 0, 1, 2][..]), Some(b"a"), None];
    assert_eq!(read(&text, Format::UnifiedText), expected);
    assert_eq!(read(&binary, Format::UnifiedBinary), expected);
    assert_eq!(read(&binary, Format::Individual(vec![1, 0, 0])), expected);

    let is = |code: &str| Err(code.to_string());
    let protocol = is(code::PROTOCOL);
    assert_eq!(read(&text[..2], Format::UnifiedText), protocol);
    assert_eq!(read(&text, Format::Individual(vec![1, 0])), protocol);
    assert_eq!(read(&text, Format::UnifiedBinary), is(code::INVALID_BINARY));
    assert_eq!(read(&binary, Format::UnifiedText), is(code::INVALID_TEXT));
    let latin = [Some(&b"1"[..]), Some(b"\xe9"), None];
    assert_eq!(read(&latin, Format::UnifiedText), is("22021"));
}

#[test]
fn a_row_is_a_length_and_bytes_for_each_value() {
    let row = [
        Value::Int(258),
        Value::Null,
        Value::Int(258),
        Value::Text(String::new()),
    ];
    let types = [Type::Int4, Type::Text, Type::Int2, Type::Text];
    let formats = [
        FieldFormat::Text,
        FieldFormat::Binary,
        FieldFormat::Binary,
        FieldFormat::Text,
    ];
    let row = data_row(&row, &types, &formats);
    let expected = [
        &[0, 0, 0, 3][..],
        b"258",
        &[255; 4],
        &[0, 0, 0, 2, 1, 2],
        &[0; 4],
    ];
    assert_eq!((row.field_count, &row.data[..]), (4, &*expected.concat()));
}

#[test]
fn an_outcome_becomes_the_right_kind_of_response() {
    let kind = |outcome| match response(outcome, &Format::UnifiedText).unwrap() {
        Response::EmptyQuery => "empty".to_string(),
        Response::Query(query) => format!("rows of {}", query.command_tag()),
        Response::Execution(tag) => format!("done {tag:?}"),
        Response::TransactionStart(tag) => format!("start {tag:?}"),
        Response::TransactionEnd(tag) => format!("end {tag:?}"),
        _ => "other".into(),
    };
    assert_eq!(kind(Outcome::Empty), "empty");
    for (tag, start) in [
        ("BEGIN", "start"),
        ("COMMIT", "end"),
        ("ROLLBACK", "end"),
        ("SET", "done"),
    ] {
        assert!(kind(Outcome::Done(tag)).starts_with(start), "{tag}");
    }
    let changed = kind(Outcome::Changed {
        tag: "INSERT 0",
        count: 3,
    });
    assert!(
        changed.starts_with("done") && changed.contains('3'),
        "{changed}"
    );
    let columns = vec![OutputColumn {
        name: "a".into(),
        ty: Type::Int4,
    }];
    let rows = |columns| Outcome::Rows {
        tag: "SELECT",
        columns,
        rows: Vec::new(),
    };
    assert_eq!(kind(rows(columns.clone())), "rows of SELECT");
    // As many formats as columns, or the client could not read the rows.
    assert!(response(rows(columns), &Format::Individual(vec![0, 0])).is_err());
}

#[test]
fn an_error_keeps_its_code_and_hint() {
    let info = error_info(SqlError::new(code::UNIQUE, "twice").hint("Once."));
    assert_eq!((&*info.severity, &*info.code), ("ERROR", code::UNIQUE));
    assert_eq!(
        (&*info.message, info.hint.as_deref()),
        ("twice", Some("Once."))
    );
}

/// Short and long statements take different ways.
#[tokio::test(flavor = "multi_thread")]
async fn a_bug_in_a_statement_ends_only_its_connection() {
    for len in [1, LARGE_STATEMENT + 1] {
        assert_eq!(run(len, pin!(async { 5 })).await.unwrap(), 5);
        let result: PgWireResult<()> =
            run(len, pin!(async { panic!("a bug, as the test wants") })).await;
        match result {
            Err(PgWireError::UserError(info)) => {
                assert_eq!((&*info.severity, &*info.code), ("FATAL", code::INTERNAL));
            }
            other => panic!("{other:?}"),
        }
    }
}

/// The library reports some errors itself, and then the session has to know.
#[tokio::test]
async fn a_session_hears_of_the_errors_of_the_protocol() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path(), 1).unwrap());
    let access = Arc::new(Access::new(ServeOptions::default(), &database));
    let session = Session::new(database.clone());
    let connection = Connection::new(session, Arc::default(), &database, &access);
    let status = |session: &Session| transaction_status(session);
    let mut session = connection.session(TransactionStatus::Idle).await;
    assert_eq!(status(&session), TransactionStatus::Idle);
    session.run_script("BEGIN").await;
    assert_eq!(status(&session), TransactionStatus::Transaction);
    drop(session);
    let session = connection.session(TransactionStatus::Transaction).await;
    assert_eq!(status(&session), TransactionStatus::Transaction);
    drop(session);
    let session = connection.session(TransactionStatus::Error).await;
    assert_eq!(status(&session), TransactionStatus::Error);
}
