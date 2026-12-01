//! Tests against a real SurrealDB (the official image, 4.0.1).
//!
//! They need `SPELAION_TEST_SURREALDB=host:port` (the HTTP API) and, for TLS,
//! `SPELAION_TEST_SURREALDB_TLS=host:port` (HTTPS with a certificate for
//! `surrealdb.spelaion.test` signed by `testing/keys/ca.crt`). Root user `root`, password
//! `spelaion`. Each test works in a namespace of its own, which it defines. Locally:
//! `ci/services.sh` and
//! `SPELAION_TEST_SURREALDB=127.0.0.1:18010 SPELAION_TEST_SURREALDB_TLS=127.0.0.1:18011 cargo test`.
//! Without the variables they are skipped with a notice, which does not count as tested.

use std::path::PathBuf;

use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use futures_util::TryStreamExt;
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, LogicalType,
    ObjectKind, Secret, TlsMode,
};
use spelaion_driver_surrealdb::SurrealdbDriver;

fn addr(variable: &str) -> Option<(String, u16)> {
    let Ok(addr) = std::env::var(variable) else {
        eprintln!("{variable} not set: test skipped");
        return None;
    };
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    Some((host.to_string(), port.parse().expect("port")))
}

fn params(host: String, port: u16, place: &str) -> ConnectParams {
    ConnectParams {
        host,
        port,
        user: "root".into(),
        password: Some(Secret::new("spelaion")),
        database: place.into(),
        tls: TlsMode::Disable,
        ..Default::default()
    }
}

/// A session in `namespace/database`, both defined first (as the root user, from the server's
/// default `main/main`).
async fn connect_in(namespace: &str, database: &str) -> Option<Box<dyn Connection>> {
    let (host, port) = addr("SPELAION_TEST_SURREALDB")?;
    let root = SurrealdbDriver
        .connect(&params(host.clone(), port, "main/main"))
        .await
        .expect("connects to main/main");
    setup(
        root.as_ref(),
        &[&format!(
            "DEFINE NAMESPACE IF NOT EXISTS {namespace}; USE NS {namespace}; DEFINE DATABASE IF NOT EXISTS {database};"
        )],
    )
    .await;
    Some(
        SurrealdbDriver
            .connect(&params(host, port, &format!("{namespace}/{database}")))
            .await
            .expect("connects"),
    )
}

async fn run(conn: &dyn Connection, statement: &str) -> Result<Vec<ExecEvent>, DriverError> {
    conn.execute(statement, &ExecOptions::default())
        .await?
        .try_collect()
        .await
}

/// Runs statements whose results are not looked at.
async fn setup(conn: &dyn Connection, statements: &[&str]) {
    for statement in statements {
        run(conn, statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

/// The result's columns (name, logical type, native type) and its batches.
async fn result(
    conn: &dyn Connection,
    statement: &str,
) -> (
    Vec<(String, LogicalType, String)>,
    Vec<arrow::array::RecordBatch>,
) {
    let events = run(conn, statement)
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
    let mut header = Vec::new();
    let mut batches = Vec::new();
    for event in events {
        match event {
            ExecEvent::Columns(schema) => {
                header = schema
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.logical, c.native_type.clone()))
                    .collect();
            }
            ExecEvent::Batch(batch) => batches.push(batch),
            _ => {}
        }
    }
    (header, batches)
}

fn text(batch: &arrow::array::RecordBatch, column: usize, row: usize) -> String {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("a text column")
        .value(row)
        .to_string()
}

fn int(batch: &arrow::array::RecordBatch, column: usize, row: usize) -> i64 {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("an integer column")
        .value(row)
}

fn position(header: &[(String, LogicalType, String)], name: &str) -> usize {
    header
        .iter()
        .position(|(n, _, _)| n == name)
        .unwrap_or_else(|| panic!("no column {name} in {header:?}"))
}

async fn count(conn: &dyn Connection, table: &str) -> i64 {
    let (header, batches) = result(conn, &format!("RETURN count(SELECT * FROM {table})")).await;
    int(&batches[0], position(&header, "value"), 0)
}

#[tokio::test]
async fn value_zoo() {
    let Some(conn) = connect_in("t_zoo", "db").await else {
        return;
    };
    let conn = conn.as_ref();
    setup(
        conn,
        &[
            "REMOVE TABLE IF EXISTS zoo",
            "CREATE zoo:ada SET s = 'Ada', i = 36, big = 9223372036854775807, f = 1.5f, \
             d = 12345678901234567890.123456789dec, b = true, t = d'2026-12-01T10:20:30Z', \
             u = u'0195f0a6-6ac1-7000-8000-000000000000', dur = 1h30m, list = ['x', 'y'], \
             obj = { k: 1 }, link = person:tobie, bytes = <bytes>'hi', nothing = NULL",
        ],
    )
    .await;
    let (header, batches) = result(conn, "SELECT * FROM zoo").await;
    let kinds: Vec<(&str, LogicalType, &str)> = header
        .iter()
        .map(|(n, l, t)| (n.as_str(), *l, t.as_str()))
        .collect();
    assert_eq!(kinds[0], ("id", LogicalType::Text, "record"));
    for expected in [
        ("s", LogicalType::Text, "string"),
        ("i", LogicalType::Int, "int"),
        ("big", LogicalType::Int, "int"),
        ("f", LogicalType::Float, "float"),
        ("d", LogicalType::Text, "string"),
        ("b", LogicalType::Bool, "bool"),
        ("t", LogicalType::Text, "string"),
        ("u", LogicalType::Text, "string"),
        ("dur", LogicalType::Text, "string"),
        ("list", LogicalType::Json, "array"),
        ("obj", LogicalType::Json, "object"),
        ("link", LogicalType::Text, "string"),
        ("bytes", LogicalType::Json, "array"),
        ("nothing", LogicalType::Text, "any"),
    ] {
        assert!(kinds.contains(&expected), "{expected:?} in {kinds:?}");
    }
    let batch = &batches[0];
    let at = |name: &str| position(&header, name);
    assert_eq!(text(batch, at("id"), 0), "zoo:ada");
    assert_eq!(int(batch, at("big"), 0), i64::MAX);
    // A decimal keeps every digit: the server writes it as text.
    assert_eq!(text(batch, at("d"), 0), "12345678901234567890.123456789");
    assert_eq!(text(batch, at("t"), 0), "2026-12-01T10:20:30Z");
    assert_eq!(text(batch, at("dur"), 0), "1h30m");
    assert_eq!(text(batch, at("link"), 0), "person:tobie");
    assert_eq!(text(batch, at("obj"), 0), r#"{"k":1}"#);
    let f = batch
        .column(at("f"))
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(f.value(0), 1.5);
    let b = batch
        .column(at("b"))
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(b.value(0));
    assert!(batch.column(at("nothing")).is_null(0));
}

#[tokio::test]
async fn a_statement_reaches_the_server_as_it_was_written() {
    let Some(conn) = connect_in("t_written", "db").await else {
        return;
    };
    let (header, batches) = result(
        conn.as_ref(),
        "RETURN { x: 'a+b%41 é 日 🦀', m: 10 % 3, q: \"say \\\"hi\\\"\" }",
    )
    .await;
    assert_eq!(
        text(&batches[0], position(&header, "x"), 0),
        "a+b%41 é 日 🦀"
    );
    assert_eq!(text(&batches[0], position(&header, "q"), 0), "say \"hi\"");
    assert_eq!(int(&batches[0], position(&header, "m"), 0), 1);
    // A value that is not an object is a column `value`; NONE is no result.
    let (header, batches) = result(conn.as_ref(), "RETURN 41 + 1").await;
    assert_eq!(header[0].0, "value");
    assert_eq!(int(&batches[0], 0, 0), 42);
    let events = run(conn.as_ref(), "LET $x = 1").await.unwrap();
    assert!(matches!(events.as_slice(), [ExecEvent::Done { .. }]));
}

/// SpelaionDB's core sends a whole transaction as one statement: the server runs it in the
/// request, and a failure or a CANCEL leaves nothing written.
#[tokio::test]
async fn a_transaction_runs_whole_in_one_request() {
    let Some(conn) = connect_in("t_tx", "db").await else {
        return;
    };
    let conn = conn.as_ref();
    setup(conn, &["REMOVE TABLE IF EXISTS tx", "DEFINE TABLE tx"]).await;
    let (header, batches) = result(
        conn,
        "BEGIN TRANSACTION; CREATE tx:1; CREATE tx:2 SET n = 2; COMMIT TRANSACTION;",
    )
    .await;
    // The transaction's last result.
    assert_eq!(text(&batches[0], position(&header, "id"), 0), "tx:2");
    assert_eq!(count(conn, "tx").await, 2);
    match run(conn, "BEGIN; CREATE tx:3; CANCEL;").await {
        Err(DriverError::Database { message, .. }) => {
            assert!(message.contains("cancelled transaction"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    match run(conn, "BEGIN; CREATE tx:4; THROW 'no'; COMMIT;").await {
        Err(DriverError::Database { code, message, .. }) => {
            assert_eq!(code.as_deref(), Some("Thrown"));
            assert!(message.contains("no"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    // A transaction never committed is not run.
    assert!(run(conn, "BEGIN; CREATE tx:5").await.is_err());
    assert_eq!(count(conn, "tx").await, 2);
}

/// `USE` lasts one request: the next one is in the connection's namespace and database again.
/// (SpelaionDB's core refuses a `USE` on its own; the picker moves a session.)
#[tokio::test]
async fn use_lasts_one_request() {
    let Some(conn) = connect_in("t_use", "db").await else {
        return;
    };
    let conn = conn.as_ref();
    setup(conn, &["DEFINE DATABASE IF NOT EXISTS other"]).await;
    let (header, batches) = result(conn, "USE DB other").await;
    assert_eq!(text(&batches[0], position(&header, "database"), 0), "other");
    let (header, batches) = result(conn, "RETURN $session.db").await;
    assert_eq!(text(&batches[0], position(&header, "value"), 0), "db");
}

#[tokio::test]
async fn errors_are_the_servers_and_the_session_survives() {
    let Some(conn) = connect_in("t_errors", "db").await else {
        return;
    };
    let conn = conn.as_ref();
    match run(conn, "SELECT * FROM no_such_table").await {
        Err(DriverError::Database { code, message, .. }) => {
            assert_eq!(code.as_deref(), Some("NotFound"));
            assert!(message.contains("no_such_table"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    // A query the server cannot read says where, in characters.
    match run(conn, "RETURN 1;\nSELEC ñ").await {
        Err(DriverError::Database {
            code,
            message,
            position,
            ..
        }) => {
            assert_eq!(code.as_deref(), Some("400"));
            assert!(message.starts_with("Parse error"), "{message}");
            assert_eq!(position, Some(17));
        }
        other => panic!("{other:?}"),
    }
    let (_, batches) = result(conn, "RETURN 1").await;
    assert_eq!(batches[0].num_rows(), 1);
    // A statement with no rows ends with no result.
    setup(conn, &["DEFINE TABLE IF NOT EXISTS empty"]).await;
    let events = run(conn, "SELECT * FROM empty").await.unwrap();
    assert!(matches!(events.as_slice(), [ExecEvent::Done { .. }]));
}

#[tokio::test]
async fn batches_respect_the_batch_size() {
    let Some(conn) = connect_in("t_batches", "db").await else {
        return;
    };
    let conn = conn.as_ref();
    setup(
        conn,
        &[
            "REMOVE TABLE IF EXISTS many",
            "FOR $n IN [1, 2, 3, 4, 5] { CREATE many SET n = $n; }",
        ],
    )
    .await;
    let options = ExecOptions {
        batch_size: 2,
        ..ExecOptions::default()
    };
    let events: Vec<ExecEvent> = conn
        .execute("SELECT n FROM many ORDER BY n", &options)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let sizes: Vec<usize> = events
        .iter()
        .filter_map(|e| match e {
            ExecEvent::Batch(b) => Some(b.num_rows()),
            _ => None,
        })
        .collect();
    assert_eq!(sizes, [2, 2, 1]);
}

#[tokio::test]
async fn the_explorer_lists_namespaces_databases_and_tables() {
    let Some(conn) = connect_in("t_explorer", "db").await else {
        return;
    };
    let conn = conn.as_ref();
    setup(
        conn,
        &[
            "DEFINE DATABASE IF NOT EXISTS second",
            "REMOVE TABLE IF EXISTS person",
            "REMOVE TABLE IF EXISTS knows",
            "REMOVE TABLE IF EXISTS `we;ird`",
            "DEFINE TABLE person SCHEMAFULL COMMENT 'people'",
            "DEFINE FIELD name ON person TYPE string",
            "DEFINE FIELD age ON person TYPE option<int> DEFAULT 0",
            "DEFINE INDEX person_name ON person FIELDS name UNIQUE",
            "DEFINE TABLE knows TYPE RELATION IN person OUT person",
            "DEFINE TABLE `we;ird`",
        ],
    )
    .await;
    let schemas = conn.list_schemas().await.unwrap();
    assert_eq!(schemas.len(), 1);
    assert_eq!(schemas[0].name, "db");
    let places = conn.list_databases().await.unwrap();
    for place in ["main/main", "t_explorer/db", "t_explorer/second"] {
        assert!(places.iter().any(|p| p == place), "{place} in {places:?}");
    }
    assert_eq!(
        conn.current_database().await.unwrap().as_deref(),
        Some("t_explorer/db")
    );
    let objects = conn.list_objects("db").await.unwrap();
    let find = |name: &str| {
        objects
            .iter()
            .find(|o| o.name == name)
            .unwrap_or_else(|| panic!("{name} not listed in {objects:?}"))
    };
    assert_eq!(find("person").kind, ObjectKind::Collection);
    assert_eq!(
        find("person").comment.as_deref(),
        Some("schemafull, people")
    );
    assert_eq!(find("knows").kind, ObjectKind::RelationshipType);
    assert_eq!(find("we;ird").kind, ObjectKind::Collection);
    let table = conn.describe_table("db", "person").await.unwrap();
    let columns: Vec<(&str, &str, bool)> = table
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.native_type.as_str(), c.nullable))
        .collect();
    assert!(columns.contains(&("name", "string", false)), "{columns:?}");
    assert!(
        columns
            .iter()
            .any(|(n, _, nullable)| *n == "age" && *nullable)
    );
    assert_eq!(table.indexes.len(), 1);
    assert!(table.indexes[0].unique);
    assert!(
        table.indexes[0]
            .definition
            .starts_with("DEFINE INDEX person_name")
    );
    // A name that needs quoting is described too.
    conn.describe_table("db", "we;ird").await.unwrap();
    assert!(conn.describe_table("db", "nope").await.is_err());
    // Another database of the namespace is another place: the picker moves the session.
    assert!(conn.list_objects("second").await.is_err());
    conn.select_database("t_explorer/second").await.unwrap();
    assert_eq!(conn.list_schemas().await.unwrap()[0].name, "second");
    let (header, batches) = result(conn, "RETURN $session.db").await;
    assert_eq!(text(&batches[0], position(&header, "value"), 0), "second");
    assert!(conn.select_database("t_explorer/nope").await.is_err());
    assert!(conn.select_database("no slash").await.is_err());
    assert_eq!(
        conn.current_database().await.unwrap().as_deref(),
        Some("t_explorer/second")
    );
    assert!(
        conn.server_version()
            .await
            .unwrap()
            .starts_with("SurrealDB 4."),
    );
}

/// A user of a namespace and a user of a database log in through SurrealDB's own headers,
/// found when the connection opens; each sees only its own places.
#[tokio::test]
async fn namespace_and_database_users_log_in() {
    let Some(root) = connect_in("t_users", "db").await else {
        return;
    };
    setup(
        root.as_ref(),
        &[
            "DEFINE USER OVERWRITE nsu ON NAMESPACE PASSWORD 'ns-pass' ROLES EDITOR",
            "DEFINE USER OVERWRITE dbu ON DATABASE PASSWORD 'db-pass' ROLES VIEWER",
            "DEFINE DATABASE IF NOT EXISTS second",
        ],
    )
    .await;
    let (host, port) = addr("SPELAION_TEST_SURREALDB").unwrap();
    let as_user = |user: &str, password: &str| ConnectParams {
        user: user.into(),
        password: Some(Secret::new(password)),
        ..params(host.clone(), port, "t_users/db")
    };
    let ns = SurrealdbDriver
        .connect(&as_user("nsu", "ns-pass"))
        .await
        .expect("the namespace user logs in");
    let places = ns.list_databases().await.unwrap();
    assert_eq!(places, ["t_users/db", "t_users/second"]);
    setup(ns.as_ref(), &["UPSERT note:1 SET by = 'nsu'"]).await;
    let db = SurrealdbDriver
        .connect(&as_user("dbu", "db-pass"))
        .await
        .expect("the database user logs in");
    assert_eq!(db.list_databases().await.unwrap(), ["t_users/db"]);
    let (header, batches) = result(db.as_ref(), "SELECT * FROM note").await;
    assert_eq!(text(&batches[0], position(&header, "by"), 0), "nsu");
    // A viewer may not define: the server says so.
    assert!(
        run(db.as_ref(), "DEFINE TABLE not_for_viewers")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_wrong_password_or_place_is_refused_and_the_password_never_shown() {
    let Some((host, port)) = addr("SPELAION_TEST_SURREALDB") else {
        return;
    };
    let wrong = ConnectParams {
        password: Some(Secret::new("not-the-password-42")),
        ..params(host.clone(), port, "main/main")
    };
    let Err(refused) = SurrealdbDriver.connect(&wrong).await else {
        panic!("a wrong password was accepted");
    };
    let message = refused.to_string();
    assert!(matches!(refused, DriverError::Connection(_)), "{message}");
    assert!(
        message.contains("refused the user or password"),
        "{message}"
    );
    assert!(!message.contains("not-the-password-42"), "{message}");
    for place in ["", "main", "main/", "a/b/c", "main/main\r\nX: 1"] {
        let bad = params(host.clone(), port, place);
        assert!(SurrealdbDriver.connect(&bad).await.is_err(), "{place:?}");
    }
    let missing = params(host.clone(), port, "no_such_namespace_x/db");
    match SurrealdbDriver.connect(&missing).await {
        Err(DriverError::Connection(message)) => {
            assert!(message.contains("does not exist"), "{message}");
        }
        Err(other) => panic!("{other:?}"),
        Ok(_) => panic!("a namespace that does not exist was accepted"),
    }
}

/// `prefer`, the connection form's default: plain HTTP to a plain listener, TLS to an HTTPS one.
#[tokio::test]
async fn prefer_speaks_plain_http_to_a_plain_listener_and_tls_to_a_tls_one() {
    let Some((host, port)) = addr("SPELAION_TEST_SURREALDB") else {
        return;
    };
    let prefer = ConnectParams {
        tls: TlsMode::Prefer,
        ..params(host, port, "main/main")
    };
    let started = std::time::Instant::now();
    let conn = SurrealdbDriver.connect(&prefer).await.expect("connects");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    let (_, batches) = result(conn.as_ref(), "RETURN 1").await;
    assert_eq!(batches[0].num_rows(), 1);

    let Some((tls_host, tls_port)) = addr("SPELAION_TEST_SURREALDB_TLS") else {
        return;
    };
    let over_tls = ConnectParams {
        tls: TlsMode::Prefer,
        ..params(tls_host, tls_port, "main/main")
    };
    let conn = SurrealdbDriver.connect(&over_tls).await.expect("connects");
    let (_, batches) = result(conn.as_ref(), "RETURN 1").await;
    assert_eq!(batches[0].num_rows(), 1);
}

fn keys() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testing/keys")
}

/// TLS to 127.0.0.1, the address a tunnel gives, with the certificate checked against the
/// connection's host name.
#[tokio::test]
async fn tls_is_verified_against_the_host_name_not_the_address() {
    let Some((host, port)) = addr("SPELAION_TEST_SURREALDB_TLS") else {
        return;
    };
    let address = format!("{host}:{port}")
        .parse::<std::net::SocketAddr>()
        .expect("an address");
    let tls = |name: &str| ConnectParams {
        host: name.into(),
        port,
        connect_addr: Some(address),
        tls: TlsMode::VerifyFull,
        ca_certificate: Some(keys().join("ca.crt")),
        ..params(name.into(), port, "main/main")
    };
    let conn = SurrealdbDriver
        .connect(&tls("surrealdb.spelaion.test"))
        .await
        .expect("connects over TLS");
    let (header, batches) = result(conn.as_ref(), "RETURN { s: 'over tls' }").await;
    assert_eq!(text(&batches[0], position(&header, "s"), 0), "over tls");
    let Err(refused) = SurrealdbDriver.connect(&tls("another.spelaion.test")).await else {
        panic!("a certificate for another name was accepted");
    };
    assert!(refused.to_string().contains("TLS"), "{refused}");
}
