//! SurrealDB for SpelaionDB (ADR-056 there): SurrealQL, read by SpelaionDB's core (its
//! `surrealdb` dialect splits, quotes and guards it) and sent here one statement at a time (or
//! one whole transaction, `BEGIN; …; COMMIT;`), each run as it is written through the server's
//! HTTP API (`POST /sql`).
//!
//! - `http.rs` opens the plugin's own connections to `connect_addr` when it is given (the local
//!   end of SpelaionDB's tunnel or proxy), never through a system proxy, with TLS verified
//!   against `host` (`tls.rs`, libpq's modes). The user and password travel in HTTP Basic on
//!   every request; no server session is kept.
//! - `result.rs` turns the server's JSON results into rows.
//! - A connection's database is a namespace and a database of SurrealDB, written
//!   `namespace/database` ([`Place`]): every request names both. The tab's database picker
//!   lists every pair the user may see (each namespace's databases, for a root user; its own
//!   namespace's, for a namespace user) and moves the session to another; `USE` on its own is
//!   refused by the core, as it would last one request. The explorer shows the database as the
//!   one schema, and its tables as its objects (`INFO FOR DB STRUCTURE`): a table of type
//!   `RELATION` is a `relationship_type`, any other a `collection` (ADR-056's kinds).
//! - The user is a root user, a namespace's or a database's ([`http::Login`]): SurrealDB must
//!   be told which on every request, so the connection tries them in that order when it opens,
//!   the namespace and database being the connection's own.
//!
//! Each request is a transaction of its own: none spans two requests (the core keeps a whole
//! `BEGIN … COMMIT` in one), and none can be cancelled (the HTTP API has no way to). Requests
//! of a session go one at a time through an actor (a tokio task).

mod http;
mod result;
mod tls;

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Map, Value};
use spelaion_driver_api::{
    CancelHandle, Capabilities, ColumnInfo, ConnectParams, Connection, Driver, DriverError,
    EventStream, ExecEvent, ExecOptions, IndexInfo, ObjectInfo, ObjectKind, Result, SchemaInfo,
    TableInfo,
};
use tokio::sync::{mpsc, oneshot};

use crate::http::{Login, REFUSED, Target};

/// The SurrealDB driver. `user` and `password` log in; `database` is `namespace/database`.
#[derive(Debug, Default, Clone)]
pub struct SurrealdbDriver;

#[async_trait]
impl Driver for SurrealdbDriver {
    fn engine(&self) -> &str {
        "surrealdb"
    }

    async fn connect(&self, params: &ConnectParams) -> Result<Box<dyn Connection>> {
        if let Some(key) = params.options.keys().next() {
            return Err(DriverError::Connection(format!(
                "{key} is not a setting of a SurrealDB connection"
            )));
        }
        if params.client_certificate.is_some() || params.client_key.is_some() {
            return Err(DriverError::Connection(
                "SurrealDB's HTTP API logs in with a user and a password: client certificates are not supported".into(),
            ));
        }
        let place = Place::parse(&params.database).map_err(|e| match e {
            DriverError::Other(m) => DriverError::Connection(m),
            other => other,
        })?;
        let tls = tls::configure(params.tls, params.ca_certificate.as_deref())?;
        let endpoint = Arc::new(http::Endpoint::new(
            params.host.clone(),
            params.port,
            params.connect_addr,
            tls,
            params.connect_timeout(),
            params.user.clone(),
            params.password.clone(),
        ));
        // The first requests check the server, the TLS, the login and the place, within the
        // connect timeout: `INFO FOR DB`, which reads only definitions.
        let client =
            match tokio::time::timeout(params.connect_timeout(), log_in(endpoint.clone(), &place))
                .await
            {
                Ok(Ok(client)) => client,
                Ok(Err(e)) => return Err(scrubbed(e, &endpoint)),
                Err(_) => {
                    return Err(DriverError::Connection(format!(
                        "the server did not answer within {} s",
                        params.connect_timeout().as_secs()
                    )));
                }
            };
        let current = Arc::new(Mutex::new(place));
        let (commands, inbox) = mpsc::unbounded_channel();
        tokio::spawn(actor(client, endpoint, current.clone(), inbox));
        Ok(Box::new(SurrealdbConnection {
            commands,
            current,
            cancel: Arc::new(NoCancel),
            capabilities: Capabilities {
                schemas: true,
                ..Capabilities::default()
            },
        }))
    }
}

/// Logs in as a root user, then as a user of the namespace, then of the database: the first
/// the server takes. A login the server takes but a place it does not have is the place's
/// error, not the next login's.
async fn log_in(endpoint: Arc<http::Endpoint>, place: &Place) -> Result<http::Client> {
    let logins = [
        Login::Root,
        Login::Namespace(place.namespace.clone()),
        Login::Database(place.namespace.clone(), place.database.clone()),
    ];
    let mut client = http::Client::new(endpoint, Login::Root);
    for login in logins {
        client.set_login(login);
        match client.sql("INFO FOR DB", &place.target()).await {
            Ok(body) => {
                result::outcome(&body).map_err(|e| match e {
                    DriverError::Database { message, .. } => {
                        DriverError::Connection(format!("{place}: {message}"))
                    }
                    other => other,
                })?;
                return Ok(client);
            }
            Err(DriverError::Connection(m)) if m == REFUSED => continue,
            Err(e) => return Err(e),
        }
    }
    Err(DriverError::Connection(REFUSED.into()))
}

/// A namespace and a database of SurrealDB: what a connection's database names, written
/// `namespace/database`. Each part goes into a header, so only printable ASCII is taken, and
/// neither part may hold a `/`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Place {
    namespace: String,
    database: String,
}

impl Place {
    fn parse(text: &str) -> Result<Self> {
        let text = text.trim();
        let Some((namespace, database)) = text.split_once('/') else {
            return Err(DriverError::Other(format!(
                "{text:?} is not a SurrealDB place: a SurrealDB connection's database is written namespace/database"
            )));
        };
        let (namespace, database) = (namespace.trim(), database.trim());
        if namespace.is_empty() || database.is_empty() || database.contains('/') {
            return Err(DriverError::Other(format!(
                "{text:?} is not a SurrealDB place: a SurrealDB connection's database is written namespace/database"
            )));
        }
        http::header_value(namespace)?;
        http::header_value(database)?;
        Ok(Self {
            namespace: namespace.to_string(),
            database: database.to_string(),
        })
    }

    fn target(&self) -> Target<'_> {
        Target {
            namespace: Some(&self.namespace),
            database: Some(&self.database),
        }
    }

    /// Whether a name can be part of a place: what the picker lists.
    fn addressable(name: &str) -> bool {
        !name.contains('/') && http::header_value(name).is_ok()
    }
}

impl std::fmt::Display for Place {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.namespace, self.database)
    }
}

/// A name in backticks, as SurrealQL reads one: `\` and `` ` `` escaped with a backslash.
fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

/// One statement (or one transaction), sent as it was given, with no limit of the plugin's own.
async fn run(client: &mut http::Client, place: &Place, statement: &str) -> Result<Value> {
    let answer = match client.sql(statement, &place.target()).await {
        Ok(answer) => answer,
        Err(e) => return Err(with_position(e, statement)),
    };
    result::outcome(&answer)
}

/// A query the server could not read says where, as `--> [line:column]` in its detail: the
/// position in characters (1-based) within the statement, as SpelaionDB's errors carry it.
fn with_position(e: DriverError, statement: &str) -> DriverError {
    match e {
        DriverError::Database {
            code,
            message,
            detail,
            hint,
            position: None,
        } => {
            let position = detail.as_deref().and_then(|d| position(statement, d));
            DriverError::Database {
                code,
                message,
                detail,
                hint,
                position,
            }
        }
        other => other,
    }
}

/// The character (1-based) that `--> [line:column]` names in `statement`.
fn position(statement: &str, detail: &str) -> Option<u32> {
    let at = detail.find("--> [")? + 5;
    let end = at + detail[at..].find(']')?;
    let (line, column) = detail[at..end].split_once(':')?;
    let (line, column): (usize, usize) = (line.trim().parse().ok()?, column.trim().parse().ok()?);
    if line == 0 || column == 0 {
        return None;
    }
    let mut before = 0usize;
    for (n, text) in statement.split('\n').enumerate() {
        if n + 1 == line {
            if column > text.chars().count() + 1 {
                return None;
            }
            return u32::try_from(before + column).ok();
        }
        before += text.chars().count() + 1;
    }
    None
}

fn scrubbed(e: DriverError, endpoint: &http::Endpoint) -> DriverError {
    match e {
        DriverError::Connection(m) => DriverError::Connection(endpoint.scrub(&m)),
        DriverError::Other(m) => DriverError::Other(endpoint.scrub(&m)),
        DriverError::Database {
            code,
            message,
            detail,
            hint,
            position,
        } => DriverError::Database {
            code,
            message: endpoint.scrub(&message),
            detail: detail.map(|d| endpoint.scrub(&d)),
            hint,
            position,
        },
        other => other,
    }
}

// ------------------------------------------------------------------------------ the catalog

/// The names of a structured `INFO`'s list: `namespaces`, `databases`, `tables`.
fn names(info: &Value, list: &str) -> Vec<String> {
    info.get(list)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("name").and_then(Value::as_str))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Every place the user may open: for a root user each namespace's databases, for a namespace
/// user its namespace's, for a database user its own. Names a place cannot hold are left out.
async fn places(client: &mut http::Client, current: &Place) -> Result<Vec<String>> {
    let root = Target::default();
    let namespaces = match client.sql("INFO FOR ROOT STRUCTURE", &root).await {
        Ok(body) => match result::outcome(&body) {
            Ok(info) => names(&info, "namespaces"),
            // Not a root user.
            Err(_) => vec![current.namespace.clone()],
        },
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    for namespace in namespaces.iter().filter(|n| Place::addressable(n.as_str())) {
        let target = Target {
            namespace: Some(namespace),
            database: None,
        };
        let body = client.sql("INFO FOR NS STRUCTURE", &target).await?;
        let databases = match result::outcome(&body) {
            Ok(info) => names(&info, "databases"),
            // A database user sees its own database only.
            Err(_) if *namespace == current.namespace => vec![current.database.clone()],
            Err(_) => Vec::new(),
        };
        for database in databases.iter().filter(|d| Place::addressable(d.as_str())) {
            out.push(format!("{namespace}/{database}"));
        }
    }
    let here = current.to_string();
    if !out.contains(&here) {
        out.push(here);
    }
    out.sort();
    Ok(out)
}

/// What the explorer lists: the tables of the database, by name.
fn objects(info: &Value, database: &str) -> Vec<ObjectInfo> {
    let mut tables: Vec<&Map<String, Value>> = info
        .get("tables")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_object).collect())
        .unwrap_or_default();
    tables.retain(|t| t.get("name").and_then(Value::as_str).is_some());
    tables.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    tables
        .into_iter()
        .map(|table| {
            let kind_of = table.get("kind");
            let relation =
                kind_of.and_then(|k| k.get("kind")).and_then(Value::as_str) == Some("RELATION");
            let mut said = Vec::new();
            if relation {
                let ends = |key: &str| -> String {
                    kind_of
                        .and_then(|k| k.get(key))
                        .and_then(Value::as_array)
                        .map(|a| {
                            a.iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join(" | ")
                        })
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "any".to_string())
                };
                said.push(format!("relation from {} to {}", ends("in"), ends("out")));
            }
            if table.get("view").and_then(Value::as_str).is_some() {
                said.push("view".to_string());
            }
            if table.get("schemafull").and_then(Value::as_bool) == Some(true) {
                said.push("schemafull".to_string());
            }
            if let Some(comment) = table.get("comment").and_then(Value::as_str) {
                said.push(comment.to_string());
            }
            ObjectInfo {
                schema: database.to_string(),
                name: table["name"].as_str().unwrap_or_default().to_string(),
                kind: if relation {
                    ObjectKind::RelationshipType
                } else {
                    ObjectKind::Collection
                },
                estimated_rows: None,
                comment: (!said.is_empty()).then(|| said.join(", ")),
            }
        })
        .collect()
}

/// A table's fields as columns (`INFO FOR TABLE … STRUCTURE`), and its indexes with their
/// definitions (`INFO FOR TABLE …`). A field with no type is `any`; one whose type admits
/// `none` or `null`, or has none, may be missing.
fn describe(object: ObjectInfo, structure: &Value, definitions: &Value) -> TableInfo {
    let fields = structure
        .get("fields")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let columns = fields
        .iter()
        .filter_map(|field| {
            let name = field.get("name").and_then(Value::as_str)?;
            let kind = field
                .get("kind")
                .and_then(Value::as_str)
                .unwrap_or("any")
                .to_string();
            let nullable = kind == "any"
                || kind
                    .split('|')
                    .any(|part| matches!(part.trim(), "none" | "null"))
                || kind.starts_with("option<");
            Some(ColumnInfo {
                name: name.to_string(),
                native_type: kind,
                nullable,
                default: field
                    .get("default")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                comment: field
                    .get("comment")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            })
        })
        .collect();
    let defined = definitions.get("indexes").and_then(Value::as_object);
    let indexes = structure
        .get("indexes")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|index| {
                    let name = index.get("name").and_then(Value::as_str)?;
                    Some(IndexInfo {
                        name: name.to_string(),
                        unique: index.get("index").and_then(Value::as_str) == Some("UNIQUE"),
                        primary: false,
                        definition: defined
                            .and_then(|d| d.get(name))
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    TableInfo {
        object,
        columns,
        // Every record's key is its `id`.
        primary_key: vec!["id".to_string()],
        indexes,
        foreign_keys: Vec::new(),
        constraints: Vec::new(),
    }
}

// ------------------------------------------------------------------------------ the session

type Reply<T> = oneshot::Sender<Result<T>>;

enum Command {
    Execute {
        statement: String,
        batch_size: usize,
        events: mpsc::Sender<Result<ExecEvent>>,
    },
    Version(Reply<String>),
    Places(Reply<Vec<String>>),
    Select(Place, Reply<()>),
    Objects(Reply<Vec<ObjectInfo>>),
    Describe(String, Reply<TableInfo>),
}

async fn actor(
    mut client: http::Client,
    endpoint: Arc<http::Endpoint>,
    current: Arc<Mutex<Place>>,
    mut inbox: mpsc::UnboundedReceiver<Command>,
) {
    let here = || current.lock().expect("lock poisoned").clone();
    while let Some(command) = inbox.recv().await {
        match command {
            Command::Execute {
                statement,
                batch_size,
                events,
            } => {
                let place = here();
                let result = async {
                    let value = run(&mut client, &place, &statement).await?;
                    match result::rows(value) {
                        Some(rows) => result::batches(&rows, batch_size),
                        None => Ok(None),
                    }
                }
                .await;
                match result {
                    Ok(Some((schema, batches))) => {
                        if events.send(Ok(ExecEvent::Columns(schema))).await.is_err() {
                            continue;
                        }
                        for batch in batches {
                            if events.send(Ok(ExecEvent::Batch(batch))).await.is_err() {
                                break;
                            }
                        }
                        let _ = events
                            .send(Ok(ExecEvent::Done {
                                rows_affected: None,
                            }))
                            .await;
                    }
                    Ok(None) => {
                        let _ = events
                            .send(Ok(ExecEvent::Done {
                                rows_affected: None,
                            }))
                            .await;
                    }
                    Err(e) => {
                        let _ = events.send(Err(scrubbed(e, &endpoint))).await;
                    }
                }
            }
            Command::Version(reply) => {
                let result = client.get("/version").await.map(|body| {
                    let text = String::from_utf8_lossy(&body).trim().to_string();
                    match text.strip_prefix("surrealdb-") {
                        Some(version) => format!("SurrealDB {version}"),
                        None => text,
                    }
                });
                let _ = reply.send(result.map_err(|e| scrubbed(e, &endpoint)));
            }
            Command::Places(reply) => {
                let result = places(&mut client, &here()).await;
                let _ = reply.send(result.map_err(|e| scrubbed(e, &endpoint)));
            }
            Command::Select(place, reply) => {
                let result = run(&mut client, &place, "INFO FOR DB").await.map(|_| {
                    *current.lock().expect("lock poisoned") = place;
                });
                let _ = reply.send(result.map_err(|e| scrubbed(e, &endpoint)));
            }
            Command::Objects(reply) => {
                let place = here();
                let result = run(&mut client, &place, "INFO FOR DB STRUCTURE")
                    .await
                    .map(|info| objects(&info, &place.database));
                let _ = reply.send(result.map_err(|e| scrubbed(e, &endpoint)));
            }
            Command::Describe(name, reply) => {
                let place = here();
                let result = async {
                    let info = run(&mut client, &place, "INFO FOR DB STRUCTURE").await?;
                    let Some(object) = objects(&info, &place.database)
                        .into_iter()
                        .find(|o| o.name == name)
                    else {
                        return Err(DriverError::Other(format!(
                            "{place} has no table {name} to describe"
                        )));
                    };
                    let table = quoted(&name);
                    let structure = run(
                        &mut client,
                        &place,
                        &format!("INFO FOR TABLE {table} STRUCTURE"),
                    )
                    .await?;
                    let definitions =
                        run(&mut client, &place, &format!("INFO FOR TABLE {table}")).await?;
                    Ok(describe(object, &structure, &definitions))
                }
                .await;
                let _ = reply.send(result.map_err(|e| scrubbed(e, &endpoint)));
            }
        }
    }
}

struct SurrealdbConnection {
    commands: mpsc::UnboundedSender<Command>,
    /// The namespace and database every request names, as the actor last confirmed it.
    current: Arc<Mutex<Place>>,
    cancel: Arc<NoCancel>,
    capabilities: Capabilities,
}

fn gone() -> DriverError {
    DriverError::Connection("the SurrealDB connection is closed".into())
}

impl SurrealdbConnection {
    async fn ask<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(make(tx)).map_err(|_| gone())?;
        rx.await.map_err(|_| gone())?
    }

    fn here(&self) -> Place {
        self.current.lock().expect("lock poisoned").clone()
    }

    /// The explorer's schema is the current database: anything else belongs to another place,
    /// which the picker opens.
    fn same_database(&self, schema: &str) -> Result<()> {
        let here = self.here();
        if schema == here.database {
            return Ok(());
        }
        Err(DriverError::Other(format!(
            "this session is in {here}: pick {}/{schema} in the database picker",
            here.namespace
        )))
    }
}

#[async_trait]
impl Connection for SurrealdbConnection {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    /// One statement, sent exactly as SpelaionDB's core gives it: the plugin never reads it.
    async fn execute(&self, sql: &str, opts: &ExecOptions) -> Result<EventStream> {
        let (events, rx) = mpsc::channel(4);
        self.commands
            .send(Command::Execute {
                statement: sql.to_string(),
                batch_size: opts.batch_size.max(1),
                events,
            })
            .map_err(|_| gone())?;
        Ok(Box::pin(futures_util::stream::unfold(
            rx,
            |mut rx| async move { rx.recv().await.map(|event| (event, rx)) },
        )))
    }

    fn cancel_handle(&self) -> Arc<dyn CancelHandle> {
        self.cancel.clone()
    }

    async fn server_version(&self) -> Result<String> {
        self.ask(Command::Version).await
    }

    async fn current_database(&self) -> Result<Option<String>> {
        Ok(Some(self.here().to_string()))
    }

    async fn database_context(&self) -> Result<Option<String>> {
        self.current_database().await
    }

    async fn select_database(&self, database: &str) -> Result<()> {
        let place = Place::parse(database)?;
        self.ask(|reply| Command::Select(place, reply)).await
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        self.ask(Command::Places).await
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        Ok(vec![SchemaInfo {
            name: self.here().database,
            system: false,
        }])
    }

    async fn list_objects(&self, schema: &str) -> Result<Vec<ObjectInfo>> {
        self.same_database(schema)?;
        self.ask(Command::Objects).await
    }

    async fn describe_table(&self, schema: &str, name: &str) -> Result<TableInfo> {
        self.same_database(schema)?;
        let name = name.to_string();
        self.ask(|reply| Command::Describe(name, reply)).await
    }
}

/// A SurrealDB statement cannot be cancelled here (`Capabilities::cancel` is false): the HTTP
/// API has no way to stop one.
struct NoCancel;

#[async_trait]
impl CancelHandle for NoCancel {
    async fn cancel(&self) -> Result<()> {
        Err(DriverError::Other(
            "a SurrealDB statement cannot be cancelled".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_place_is_a_namespace_and_a_database() {
        let place = Place::parse(" shop / orders-2 ").unwrap();
        assert_eq!(
            (place.namespace.as_str(), place.database.as_str()),
            ("shop", "orders-2")
        );
        assert_eq!(place.to_string(), "shop/orders-2");
        for bad in [
            "",
            "shop",
            "/orders",
            "shop/",
            "a/b/c",
            "a\rx/b",
            "é/b",
            "a/b\nX: 1",
        ] {
            assert!(Place::parse(bad).is_err(), "{bad:?}");
        }
        assert!(!Place::addressable("a/b"));
        assert!(Place::addressable("we;ird"));
    }

    #[test]
    fn names_are_quoted_as_surrealql_reads_them() {
        assert_eq!(quoted("person"), "`person`");
        assert_eq!(quoted("a`b\\c"), "`a\\`b\\\\c`");
    }

    #[test]
    fn a_parse_errors_place_is_counted_in_characters() {
        let statement = "SELECT 1\n; SELECT ñ 2";
        assert_eq!(position(statement, "--> [2:1]\n  |"), Some(10));
        assert_eq!(position(statement, "--> [2:10]"), Some(19));
        assert_eq!(position(statement, "--> [1:9]"), Some(9));
        assert_eq!(position(statement, "--> [3:1]"), None);
        assert_eq!(position(statement, "--> [1:99]"), None);
        assert_eq!(position(statement, "no place"), None);
    }

    #[test]
    fn tables_are_listed_by_their_type() {
        let info = json!({"tables": [
            {"name": "person", "kind": {"kind": "ANY"}, "schemafull": false},
            {"name": "knows", "kind": {"kind": "RELATION", "in": ["person"], "out": ["person", "pet"]}, "schemafull": false},
            {"name": "typed", "kind": {"kind": "NORMAL"}, "schemafull": true, "comment": "kept"},
            {"name": "v", "kind": {"kind": "ANY"}, "view": "AS SELECT count() FROM person GROUP ALL"},
            {"name": "any_rel", "kind": {"kind": "RELATION"}},
        ]});
        let listed: Vec<(String, ObjectKind, Option<String>)> = objects(&info, "orders")
            .into_iter()
            .map(|o| (o.name, o.kind, o.comment))
            .collect();
        assert_eq!(
            listed,
            [
                (
                    "any_rel".to_string(),
                    ObjectKind::RelationshipType,
                    Some("relation from any to any".into())
                ),
                (
                    "knows".into(),
                    ObjectKind::RelationshipType,
                    Some("relation from person to person | pet".into())
                ),
                ("person".into(), ObjectKind::Collection, None),
                (
                    "typed".into(),
                    ObjectKind::Collection,
                    Some("schemafull, kept".into())
                ),
                ("v".into(), ObjectKind::Collection, Some("view".into())),
            ]
        );
    }

    #[test]
    fn a_table_is_described_by_its_fields_and_indexes() {
        let object = objects(
            &json!({"tables": [{"name": "typed", "kind": {"kind": "NORMAL"}, "schemafull": true}]}),
            "orders",
        )
        .remove(0);
        let structure = json!({
            "fields": [
                {"name": "age", "kind": "none | int", "default": "0", "comment": "years"},
                {"name": "name", "kind": "string"},
                {"name": "maybe", "kind": "option<string>"},
                {"name": "loose"},
            ],
            "indexes": [{"name": "idx", "index": "UNIQUE", "cols": ["name"]}, {"name": "plain", "cols": ["age"]}],
        });
        let definitions =
            json!({"indexes": {"idx": "DEFINE INDEX idx ON typed FIELDS name UNIQUE"}});
        let table = describe(object, &structure, &definitions);
        let columns: Vec<(&str, &str, bool, Option<&str>)> = table
            .columns
            .iter()
            .map(|c| {
                (
                    c.name.as_str(),
                    c.native_type.as_str(),
                    c.nullable,
                    c.default.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            columns,
            [
                ("age", "none | int", true, Some("0")),
                ("name", "string", false, None),
                ("maybe", "option<string>", true, None),
                ("loose", "any", true, None),
            ]
        );
        assert_eq!(table.primary_key, ["id"]);
        assert_eq!(table.indexes.len(), 2);
        assert!(table.indexes[0].unique);
        assert_eq!(
            table.indexes[0].definition,
            "DEFINE INDEX idx ON typed FIELDS name UNIQUE"
        );
        assert!(!table.indexes[1].unique);
    }
}
