# SpelaionDB's SurrealDB plugin — rules for agents

SurrealDB for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb): the engine's driver, and
a small program that serves it to SpelaionDB over its plugin protocol. Apache-2.0.

**All the code is written by an agent and nobody reviews it line by line**: the compiler, the
tests and CI are the only reviewer. Write accordingly. SpelaionDB's own `AGENTS.md` and its
ADRs rule here too (above all ADR-041, ADR-042 and ADR-056, and `docs/plugin-protocol.md`); this
file says only what is different in this repository.

## Map
- `src/lib.rs`: the driver. It implements `Driver` and `Connection` of `spelaion-driver-api`
  (SpelaionDB's ADR-005). Each session is an actor (a tokio task) its requests go through, one
  at a time. A connection's database is a SurrealDB namespace and database, written
  `namespace/database` (`Place`); the picker lists every pair the user may see and moves the
  session. The explorer shows the database as the one schema and its tables as its objects (a
  `RELATION` table is a `relationship_type`, any other a `collection`), read from
  `INFO FOR DB STRUCTURE`; a table is described from `INFO FOR TABLE … STRUCTURE`.
- `src/http.rs`: the HTTP/1.1 connection, opened by the plugin itself to `connect_addr` when it
  is given (the local end of SpelaionDB's tunnel or proxy), never through a system proxy. HTTP
  Basic on every request, with SurrealDB's headers for where the request works (`surreal-ns`,
  `surreal-db`) and where the user is defined (`surreal-auth-ns`, `surreal-auth-db`).
- `src/tls.rs`: libpq's TLS modes over rustls (ring). No client certificate.
- `src/result.rs`: which entry of the server's answer stands for the request, and its JSON as
  Arrow columns. **Nothing is rounded**: numbers keep the server's text (`serde_json`'s
  `arbitrary_precision`), and a column whose values mix kinds is JSON, never a column that
  changes type.
- `src/bin/spelaiondb-plugin-surrealdb.rs`: the program.
- `tests/surrealdb.rs`: the type zoo, statements as written, transactions, `USE`, errors,
  batches, the explorer, the three kinds of user, `prefer` and TLS against a real server. **A
  new type is added there first.** `tests/conformance.rs`: SpelaionDB's conformance set (its
  cancel check skipped), and `plugin.toml` checked against the program.
- `testing/compose.yaml` and `ci/services.sh`: SurrealDB 4.0.1 (by digest) in memory, in
  384 MB, and an HTTPS proxy in front of it (`testing/gen-keys.sh` makes its test keys).

## What SurrealDB's HTTP API does, and what this plugin does about it
Each was found against the server; `tests/surrealdb.rs` checks the ones a change could break.
- **The body is the query's text, as it is**, whatever its content type: nothing is
  URL-decoded. The plugin never splits it: SpelaionDB's core does, and sends one statement or
  one whole transaction (`BEGIN; …; COMMIT;`) per request.
- **The server parses a whole request before it runs any of it**: a query it cannot read is a
  `400` whose text says where (`--> [line:column]`, in characters), and nothing runs. The
  plugin gives that place as the error's position.
- **An answer has one entry per statement.** The request's outcome is its first error that says
  why (before the `NotExecuted` and `Cancelled` entries a failed or cancelled transaction
  adds), or else its last result that is not `NULL` (`COMMIT`'s own entry is `NULL`).
- **Nothing lasts past a request**: `USE` and `LET` hold only within it, so the core refuses a
  `USE` on its own and the picker moves the session; a transaction never spans two requests.
- **There is no cursor and no cancel**: a whole result comes in one answer (bounded by
  `MAX_BODY`), and `Capabilities::cancel` is false.
- **A user is root, a namespace's or a database's**, and the server must be told which on every
  request: the connection tries them in that order when it opens, with its own namespace and
  database, and keeps the first the server takes.
- **Types**: JSON has no datetime, decimal, duration, UUID or record id; the server writes them
  as strings, and they are text cells as it wrote them. Bytes come as a list of numbers.

## A plugin is the wire, not the rules
SpelaionDB's core splits, classifies and guards statements, keeps secrets, opens tunnels and
writes the audit (ADR-041 there). This plugin connects, runs what it is sent and introspects.
So, and these are not negotiable (`docs/plugin-protocol.md` in SpelaionDB's repository, "What a
plugin must never do"):

- **Standard output is the protocol and nothing else.** Never `println!`. What must be said
  goes to standard error, a line at a time.
- **The password arrives in `connect` and is written nowhere**: not to a log, an error, a
  file or the environment. Every error has it, and the header it travels in, taken out.
- **It runs what it is sent.** It never decides whether a statement is a read, and never changes
  one, not even its encoding.
- **Nothing is run again** after a connection is lost: a request lost on the way is an error.
- **It ends when its standard input closes** (the SDK does this).
- It reads no configuration file, keychain or store of SpelaionDB's, and opens no tunnel: it
  connects to `connect_addr` when it is given one.
- **Nothing it runs on its own reads a table's records**: the explorer reads `INFO` only, and
  asks for no count.

## The contract comes from SpelaionDB, by tag
`spelaion-driver-api`, `spelaion-plugin-sdk` and, for the tests, `spelaion-plugin-host` are git
dependencies on a tag of SpelaionDB's repository (`plugin-sdk-vX.Y.Z`), all on the same tag.

- **A protocol change is made there first** (the new version, with its tests), then here: move
  the tag, adapt, release. SpelaionDB then moves its pin.
- Arrow must stay the version SpelaionDB uses: batches cross between the two unchanged.
- `plugin.toml`'s `protocol` is what the SDK of that tag speaks; `tests/conformance.rs` fails
  if they differ.

## Releases
Pushing a tag `vX.Y.Z` (the version in `Cargo.toml`) runs the release every plugin shares (the
template's repository, called by commit): the four platforms, each archive with its SHA-256,
and notes that carry the pin in the form SpelaionDB's `plugins.toml` wants. **Nothing is signed
and no secret lives here**: a release reaches users only when SpelaionDB's repository pins its
hashes in a pull request of its own, whose CI runs SpelaionDB's tests through that exact build
(ADR-042 there).

## Branches
`main` is protected: it changes only through pull requests whose CI is green, and cannot be
force-pushed or deleted. A pull request that touches a file in `.github/CODEOWNERS` waits for an
owner. The work is tracked in SpelaionDB's tracker (Plane, project `SDB`): write the item's
identifier in the pull request's description, never in a commit subject.

## Before calling something done
- `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`.
- The tests against a real server (without the variables they are skipped, and that does
  **not** count as tested): `ci/services.sh`, then
  `SPELAION_TEST_SURREALDB=127.0.0.1:18010 SPELAION_TEST_SURREALDB_TLS=127.0.0.1:18011 cargo test`.
- `cargo deny check` if dependencies change.
- A change to how values are laid out is checked against SpelaionDB too: build this program
  and run SpelaionDB's tests through it (`SPELAION_DEV_PLUGIN_SURREALDB=<this program>` with a
  development build there).
