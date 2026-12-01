# spelaiondb-plugin-surrealdb

SurrealDB for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb), the desktop database
client: the engine's driver, served to SpelaionDB as a plugin.

SpelaionDB's engines are programs it starts and talks to over their standard input and output
(its ADR-041). This is the one for SurrealDB. It is built here, in its own repository, and
SpelaionDB pins by hash the exact release it was tested with (its ADR-042): you do not install
this by hand, it comes with SpelaionDB.

- **Protocol:** [SpelaionDB's plugin protocol](https://github.com/spelaion-dev/spelaiondb/blob/dev/docs/plugin-protocol.md),
  version 1.5. Experimental until SpelaionDB 1.0.
- **Engine:** `surrealdb`, SurrealDB 4, through the server's HTTP API (port 8000). SurrealQL is
  read, split and guarded by SpelaionDB's core; this plugin runs each statement as it is given,
  one per request (a whole `BEGIN … COMMIT` transaction in one), in the connection's namespace
  and database (`namespace/database`). The picker lists the namespaces' databases the user may
  see; the explorer lists the database's tables, relation tables apart. Root, namespace and
  database users log in.
- **Not here:** live queries; anything that lasts past a request (`USE`, `LET`, transactions
  across statements); cancelling a running statement; record users (`SIGNIN` through an access
  method); client certificates. The values JSON cannot type (datetimes, decimals, durations,
  UUIDs, record ids) are text, as the server writes them.
- **License:** Apache-2.0.

## Working on it

```bash
ci/services.sh
```

starts the test servers (SurrealDB 4.0.1 in Docker, and the same behind a TLS proxy), and

```bash
SPELAION_TEST_SURREALDB=127.0.0.1:18010 SPELAION_TEST_SURREALDB_TLS=127.0.0.1:18011 cargo test
```

runs the type zoo, transactions, the explorer, the logins, TLS and the protocol's conformance
set against this plugin's own program. Without the variables the tests that need the server are
skipped, which does not count as tested.

To try a build with SpelaionDB, point a development build of it at the program
(`SPELAION_DEV_PLUGIN_SURREALDB=/path/to/target/debug/spelaiondb-plugin-surrealdb`, in
SpelaionDB's repository; a release build ignores that variable).

`AGENTS.md` has the rules. Reports and questions go to
[SpelaionDB's issues](https://github.com/spelaion-dev/spelaiondb/issues).
