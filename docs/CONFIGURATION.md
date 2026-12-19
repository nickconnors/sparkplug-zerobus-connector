# Configuration reference

Every setting of the connector's configuration file, what it does and its default. The file is YAML:
`sparkplug_connector/config/config.yaml` by default (the example: edit it in place), or any file passed with
`--config <file>`. In Docker the edited file is mounted over the image's copy (README, *Run it in Docker*).

- **Default** below is the value used when the key is **missing** from the file. Where the example
  `config.yaml` sets something else, that is said too ("example: ...").
- The web page's **Sources** and **Zerobus** pages, and its **Settings** page, save their changes back into the
  file the connector was started with, `${env:...}` placeholders kept. Most changes take effect when the source or
  the bridge restarts (the page says which).
- Behaviour in depth: the [README](../README.md) (running it, the web UI, the login) and the
  [Sparkplug reference](../sparkplug_connector/sparkplug/README.md) (rows, sequencing, health).

Contents: [values from the environment](#values-from-the-environment) · [`bridge`](#bridge) ·
[`web_ui`](#web_ui) · [`sources`](#sources) · [`zerobus`](#zerobus) · [`diagnostics`](#diagnostics) ·
[`backpressure`](#backpressure) · [environment variables](#environment-variables) ·
[command line](#command-line) · [keys that have no effect](#keys-in-the-example-that-have-no-effect)

## Values from the environment

Any value in the file can come from elsewhere instead of being written in it:

| Placeholder | Value |
|---|---|
| `'${env:NAME}'` | the environment variable `NAME` (a warning is logged if it isn't set; the value is then empty) |
| `'${env:NAME:default}'` | the variable `NAME`, or `default` when it isn't set (`'${env:NAME:}'`: empty, no warning) |
| `'${credential:key}'` | the encrypted credential store, e.g. `${credential:zerobus.client_secret}` (README, *Credentials*) |

The placeholder must be the whole value (quoted in YAML). **Secrets belong in the environment**: the example reads
the service principal's secret from `DATABRICKS_CLIENT_SECRET` and the MQTT password from `SPARKPLUG_MQTT_PASSWORD`,
and the web page only ever writes `${env:NAME}`, never a secret's value.

## `bridge`

| Setting | Default | What it does |
|---|---|---|
| `bridge.autostart` | `true` | Start the bridge (the sources and Zerobus) when the connector starts. `false`: only the web page starts; the bridge is started from it (**Status → Start**) |

## `web_ui`

The web page and its API, on one port (also `/health`, Docker's health check).

| Setting | Default | What it does |
|---|---|---|
| `web_ui.enabled` | `true` | Serve the web page. `false`: no page and no `/health` |
| `web_ui.host` | `0.0.0.0` | The address it listens on (`127.0.0.1`: this machine only) |
| `web_ui.port` | `8080` (example: `8001`) | Its port. The Docker image's health check calls 8001 unless `CONNECTOR_HEALTH_PORT` says otherwise |
| `web_ui.read_only` | `false` | `true`: a status display; every change through the page (saves, start, stop, uploads, deletes) is refused with 403, whatever the login. Set in the file only |
| `web_ui.allowed_origins` | `[]` | Behind a reverse proxy that rewrites `Host`: the page's public URLs (`https://connector.example.com`, scheme, host and port, no path). README, *Behind a reverse proxy* |
| `web_ui.allowed_hosts` | `[]` | With the login off: the host names the page may be opened by, besides IP addresses, `localhost`, the machine's own name and the hosts of `allowed_origins` (in Docker the machine is the container: list the VM's name). `['*']`: any. README, *Host names* |
| `web_ui.certs_dir` | `~/.sparkplug_connector/certs` | Where the **Certificates** page keeps uploaded files; a source's TLS file given by its bare name is read from here (in Docker: put a volume there, README) |

### `web_ui.authentication`: the login (off by default)

README, *Login*, has the setup (an app connection in the Databricks account, the redirect URL, the secrets).

| Setting | Default | What it does |
|---|---|---|
| `enabled` | `false` | `true`: every page and API call except `/health` needs a login |
| `method` | `oauth2` | `oauth2`: a Databricks workspace's OAuth. `client_cert`: the role comes from a client certificate (needs `web_ui.tls` with `require_client_cert: true`) |
| `oauth.provider` | `databricks` | The only one supported (any other is refused at start) |
| `oauth.client_id`, `oauth.client_secret` | empty | The app connection's id and secret. The environment variables `OAUTH_CLIENT_ID` / `OAUTH_CLIENT_SECRET` take precedence (the way to keep the secret out of the file) |
| `oauth.workspace_host` | empty (required with `oauth2`) | `https://<workspace>.cloud.databricks.com`: where users sign in |
| `oauth.redirect_uri` | `http://localhost:8082/login/callback` (example: `http://localhost:8001/login/callback`) | `http(s)://<the page's host>:<port>/login/callback`, the same URL as in the app connection; open the page on this host name |
| `oauth.scopes` | `[openid, email, profile]` (example: `[all-apis]`) | The OAuth scopes; the example's `all-apis` is what the README's setup uses |
| `session.secret_key` | empty (required) | The key that encrypts the session cookie. The environment variable `SESSION_SECRET_KEY` takes precedence (recommended: `python -c "import secrets; print(secrets.token_urlsafe(32))"`) |
| `session.max_age_seconds` | `28800` (8 h) | How long a login lasts |
| `rbac.role_mappings` | `{}` (example: `OT-Admins: admin`, ...) | The user's **workspace groups** to roles: `admin` (everything), `operator` (add, edit, start and stop sources and Zerobus; no deletes, no Zerobus settings), `viewer` (read only). The first matching group wins |
| `rbac.default_role` | `viewer` | The role of a user in none of the mapped groups |
| `client_cert.role_mappings` | `{}` | With `method: client_cert`: the certificate's OU, or a text contained in its CN, to a role |
| `client_cert.default_role` | `viewer` | The role of a certificate that matches none |

`require_mfa` is refused at start (require MFA in the workspace's identity provider instead). The roles and their
permissions are fixed; `rbac.enabled`, `rbac.roles` and the cookie settings under `session` have no effect (see
[the end of this page](#keys-in-the-example-that-have-no-effect)).

### `web_ui.tls`: HTTPS for the page (off by default)

| Setting | Default | What it does |
|---|---|---|
| `enabled` | `false` | `true`: serve the page over HTTPS (if its certificate can't be loaded, the error is logged and the page falls back to HTTP) |
| `cert_file`, `key_file` | none | The server certificate and key (PEM; `~` allowed). Both set: they are used |
| `common_name`, `san_list` | `localhost`; `[localhost, 127.0.0.1, ::1]` with the common name | Without `cert_file`/`key_file`: a self-signed certificate is made (or reused) in `~/.sparkplug_connector/certs/` (`server.crt`, `server.key`) for these names |
| `ca_cert_file` | none | The CA that client certificates must chain to (with `require_client_cert`) |
| `require_client_cert` | `false` | `true`: the browser must present a client certificate (for `authentication.method: client_cert`) |
| `hsts.max_age` | `31536000` | The `Strict-Transport-Security` header's max-age, in seconds (HTTPS only) |
| `hsts.include_subdomains` | `true` | `includeSubDomains` in that header |
| `hsts.preload` | `false` | `preload` in that header |

## `sources`

A list; each entry is one MQTT server the connector subscribes to (`protocol: sparkplug`, the only protocol). More
than one source can run in one connector. The web page's **Sources** dialog edits all of the settings below except
`qos` and the TLS options other than the three files and hostname checking (those: in the file; a save keeps them).

### Identity and the MQTT connection

| Setting | Default | What it does |
|---|---|---|
| `name` | (required) | The source's name: letters, digits, `-`, `_`. Used in the logs, the health and the web page |
| `protocol` | `sparkplug` | The only protocol |
| `enabled` | `true` (example: `false`) | Start this source with the bridge |
| `endpoint` | (required) | The MQTT server: `mqtt://host:1883`, or `mqtts://host:8883` for TLS (no scheme: `mqtt://`; no port: 1883 or 8883). An `mqtts://` endpoint on a plain port fails with `UNEXPECTED_EOF_WHILE_READING` |
| `client_id` | `dbx-<name>` | The MQTT client id. Keep it fixed and unique: a second client with the same id takes over the connection |
| `username` | empty | The MQTT user; empty: a server without login. Its rights: subscribe `spBv1.0/#`; publish `spBv1.0/+/NCMD/+` for rebirth requests (not needed with `block_auto_rebirth: true` or `sequence_handling: strict_passive`); as primary host, publish its own STATE topic |
| `password` | empty (example: `'${env:SPARKPLUG_MQTT_PASSWORD:}'`) | The MQTT password; keep it in the environment. A source saved from the page with a username and no password variable reads `SPARKPLUG_MQTT_PASSWORD` |
| `topics` | `["spBv1.0/#"]` | The topic filters to subscribe to (a list or one string) |
| `qos` | `0` | The subscription's QoS (Sparkplug publishes births and data at QoS 0) |
| `keepalive` | `60` | MQTT keep-alive in seconds: how soon a silently broken connection is noticed |
| `target_table` | none | `catalog.schema.table`: this source's own table, in `zerobus.default_target`'s workspace. Without it: `zerobus.source_targets.<name>`, else `zerobus.default_target` |

### `security`: MQTT over TLS

On with an `mqtts://` endpoint (or `use_tls: true`).

| Setting | Default | What it does |
|---|---|---|
| `security.use_tls` | `false` | TLS on a `mqtt://` endpoint too |
| `security.ca_cert_path` | none (the system's CAs) | A private CA (PEM): a file path, or the bare name of a file uploaded on the **Certificates** page |
| `security.client_cert_path`, `security.client_key_path` | none | A client certificate and key: mutual TLS (same rules for the paths) |
| `security.tls_version` | `TLSv1_2` | `TLSv1_2`, `TLSv1_3` or `TLS` (negotiated) |
| `security.check_hostname` | `true` | The server's certificate must match the endpoint's host name |
| `security.cert_required` | `true` | The server must present a valid certificate (`false`: checked only if presented) |
| `security.insecure` | `false` | `true`: no certificate check at all. For testing only |
| `security.ciphers` | the Mozilla Intermediate set | An OpenSSL cipher string |

### The primary host

| Setting | Default | What it does |
|---|---|---|
| `primary_host_id` | empty: a plain subscriber | The edges' Sparkplug **Primary Host ID** (MQTT Transmission's setting). Set: the connector publishes STATE (ONLINE with an OFFLINE will) and is ONLINE only while Databricks takes the rows, so the edges buffer otherwise. One connector per id. README, *Primary host or plain subscriber* |
| `state_format` | `v3` | `v3`: Sparkplug 3.0's `spBv1.0/STATE/<id>` (JSON); `v2`: the older `STATE/<id>` (`ONLINE`/`OFFLINE`) |
| `offline_after_seconds` | `30` | A primary host goes OFFLINE (and disconnects, so the edges buffer) once Zerobus writes have failed, or a batch has waited, this long; also at once when its queue is 80% full |
| `online_after_seconds` | `30` | ... and ONLINE again once Zerobus has been healthy this long |

### Rows and rebirth requests

The Sparkplug reference, *Rows and rebirth requests*, has the rules.

| Setting | Default | What it does |
|---|---|---|
| `sequence_handling` | `strict` | `strict`: messages in `seq` order; after a gap an edge node's messages are dropped until its rebirth, which the connector requests (an NCMD). `keep_all`: a row for every message (the decisions still run, their drops only counted). `strict_passive`: strict without requests of its own, next to another host application that requests the rebirths (an edge node not born since the start synced on its first message; after a gap, its messages held for that host's NBIRTH) |
| `sequence_reordering_timeout` | `5000` | Milliseconds to wait for a missing `seq` before the gap counts. With `strict_passive`: the other host's value |
| `block_auto_rebirth` | `false` | `true`: no automatic rebirth requests. With `keep_all` nothing is lost. With `strict` a WARNING at start: after a gap an edge node's data is dropped until it rebirths by itself or another host asks (next to such a host, prefer `strict_passive`). `strict_passive` sends none anyway |
| `on_rebirth_refused` | `keep_all` | `strict` only: how the source goes on once the MQTT server refused its rebirth requests (the connection closed right after an NCMD twice in a row; it then sends no more until it restarts). `keep_all`: a row for every message. `strict_passive`: as configured so from then on (relying on another host's rebirths). `strict`: stays strict, dropping after a gap until a rebirth |
| `passive_hold_seconds` | `30` | `strict_passive` only: how long (seconds, positive and finite; decimals allowed) an edge node's held messages wait for the other host's NBIRTH; then they go through strict as at that host (as if the missing messages had come) and get their rows unless strict's checks drop them |

The operator's **Request rebirth** (the Edge nodes page) works in every mode.

### `edge_node_schemas`: a stored procedure per NBIRTH

| Setting | Default | What it does |
|---|---|---|
| `edge_node_schemas.enabled` | `true` once the section is there (example: `false`) | Call the procedures for each NBIRTH this source writes (after Zerobus acknowledged it) |
| `edge_node_schemas.warehouse_id` | (required) | The SQL warehouse the calls run on (as the Zerobus service principal; grants: the Sparkplug reference, *Databricks setup*) |
| `edge_node_schemas.procedures` | (required) | `catalog.schema.procedure` names, a list or comma-separated; each called as `CALL <procedure>(prefix, group, edge node, false)` |
| `edge_node_schemas.schema_prefix` | `nb` | The first argument: the per-edge-node schemas are `<prefix>_<group>_<edge node>` |
| `edge_node_schemas.check_views` | `true` | After each call, check the edge node's schema and its models' views exist (retried if not) |

## `zerobus`

Where the rows go: Zerobus Ingest, with confirmed writes (a batch leaves the queue only once acknowledged).

| Setting | Default | What it does |
|---|---|---|
| `zerobus.enabled` | `false` | Write to Databricks. Off until it is set up (or the Zerobus page's *Start Zerobus with the connector*) |
| `zerobus.zerobus_endpoint` | (required) | `<workspace-id>.zerobus.<region>.cloud.databricks.com` |
| `zerobus.default_target.workspace_host` | (required) | `https://<workspace>.cloud.databricks.com` |
| `zerobus.default_target.catalog`, `.schema`, `.table` | `main`, `iot_data`, `sensor_readings` (example: `sparkplug`, `bronze`, `raw_messages`) | The table of every source without a table of its own (DDL: README, *Quick start*) |
| `zerobus.auth.client_id` | (required) | The service principal's application id (USE CATALOG, USE SCHEMA, MODIFY and SELECT on the tables) |
| `zerobus.auth.client_secret` | (required; example: `'${env:DATABRICKS_CLIENT_SECRET}'`) | Its OAuth secret; keep it in the environment |
| `zerobus.source_targets.<source name>` | `{}` | Per source: keys merged over `default_target` (e.g. another `table`). A source's own `target_table` wins over this |
| `zerobus.drain_timeout_seconds` | `15` | At a stop: how long the queued rows may take to be written |
| `zerobus.batch.max_records` | `500` | Rows per Zerobus batch at most |
| `zerobus.batch.linger_seconds` | `0.2` | How long a batch waits to fill up |

### `zerobus.wal`: the write-ahead log

Rows on disk until Zerobus acknowledged them, one log per table, replayed at the next start after a crash or a
cut-short stop (the Docker image keeps it in `/app/wal`: put a volume there).

| Setting | Default | What it does |
|---|---|---|
| `zerobus.wal.enabled` | `false` (example: `true`) | Keep the log |
| `zerobus.wal.path` | `wal` | Its directory (relative: to the working directory; one subdirectory per table) |
| `zerobus.wal.fsync_interval_seconds` | `0.2` | How often it is flushed to disk: a power loss loses at most this much |
| `zerobus.wal.max_size_mb` | `1024` | Its largest size per table |
| `zerobus.wal.segment_mb` | `16` | The size of its files (not on the Settings page) |

## `diagnostics`

The connector's own edge nodes (the bridge, the edge nodes it sees, its MQTT clients), written as Sparkplug rows into
`zerobus.default_target`'s table (no MQTT involved): births at the start, then a DDATA every 10 s if anything changed.

| Setting | Default | What it does |
|---|---|---|
| `diagnostics.enabled` | `false` | Write them |
| `diagnostics.group_id` | `BRIDGE` | Their Sparkplug group (their NBIRTHs go to a source's NBIRTH procedures like any edge node's) |
| `diagnostics.bridge_model` | `BRIDGE` | The bridge model's name: its template, the instance `Core/<model>`, the metric `<model> Version` |
| `diagnostics.bridge_info_edge_node_id` | `Bridge Info` | The bridge's edge node id |
| `diagnostics.edge_node_info_edge_node_id` | `Edge Node Info` | The edge nodes' edge node id |
| `diagnostics.mqtt_client_info_edge_node_id` | `MQTT Client Info` | The MQTT clients' edge node id |

## `backpressure`

The in-memory queue between the sources and each table's writer (one queue per table).

| Setting | Default | What it does |
|---|---|---|
| `backpressure.memory_queue.max_size` | `10000` (example: `100000`) | Rows it holds at most. A primary host goes OFFLINE at 80% full, so the edges buffer instead |
| `backpressure.memory_queue.drop_policy` | `oldest` | When full: `oldest` (drop the oldest queued row), `newest` (drop the new one; both counted as `queue_dropped` in the health) or `reject` (refuse the new one with an error: counted as the source's `rows_failed` and logged) |

## Environment variables

| Variable | Used for |
|---|---|
| `DATABRICKS_CLIENT_SECRET` | The service principal's OAuth secret (the example's `zerobus.auth.client_secret`) |
| `SPARKPLUG_MQTT_PASSWORD` | The MQTT password (the example's source `password`; also a source with a username and no password variable) |
| any name in `${env:NAME}` | That value |
| `OAUTH_CLIENT_ID`, `OAUTH_CLIENT_SECRET` | The login's app connection (over `oauth.client_id` / `client_secret`) |
| `SESSION_SECRET_KEY` | The login's session key (over `session.secret_key`) |
| `CONNECTOR_MASTER_PASSWORD` | The key of the encrypted credential store and of encrypted values in the file |
| `CONNECTOR_LOG_FILES` | `false`: log to the console only, no log files (set in the Docker image) |
| `CONNECTOR_HEALTH_PORT` | The port the Docker image's health check calls (default 8001: set it if `web_ui.port` is another) |

## Command line

`python -m sparkplug_connector [--config <file>] [--log-level DEBUG|INFO|WARNING|ERROR]`: the configuration file
(default `sparkplug_connector/config/config.yaml`) and the log level (default `INFO`).

## Keys in the example that have no effect

Kept in the example file but not read by the connector today:

- `web_ui.authentication.session.cookie_name`, `.secure`, `.httponly`, `.samesite`: the session cookie is always
  `AIOHTTP_SESSION`, HTTP-only, without the `Secure` flag and without `SameSite`.
- `web_ui.authentication.rbac.enabled` and `rbac.roles`: the three roles and their permissions are built in (above).

Also not read: `backpressure.disk_spool` (logged and ignored: `zerobus.wal` keeps rows across a crash) and
`web_ui.security`. The environment variables `CONNECTOR_ZEROBUS_CLIENT_ID` / `CONNECTOR_ZEROBUS_CLIENT_SECRET` only
change the credentials' source the Zerobus page's check reports; the connector always uses `zerobus.auth`. `edge_node_schemas.node_schemas` (an older name) and `web_ui.authentication.require_mfa` are
refused at start with a message.
