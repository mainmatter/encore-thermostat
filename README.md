# Hearth

A small home-automation backend built with Encore's native Rust SDK and axum.
A thermostat reading is stored durably, published through ordered Pub/Sub, turned
into a simulated heating decision, and included in object-storage snapshots.

## Run locally

Requires Rust/Cargo, Python 3.11+, and **Encore alpha with Rust support**. This
checkout uses `encore-alpha 2.0.0-alpha.15` and `encore-dev 2.0.0-alpha.15`.
On macOS, the CLI is available from `encoredev/tap/encore-alpha`.

The alpha.15 Homebrew formula needs a local `preserve_rpath` declaration at class
scope to install cleanly on this Mac. Without it, Homebrew fails while expanding
the install name of bundled PostgreSQL's `libicui18n.78.dylib` (`HeaderPadError`).
The declaration preserves the bundle's existing relative library paths. The
upstream formula currently omits it, so check that it remains after a tap update.

Run `make down` before upgrading or reinstalling Encore. An existing PostgreSQL
process can retain paths into a removed Homebrew release and then fail to load
`plpgsql`. If that occurs, `make down` followed by `make up` reopens the existing
database files with the installed PostgreSQL bundle.

```sh
make setup
make up
```

In another terminal:

```sh
make demo
```

Open the Encore development dashboard at <http://127.0.0.1:9400/heart>.
The dashboard uses port 9400; ports 4000 and 4001 serve HTTP APIs. There is no
application homepage, so opening <http://127.0.0.1:4001/> returns 404. A quick
unauthenticated health check is <http://127.0.0.1:4000/devices/healthz>, which
returns `ok`. Data routes require bearer tokens; `make demo` reads the local
secrets and supplies them automatically.

With the tested alpha.8 and alpha.12 installations, the dashboard remains on `Loading` and
its browser console reports a metadata decoding error (`illegal tag`). This also
occurs with the CLI, daemon, and Rust SDK all on alpha.12; the services remain operational. Until that
dashboard issue is resolved, inspect the app from another terminal:

```sh
encore-alpha status
encore-alpha logs
encore-alpha trace list
encore-alpha pubsub ls
encore-alpha metrics list
```

Encore starts PostgreSQL, Redis, its Pub/Sub broker, and object storage, applies
migrations, and builds/runs each service. `make up` uses `encore-alpha run`;
`make down` uses `encore-alpha stop` to stop this checkout's session. Encore retains database data; the CLI describes what other local
infrastructure state is discarded when stopping.

`make setup` creates an ignored, owner-readable `.secrets.user.toml`, keeping
existing values. It preserves secrets from the older `.secrets.local.toml` when
migrating to alpha.12; on first setup it generates the three application secrets
directly in Encore's user secret file.

The local service proxy defaults to `http://localhost:4000`:

| Service | Routes through the local proxy |
|---|---|
| devices | `POST /devices/telemetry`, `GET /devices/readings` |
| automations | `GET /automations/decisions` |
| archive | `GET/POST /archive/snapshots`, `GET/DELETE /archive/snapshots/{id}` |

Each also serves `/<service>/healthz` and bearer-protected `/<service>/meta`.
The public API gateway defaults to port 4001 and exposes `/telemetry`, `/readings`,
`/decisions`, and `/snapshots` without the service prefix. Bearer authentication
is required on these data routes. The service proxy is local development tooling;
only expose the API gateway to untrusted clients in a deployment.

For another local port:

```sh
encore-alpha run --port 4310
HEARTH_URL=http://localhost:4310 make demo
```

## Application layout

```text
encore.app
Cargo.toml
crates/home-core/          shared DTOs, signatures, secrets, HTTP/tracing adapters
services/devices/         ingest, durable outbox, rate limit and cache
services/automations/     registered heating-rules subscription and decision queries
services/archive/         snapshots and the native Encore cron job
```

Each service has its own `encore.service.json`, Cargo package, and ordinary axum
router. Encore supplies `ENCORE_LISTEN_ADDR`. The SDK is a direct dependency of
each package so Encore can select the `local`, `aws`, or `gcp` Cargo features.

Resources are module-level statics in their owning service:

| Resource | Declaration / use |
|---|---|
| `devices` PostgreSQL database | Devices readings and outbox; migrations in `services/devices/src/migrations` |
| `automations` PostgreSQL database | Decisions and latest room state; its own SQL migrations |
| `device-cache` Redis database | Atomic Lua rate limit, expiring latest readings, last published sequence |
| `home.telemetry` ordered topic | Declared by devices; bound by name in automations |
| `heating-rules` subscription | Automatically registered by automations on initialization |
| `home-snapshots` bucket | Declared and used by archive |
| `capture-snapshot` cron job | Declared by archive; every five minutes, UTC |

All application SQL uses Encore's PostgreSQL API, including transactions and
advisory locks. Encore owns migrations (`<version>_<description>.up.sql`); there
is no second migration runner. SQLx, NATS clients, standalone Redis/object-store
clients, and the separate scheduler package have been removed.

`home-core` contains shared application logic and thin adapters. Resource calls
remain inside service directories so Encore can record resource access. Shared
secrets are declared once and read from each consuming service.

## Correctness and delivery

- Accepting a reading and recording its signed event in the outbox is one SQL
  transaction. An advisory lock keeps acceptance and commit order aligned.
- The outbox publisher holds a separate transaction lock across publishing and
  marking the row sent. It awaits publication before marking sent and retries
  failures without advancing past the failed row.
- Every message uses the same ordering key, `all-devices`, preserving the existing
  global ordering. The subscription has concurrency one, unlimited retries, and
  a 60-second acknowledgement deadline.
- Delivery remains at least once. A crash after publishing but before marking
  sent can republish. Unique event IDs prevent duplicate decisions; the room
  state sequence guard prevents an old event from reversing newer state.
- Events retain their HMAC signature. Infrastructure permissions do not replace
  application-level integrity checks or bearer authentication.
- Redis is auxiliary to durable readings. Cache write failures after publication
  are logged; reads and snapshots use PostgreSQL. Rate limiting requires Redis.

## Configuration and secrets

The typed config files are:

- `services/devices/ingest.config.toml`
- `services/automations/thermostat.config.toml`
- `services/archive/archive.config.toml`

Rust `ConfigType` declarations provide schema constraints. Encore validates the
files and supplies live snapshots. Use the documented environment overlays or
an ignored `<name>.user.config.toml` for local overrides. Config names are distinct
to avoid a service-config name collision in this alpha's test orchestration.

```sh
encore-alpha config validate
encore-alpha config show devices.ingest
encore-alpha config set automations.thermostat target_temperature_c 22
```

Secrets use Encore's shared scope, with `secrecy::SecretString` snapshots in memory:

| Secret | Used by |
|---|---|
| `DevicesIngestToken` | Devices ingest authentication |
| `HouseInternalToken` | Internal/data authentication across the three services |
| `HouseEventSigningKey` | Devices event signing and automations verification |

Set them locally with `encore-alpha secret set <Name>`. Values are read at use
time so later snapshots can reflect rotation. Keep old signing keys available
through any queued-message lifetime when designing a deployed key rotation.
Encore Cloud does not yet store service-scoped secret values in this release;
these shared declarations support deploying the app without relying on that feature.

## Scheduled snapshots

There is no scheduler service. Encore's cron job requests archive's private
`POST /internal/cron/snapshot` route every five minutes. Its HTTP entry has
`expose: false`: the public gateway cannot route to it. Deployment networking
must keep direct service access private. The existing manual
`POST /internal/jobs/snapshot` route still requires the internal bearer token.

Encore does **not** schedule jobs during `encore run` or `encore test`. Exercise
the manual endpoint locally, or call the private callback through the local
service proxy when verifying dispatch behavior. The callback coalesces calls in
the same five-minute UTC window using deterministic object IDs and conditional
uploads. A delivery delayed into a different window belongs to that later window;
this is not deduplication by a platform execution ID. Manual `/snapshots` calls
always create a fresh snapshot.

## Observability and shutdown

Encore automatically traces database queries, Redis operations, bucket operations,
and message publication/delivery. The HTTP adapter connects axum/tracing spans to
Encore's OpenTelemetry 0.29 provider and attaches context to futures rather than
holding thread-local context guards across awaits.

Application code still uses `tracing`. A subscriber layer forwards typed event
fields into Encore's structured logger; no `log` macros are needed in services.
`RUST_LOG` controls event verbosity. Application spans at info level are collected
independently of the event filter. Library tracing spans are excluded.

Pub/Sub delivery creates a **new trace linked to its publish span**. The outbox
restores the signed event's original trace context when publishing, so the HTTP
request, delayed publication, and linked consumer work can be inspected together.
The alpha local proxy can include Authorization header values in captured HTTP
traces, even though application logs omit secrets. Treat local trace exports as
credential-bearing data and scrub them before sharing.

Metrics use native Encore instruments and are inspected through Encore's CLI
and configured observability integrations.

```sh
encore-alpha logs --json
encore-alpha trace list
encore-alpha trace get <trace-id>
encore-alpha metrics list
encore-alpha pubsub ls
```

On SIGTERM/SIGINT, HTTP stops accepting requests and drains. The outbox worker
finishes its current operation; Encore drains subscriptions and flushes telemetry
before the process exits. Unsent outbox rows remain durable for the next start.
Shutdown is bounded by Encore's runtime deadline.

## Verification and builds

```sh
make check         # format, Clippy, Encore config validation
make test          # shared pure tests and Encore-isolated service tests
make integration   # real three-service pipeline in disposable Encore checkouts
```

Service tests receive separate databases, Redis keys, buckets, and topics.
Encore tests run no subscriptions or other services: publisher tests inspect
published messages and handler tests call evaluation directly. HTTP tests run
against axum in process.

The end-to-end suite uses independent temporary apps and synthetic credentials.
It verifies authentication, validation, rate limits, idempotency, ordered delivery,
paused subscription recovery, outbox replay, snapshot CRUD, cron route isolation,
linked traces, structured logs, and SIGTERM during a database-blocked ingest.
Only the test app's session is stopped during cleanup.

CI pins the same alpha CLI bundle and verifies its checksum. To package services:

```sh
make build
# equivalent: encore-alpha build docker --native --tag 'hearth-{name}:local'
```

This creates per-service images using Encore's build pipeline. Self-hosted
production also requires Encore runtime infrastructure configuration, credentials,
and private service networking; building an image does not provision those.
