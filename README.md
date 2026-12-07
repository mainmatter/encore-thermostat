# Hearth — a Rust home automation stack

Send a thermostat reading, watch a heating rule make a **simulated** decision, and archive a snapshot of your home. Four standalone Rust services demonstrate real Postgres, S3-compatible storage, NATS JetStream, Redis, scheduled HTTP requests, and OpenTelemetry. No hardware or cloud account is required.

> [!NOTE]
> This project has been built by [Mainmatter](https://mainmatter.com/rust-consulting/).\
> Check out our [landing page](https://mainmatter.com/rust-consulting/) if you're looking for Rust consulting or
> training!

## Start the stack

Prerequisites: Docker with Compose v2 and Python 3. Rust is only needed when developing outside the containers. Start your Docker engine first.

```sh
python3 scripts/setup.py
docker compose --profile observability up --build --wait
python3 scripts/demo.py
```

Setup creates a private `.env` with random local credentials. It preserves an existing file. The first build downloads dependencies and compiles all four binaries. Subsequent builds use Docker's layer cache.

The demo submits a cold living-room reading, waits for a `heat` decision, stores and reads back a snapshot, and prints deployment metadata. Run it again for a fresh event.

- Prometheus: <http://localhost:9090>
- Jaeger traces: <http://localhost:16686> — choose `devices`, `automations`, `archive`, or `scheduler`.
- RustFS console: <http://localhost:9001> — use the archive S3 credentials from `.env`.
- Logs: `docker compose logs -f devices automations archive scheduler`

Use `docker compose --profile observability down` to stop while retaining data. To remove this sample's databases, messages, and objects, add `--volumes`. Do not regenerate credentials while retaining initialized database volumes: their passwords are set on first initialization.

Without the observability containers, use `OTEL_EXPORTER_OTLP_ENDPOINT='' docker compose up --build --wait`. Metrics still work at each service's `/metrics` endpoint.

## Service layout and URLs

```mermaid
flowchart LR
    Sensor[Simulated thermostat] --> Devices
    Devices --> DevicesDB[(Postgres: devices + outbox)]
    Devices --> Redis[(Redis: cache + rate limits)]
    Devices --> Topic[NATS: home.telemetry]
    Topic --> Automations
    Automations --> RulesDB[(Postgres: decisions + room state)]
    Scheduler[UTC cron scheduler] -->|POST snapshot job| Archive
    Archive -->|GET current readings| Devices
    Archive --> Bucket[(S3: home-snapshots)]
```

| Cargo package | Service file | Host URL | URL inside Compose |
| --- | --- | --- | --- |
| `devices` | `services/devices/service.toml` | `http://localhost:3001` | `http://devices:3001` |
| `automations` | `services/automations/service.toml` | `http://localhost:3002` | `http://automations:3002` |
| `archive` | `services/archive/service.toml` | `http://localhost:3003` | `http://archive:3003` |
| `scheduler` | `services/scheduler/service.toml` | `http://localhost:3004` | `http://scheduler:3004` |

Each service is one Cargo package and one process. `home-core` is a library shared by the services; it has no HTTP server of its own. `service.toml` files are deserialized into `ServiceConfig` and actually control the bind address, advertised URL, service name, and shutdown deadline. These are ordinary application files, not a framework convention. Compose supplies service discovery through DNS and explicit `DEVICES_URL` / `ARCHIVE_URL` values.

Host port overrides, such as `DEVICES_PORT=4001`, only change Docker's published port. Override the advertised URL in the service file if it should match; container-to-container URLs keep their internal ports.

## Feature guide

| Area | Working example | Where to explore |
| --- | --- | --- |
| Services | One package/process per service, explicit URLs and service files | `Cargo.toml`, `services/*/service.toml`, `compose.yaml` |
| Postgres | Separate service-owned databases, versioned migrations, parameterized queries, transactions | `services/devices/migrations`, `services/automations/migrations`, their `src/main.rs` files |
| Object storage | Private bucket; create, list, read, and delete JSON snapshots | `services/archive/src/main.rs`, Compose `buckets` initializer |
| Pub/Sub | Typed, signed topic messages; durable subscription; ordered consumption | `crates/home-core/src/bus.rs`, device outbox, automation subscriber |
| Cron | UTC schedule makes authenticated HTTP requests to the archive service | `services/scheduler/config.toml`, `src/main.rs` |
| Redis | Logical database 0; atomic `MULTI/EXEC` cache updates; Lua rate limiting | `services/devices/src/main.rs`, `src/rate_limit.lua` |
| Secrets | Service, shared, and global scopes enforced by explicit injection | `compose.yaml`, `secrecy::SecretString` via `home-core` |
| Typed config | Deserialized and validated TOML beside each service's code | `services/*/config.toml` |
| Metadata | Environment, package version, build revision, deployment ID, service URL | Authenticated `GET /meta`, `crates/home-core/src/runtime.rs` |
| Testing | Fresh infrastructure, ports, credentials, and fixtures per integration test | `tests/integration.py`, `tests/fixtures/thermostat.json` |
| Shutdown | Drain HTTP, then stop message intake and finish the current message | `runtime::serve`, SIGTERM integration test |
| Logging | JSON logs with `tracing` event fields and trace IDs | `TraceJson`, `tracing::info!` / `tracing::error!` calls |
| Metrics | Counters, in-flight gauge, HTTP/rule duration histograms | `/metrics`, `observability/prometheus.yml` |
| Tracing | Custom spans with W3C parent propagation over HTTP and signed events | `runtime::traced`, `bus::Envelope`, `#[tracing::instrument]` |

## APIs

All data endpoints require a bearer token. The ingest endpoint uses `DEVICES_INGEST_TOKEN`; internal queries, metadata, and snapshots use `HOUSE_INTERNAL_TOKEN`. Health and metrics endpoints are available without a token on the local development stack. Published ports bind to loopback.

| Service | Method and path | Behavior |
| --- | --- | --- |
| devices | `POST /telemetry` | Validate and persist a thermostat reading and its outbox event |
| devices | `GET /readings` | Latest durable reading per device |
| automations | `GET /decisions` | Latest 100 simulated heating decisions, newest first |
| archive | `POST /snapshots` | Query devices and store a JSON object |
| archive | `GET /snapshots` | List stored snapshot IDs and sizes |
| archive | `GET /snapshots/{uuid}` | Read an object; unknown IDs return 404 |
| archive | `DELETE /snapshots/{uuid}` | Delete an object; follows S3's idempotent delete semantics |
| archive | `POST /internal/jobs/snapshot` | Same capture operation, called by cron |
| all | `GET /meta`, `/healthz`, `/metrics` | Metadata, process liveness, Prometheus metrics |

A reading body:

```json
{
  "event_id": "4d602755-8391-4e04-9605-39012bb2aa87",
  "device_id": "thermostat-living-room",
  "room": "living-room",
  "temperature_c": 18.5
}
```

The first submission returns 201. An identical retry returns 200 and the existing reading; reusing the event ID for different data returns 409. Invalid IDs or temperatures return 400, bad credentials return 401, and excess requests return 429. IDs are limited to ASCII letters, digits, underscores, and hyphens; timestamps and sequences are assigned by the server.

## Delivery, ordering, and consistency

The devices service inserts a reading and an outbox event in the **same Postgres transaction**. A publisher sends outbox rows in sequence order and waits for JetStream's persistence acknowledgement before marking them published. If a broker call fails, that row is retried before later rows. If the process crashes after publish but before the database update, a duplicate can be sent.

`home.telemetry` is the topic, `HOME_TELEMETRY` is its durable stream, and `heating-rules` is the durable subscription. The stream retains events for seven days. One message is outstanding at a time. A Postgres advisory lock selects one active automation consumer across replicas, and the consumer processes one message before requesting the next. A failed rule holds up later delivery and retries; SIGTERM leaves unfinished messages unacknowledged. An invalid envelope or permanent broker error fails the worker and service visibly. Inspect the error and repair or deliberately skip the offending event before restarting.

The ingest transaction also takes an advisory lock so assigned sequences follow acceptance/commit order. This sample deliberately serializes ingestion and consumption globally. Ordering follows server acceptance, not a sensor's wall clock. For higher throughput, partition by home and preserve the same guarantees within each partition.

The automation transaction inserts a decision keyed by event ID and updates room state only when the sequence is newer. Broker redelivery therefore cannot create duplicate decisions or reverse a newer room state. This is at-least-once delivery with idempotent database effects. Heating actions are stored records; connecting real hardware would require an idempotent device-command/outbox boundary as well.

Redis is auxiliary: a Lua script atomically increments the per-device fixed-window rate limit and installs its expiry. After a successful publish, a `MULTI/EXEC` transaction writes the latest reading with a TTL and the last published sequence marker. SQL remains the source for `GET /readings` and snapshots; a failed cache write cannot lose durable telemetry. Ingest intentionally requires Redis for enforcing the rate limit. Redis database 0 is explicit in `REDIS_URL`; logical databases share one server and are not a security boundary.

## Configuration, secrets, and metadata

Each service uses the `config` crate to load its adjacent TOML into a Serde-deserialized Rust struct with unknown fields rejected. Thermostat targets, deadband, rates, TTLs, poll intervals, bucket/prefix, and cron expressions are validated at startup. Defaults are embedded at build time for portable binaries. To change a file, rebuild; to load it at runtime, mount a TOML file and set the corresponding `*_CONFIG_FILE` or `*_SERVICE_FILE` variable. These variables take **file paths**, not inline TOML.

For example, mount `./my-automations.toml:/config/automations.toml:ro` and set `AUTOMATIONS_CONFIG_FILE=/config/automations.toml`. Use `services/automations/config.toml` as the schema example. The default target is 21°C; readings below 20.5°C produce `heat`, otherwise `idle`. The deadband is a lower-threshold offset, not a stateful hysteresis controller.

The `tokio-cron-scheduler` job's six-field cron defaults to every five minutes in UTC. It makes one bounded HTTP request per tick, without overlapping its own jobs. It is a single-instance, best-effort scheduler: restarts miss elapsed ticks; multiple scheduler replicas would produce multiple snapshots. Failures are logged and counted, then the next tick runs normally. Use a durable external scheduler if catch-up or coordinated scheduling is needed.

| Scope | Variables | Injected into |
| --- | --- | --- |
| Service | `DEVICES_INGEST_TOKEN`, database credentials, `ARCHIVE_S3_*` | Their owning service only |
| Shared | `HOUSE_EVENT_SIGNING_KEY` | devices + automations |
| Global | `HOUSE_INTERNAL_TOKEN` | All four services |

Compose explicitly injects secrets instead of passing the entire `.env` file into every service. Secrets use `secrecy::SecretString`: debug output is redacted, access requires `ExposeSecret`, and the wrapped value is zeroized on drop. Environment variables and copies passed to clients are outside that wrapper. Application logs never print secret values. Event signatures cover both the reading and its trace context. NATS and Redis also require credentials. RustFS uses generated administrative credentials for this local example; deployed services should use bucket-limited credentials. Runtime environment injection demonstrates scoping, not a managed secrets vault or user identity system.

`GET /meta` reports `APP_ENV`, `DEPLOYMENT_ID`, the Cargo package version, and `BUILD_REVISION` embedded during the image build. Set `BUILD_REVISION` in your shell when building a named revision. Development binaries report `working-tree` when no revision was supplied.

## Observe the system

Application logs and spans both use `tracing`. Events are encoded as JSON with a timestamp, level, target, message, typed fields, and current trace ID. `RUST_LOG` controls filtering for both; dependency logs emitted through `log` are bridged into the same subscriber. Secrets are never included in log fields.

Prometheus examples:

```promql
sum by (action) (home_heating_decisions_total)
home_requests_in_flight
histogram_quantile(0.95, sum by (le) (rate(home_http_request_duration_seconds_bucket[5m])))
home_outbox_errors_total
```

HTTP span parents propagate through service calls. Telemetry events carry their originating trace context through the outbox into the automation consumer, so asynchronous work appears in the same trace. Look for `devices.accept_reading`, `devices.publish_outbox`, `automations.consume`, `automations.evaluate_rule`, `archive.capture_snapshot`, and `scheduler.snapshot`. Metrics labels use route templates and bounded action/status values, rather than device IDs.

## Develop and test

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
python3 tests/integration.py
```

Unit tests check thermostat boundaries, invalid input/config, and signed-event tampering. The integration suite builds one image, then creates a unique Compose project **for each test**, including fresh databases, broker state, Redis, object storage, random host ports, and newly generated credentials. Cleanup removes only that test project's containers and volumes, even when a test fails. It does not use the development `.env`.

The real-infrastructure tests cover the full telemetry/decision/object flow, auth and input errors, idempotency conflicts, Redis rate limits/TTL/cache behavior, metadata and metric output, scheduled HTTP requests, subscriber downtime and recovery, replayed outbox events, and SIGTERM while an ingest request is held in flight by a database lock. An observability test checks delivery to Jaeger across the event subscription and verifies structured log fields and trace IDs. The cron fixture runs every two seconds so tests do not wait five minutes. GitHub Actions runs both Rust checks and the integration suite.

To run one test:

```sh
python3 tests/integration.py StackTest.test_subscriber_recovery_ordering_and_replayed_outbox
```

If Compose is installed as a standalone command, prefix test runs with `COMPOSE_COMMAND=docker-compose` and use `docker-compose` in the startup commands too.

For native Rust development, start the infrastructure containers and supply the documented connection URLs and scoped secret variables to `cargo run -p <service>`. The default Compose topology keeps infrastructure ports private; publish those ports in a local override before running service binaries on the host.

## Shutdown behavior and sample boundaries

SIGINT/SIGTERM stops HTTP acceptance first and lets active requests finish. Workers then stop taking new work and complete the current publish/message/request. A shared 25-second deadline bounds draining; Compose allows 35 seconds before forced termination. Trace exporters flush at shutdown. Outbox rows and unacknowledged broker messages survive restarts.

`/healthz` is process liveness, not a continuous dependency probe. A background worker that exits makes its service fail rather than leaving an apparently functional API indefinitely. Requests and broker operations can still fail during an infrastructure outage; durable state supports recovery after restarting services. The local images, single-node data stores, in-memory observability backends, shared internal token, and best-effort cron are demonstration choices, not a high-availability deployment.

# License

Copyright © 2024- Mainmatter GmbH (https://mainmatter.com), released under the
[Attribution-NonCommercial 4.0 International license](https://creativecommons.org/licenses/by-nc/4.0/).
