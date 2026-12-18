# ADR-0006: WP09 Part B — Open Control API (`/v1`), gRPC `MaguireClusterControl`, Prometheus `/metrics`, and Schema V6

- **Status**: Accepted
- **Date**: 2026-12-17
- **Work Packages**: WP09 (Part B: `D09`, `/v1` Open Control REST/SSE/OpenAPI/gRPC/Prometheus API, `Maguire.Sdk` `RemoteMaguireClient`, `Maguire.Host` Server Roles & Machine-Readable CLI)
- **References**: `TECHNICAL-SPEC.md` §2.2, §3, §12.4, §13.1–13.4, §16; `docs/design/05-SPIDER-PACKAGE.md` §3; `docs/design/07-DEVELOPMENT.md` §2–3; `docs/design/09-OPERATION-API.md`; `docs/design/11-OBSERVABILITY.md` §3–5; `docs/adr/ADR-0001-wp00-sdk-generator-and-package-locks.md`; `docs/adr/ADR-0005-wp09-collectible-alc-plugin-runtime-and-schema-v5.md`

## Context

WP09 Part B completes the external control plane so third-party systems and non-.NET clients (such as Python, Go, or curl) can register/control Spider packages, invoke `[SpiderOperation]` synchronously with bounded wait or asynchronously (`202 Accepted` + `GET /v1/invocations/{id}`), submit dynamic batch Runs, pause/resume/cancel Runs with optimistic `CommandRevision` fencing, inspect Task attempts and replay failed Tasks without mutating attempt history, subscribe to SSE `Last-Event-ID` streams, manage Resource Policies / Plans / Subscriptions, and scrape low-cardinality Prometheus metrics — all without installing Platform or bypassing the Runtime via internal database tables.

Three architectural decisions require ADR documentation:
1. Adding `IOpenControlPorts.cs` (`IOpenControlStore`, `IdempotencyConflictException`, `InvocationRecord`, `ControlOperationRecord`, `RunEventRecord`) and advancing PostgreSQL 16 and SQLite WAL schemas from V5 to V6.
2. Generating gRPC server/client stubs in `Maguire.Hosting` (and `Maguire.Tests.Integration`) using the already-pinned `Google.Protobuf` (`3.37.0`) and `Grpc.Tools` (`2.86.0`) packages in `Directory.Packages.props`.
3. Exposing Prometheus `/metrics` (`text/plain; version=0.0.4`) using a pure BCL `System.Diagnostics.Metrics.MeterListener` subscribed to `Maguire.Runtime` instead of adding third-party `Prometheus.AspNetCore` (preserving `ADR-0001`).

## Decision

### 1. `IOpenControlPorts.cs` & Schema V6 (`runtime.invocation`, `runtime.control_operation`, `runtime.run_event`)

- **`src/Maguire.Abstractions/Ports/IOpenControlPorts.cs`**:
  - Defines `IOpenControlStore`, `IdempotencyConflictException`, `InvocationRecord`, `ControlOperationRecord`, `ControlOperationStatus`, `RunEventRecord`, `WorkerNodeRecord`, and `PagedQueryResult<T>`.
  - Enforces strict `(tenant_id, idempotency_key)` + `request_body_sha256` verification: identical key and payload hash replays the existing resource idempotently; identical key with differing payload hash throws `IdempotencyConflictException` (mapped to RFC 9457 `409 Conflict` `ProblemDetails`).
- **Schema V6 (`PostgresDatabaseMigrator` & `SqliteDatabaseMigrator`, `CurrentSchemaVersion = 6`)**:
  - `runtime.invocation` / `runtime_invocation`: links `(invocation_id, tenant_id, solution_id, spider_id, operation_id, run_id, root_task_id, business_key, idempotency_key, request_body_sha256, created_at)` with unique `(tenant_id, idempotency_key)`.
  - `runtime.control_operation` / `runtime_control_operation`: durable status tracking for `GET /v1/operations/{id}` and idempotent control mutations (`activate`, `drain`, `unload`, `pause`, `resume`, `cancel`, `worker.drain`).
  - `runtime.run_event` / `runtime_run_event`: monotonic `event_seq` (`BIGSERIAL` / `INTEGER PRIMARY KEY AUTOINCREMENT`) per-Run event log backing `GET /v1/runs/{id}/events` SSE initial snapshot + `Last-Event-ID` cursor resume (`R14`).
  - `ReplayFailedTaskAsync`: resets `Dead` or `Cancelled` task state back to `Ready` (advancing `max_attempts` when exhausted, preserving immutable `runtime.attempt` history, and reopening `CompletedWithErrors`/`Failed` Runs back to `Running` when needed) while recording an audited `task.replayed` event.

### 2. Protobuf / gRPC Packaging & 30-Project Invariant

- `src/Maguire.Hosting/Maguire.Hosting.csproj` adds `<PackageReference Include="Google.Protobuf" />` and `<PackageReference Include="Grpc.Tools" PrivateAssets="All" />` (already pinned in `Directory.Packages.props`) for `Protos/maguire_cluster.proto` (`GrpcServices="Server"`).
- `tests/Maguire.Tests.Integration/Maguire.Tests.Integration.csproj` adds `Grpc.Net.Client`, `Google.Protobuf`, and `Grpc.Tools` (`GrpcServices="Client"`) to test the live Kestrel gRPC `MaguireClusterControl` endpoint over HTTP/2.
- `Maguire.Sdk` adds `Client/RemoteMaguireClient.cs` using pure BCL `HttpClient` + `System.Text.Json` (zero external NuGet dependencies added to `Maguire.Sdk` or `Maguire.Abstractions`).
- Zero `.csproj` files are added (strictly 30 projects) and zero `ProjectReference` edges are changed on the 22 production projects.

### 3. Low-Cardinality Prometheus `/metrics` via BCL `MeterListener`

- `MaguirePrometheusMetricsCollector` subscribes a BCL `System.Diagnostics.Metrics.MeterListener` to `RuntimeTelemetry.InstrumentationName` (`Maguire.Runtime`) and renders Prometheus `text/plain; version=0.0.4` output at `GET /metrics`.
- Only low-cardinality tags (`stage`, `outcome`, `wait_reason`) are exported; `tenant_id`, `run_id`, `task_id`, and URLs are explicitly forbidden from Prometheus metric labels per `11-OBSERVABILITY.md` §3.

## Consequences

- External applications and third-party languages can install, inspect, invoke, batch-submit, pause/resume/cancel, replay, and stream SSE events over HTTP/REST and gRPC without any Platform dependency or direct DB access.
- `Maguire.Host` supports both server role modes (`--role all|api|coordinator|worker`, `--storage sqlite|postgres`) and machine-readable JSON CLI subcommands (`new spider`, `pack`, `install`, `list`, `activate`, `drain`, `unload`, `test`, `dev`, `run`, `status`, `pause`, `resume`, `cancel`, `worker drain`, `migrate`, `doctor`).
