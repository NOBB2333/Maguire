# ADR-0002: WP03 Distributed Quota Grant Authority, Trigger Store, and Schema V2

- **Status**: Accepted
- **Date**: 2026-12-17
- **Work Package**: WP03
- **References**: `TECHNICAL-SPEC.md` §8, §12.3.4, §13.2, §15.6.1, §16; `docs/design/08-CONCURRENCY-OPTIONS.md`; `docs/evidence/TECH-STACK-AUDIT.md` (A01, A05, A08, A09)

## Context

WP03 introduces cluster-wide multi-scope quota governance (`IQuotaGrantAuthority`, `ClusterResourceGovernor`), hierarchical cost-normalized DRR scheduling (`HierarchicalDrrScheduler<TItem>`), an allocation-free 4-level hierarchical timing wheel (`HierarchicalTimingWheel`), and a DST-aware atomic Cron/interval trigger engine (`CronTriggerEngine`, `ITriggerStore`).

In particular, `A01`, `A05`, `A08`, and `A09` impose strict distributed safety invariants:
1. All applicable hierarchical (`Global`, `Tenant`, `Solution`, `Spider`, `Run`) and cross-cutting (`Source`, `Domain`, `Ip`, `Worker`) scopes must be checked and deducted atomically in a single authoritative database transaction with deterministic `(scope_kind, scope_id)` row lock ordering.
2. Concurrency permit TTL expiration does **not** prove an in-flight HTTP request has terminated. Expired grants with unreturned credits must transition to `QuotaGrantState.FrozenInFlight` (continuing to occupy capacity) until `ConfirmWorkerStoppedAsync` fences the worker incarnation and reclaims the frozen credits.
3. Rate tokens are non-refundable on failure/cancellation and policy rate updates must clamp rather than reset token buckets so no artificial burst is created.
4. Trigger occurrences must commit `(plan_id, scheduled_fire_utc)` uniqueness, `runtime.run` creation (or overlap skip/cancel), and `runtime.plan.next_fire_at` advancement in a single atomic transaction.

## Decision

1. **Public Ports (`src/Maguire.Abstractions/Ports`)**:
   - Add `IQuotaGrantAuthority`, `IQuotaPolicyChangeNotifier`, `MaguireConcurrencyOptions`, `QuotaGrantState`, `QuotaGrantRequest`, `QuotaGrantReceipt`, `QuotaScopeOccupancy`, `QuotaAdmissionException`, and `IResourcePermitMetadata`.
   - Extend `HttpAdmissionRequest` with an optional defaulted `TargetIp` parameter (backwards-compatible).
   - Extend `ITriggerEngine.cs` with `MisfirePolicy`, `OverlapPolicy`, enhanced `TriggerPlanSpec` (backwards-compatible optional parameters), `TriggerPlanStateRecord`, `TriggerFireRequest`, `TriggeredOccurrenceRecord`, and `ITriggerStore`.
2. **Authoritative Persistence Schema V2 (`PostgresDatabaseMigrator` & `SqliteDatabaseMigrator`)**:
   - Increment `CurrentSchemaVersion` from `1` to `2`.
   - Add `cluster.resource_policy`, `cluster.rate_bucket`, `cluster.fenced_worker`, `runtime.plan`, `runtime.plan_occurrence` (and SQLite WAL equivalents `cluster_resource_policy`, `cluster_rate_bucket`, `cluster_fenced_worker`, `runtime_plan`, `runtime_plan_occurrence`), and idempotently extend `cluster.quota_grant` / `cluster_quota_grant` with `returned_unused`, `completed`, and `scope_keys_json`.
3. **Dependencies**:
   - Keep `Maguire.Abstractions` at 0 external packages / 0 project references.
   - `Maguire.Scheduling` references only `Maguire.Abstractions` plus `Cronos` and `System.Threading.RateLimiting` (already locked in `Directory.Packages.props`).

## Consequences

- Existing WP01/WP02/WP04 contracts remain backwards-compatible.
- `PostgresQuotaGrantAuthority` and `PostgresTriggerStore` provide multi-worker and multi-coordinator strong consistency against PostgreSQL 16 without central response proxying or Quartz/Hangfire dependencies.
