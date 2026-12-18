# ADR-0005: WP09 Part A — Collectible AssemblyLoadContext Plugin Runtime, Packaging Security Gates, and Schema V5

- **Status**: Accepted
- **Date**: 2026-12-17
- **Work Packages**: WP09 (Part A: D05, D06, R07, D07 local/watch, D11 full gate)
- **References**: `TECHNICAL-SPEC.md` §2.2, §6.1, §12.3.5, §13.1–13.3, §16; `docs/design/05-SPIDER-PACKAGE.md`; `docs/design/06-PLUGIN-RUNTIME.md`; `docs/design/07-DEVELOPMENT.md`; `docs/design/11-OBSERVABILITY.md`

## Context

WP09 Part A delivers dynamic compiled Spider package distribution (`.spider` ZIP archives and directory packages), isolated in-process assembly loading and cooperative unloading, multi-version coexistence with graceful drain (`R07`) and freeze/resume, local F5 / incremental watch-reload development sessions (`D07`), and full 4-Worker cluster/ALC observability (`D11`).

Two architectural decisions require explicit ADR documentation per `AGENTS.md` and `06-PLUGIN-RUNTIME.md` §1:
1. Selecting a single production plugin loader after evaluating native BCL collectible `AssemblyLoadContext` + `AssemblyDependencyResolver`, `DotNetCore.Natasha.Domain`, and `McMaster.NETCore.Plugins`.
2. Introducing Schema V5 (`runtime.plugin_version` / `runtime_plugin_version`) and the `IPluginRegistryStore` persistence port in `Maguire.Abstractions` without modifying any of the 22 production project `ProjectReference` edges.

## Decision

### 1. Single Production Plugin Loader: Native BCL Collectible `AssemblyLoadContext` + `AssemblyDependencyResolver`

Per `06-PLUGIN-RUNTIME.md` §1, we evaluated three candidates:

| Candidate | Isolation & Unloadability | Dependency Footprint | Decision & Rationale |
|---|---|---|---|
| **Native `.NET 11 AssemblyLoadContext(isCollectible: true)` + `AssemblyDependencyResolver`** | Native CLR collectible ALC isolation, private NuGet & native RID resolution from `.deps.json`, `.pdb` symbol loading, cooperative `Unload()` with `WeakReference` leak detection. | Zero third-party runtime packages (pure BCL). | **SELECTED** as the single production loader (`CollectibleSpiderLoadContext` + `CollectibleAlcPluginLoader`). |
| `DotNetCore.Natasha.Domain` | Provides domain wrappers and Roslyn dynamic source compilation. | Pulls Roslyn / Natasha runtime dependencies into `Maguire.Hosting`; unnecessary compilation surface in production. | **REJECTED** for production. `05-SPIDER-PACKAGE.md` §1 forbids executing arbitrary uploaded source code in production; Roslyn compilation is strictly confined to developer tooling (`dotnet build` / test compilation). |
| `McMaster.NETCore.Plugins` | Thin wrapper around `AssemblyLoadContext` and `AssemblyDependencyResolver`. | External third-party wrapper maintenance and version lag against .NET 11. | **REJECTED** for production. Adds wrapper overhead without providing Maguire's required `ISpiderPackageRegistration` static verification, per-version execution leases, or `WeakReference` unload diagnostics. |

Sharing & isolation rules enforced by `CollectibleSpiderLoadContext`:
- **Explicitly shared via `AssemblyLoadContext.Default`**: `Maguire.Abstractions`, `Maguire.Sdk`, and BCL/ASP.NET Core shared framework assemblies (when not overridden by a plugin-private dependency).
- **Strictly isolated per collectible ALC**: Plugin entry assembly and all plugin-private NuGet/library and native RID dependencies resolved via `AssemblyDependencyResolver`, enabling 100+ plugins with conflicting private dependency versions (e.g., `PrivateLib 1.0.0.0` vs `2.0.0.0`) to execute concurrently in the same process.
- **Zero-pinning JSON serialization (`SpiderJsonDefaults.ForType<T>()`)**: Plugin-defined DTO types loaded in collectible ALCs use a per-ALC `JsonSerializerOptions` keyed in a `ConditionalWeakTable<AssemblyLoadContext, JsonSerializerOptions>` rather than the static host `SpiderJsonDefaults.Options`, preventing `System.Text.Json` metadata caches from pinning unloaded ALCs.
- **Honest leak detection**: `UnloadAsync` clears host registration references, drains execution leases, invokes `alc.Unload()`, and runs a bounded GC verification check against `WeakReference<AssemblyLoadContext>`. If reclaimed, state transitions to `Unloaded`; if retained by a host reference, state transitions honestly to `UnloadFailed` (never faked as `Unloaded`).

### 2. Authoritative Plugin Registry Persistence: Schema V5 & `IPluginRegistryStore`

1. **New Port (`src/Maguire.Abstractions/Ports/IPluginRegistryStore.cs`)**:
   - Defines `IPluginRegistryStore`, `PluginVersionRegistration`, `PluginVersionRecord`, `PluginActivationMode`, `PluginDuplicateVersionException`, and `PluginVersionConflictException`.
   - Preserves 100% backwards compatibility on existing `IPluginLoader` and `IPluginRegistry` ports in `IPluginContracts.cs`, and adds optional defaulted `RunId`/`RunGeneration` metadata on `TaskClaimRequest` and `LeasedTask` in `IFrontierStore.cs`.
2. **Schema V5 (`PostgresDatabaseMigrator` & `SqliteDatabaseMigrator`)**:
   - Increments `CurrentSchemaVersion` from `4` to `5`.
   - Adds `runtime.plugin_version` (PostgreSQL) and `runtime_plugin_version` (SQLite WAL) with columns:
     `package_id`, `version`, `content_hash`, `sdk_version`, `entry_assembly`, `entry_type`, `manifest_json`, `spider_ids_json`, `artifact_path`, `lifecycle_state`, `is_default_active`, `is_dev_session`, `dev_session_id`, `expires_at`, `failure_reason`, `revision`, `updated_at`.
   - Enforces `(package_id, version)` immutability for production versions via a partial unique index (`WHERE is_dev_session = FALSE`), making identical `(package_id, version, content_hash)` registrations idempotent and rejecting differing `content_hash` values with `PluginDuplicateVersionException`.
   - Isolates `dev.<session>.<sequence>` versions (`is_dev_session = TRUE`, `is_default_active = FALSE` always) so development sessions never overwrite or pollute production routing.
   - Updates `PostgresFrontierStore.ClaimAsync` and `SqliteFrontierStore.ClaimAsync` with a `LEFT JOIN` on `runtime.plugin_version` / `runtime_plugin_version`: `Active` (`5`) and `Draining` (`7`) versions continue claiming tasks (preserving `R07` in-flight Run drain and `A -> B -> C` child derivations), while `Frozen` (`6`) and unloading/unloaded versions stop new claims immediately while retaining pending L2 tasks and on-disk packages for future resume.

### 3. Dependency Matrix & Solution Invariant Compliance

- **Strict 30-csproj invariant**: All plugin packaging, loading, registry, discovery, and dev-session code lives under `src/Maguire.Hosting/Plugins/{Packaging,Loading,Registry,Lifecycle,Discovery,Development}`. Zero new `.csproj` files are added to the repository.
- **Zero new NuGet packages**: Uses BCL `System.IO.Compression`, `System.Runtime.Loader`, `System.Reflection.Metadata`, and `System.Text.Json`.
- **Unchanged `ProjectReference` edges**: `Maguire.Hosting` depends only on `Maguire.Abstractions` + sibling `src/*` engines, never on `Maguire.Persistence.PostgreSql` or `Maguire.Persistence.Sqlite`; persistence wiring uses `IPluginRegistryStore`.

## Consequences

- Production Runs pin `(package_id, version, content_hash)` in `runtime.run` and continue executing and spawning child tasks on `v_old` during `Draining` while new Runs route to `v_new`.
- Plugin artifact validation, atomic content-addressed staging, and `ISpiderPackageRegistration` verification eliminate mutable `bin/` execution, zip-slip/zip-bomb hazards, and loose-DLL discovery.
- Local F5 (`SpiderDevHost`) and incremental watch reload (`IncrementalWatchReloader`) provide isolated `dev.<session>.<sequence>` execution and preserve the previous working dev version on compilation errors.
