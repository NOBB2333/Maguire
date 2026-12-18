# ADR-0001: WP00 SDK Pinning, Roslyn Generator Alignment, and Package Locks

- **Status**: Accepted
- **Date**: 2026-12-17
- **Work Package**: WP00
- **References**: `TECHNICAL-SPEC.md` §2.5, §3, §16, §17; `docs/design/11-OBSERVABILITY.md`

## Context

WP00 establishes the deterministic build toolchain, 30-project solution layout (`Maguire.Framework.slnx`), and centrally pinned NuGet package lockfiles (`Directory.Packages.props` + `packages.lock.json`) for Maguire.Framework. Five concrete toolchain findings were observed and resolved during WP00 verification on `osx-arm64` with `.NET SDK 11.0.100` (commit `297acf930f`, MSBuild `18.12.2`):

1. **.NET 11 / C# 15 SDK & `Microsoft.Testing.Platform` Runner (`global.json`)**:
   `TECHNICAL-SPEC.md` §2.5 requires all 30 framework projects to target `net11.0` and C# `15.0` exclusively (`global.json` pinned to `11.0.100`, `rollForward: latestPatch`, `allowPrerelease: false`).
   `xunit.v3` `4.0.4` uses `Microsoft.Testing.Platform` (`MTP` `2.5.3`), and `.NET 11` SDK rejects VSTest invocation on MTP test executables unless `global.json` opts into `"test": { "runner": "Microsoft.Testing.Platform" }`.

2. **`Maguire.Generators` TargetFramework, `RS1041`, and Roslyn Compiler Version (`5.12.0` vs `5.13.0`)**:
   `Maguire.Generators` is a Roslyn incremental source generator (`IsRoslynComponent=true`, `EnforceExtendedAnalyzerRules=true`).
   - Roslyn analyzer rules (`RS1041`) normally warn when an analyzer targets `net11.0` rather than `netstandard2.0`. Per `TECHNICAL-SPEC.md` §2.5 (*"Generators 也只服务当前 .NET 11 编译器，不做历史兼容"*), `Maguire.Generators` targets `net11.0` and applies a scoped `<NoWarn>$(NoWarn);RS1041</NoWarn>` inside `src/Maguire.Generators/Maguire.Generators.csproj`.
   - Testing `Microsoft.CodeAnalysis.CSharp` `5.13.0` produced `CS9057`: `.NET SDK 11.0.100` bundles Roslyn compiler `5.12.0.0`, which cannot load an analyzer built against `5.13.0.0`. Both `Microsoft.CodeAnalysis.CSharp` and `Microsoft.CodeAnalysis.Analyzers` are therefore locked to **`5.12.0`** (MIT, stable), matching the SDK's `5.12.0.0` compiler.

3. **.NET 11 SDK NuGet Package Pruning (`NU1510`) and `Microsoft.AspNetCore.App` Boundary**:
   - In `.NET 11.0.100`, `Microsoft.NETCore.App` includes `System.IO.Pipelines`, `Microsoft.Extensions.DependencyInjection.Abstractions`, `Microsoft.Extensions.Logging.Abstractions`, and `Microsoft.Extensions.Options` in the targeting pack; `Microsoft.AspNetCore.App` additionally includes `Microsoft.Extensions.Hosting` and `Microsoft.Extensions.DependencyInjection`. Explicit `<PackageReference>` items on those assemblies trigger `NU1510` (treated as error under `TreatWarningsAsErrors=true`) and were removed from `src/*` project files while keeping their `PackageVersion` locks in `Directory.Packages.props`.
   - Because `Maguire.Hosting` declares `<FrameworkReference Include="Microsoft.AspNetCore.App" />` and references `Microsoft.AspNetCore.OpenApi` `11.0.1`, downstream executable/test projects that directly reference `Maguire.Hosting` (`Maguire.Host`, `Maguire.Samples`, `Maguire.Benchmarks.EndToEnd`, `Maguire.Tests.Unit`, `Maguire.Tests.Integration`, `Maguire.Tests.Fault`) also declare `<FrameworkReference Include="Microsoft.AspNetCore.App" />` so runtime framework selection and NuGet pruning remain consistent across the solution.

4. **Exclusion of `OpenTelemetry.Exporter.Prometheus.AspNetCore`**:
   `Directory.Packages.props` enforces zero pre-release (`-beta`, `-rc`, `-preview`) and zero floating (`*`) versions. Direct query of `https://api.nuget.org/v3-flatcontainer/opentelemetry.exporter.prometheus.aspnetcore/index.json` confirmed `0` stable releases exist (latest published versions are `1.19.1-beta.1` through `1.22.0-beta.1`). Therefore, `OpenTelemetry.Exporter.Prometheus.AspNetCore` is **excluded** from `Directory.Packages.props`.

## Decision

1. Pin `global.json` to SDK `11.0.100` (`rollForward: latestPatch`, `allowPrerelease: false`) with `"test": { "runner": "Microsoft.Testing.Platform" }`, and enforce `<TargetFramework>net11.0</TargetFramework>`, `<LangVersion>15.0</LangVersion>`, `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>`, and `<RestorePackagesWithLockFile>true</RestorePackagesWithLockFile>` globally in `Directory.Build.props`.
2. Keep `Maguire.Generators` on `net11.0` with scoped `<NoWarn>$(NoWarn);RS1041</NoWarn>` and lock `Microsoft.CodeAnalysis.CSharp` + `Microsoft.CodeAnalysis.Analyzers` to `5.12.0` to match the `.NET 11.0.100` Roslyn `5.12.0.0` compiler; verified via `MaguireSdkInfo.GeneratorName` emitted by `MaguireRegistrationGenerator` during `Maguire.Sdk` compilation.
3. Rely on `net11.0` / `Microsoft.AspNetCore.App` framework pruning instead of redundant `<PackageReference>`s that trigger `NU1510`, and align `Maguire.Hosting` consumers with `<FrameworkReference Include="Microsoft.AspNetCore.App" />`.
4. Exclude `OpenTelemetry.Exporter.Prometheus.AspNetCore`; use stable `OpenTelemetry` / `OpenTelemetry.Exporter.OpenTelemetryProtocol` `1.22.0` for OTLP telemetry export and BCL `System.Diagnostics.Metrics.MeterListener` for Prometheus text exposition in `Maguire.Hosting` (WP09).

## Consequences

- Zero pre-release or floating package versions exist anywhere in `Directory.Packages.props`.
- All 30 projects in `Maguire.Framework.slnx` restore cleanly under `dotnet restore --locked-mode`, compile with 0 warnings / 0 errors in Release mode, report 0 known vulnerabilities (`dotnet list package --vulnerable --include-transitive`), and run all `xunit.v3` + `FsCheck` test suites cleanly under `dotnet test`.
- Future SDK patch/minor updates that bump the bundled Roslyn compiler will require a follow-up ADR before advancing `Microsoft.CodeAnalysis.CSharp`.
