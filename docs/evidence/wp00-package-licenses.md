# WP00 Package Versions, Licenses & Compatibility Inventory

All direct dependencies are centrally pinned in `Directory.Packages.props` with **zero floating (`*`)** and **zero pre-release (`-`)** versions, restored exclusively from `https://api.nuget.org/v3/index.json` (`NuGet.config`), and locked per project via `packages.lock.json`.

- **Excluded per ADR-0001**: `OpenTelemetry.Exporter.Prometheus.AspNetCore` (no stable release on nuget.org; latest `1.22.0-beta.1`).
- **Roslyn Alignment per ADR-0001**: `Microsoft.CodeAnalysis.CSharp` and `Microsoft.CodeAnalysis.Analyzers` pinned to `5.12.0` to match the `.NET 11.0.100` SDK compiler (`5.12.0.0`, avoiding `CS9057`).
- **Verification Date**: 2026-12-17
- **SDK / TFM**: `.NET 11.0.100` (`net11.0`), C# `15.0`
- **Vulnerability Scan**: Executed `dotnet list Maguire.Framework.slnx package --vulnerable --include-transitive` against `https://api.nuget.org/v3/index.json` across all 30 projects -> **0 vulnerable packages** (all 30 projects reported *"has no vulnerable packages given the current sources"*).

## Locked Direct Packages (49 Packages)

| # | Package | Version | SPDX License | Verified NuGet TFMs | Vulnerability Check | Purpose & Owning Projects |
|---:|---|---|---|---|---|---|
| 1 | `Microsoft.Extensions.Hosting` | `11.0.1` | `MIT` | `net11.0`, `net10.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Generic Host (`Microsoft.AspNetCore.App` framework-pruned in `Hosting`; centrally pinned) |
| 2 | `Microsoft.Extensions.DependencyInjection` | `11.0.1` | `MIT` | `net11.0`, `net10.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | DI container (`Microsoft.AspNetCore.App` pruned in `Hosting`; central transitive lock) |
| 3 | `Microsoft.Extensions.DependencyInjection.Abstractions` | `11.0.1` | `MIT` | `net11.0`, `net10.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | DI abstractions (provided by `net11.0` targeting pack; centrally pinned) |
| 4 | `Microsoft.Extensions.Logging.Abstractions` | `11.0.1` | `MIT` | `net11.0`, `net10.0`, `netstandard2.0` | 0 (`dotnet list` verified) | `ILogger` / `LoggerMessage` contracts (provided by `net11.0` targeting pack; centrally pinned) |
| 5 | `Microsoft.Extensions.Options` | `11.0.1` | `MIT` | `net11.0`, `net10.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Options contracts (provided by `net11.0` targeting pack; centrally pinned) |
| 6 | `Microsoft.Extensions.Http` | `11.0.1` | `MIT` | `net11.0`, `net10.0`, `netstandard2.0` | 0 (`dotnet list` verified) | `IHttpClientFactory` / `SocketsHttpHandler` integration (`Maguire.Transport.Http`) |
| 7 | `System.Threading.RateLimiting` | `11.0.1` | `MIT` | `net11.0`, `net10.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Local concurrency & token-bucket rate limiters (`Maguire.Runtime`, `Maguire.Scheduling`) |
| 8 | `System.IO.Hashing` | `11.0.1` | `MIT` | `net11.0`, `net10.0`, `netstandard2.0` | 0 (`dotnet list` verified) | `XxHash3` / `XxHash128` routing, segment & CAS hashing (`Maguire.Runtime`, `Maguire.Frontier`, `Maguire.Assets`) |
| 9 | `System.IO.Pipelines` | `11.0.1` | `MIT` | `net11.0`, `net10.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Streaming I/O pipelines (provided by `net11.0` targeting pack; centrally pinned) |
| 10 | `Microsoft.CodeAnalysis.CSharp` | `5.12.0` | `MIT` | `net10.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Roslyn C# incremental source generator (`Maguire.Generators`) |
| 11 | `Microsoft.CodeAnalysis.Analyzers` | `5.12.0` | `MIT` | Analyzer package | 0 (`dotnet list` verified) | Roslyn analyzer authoring rules (`Maguire.Generators`) |
| 12 | `Serilog` | `4.4.2` | `Apache-2.0` | `net10.0`, `net9.0`, `net8.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Designated structured logging core (`Maguire.Hosting`) |
| 13 | `Serilog.Extensions.Hosting` | `11.0.1` | `Apache-2.0` | `net11.0`, `net10.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Host lifecycle Serilog integration (`Maguire.Hosting`) |
| 14 | `Serilog.Extensions.Logging` | `11.0.1` | `Apache-2.0` | `net11.0`, `net10.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | `ILoggerFactory` provider bridge (`Maguire.Hosting`) |
| 15 | `Serilog.Sinks.Console` | `6.1.2` | `Apache-2.0` | `net10.0`, `net9.0`, `net8.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Structured console sink (`Maguire.Hosting`) |
| 16 | `Serilog.Sinks.File` | `8.0.0` | `Apache-2.0` | `net10.0`, `net9.0`, `net8.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Rolling file sink (`Maguire.Hosting`) |
| 17 | `Serilog.Sinks.Async` | `2.2.0` | `Apache-2.0` | `net10.0`, `net9.0`, `net8.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Bounded async logging sink wrapper per D11 (`Maguire.Hosting`) |
| 18 | `OpenTelemetry` | `1.22.0` | `Apache-2.0` | `net11.0`, `net10.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Tracing & metrics SDK (`Maguire.Hosting`) |
| 19 | `OpenTelemetry.Extensions.Hosting` | `1.22.0` | `Apache-2.0` | `net11.0`, `net10.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Host lifecycle OTel registration (`Maguire.Hosting`) |
| 20 | `OpenTelemetry.Instrumentation.AspNetCore` | `1.21.0` | `Apache-2.0` | `net11.0`, `net10.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Host REST/gRPC server telemetry (`Maguire.Hosting`) |
| 21 | `OpenTelemetry.Instrumentation.Http` | `1.21.0` | `Apache-2.0` | `net11.0`, `net10.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Outbound HTTP client instrumentation (`Maguire.Hosting`) |
| 22 | `OpenTelemetry.Exporter.OpenTelemetryProtocol` | `1.22.0` | `Apache-2.0` | `net11.0`, `net10.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | OTLP trace/metrics/log exporter (`Maguire.Hosting`) |
| 23 | `AngleSharp` | `1.11.1` | `MIT` | `net10.0`, `net8.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Standard HTML5 DOM & CSS selector parser (`Maguire.Parsing`) |
| 24 | `CsvHelper` | `34.1.0` | `MS-PL OR Apache-2.0` | `net10.0`, `net8.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Streaming CSV parser (`Maguire.Parsing`) |
| 25 | `Cronos` | `0.13.0` | `MIT` | `net6.0`, `netstandard1.0/2.0` | 0 (`dotnet list` verified) | Cron expression next-occurrence calculation (`Maguire.Scheduling`) |
| 26 | `Npgsql` | `11.0.0` | `PostgreSQL` | `net10.0` | 0 (`dotnet list` verified) | PostgreSQL authoritative store & COPY driver (`Maguire.Persistence.PostgreSql`) |
| 27 | `Microsoft.Data.Sqlite` | `11.0.1` | `MIT` | `net10.0` | 0 (`dotnet list` verified) | SQLite WAL single-node store (`Maguire.Persistence.Sqlite`) |
| 28 | `AWSSDK.S3` | `4.1.100` | `Apache-2.0` | `netstandard2.0` / `net8.0` | 0 (`dotnet list` verified) | S3-compatible object storage client (`Maguire.Storage.S3`) |
| 29 | `StackExchange.Redis` | `3.5.15` | `MIT` | `net10.0`, `net8.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Redis/Garnet cache & atomic coordination (`Maguire.Coordination.Redis`) |
| 30 | `RabbitMQ.Client` | `7.3.1` | `Apache-2.0 OR MPL-2.0` | `net8.0`, `netstandard2.0` | 0 (`dotnet list` verified) | RabbitMQ wakeup & reliable delivery (`Maguire.Messaging.RabbitMq`) |
| 31 | `Confluent.Kafka` | `2.16.0` | `Apache-2.0` | `net10.0`, `net8.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Kafka event stream & replay (`Maguire.Messaging.Kafka`) |
| 32 | `Downloader` | `7.1.0` | `MIT` | `net11.0`, `net10.0`, `net9.0`, `net8.0` | 0 (`dotnet list` verified) | Multipart asset download adapter (`Maguire.Transport.Downloader`) |
| 33 | `Microsoft.Playwright` | `1.66.0` | `MIT` | `netstandard2.0` | 0 (`dotnet list` verified) | Isolated browser transport adapter (`Maguire.Transport.Playwright`) |
| 34 | `Microsoft.AspNetCore.OpenApi` | `11.0.1` | `MIT` | `net11.0` | 0 (`dotnet list` verified) | OpenAPI spec generation for Host REST API (`Maguire.Hosting`) |
| 35 | `Grpc.AspNetCore` | `2.85.0` | `Apache-2.0` | `net10.0`, `net9.0`, `net8.0` | 0 (`dotnet list` verified) | Host & cluster gRPC server (`Maguire.Hosting`) |
| 36 | `Grpc.Net.Client` | `2.85.0` | `Apache-2.0` | `net10.0`, `net9.0`, `net8.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Cluster worker/coordinator gRPC client (`Maguire.Cluster`) |
| 37 | `Google.Protobuf` | `3.37.0` | `BSD-3-Clause` | `net8.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Protobuf serialization for gRPC (`Maguire.Cluster`) |
| 38 | `Grpc.Tools` | `2.86.0` | `Apache-2.0` | `netstandard2.0` | 0 (`dotnet list` verified) | Build-time `.proto` compiler (`Maguire.Cluster`) |
| 39 | `Microsoft.NET.Test.Sdk` | `18.13.0` | `MIT` | `net8.0` | 0 (`dotnet list` verified) | Test host integration (`Maguire.Tests.*`) |
| 40 | `xunit.v3` | `4.0.4` | `Apache-2.0` | `net8.0` | 0 (`dotnet list` verified) | Unit, contract, integration & fault test framework (`Maguire.Tests.*`) |
| 41 | `xunit.runner.visualstudio` | `4.0.2` | `Apache-2.0` | `net8.0` | 0 (`dotnet list` verified) | Test adapter for IDE discovery (`Maguire.Tests.*`) |
| 42 | `FsCheck` | `3.6.0` | `BSD-3-Clause` | `net8.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Property-based testing engine (`Maguire.Tests.*`) |
| 43 | `FsCheck.Xunit.v3` | `3.6.0` | `BSD-3-Clause` | `netstandard2.0` | 0 (`dotnet list` verified) | FsCheck integration for xUnit v3 (`Maguire.Tests.*`) |
| 44 | `Testcontainers` | `4.17.0` | `MIT` | `net10.0`, `net9.0`, `net8.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Real container test orchestration (`Integration`, `Fault`) |
| 45 | `Testcontainers.PostgreSql` | `4.17.0` | `MIT` | `net10.0`, `net9.0`, `net8.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Ephemeral PostgreSQL container (`Integration`, `Fault`) |
| 46 | `Testcontainers.Redis` | `4.17.0` | `MIT` | `net10.0`, `net9.0`, `net8.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Ephemeral Redis container (`Integration`, `Fault`) |
| 47 | `Testcontainers.RabbitMq` | `4.17.0` | `MIT` | `net10.0`, `net9.0`, `net8.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Ephemeral RabbitMQ container (`Integration`, `Fault`) |
| 48 | `Testcontainers.Kafka` | `4.17.0` | `MIT` | `net10.0`, `net9.0`, `net8.0`, `netstandard2.0/2.1` | 0 (`dotnet list` verified) | Ephemeral Kafka container (`Integration`, `Fault`) |
| 49 | `BenchmarkDotNet` | `0.15.8` | `MIT` | `net8.0`, `net6.0`, `netstandard2.0` | 0 (`dotnet list` verified) | Micro & E2E benchmark harness (`Benchmarks.Micro`, `Benchmarks.EndToEnd`) |
