# syntax=docker/dockerfile:1.7
# Multi-stage production image for Maguire.Host and optional synthetic WorkloadServer (.NET 11.0 / Linux, non-root, explicit pinned tags)

FROM mcr.microsoft.com/dotnet/sdk:11.0.101 AS build
WORKDIR /src

# Copy build governance, code style, solution, and lockfiles first to maximize layer caching with --locked-mode.
COPY .editorconfig global.json Directory.Build.props Directory.Build.targets Directory.Packages.props NuGet.config Maguire.Framework.slnx ./
COPY src/Maguire.Abstractions/Maguire.Abstractions.csproj src/Maguire.Abstractions/packages.lock.json src/Maguire.Abstractions/
COPY src/Maguire.Assets/Maguire.Assets.csproj src/Maguire.Assets/packages.lock.json src/Maguire.Assets/
COPY src/Maguire.Cluster/Maguire.Cluster.csproj src/Maguire.Cluster/packages.lock.json src/Maguire.Cluster/
COPY src/Maguire.Delivery/Maguire.Delivery.csproj src/Maguire.Delivery/packages.lock.json src/Maguire.Delivery/
COPY src/Maguire.Frontier/Maguire.Frontier.csproj src/Maguire.Frontier/packages.lock.json src/Maguire.Frontier/
COPY src/Maguire.Generators/Maguire.Generators.csproj src/Maguire.Generators/packages.lock.json src/Maguire.Generators/
COPY src/Maguire.Hosting/Maguire.Hosting.csproj src/Maguire.Hosting/packages.lock.json src/Maguire.Hosting/
COPY src/Maguire.Parsing/Maguire.Parsing.csproj src/Maguire.Parsing/packages.lock.json src/Maguire.Parsing/
COPY src/Maguire.Runtime/Maguire.Runtime.csproj src/Maguire.Runtime/packages.lock.json src/Maguire.Runtime/
COPY src/Maguire.Scheduling/Maguire.Scheduling.csproj src/Maguire.Scheduling/packages.lock.json src/Maguire.Scheduling/
COPY src/Maguire.Sdk/Maguire.Sdk.csproj src/Maguire.Sdk/packages.lock.json src/Maguire.Sdk/
COPY src/Maguire.Transport.Http/Maguire.Transport.Http.csproj src/Maguire.Transport.Http/packages.lock.json src/Maguire.Transport.Http/
COPY adapters/Maguire.Coordination.Redis/Maguire.Coordination.Redis.csproj adapters/Maguire.Coordination.Redis/packages.lock.json adapters/Maguire.Coordination.Redis/
COPY adapters/Maguire.JsSandbox.Node/Maguire.JsSandbox.Node.csproj adapters/Maguire.JsSandbox.Node/packages.lock.json adapters/Maguire.JsSandbox.Node/
COPY adapters/Maguire.Messaging.Kafka/Maguire.Messaging.Kafka.csproj adapters/Maguire.Messaging.Kafka/packages.lock.json adapters/Maguire.Messaging.Kafka/
COPY adapters/Maguire.Messaging.RabbitMq/Maguire.Messaging.RabbitMq.csproj adapters/Maguire.Messaging.RabbitMq/packages.lock.json adapters/Maguire.Messaging.RabbitMq/
COPY adapters/Maguire.Persistence.PostgreSql/Maguire.Persistence.PostgreSql.csproj adapters/Maguire.Persistence.PostgreSql/packages.lock.json adapters/Maguire.Persistence.PostgreSql/
COPY adapters/Maguire.Persistence.Sqlite/Maguire.Persistence.Sqlite.csproj adapters/Maguire.Persistence.Sqlite/packages.lock.json adapters/Maguire.Persistence.Sqlite/
COPY adapters/Maguire.Storage.Local/Maguire.Storage.Local.csproj adapters/Maguire.Storage.Local/packages.lock.json adapters/Maguire.Storage.Local/
COPY adapters/Maguire.Storage.S3/Maguire.Storage.S3.csproj adapters/Maguire.Storage.S3/packages.lock.json adapters/Maguire.Storage.S3/
COPY adapters/Maguire.Transport.Downloader/Maguire.Transport.Downloader.csproj adapters/Maguire.Transport.Downloader/packages.lock.json adapters/Maguire.Transport.Downloader/
COPY adapters/Maguire.Transport.Playwright/Maguire.Transport.Playwright.csproj adapters/Maguire.Transport.Playwright/packages.lock.json adapters/Maguire.Transport.Playwright/
COPY host/Maguire.Host/Maguire.Host.csproj host/Maguire.Host/packages.lock.json host/Maguire.Host/
COPY benchmarks/Maguire.Benchmarks.WorkloadServer/Maguire.Benchmarks.WorkloadServer.csproj benchmarks/Maguire.Benchmarks.WorkloadServer/packages.lock.json benchmarks/Maguire.Benchmarks.WorkloadServer/

RUN dotnet restore host/Maguire.Host/Maguire.Host.csproj --locked-mode \
    && dotnet restore benchmarks/Maguire.Benchmarks.WorkloadServer/Maguire.Benchmarks.WorkloadServer.csproj --locked-mode

COPY src/ src/
COPY adapters/ adapters/
COPY host/ host/
COPY benchmarks/Maguire.Benchmarks.WorkloadServer/ benchmarks/Maguire.Benchmarks.WorkloadServer/

RUN dotnet publish host/Maguire.Host/Maguire.Host.csproj \
    -c Release \
    --no-restore \
    -o /app/publish-host \
    && dotnet publish benchmarks/Maguire.Benchmarks.WorkloadServer/Maguire.Benchmarks.WorkloadServer.csproj \
    -c Release \
    --no-restore \
    -o /app/publish-workload

# Optional target for local/CI synthetic workload testing (`docker build --target workload-server ...`).
FROM mcr.microsoft.com/dotnet/aspnet:11.0.1 AS workload-server
WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build --chown=1654:1654 /app/publish-workload ./

ENV DOTNET_EnableDiagnostics=0 \
    ASPNETCORE_ENVIRONMENT=Production

EXPOSE 5090

USER 1654

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD ["curl", "-fsS", "http://127.0.0.1:5090/health"]

ENTRYPOINT ["dotnet", "/app/Maguire.Benchmarks.WorkloadServer.dll"]
CMD ["--urls", "http://0.0.0.0:5090"]

# Provide official Node.js 24 LTS binary for the isolated JS sandbox adapter (ADR-0018).
FROM node:24-bookworm-slim AS node-runtime

# Default production runtime stage for Maguire.Host.
FROM mcr.microsoft.com/dotnet/aspnet:11.0.1 AS runtime
WORKDIR /app

# Install curl for container HEALTHCHECK against /health/live and prepare non-root writable state directory.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /var/lib/maguire /var/lib/maguire/packages /var/log/maguire \
    && chown -R 1654:1654 /var/lib/maguire /var/log/maguire

COPY --from=node-runtime /usr/local/bin/node /usr/local/bin/node
COPY --from=build --chown=1654:1654 /app/publish-host ./

ENV DOTNET_EnableDiagnostics=0 \
    ASPNETCORE_ENVIRONMENT=Production \
    MAGUIRE_PACKAGES_ROOT=/var/lib/maguire/packages

EXPOSE 5080 5081

USER 1654

HEALTHCHECK --interval=15s --timeout=5s --start-period=15s --retries=3 \
    CMD ["curl", "-fsS", "http://127.0.0.1:5080/health/live"]

ENTRYPOINT ["dotnet", "/app/Maguire.Host.dll", "serve"]
CMD ["--role", "all", "--storage", "sqlite", "--host", "0.0.0.0", "--port", "5080", "--grpc-port", "5081", "--packages-root", "/var/lib/maguire/packages"]
