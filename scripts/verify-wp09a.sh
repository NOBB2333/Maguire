#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
cd "$REPO_ROOT"

if ! command -v dotnet >/dev/null 2>&1 || [[ "$(dotnet --version 2>/dev/null || true)" != 11.* ]]; then
  FALLBACK_DOTNET="$HOME/.local/share/mise/installs/dotnet/11.0.100"
  if [[ -d "$FALLBACK_DOTNET" ]]; then
    export PATH="$FALLBACK_DOTNET:$PATH"
  fi
fi
ACTIVE_DOTNET_BIN="$(command -v dotnet)"
RESOLVED_DOTNET_DIR="$(python3 -c 'import os,sys; print(os.path.dirname(os.path.realpath(sys.argv[1])))' "$ACTIVE_DOTNET_BIN")"
if [[ ! -d "$RESOLVED_DOTNET_DIR/shared" ]]; then
  SDK_ROOT_FROM_LIST="$(dotnet --list-sdks 2>/dev/null | awk '/^11\./ { sub(/^[^[]*\[/, ""); sub(/\/sdk\].*$/, ""); print; exit }')"
  if [[ -n "$SDK_ROOT_FROM_LIST" && -d "$SDK_ROOT_FROM_LIST/shared" ]]; then
    RESOLVED_DOTNET_DIR="$SDK_ROOT_FROM_LIST"
    export PATH="$RESOLVED_DOTNET_DIR:$PATH"
  fi
fi
export DOTNET_ROOT="$RESOLVED_DOTNET_DIR"
export DOTNET_ROOT_ARM64="$RESOLVED_DOTNET_DIR"
unset DOTNET_ROOT_X64 || true

echo "==> .NET SDK & PostgreSQL Info"
dotnet --version
pg_isready -h 127.0.0.1 -p 5432

echo "==> Step 0: Verify strictly 30 .csproj files in repository"
CSPROJ_COUNT=$(find "$REPO_ROOT" -name "*.csproj" -not -path "*/platform/*" -not -path "*/benchmarks/baselines/*" | wc -l | tr -d ' ')
if [[ "${CSPROJ_COUNT}" != "30" ]]; then
  echo "ERROR: Expected 30 .csproj files, found ${CSPROJ_COUNT}."
  exit 1
fi
echo "Repository .csproj count: ${CSPROJ_COUNT}"

echo "==> Step 1: Locked-mode restore verification"
dotnet restore Maguire.Framework.slnx --locked-mode

echo "==> Step 2: Release build (no-restore)"
dotnet build Maguire.Framework.slnx -c Release --no-restore

echo "==> Step 3: Run full test suites (Unit + Contract + Fault + Integration including D05/D06/R07/D07-local/D11, no-build)"
dotnet test Maguire.Framework.slnx -c Release --no-build

echo "==> Step 4: Execute compiled SDK sample (no-build)"
dotnet run --project samples/Maguire.Samples/Maguire.Samples.csproj -c Release --no-build

echo "==> Step 5: Verify zero leftover ephemeral test databases in PostgreSQL 16"
LEFTOVER_DBS=$(psql -h 127.0.0.1 -p 5432 -U wong -d postgres -tAc "SELECT count(*) FROM pg_database WHERE datname LIKE 'maguire_%';")
if [[ "${LEFTOVER_DBS}" != "0" ]]; then
  echo "ERROR: Found ${LEFTOVER_DBS} leftover ephemeral test database(s) in PostgreSQL."
  exit 1
fi
echo "Leftover ephemeral PG databases: ${LEFTOVER_DBS}"

echo "==> WP09 Part A verification completed successfully."
