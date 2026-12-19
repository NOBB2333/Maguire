#!/usr/bin/env bash
set -euo pipefail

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

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$REPO_ROOT"

echo "=== [Framework 1/9] Strict 30-project Maguire.Framework invariant & git ignore check ==="
FW_CSPROJ_COUNT="$(find "$REPO_ROOT" -name '*.csproj' -not -path '*/benchmarks/baselines/*' | wc -l | tr -d ' ')"
if [ "$FW_CSPROJ_COUNT" != "30" ]; then
  echo "ERROR: Expected strictly 30 Framework .csproj files, found $FW_CSPROJ_COUNT"
  exit 1
fi
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  IGNORED_CSPROJ="$(git ls-files --others --ignored --exclude-standard '*.csproj' | grep -v '^benchmarks/baselines/' || true)"
  if [ -n "$IGNORED_CSPROJ" ]; then
    echo "ERROR: Ignored .csproj files detected by git:"
    echo "$IGNORED_CSPROJ"
    exit 1
  fi
  TRACKED_FW_CSPROJ_COUNT="$(git ls-files '*.csproj' | grep -v '^benchmarks/baselines/' | wc -l | tr -d ' ')"
  if [ "$TRACKED_FW_CSPROJ_COUNT" != "30" ]; then
    echo "ERROR: Expected strictly 30 git-tracked/staged Framework .csproj files, found $TRACKED_FW_CSPROJ_COUNT"
    exit 1
  fi
fi
echo "OK: Framework csproj = $FW_CSPROJ_COUNT (0 Platform projects inside Maguire.Framework)"

echo "=== [Framework 2/9] Secret & credential scan ==="
if rg -n --glob '!*.md' --glob '!scripts/verify-all.sh' --glob '!tests/**' --glob '!benchmarks/**' "(AKIA[0-9A-Z]{16}|BEGIN (RSA|EC|OPENSSH) PRIVATE KEY)" src adapters host deploy; then
  echo "ERROR: Potential credential pattern detected!"
  exit 1
fi
echo "OK: zero credential leaks detected"

echo "=== [Framework 3/9] Framework --locked-mode restore ==="
dotnet restore Maguire.Framework.slnx --locked-mode

echo "=== [Framework 4/9] Framework Release build (0 warnings / 0 errors) ==="
dotnet build Maguire.Framework.slnx -c Release --no-restore -warnaserror

echo "=== [Framework 5/9] Framework full Release test suite (Unit + Contract + Fault + Integration) ==="
dotnet test --project tests/Maguire.Tests.Contract/Maguire.Tests.Contract.csproj -c Release --no-build --minimum-expected-tests 16
dotnet test --project tests/Maguire.Tests.Unit/Maguire.Tests.Unit.csproj -c Release --no-build --minimum-expected-tests 224
dotnet test --project tests/Maguire.Tests.Fault/Maguire.Tests.Fault.csproj -c Release --no-build --minimum-expected-tests 62 -- --max-threads 4
dotnet test --project tests/Maguire.Tests.Integration/Maguire.Tests.Integration.csproj -c Release --no-build --minimum-expected-tests 192 -- --max-threads 4

echo "=== [Framework 6/9] Maguire.Samples & Maguire.Host smoke check ==="
dotnet run --project samples/Maguire.Samples/Maguire.Samples.csproj -c Release --no-build
TMP_HOST_DIR="$(mktemp -d)"
TMP_COLD_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_HOST_DIR" "$TMP_COLD_DIR"' EXIT
HOST_DLL="$REPO_ROOT/host/Maguire.Host/bin/Release/net11.0/Maguire.Host.dll"
dotnet exec "$HOST_DLL" --version
dotnet exec "$HOST_DLL" migrate --storage sqlite --connection "Data Source=$TMP_HOST_DIR/smoke.db;Mode=ReadWriteCreate;Cache=Shared"
dotnet exec "$HOST_DLL" doctor --storage sqlite --connection "Data Source=$TMP_HOST_DIR/smoke.db;Mode=ReadWriteCreate;Cache=Shared" --packages-root "$TMP_HOST_DIR/packages"

echo "=== [Framework 7/9] Pack Maguire.Abstractions & Maguire.Sdk NuGet feed ==="
mkdir -p "$TMP_COLD_DIR/out-repo" "$TMP_COLD_DIR/out-nogit"
"$REPO_ROOT/scripts/pack-sdk.sh" Release "$TMP_COLD_DIR/out-repo"

echo "=== [Framework 8/9] Cross-directory (no-.git) byte-identical deterministic .nupkg verification ==="
mkdir -p "$TMP_COLD_DIR/repo-nogit/src" "$TMP_COLD_DIR/repo-nogit/scripts"
for root_file in .editorconfig Directory.Build.props Directory.Build.targets Directory.Packages.props NuGet.config global.json; do
  cp "$REPO_ROOT/$root_file" "$TMP_COLD_DIR/repo-nogit/"
done
cp "$REPO_ROOT/scripts/pack-sdk.sh" "$TMP_COLD_DIR/repo-nogit/scripts/"
for sdk_proj in Maguire.Abstractions Maguire.Generators Maguire.Sdk; do
  cp -R "$REPO_ROOT/src/$sdk_proj" "$TMP_COLD_DIR/repo-nogit/src/"
  rm -rf "$TMP_COLD_DIR/repo-nogit/src/$sdk_proj/bin" "$TMP_COLD_DIR/repo-nogit/src/$sdk_proj/obj"
done
"$TMP_COLD_DIR/repo-nogit/scripts/pack-sdk.sh" Release "$TMP_COLD_DIR/out-nogit"
for pkg_file in Maguire.Abstractions.1.0.0.nupkg Maguire.Sdk.1.0.0.nupkg; do
  if ! cmp -s "$TMP_COLD_DIR/out-repo/$pkg_file" "$TMP_COLD_DIR/out-nogit/$pkg_file"; then
    echo "ERROR: Cross-directory byte mismatch for $pkg_file (workspace vs isolated no-.git directory)"
    exit 1
  fi
done
echo "OK: Cross-directory byte-for-byte identity verified (Maguire.Abstractions & Maguire.Sdk)"

echo "=== [Framework 9/9] PostgreSQL cleanup check & optional sibling Maguire.Platform verification ==="
if ! command -v psql >/dev/null 2>&1; then
  for pg_bin in /opt/homebrew/opt/postgresql@16/bin /opt/homebrew/bin /usr/local/bin; do
    if [[ -x "$pg_bin/psql" ]]; then
      export PATH="$pg_bin:$PATH"
      break
    fi
  done
fi
if ! command -v psql >/dev/null 2>&1; then
  echo "ERROR: psql client not found on PATH; PostgreSQL database cleanup verification is BLOCKED."
  exit 1
fi

PG_CHECK_HOST="${MAGUIRE_TEST_PG_HOST:-${PGHOST:-127.0.0.1}}"
PG_CHECK_PORT="${MAGUIRE_TEST_PG_PORT:-${PGPORT:-5432}}"
PG_CHECK_USER="${MAGUIRE_TEST_PG_USER:-${PGUSER:-wong}}"
if ! LEFTOVER_DBS="$(psql -h "$PG_CHECK_HOST" -p "$PG_CHECK_PORT" -U "$PG_CHECK_USER" -d postgres -v ON_ERROR_STOP=1 -tAc "SELECT datname FROM pg_database WHERE datname LIKE 'maguire_%';")"; then
  echo "ERROR: Failed to verify leftover PostgreSQL databases on $PG_CHECK_HOST:$PG_CHECK_PORT"
  exit 1
fi
if [ -n "$LEFTOVER_DBS" ]; then
  echo "ERROR: Leftover ephemeral PostgreSQL databases detected on $PG_CHECK_HOST:$PG_CHECK_PORT:"
  echo "$LEFTOVER_DBS"
  exit 1
fi
echo "OK: 0 leftover maguire_* PostgreSQL databases on $PG_CHECK_HOST:$PG_CHECK_PORT"

SIBLING_PLATFORM="$(cd "$REPO_ROOT/.." && pwd -P)/Maguire.Platform"
if [[ "${SKIP_SIBLING_PLATFORM:-0}" != "1" && -x "$SIBLING_PLATFORM/scripts/verify-platform.sh" ]]; then
  echo "=== [Sibling Repo] Syncing SDK feed & verifying sibling Maguire.Platform ==="
  cp "$TMP_COLD_DIR/out-repo"/Maguire.*.nupkg "$SIBLING_PLATFORM/.nuget-local/"
  MAGUIRE_EXTERNAL_HOST_DLL="$HOST_DLL" "$SIBLING_PLATFORM/scripts/verify-platform.sh"
fi

echo "=== ALL VERIFY-ALL CHECKS PASSED ==="
