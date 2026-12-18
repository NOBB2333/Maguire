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
PACK_ALL=0
POSITIONAL=()
for arg in "$@"; do
  if [[ "$arg" == "--all" ]]; then
    PACK_ALL=1
  else
    POSITIONAL+=("$arg")
  fi
done

CONFIG="${POSITIONAL[0]:-Release}"
if [[ ${#POSITIONAL[@]} -ge 2 && -n "${POSITIONAL[1]}" ]]; then
  FEED_DIR="${POSITIONAL[1]}"
elif [[ -d "$REPO_ROOT/../Maguire.Platform" ]]; then
  FEED_DIR="$(cd "$REPO_ROOT/../Maguire.Platform" && pwd -P)/.nuget-local"
else
  FEED_DIR="$REPO_ROOT/artifacts/nuget"
fi

MSBUILD_DET_ARGS=(
  "-p:PathMap=$REPO_ROOT/=/_/maguire/"
  "-p:DeterministicSourcePaths=true"
  "-p:IncludeSourceRevisionInInformationalVersion=false"
  "-p:EnableSourceControlManagerQueries=false"
  "-p:DebugType=embedded"
)

mkdir -p "$FEED_DIR"

if [[ "$PACK_ALL" == "1" ]]; then
  rm -f "$FEED_DIR"/Maguire.*.nupkg
  echo "=== Restoring Maguire.Framework.slnx with --locked-mode ==="
  dotnet restore "$REPO_ROOT/Maguire.Framework.slnx" --locked-mode --nologo
  echo "=== Building Maguire.Framework.slnx ($CONFIG, --no-restore -warnaserror) ==="
  dotnet build "$REPO_ROOT/Maguire.Framework.slnx" -c "$CONFIG" --no-restore -warnaserror --nologo "${MSBUILD_DET_ARGS[@]}"
  echo "=== Packing all 20 embeddable Framework & Adapter NuGet packages -> $FEED_DIR ==="
  for proj in "$REPO_ROOT"/src/*/*.csproj "$REPO_ROOT"/adapters/*/*.csproj; do
    if [[ "$(basename "$proj")" == "Maguire.Generators.csproj" ]]; then
      continue
    fi
    dotnet pack "$proj" -c "$CONFIG" --no-build --no-restore -o "$FEED_DIR" --nologo "${MSBUILD_DET_ARGS[@]}"
  done
else
  rm -f "$FEED_DIR"/Maguire.Abstractions.*.nupkg "$FEED_DIR"/Maguire.Sdk.*.nupkg
  echo "=== Restoring SDK projects with --locked-mode ==="
  dotnet restore "$REPO_ROOT/src/Maguire.Abstractions/Maguire.Abstractions.csproj" --locked-mode --nologo
  dotnet restore "$REPO_ROOT/src/Maguire.Generators/Maguire.Generators.csproj" --locked-mode --nologo
  dotnet restore "$REPO_ROOT/src/Maguire.Sdk/Maguire.Sdk.csproj" --locked-mode --nologo

  echo "=== Building SDK projects ($CONFIG, --no-restore -warnaserror) ==="
  dotnet build "$REPO_ROOT/src/Maguire.Abstractions/Maguire.Abstractions.csproj" -c "$CONFIG" --no-restore -warnaserror --nologo "${MSBUILD_DET_ARGS[@]}"
  dotnet build "$REPO_ROOT/src/Maguire.Generators/Maguire.Generators.csproj" -c "$CONFIG" --no-restore -warnaserror --nologo "${MSBUILD_DET_ARGS[@]}"
  dotnet build "$REPO_ROOT/src/Maguire.Sdk/Maguire.Sdk.csproj" -c "$CONFIG" --no-restore -warnaserror --nologo "${MSBUILD_DET_ARGS[@]}"

  echo "=== Packing Maguire.Abstractions & Maguire.Sdk ($CONFIG, --no-build --no-restore) -> $FEED_DIR ==="
  dotnet pack "$REPO_ROOT/src/Maguire.Abstractions/Maguire.Abstractions.csproj" -c "$CONFIG" --no-build --no-restore -o "$FEED_DIR" --nologo "${MSBUILD_DET_ARGS[@]}"
  dotnet pack "$REPO_ROOT/src/Maguire.Sdk/Maguire.Sdk.csproj" -c "$CONFIG" --no-build --no-restore -o "$FEED_DIR" --nologo "${MSBUILD_DET_ARGS[@]}"
fi

echo "=== Deterministically normalizing .nupkg archives ==="
python3 - "$FEED_DIR" <<'PY'
import glob
import hashlib
import os
import re
import sys
import zipfile

feed_dir = sys.argv[1]
fixed_dt = (1980, 1, 1, 0, 0, 0)

for nupkg_path in sorted(glob.glob(os.path.join(feed_dir, "Maguire.*.nupkg"))):
    with zipfile.ZipFile(nupkg_path, "r") as zin:
        entries = {name: zin.read(name) for name in zin.namelist()}

    nuspec_names = [n for n in entries if n.endswith(".nuspec") and "/" not in n]
    if len(nuspec_names) != 1:
        raise RuntimeError(f"Expected 1 root .nuspec in {nupkg_path}, found {nuspec_names}")
    nuspec_name = nuspec_names[0]
    nuspec_text = entries[nuspec_name].decode("utf-8")
    def _clean_repo_tag(match):
        tag = match.group(0)
        tag = re.sub(r'\s+(?:commit|branch)="[^"]*"', "", tag)
        if re.fullmatch(r'<repository(?:\s+type="[^"]*")?\s*/>', tag.strip()):
            return ""
        return tag

    cleaned_nuspec = re.sub(r"[ \t]*<repository\b[^>]*/>\r?\n?", lambda m: (_clean_repo_tag(m) + ("\n" if _clean_repo_tag(m) else "")), nuspec_text)
    entries[nuspec_name] = cleaned_nuspec.encode("utf-8")
    nuspec_hash32 = hashlib.sha256(entries[nuspec_name]).hexdigest()[:32]
    det_psmdcp = f"package/services/metadata/core-properties/{nuspec_hash32}.psmdcp"

    psmdcp_names = [
        n for n in list(entries.keys())
        if n.startswith("package/services/metadata/core-properties/") and n.endswith(".psmdcp")
    ]
    for old_psmdcp in psmdcp_names:
        raw_xml = entries.pop(old_psmdcp).decode("utf-8")
        cleaned = re.sub(r"\s*<dcterms:(?:created|modified)\b[^>]*>.*?</dcterms:(?:created|modified)>", "", raw_xml, flags=re.DOTALL)
        pkg_id = os.path.splitext(nuspec_name)[0]
        cleaned = re.sub(r"<dc:identifier>.*?</dc:identifier>", f"<dc:identifier>{pkg_id}</dc:identifier>", cleaned, flags=re.DOTALL)
        entries[det_psmdcp] = cleaned.encode("utf-8")

    if "_rels/.rels" in entries:
        rels_text = entries["_rels/.rels"].decode("utf-8")
        rels_text = re.sub(
            r'Target="/package/services/metadata/core-properties/[^"]+\.psmdcp"',
            f'Target="/{det_psmdcp}"',
            rels_text,
        )
        entries["_rels/.rels"] = rels_text.encode("utf-8")

    tmp_path = nupkg_path + ".det.tmp"
    with zipfile.ZipFile(tmp_path, "w") as zout:
        for name in sorted(entries.keys()):
            zi = zipfile.ZipInfo(filename=name, date_time=fixed_dt)
            zi.compress_type = zipfile.ZIP_DEFLATED
            zi.create_system = 3
            zi.external_attr = (0o100644 << 16)
            zout.writestr(zi, entries[name], compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)

    os.replace(tmp_path, nupkg_path)
    sha512 = hashlib.sha512(open(nupkg_path, "rb").read()).hexdigest()
    print(f"  Normalized {os.path.basename(nupkg_path)} sha512={sha512[:24]}...")
PY

echo "Packed SDK feed:"
ls -la "$FEED_DIR"
