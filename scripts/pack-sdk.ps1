[CmdletBinding()]
param(
    [ValidateSet('Debug', 'Release')]
    [string]$Configuration = 'Release',

    [string]$OutputDir = '',

    [switch]$All
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Resolve-DotNet11 {
    $candidates = @()
    if (-not [string]::IsNullOrWhiteSpace($env:LOCALAPPDATA)) {
        $localRoot = Join-Path $env:LOCALAPPDATA 'Microsoft\dotnet'
        $localExe = Join-Path $localRoot 'dotnet.exe'
        if (Test-Path -LiteralPath $localExe) {
            $candidates += [pscustomobject]@{ Exe = $localExe; Root = $localRoot }
        }
    }

    $pathCmd = Get-Command dotnet -ErrorAction SilentlyContinue
    if ($null -ne $pathCmd -and -not [string]::IsNullOrWhiteSpace($pathCmd.Source)) {
        $pathExe = $pathCmd.Source
        if (-not ($candidates | Where-Object { $_.Exe -ieq $pathExe })) {
            $candidates += [pscustomobject]@{ Exe = $pathExe; Root = (Split-Path -Parent $pathExe) }
        }
    }

    foreach ($candidate in $candidates) {
        $sdks = & $candidate.Exe --list-sdks 2>$null
        if ($LASTEXITCODE -eq 0 -and ($sdks | Where-Object { $_ -match '^11\.0\.' })) {
            return $candidate
        }
    }

    throw "Unable to locate .NET 11 SDK in '$env:LOCALAPPDATA\Microsoft\dotnet' or PATH."
}

function Normalize-NupkgDeterministic {
    param([Parameter(Mandatory = $true)][string]$NupkgPath)

    Add-Type -AssemblyName System.IO.Compression
    Add-Type -AssemblyName System.IO.Compression.FileSystem

    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
    $entries = New-Object 'System.Collections.Generic.Dictionary[string, byte[]]' ([System.StringComparer]::Ordinal)

    $zin = [System.IO.Compression.ZipFile]::OpenRead($NupkgPath)
    try {
        foreach ($entry in $zin.Entries) {
            $normName = $entry.FullName.Replace('\', '/')
            if ($normName.EndsWith('/')) {
                continue
            }
            $ms = New-Object System.IO.MemoryStream
            try {
                $es = $entry.Open()
                try {
                    $es.CopyTo($ms)
                }
                finally {
                    $es.Dispose()
                }
                $entries[$normName] = $ms.ToArray()
            }
            finally {
                $ms.Dispose()
            }
        }
    }
    finally {
        $zin.Dispose()
    }

    $nuspecNames = @($entries.Keys | Where-Object { $_.EndsWith('.nuspec', [System.StringComparison]::OrdinalIgnoreCase) -and -not $_.Contains('/') })
    if ($nuspecNames.Count -ne 1) {
        throw "Expected exactly 1 root .nuspec in '$NupkgPath', found $($nuspecNames.Count)."
    }

    $nuspecName = $nuspecNames[0]
    $nuspecText = $utf8NoBom.GetString($entries[$nuspecName])
    $cleanedNuspec = [System.Text.RegularExpressions.Regex]::Replace(
        $nuspecText,
        '[ \t]*<repository\b[^>]*/>\r?\n?',
        [System.Text.RegularExpressions.MatchEvaluator]{
            param($m)
            $tag = [System.Text.RegularExpressions.Regex]::Replace($m.Value, '\s+(?:commit|branch)="[^"]*"', '')
            if ([System.Text.RegularExpressions.Regex]::IsMatch($tag.Trim(), '^<repository(?:\s+type="[^"]*")?\s*/>$')) {
                return ''
            }
            return $tag
        })
    $entries[$nuspecName] = $utf8NoBom.GetBytes($cleanedNuspec)

    $sha256 = [System.Security.Cryptography.SHA256]::Create()
    try {
        $hashBytes = $sha256.ComputeHash($entries[$nuspecName])
        $nuspecHash32 = ([System.BitConverter]::ToString($hashBytes).Replace('-', '').ToLowerInvariant()).Substring(0, 32)
    }
    finally {
        $sha256.Dispose()
    }

    $detPsmdcp = "package/services/metadata/core-properties/$nuspecHash32.psmdcp"
    $oldPsmdcps = @($entries.Keys | Where-Object { $_.StartsWith('package/services/metadata/core-properties/', [System.StringComparison]::Ordinal) -and $_.EndsWith('.psmdcp', [System.StringComparison]::OrdinalIgnoreCase) })
    $pkgId = [System.IO.Path]::GetFileNameWithoutExtension($nuspecName)
    foreach ($oldName in $oldPsmdcps) {
        $rawXml = $utf8NoBom.GetString($entries[$oldName])
        $null = $entries.Remove($oldName)
        $cleaned = [System.Text.RegularExpressions.Regex]::Replace(
            $rawXml,
            '\s*<dcterms:(?:created|modified)\b[^>]*>.*?</dcterms:(?:created|modified)>',
            '',
            [System.Text.RegularExpressions.RegexOptions]::Singleline)
        $cleaned = [System.Text.RegularExpressions.Regex]::Replace(
            $cleaned,
            '<dc:identifier>.*?</dc:identifier>',
            "<dc:identifier>$pkgId</dc:identifier>",
            [System.Text.RegularExpressions.RegexOptions]::Singleline)
        $entries[$detPsmdcp] = $utf8NoBom.GetBytes($cleaned)
    }

    if ($entries.ContainsKey('_rels/.rels')) {
        $relsText = $utf8NoBom.GetString($entries['_rels/.rels'])
        $relsText = [System.Text.RegularExpressions.Regex]::Replace(
            $relsText,
            'Target="/package/services/metadata/core-properties/[^"]+\.psmdcp"',
            "Target=""/$detPsmdcp""")
        $entries['_rels/.rels'] = $utf8NoBom.GetBytes($relsText)
    }

    $fixedTime = New-Object System.DateTimeOffset(1980, 1, 1, 0, 0, 0, [System.TimeSpan]::Zero)
    $tmpPath = "$NupkgPath.det.tmp"
    if (Test-Path -LiteralPath $tmpPath) {
        Remove-Item -LiteralPath $tmpPath -Force
    }

    $sortedKeys = New-Object 'System.Collections.Generic.List[string]'
    foreach ($k in $entries.Keys) {
        $sortedKeys.Add($k)
    }
    $sortedKeys.Sort([System.StringComparer]::Ordinal)

    $fsOut = [System.IO.File]::Create($tmpPath)
    try {
        $zout = New-Object System.IO.Compression.ZipArchive($fsOut, [System.IO.Compression.ZipArchiveMode]::Create, $false)
        try {
            foreach ($name in $sortedKeys) {
                $ze = $zout.CreateEntry($name, [System.IO.Compression.CompressionLevel]::Optimal)
                $ze.LastWriteTime = $fixedTime
                $data = $entries[$name]
                $zs = $ze.Open()
                try {
                    $zs.Write($data, 0, $data.Length)
                }
                finally {
                    $zs.Dispose()
                }
            }
        }
        finally {
            $zout.Dispose()
        }
    }
    finally {
        $fsOut.Dispose()
    }

    Move-Item -LiteralPath $tmpPath -Destination $NupkgPath -Force
    $pkgHash = (Get-FileHash -LiteralPath $NupkgPath -Algorithm SHA256).Hash.ToLowerInvariant()
    Write-Host ("  Normalized {0} sha256={1}" -f [System.IO.Path]::GetFileName($NupkgPath), $pkgHash)
}

$resolved = Resolve-DotNet11
$dotnet = $resolved.Exe
$env:DOTNET_ROOT = $resolved.Root
if (-not (($env:PATH -split ';') -contains $resolved.Root)) {
    $env:PATH = "$($resolved.Root);$env:PATH"
}

$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $PSScriptRoot))
if ([string]::IsNullOrWhiteSpace($OutputDir)) {
    $OutputDir = Join-Path $repoRoot 'artifacts\nuget'
}
$feedDir = [System.IO.Path]::GetFullPath($OutputDir)
$null = New-Item -ItemType Directory -Path $feedDir -Force

$repoRootSep = $repoRoot.TrimEnd('\', '/') + [System.IO.Path]::DirectorySeparatorChar
$detArgs = @(
    "-p:PathMap=$repoRootSep=/_/maguire/",
    '-p:DeterministicSourcePaths=true',
    '-p:IncludeSourceRevisionInInformationalVersion=false',
    '-p:EnableSourceControlManagerQueries=false',
    '-p:DebugType=embedded'
)

Push-Location -LiteralPath $repoRoot
try {
    if ($All) {
        Get-ChildItem -LiteralPath $feedDir -Filter 'Maguire.*.nupkg' -ErrorAction SilentlyContinue | Remove-Item -Force
        Write-Host '=== Restoring Maguire.Framework.slnx with --locked-mode ==='
        & $dotnet restore (Join-Path $repoRoot 'Maguire.Framework.slnx') --locked-mode --nologo
        if ($LASTEXITCODE -ne 0) { throw "dotnet restore failed (exit $LASTEXITCODE)." }

        Write-Host "=== Building Maguire.Framework.slnx ($Configuration, --no-restore -warnaserror) ==="
        & $dotnet build (Join-Path $repoRoot 'Maguire.Framework.slnx') -c $Configuration --no-restore -warnaserror --nologo @detArgs
        if ($LASTEXITCODE -ne 0) { throw "dotnet build failed (exit $LASTEXITCODE)." }

        Write-Host "=== Packing all 20 embeddable Framework & Adapter NuGet packages -> $feedDir ==="
        $packProjects = @()
        $packProjects += @(Get-ChildItem -Path (Join-Path $repoRoot 'src') -Filter '*.csproj' -Recurse | Where-Object { $_.Name -ne 'Maguire.Generators.csproj' })
        $packProjects += @(Get-ChildItem -Path (Join-Path $repoRoot 'adapters') -Filter '*.csproj' -Recurse)
        foreach ($proj in $packProjects) {
            & $dotnet pack $proj.FullName -c $Configuration --no-build --no-restore -o $feedDir --nologo @detArgs
            if ($LASTEXITCODE -ne 0) { throw "dotnet pack failed for $($proj.Name) (exit $LASTEXITCODE)." }
        }
    }
    else {
        Get-ChildItem -LiteralPath $feedDir -Filter 'Maguire.Abstractions.*.nupkg' -ErrorAction SilentlyContinue | Remove-Item -Force
        Get-ChildItem -LiteralPath $feedDir -Filter 'Maguire.Sdk.*.nupkg' -ErrorAction SilentlyContinue | Remove-Item -Force

        $absProj = Join-Path $repoRoot 'src\Maguire.Abstractions\Maguire.Abstractions.csproj'
        $genProj = Join-Path $repoRoot 'src\Maguire.Generators\Maguire.Generators.csproj'
        $sdkProj = Join-Path $repoRoot 'src\Maguire.Sdk\Maguire.Sdk.csproj'

        Write-Host '=== Restoring SDK projects with --locked-mode ==='
        foreach ($p in @($absProj, $genProj, $sdkProj)) {
            & $dotnet restore $p --locked-mode --nologo
            if ($LASTEXITCODE -ne 0) { throw "dotnet restore failed for $p (exit $LASTEXITCODE)." }
        }

        Write-Host "=== Building SDK projects ($Configuration, --no-restore -warnaserror) ==="
        foreach ($p in @($absProj, $genProj, $sdkProj)) {
            & $dotnet build $p -c $Configuration --no-restore -warnaserror --nologo @detArgs
            if ($LASTEXITCODE -ne 0) { throw "dotnet build failed for $p (exit $LASTEXITCODE)." }
        }

        Write-Host "=== Packing Maguire.Abstractions & Maguire.Sdk ($Configuration) -> $feedDir ==="
        foreach ($p in @($absProj, $sdkProj)) {
            & $dotnet pack $p -c $Configuration --no-build --no-restore -o $feedDir --nologo @detArgs
            if ($LASTEXITCODE -ne 0) { throw "dotnet pack failed for $p (exit $LASTEXITCODE)." }
        }
    }

    Write-Host '=== Deterministically normalizing .nupkg archives ==='
    $nupkgs = @(Get-ChildItem -LiteralPath $feedDir -Filter 'Maguire.*.nupkg' | Sort-Object Name)
    foreach ($pkg in $nupkgs) {
        Normalize-NupkgDeterministic -NupkgPath $pkg.FullName
    }

    Write-Host "Packed $($nupkgs.Count) deterministic NuGet package(s) into $feedDir"
}
finally {
    Pop-Location
}
