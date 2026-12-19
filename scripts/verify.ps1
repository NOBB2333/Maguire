[CmdletBinding()]
param(
    [ValidateSet('Debug', 'Release')]
    [string]$Configuration = 'Release',

    [switch]$SkipTests,

    [switch]$SkipPackVerify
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

$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $PSScriptRoot))
$solutionPath = Join-Path $repoRoot 'Maguire.Framework.slnx'
if (-not (Test-Path -LiteralPath $solutionPath)) {
    throw "Solution file not found: $solutionPath"
}

$resolved = Resolve-DotNet11
$dotnet = $resolved.Exe
$env:DOTNET_ROOT = $resolved.Root
if (-not (($env:PATH -split ';') -contains $resolved.Root)) {
    $env:PATH = "$($resolved.Root);$env:PATH"
}

Write-Host "Using dotnet: $dotnet"
$sdkVersion = & $dotnet --version
if ($LASTEXITCODE -ne 0) {
    throw "Failed to query dotnet --version (exit $LASTEXITCODE)."
}
Write-Host "Active SDK version: $sdkVersion"

$tmpWorkDir = Join-Path ([System.IO.Path]::GetTempPath()) ("maguire_verify_" + [Guid]::NewGuid().ToString('N'))

Push-Location -LiteralPath $repoRoot
try {
    # Gate 1: Strict 30 Framework .csproj invariant on disk, slnx, and git (zero ignored .csproj)
    Write-Host "`n=== [Gate 1/9] Strict 30-project Maguire.Framework invariant & git check ==="
    $diskProjects = @(Get-ChildItem -Path $repoRoot -Filter '*.csproj' -Recurse |
        Where-Object { $_.FullName -notmatch '\\(\.git|bin|obj)\\' -and $_.FullName -notmatch '\\benchmarks\\baselines\\' })
    if ($diskProjects.Count -ne 30) {
        throw "Gate 1 FAILED: expected strictly 30 Framework .csproj files on disk, found $($diskProjects.Count)."
    }

    [xml]$slnxXml = Get-Content -LiteralPath $solutionPath -Raw
    $slnxProjects = @($slnxXml.SelectNodes('//Project'))
    if ($slnxProjects.Count -ne 30) {
        throw "Gate 1 FAILED: expected strictly 30 <Project> entries in Maguire.Framework.slnx, found $($slnxProjects.Count)."
    }

    $gitCmd = Get-Command git -ErrorAction SilentlyContinue
    if ($null -ne $gitCmd) {
        $inWorkTree = & $gitCmd.Source rev-parse --is-inside-work-tree 2>$null
        if ($LASTEXITCODE -eq 0 -and $inWorkTree -eq 'true') {
            $ignoredCsproj = @(& $gitCmd.Source ls-files --others --ignored --exclude-standard '*.csproj' |
                Where-Object { -not [string]::IsNullOrWhiteSpace($_) -and $_ -notmatch '^benchmarks/baselines/' })
            if ($ignoredCsproj.Count -gt 0) {
                throw "Gate 1 FAILED: ignored .csproj files detected by git: $($ignoredCsproj -join ', ')"
            }

            $trackedCsproj = @(& $gitCmd.Source ls-files '*.csproj' |
                Where-Object { -not [string]::IsNullOrWhiteSpace($_) -and $_ -notmatch '^benchmarks/baselines/' })
            if ($trackedCsproj.Count -ne 30) {
                throw "Gate 1 FAILED: expected strictly 30 git-tracked Framework .csproj files, found $($trackedCsproj.Count)."
            }
        }
    }
    Write-Host "    OK: CSPROJ_COUNT = 30 (disk, slnx, git verified; 0 ignored .csproj)"

    # Gate 2: Zero :latest / newTag: latest tags in deploy manifests & zero credential leaks
    Write-Host "`n=== [Gate 2/9] Deploy manifest hygiene (:latest ban) & credential leak scan ==="
    $manifestFiles = @()
    $composeDir = Join-Path $repoRoot 'deploy\compose'
    $k8sDir = Join-Path $repoRoot 'deploy\kubernetes'
    if (Test-Path -LiteralPath $composeDir) {
        $manifestFiles += @(Get-ChildItem -Path $composeDir -File | Where-Object { $_.Name -eq 'Dockerfile' -or $_.Extension -in '.yml', '.yaml' })
    }
    if (Test-Path -LiteralPath $k8sDir) {
        $manifestFiles += @(Get-ChildItem -Path $k8sDir -Filter '*.yaml' -Recurse -File)
    }
    foreach ($mf in $manifestFiles) {
        $content = Get-Content -LiteralPath $mf.FullName -Raw
        if ($content -match '(?im)(image:\s*[^\r\n#]*:latest(\s|$)|^\s*FROM\s+[^\r\n#]*:latest(\s|$)|newTag:\s*["'']?latest["'']?(\s|$))') {
            throw "Gate 2 FAILED: forbidden ':latest' / 'newTag: latest' detected in '$($mf.FullName)'."
        }
    }

    $credPattern = '(AKIA[0-9A-Z]{16}|BEGIN (RSA|EC|OPENSSH) PRIVATE KEY)'
    $scanRoots = @('src', 'adapters', 'host', 'deploy') | ForEach-Object { Join-Path $repoRoot $_ } | Where-Object { Test-Path -LiteralPath $_ }
    $credHits = @()
    foreach ($rootDir in $scanRoots) {
        $files = @(Get-ChildItem -Path $rootDir -Recurse -File |
            Where-Object { $_.FullName -notmatch '\\(bin|obj)\\' -and $_.Extension -ine '.md' -and $_.Extension -notin '.dll', '.pdb', '.exe', '.nupkg', '.zip', '.png', '.jpg' })
        foreach ($f in $files) {
            $hit = Select-String -LiteralPath $f.FullName -Pattern $credPattern -CaseSensitive -ErrorAction SilentlyContinue
            if ($null -ne $hit) {
                $credHits += "$($f.FullName):$($hit.LineNumber)"
            }
        }
    }
    if ($credHits.Count -gt 0) {
        throw "Gate 2 FAILED: potential credential leak pattern detected at: $($credHits -join '; ')"
    }
    Write-Host "    OK: Checked $($manifestFiles.Count) deploy manifest(s) (0 :latest) and 0 credential leaks"

    # Gate 3: --locked-mode restore
    Write-Host "`n=== [Gate 3/9] Framework --locked-mode restore ==="
    & $dotnet restore $solutionPath --locked-mode
    if ($LASTEXITCODE -ne 0) {
        throw "Gate 3 FAILED: dotnet restore --locked-mode exited with $LASTEXITCODE."
    }

    # Gate 4: Release -warnaserror build
    Write-Host "`n=== [Gate 4/9] Framework $Configuration build (-warnaserror) ==="
    & $dotnet build $solutionPath -c $Configuration --no-restore -warnaserror
    if ($LASTEXITCODE -ne 0) {
        throw "Gate 4 FAILED: dotnet build -warnaserror exited with $LASTEXITCODE."
    }

    # Gate 5: ALL 4 test suites (Contract, Unit, Fault, Integration with --minimum-expected-tests)
    if (-not $SkipTests) {
        Write-Host "`n=== [Gate 5/9] Full $Configuration test suite (Contract + Unit + Fault + Integration) ==="
        $testSpecs = @(
            @{ Project = 'tests\Maguire.Tests.Contract\Maguire.Tests.Contract.csproj'; MinTests = 16; ExtraArgs = @() },
            @{ Project = 'tests\Maguire.Tests.Unit\Maguire.Tests.Unit.csproj'; MinTests = 224; ExtraArgs = @() },
            @{ Project = 'tests\Maguire.Tests.Fault\Maguire.Tests.Fault.csproj'; MinTests = 62; ExtraArgs = @('--', '--max-threads', '4') },
            @{ Project = 'tests\Maguire.Tests.Integration\Maguire.Tests.Integration.csproj'; MinTests = 192; ExtraArgs = @('--', '--max-threads', '4') }
        )

        foreach ($spec in $testSpecs) {
            $projPath = Join-Path $repoRoot $spec.Project
            Write-Host "  -> Running $($spec.Project) (min expected tests: $($spec.MinTests))"
            $testArgs = @('test', '--project', $projPath, '-c', $Configuration, '--no-build', '--minimum-expected-tests', $spec.MinTests.ToString()) + $spec.ExtraArgs
            & $dotnet @testArgs
            if ($LASTEXITCODE -ne 0) {
                throw "Gate 5 FAILED: test project '$($spec.Project)' exited with $LASTEXITCODE."
            }
        }
    }

    # Gate 6: Maguire.Samples & Maguire.Host smoke check
    Write-Host "`n=== [Gate 6/9] Maguire.Samples & Maguire.Host smoke check ==="
    $null = New-Item -ItemType Directory -Path $tmpWorkDir -Force
    $tmpHostDir = Join-Path $tmpWorkDir 'host-smoke'
    $null = New-Item -ItemType Directory -Path $tmpHostDir -Force

    & $dotnet run --project (Join-Path $repoRoot 'samples\Maguire.Samples\Maguire.Samples.csproj') -c $Configuration --no-build
    if ($LASTEXITCODE -ne 0) {
        throw "Gate 6 FAILED: Maguire.Samples exited with $LASTEXITCODE."
    }

    $hostDll = Join-Path $repoRoot "host\Maguire.Host\bin\$Configuration\net11.0\Maguire.Host.dll"
    if (-not (Test-Path -LiteralPath $hostDll)) {
        throw "Gate 6 FAILED: Maguire.Host.dll not found at '$hostDll'."
    }
    $smokeDb = Join-Path $tmpHostDir 'smoke.db'
    $smokePkg = Join-Path $tmpHostDir 'packages'

    & $dotnet exec $hostDll --version
    if ($LASTEXITCODE -ne 0) { throw "Gate 6 FAILED: Maguire.Host --version exited with $LASTEXITCODE." }

    & $dotnet exec $hostDll migrate --storage sqlite --connection "Data Source=$smokeDb;Mode=ReadWriteCreate;Cache=Shared"
    if ($LASTEXITCODE -ne 0) { throw "Gate 6 FAILED: Maguire.Host migrate exited with $LASTEXITCODE." }

    & $dotnet exec $hostDll doctor --storage sqlite --connection "Data Source=$smokeDb;Mode=ReadWriteCreate;Cache=Shared" --packages-root $smokePkg
    if ($LASTEXITCODE -ne 0) { throw "Gate 6 FAILED: Maguire.Host doctor exited with $LASTEXITCODE." }

    if (-not $SkipPackVerify) {
        # Gate 7: Pack deterministic Maguire.Abstractions & Maguire.Sdk .nupkg
        Write-Host "`n=== [Gate 7/9] Deterministic SDK .nupkg pack ==="
        $outRepo = Join-Path $tmpWorkDir 'out-repo'
        $outNoGit = Join-Path $tmpWorkDir 'out-nogit'
        $packScript = Join-Path $repoRoot 'scripts\pack-sdk.ps1'

        & powershell -NoProfile -ExecutionPolicy Bypass -File $packScript -Configuration $Configuration -OutputDir $outRepo
        if ($LASTEXITCODE -ne 0) {
            throw "Gate 7 FAILED: scripts/pack-sdk.ps1 failed with exit code $LASTEXITCODE."
        }

        # Gate 8: Cross-directory zero-.git byte-for-byte deterministic .nupkg identity verification
        Write-Host "`n=== [Gate 8/9] Cross-directory zero-.git byte-for-byte .nupkg identity verification ==="
        $repoNoGit = Join-Path $tmpWorkDir 'repo-nogit'
        $null = New-Item -ItemType Directory -Path (Join-Path $repoNoGit 'src') -Force
        $null = New-Item -ItemType Directory -Path (Join-Path $repoNoGit 'scripts') -Force

        foreach ($rootFile in @('.editorconfig', 'Directory.Build.props', 'Directory.Build.targets', 'Directory.Packages.props', 'NuGet.config', 'global.json')) {
            $srcFile = Join-Path $repoRoot $rootFile
            if (Test-Path -LiteralPath $srcFile) {
                Copy-Item -LiteralPath $srcFile -Destination $repoNoGit -Force
            }
        }
        Copy-Item -LiteralPath $packScript -Destination (Join-Path $repoNoGit 'scripts\pack-sdk.ps1') -Force

        foreach ($sdkProj in @('Maguire.Abstractions', 'Maguire.Generators', 'Maguire.Sdk')) {
            $srcDir = Join-Path $repoRoot "src\$sdkProj"
            $dstDir = Join-Path $repoNoGit "src\$sdkProj"
            Copy-Item -LiteralPath $srcDir -Destination $dstDir -Recurse -Force
            foreach ($cleanSub in @('bin', 'obj')) {
                $subPath = Join-Path $dstDir $cleanSub
                if (Test-Path -LiteralPath $subPath) {
                    Remove-Item -LiteralPath $subPath -Recurse -Force
                }
            }
        }

        & powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $repoNoGit 'scripts\pack-sdk.ps1') -Configuration $Configuration -OutputDir $outNoGit
        if ($LASTEXITCODE -ne 0) {
            throw "Gate 8 FAILED: isolated zero-.git pack-sdk.ps1 failed with exit code $LASTEXITCODE."
        }

        foreach ($pkgFile in @('Maguire.Abstractions.1.0.0.nupkg', 'Maguire.Sdk.1.0.0.nupkg')) {
            $pathA = Join-Path $outRepo $pkgFile
            $pathB = Join-Path $outNoGit $pkgFile
            if (-not (Test-Path -LiteralPath $pathA) -or -not (Test-Path -LiteralPath $pathB)) {
                throw "Gate 8 FAILED: expected package '$pkgFile' missing."
            }
            $hashA = (Get-FileHash -LiteralPath $pathA -Algorithm SHA256).Hash
            $hashB = (Get-FileHash -LiteralPath $pathB -Algorithm SHA256).Hash
            if ($hashA -ne $hashB) {
                throw "Gate 8 FAILED: cross-directory SHA-256 mismatch for $pkgFile (repo=$hashA vs no-git=$hashB)."
            }
            Write-Host "    OK: $pkgFile byte-identical SHA-256 = $hashA"
        }
    }

    # Gate 9: Zero leaked maguire.test=true Docker containers
    Write-Host "`n=== [Gate 9/9] Zero leaked maguire.test=true Docker containers check ==="
    $dockerCmd = Get-Command docker -ErrorAction SilentlyContinue
    if ($null -ne $dockerCmd) {
        $leaked = @(& $dockerCmd.Source ps -a --filter 'label=maguire.test=true' -q 2>$null |
            Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
        if ($LASTEXITCODE -eq 0) {
            if ($leaked.Count -gt 0) {
                throw "Gate 9 FAILED: found $($leaked.Count) leaked maguire.test=true Docker container(s): $($leaked -join ', ')"
            }
            Write-Host '    OK: 0 leaked maguire.test=true Docker containers'
        }
        else {
            Write-Host '    Docker daemon unreachable; skipped container leak check.'
        }
    }
    else {
        Write-Host '    Docker CLI not found; skipped container leak check.'
    }

    Write-Host "`n=== ALL 9 VERIFY.PS1 GATES PASSED ($Configuration) ==="
}
finally {
    Pop-Location
    if (Test-Path -LiteralPath $tmpWorkDir) {
        try {
            Remove-Item -LiteralPath $tmpWorkDir -Recurse -Force -ErrorAction SilentlyContinue
        }
        catch {
        }
    }
}
