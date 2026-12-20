<#
.SYNOPSIS
    Checks every library the application really uses (the full resolved runtime classpath, including
    transitive libraries) against the OSV vulnerability database (https://osv.dev).

.DESCRIPTION
    1. Asks Gradle for the resolved runtime libraries (group:artifact:version).
    2. Sends them to the OSV API (https://api.osv.dev, free, no account needed).
    3. Prints every known advisory with severity, CVE number and the version that fixes it.
    4. Advisories listed in scripts\accepted-risks.txt are shown as ACCEPTED and do not fail the check.

    Exit code: 0 = nothing open, 1 = open advisories found, 2 = the check itself failed (for example no network).

.EXAMPLE
    .\scripts\check-vulnerabilities.ps1
    .\scripts\check-vulnerabilities.ps1 -FailOn HIGH     # only HIGH and CRITICAL make the check fail
#>
param(
    [ValidateSet('LOW', 'MODERATE', 'HIGH', 'CRITICAL')]
    [string]$FailOn = 'LOW'
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

$projectDir = Split-Path -Parent $PSScriptRoot
$acceptedFile = Join-Path $PSScriptRoot 'accepted-risks.txt'
$rank = @{ 'LOW' = 1; 'MODERATE' = 2; 'HIGH' = 3; 'CRITICAL' = 4 }

# --- 1. accepted risks: lines like "GHSA-xxxx-xxxx-xxxx  reason", "#" starts a comment -----------------
$accepted = @{}
if (Test-Path $acceptedFile) {
    foreach ($line in Get-Content $acceptedFile) {
        if ($line -match '^\s*(GHSA-[\w-]+)\s*(.*)$') { $accepted[$Matches[1]] = $Matches[2] }
    }
}

# --- 2. resolved libraries from Gradle ---------------------------------------------------------------
$initScript = Join-Path $env:TEMP 'print-deps-init.gradle'
$depsFile = Join-Path $env:TEMP 'resolved-deps.txt'
Remove-Item $depsFile -ErrorAction SilentlyContinue
@'
allprojects {
    tasks.register('printDeps') {
        doLast {
            def lines = project.configurations.runtimeClasspath.resolvedConfiguration.resolvedArtifacts.collect {
                "${it.moduleVersion.id.group}:${it.moduleVersion.id.name}:${it.moduleVersion.id.version}"
            }.unique().sort()
            new File(System.getProperty('depsOut')).text = lines.join('\n')
        }
    }
}
'@ | Set-Content $initScript -Encoding ASCII

Write-Host 'Resolving the libraries with Gradle ...'
Push-Location $projectDir
try {
    & .\gradlew.bat -I $initScript printDeps "-DdepsOut=$($depsFile.Replace('\', '/'))" --no-daemon --console=plain -q
} finally {
    Pop-Location
}
if (-not (Test-Path $depsFile)) { Write-Error 'Gradle did not produce the library list.'; exit 2 }
$deps = Get-Content $depsFile | Where-Object { $_ -match '^[^:]+:[^:]+:[^:]+$' }
Write-Host "Checking $($deps.Count) libraries against OSV ..."

# --- 3. ask OSV (one request for all libraries) ------------------------------------------------------
$queries = $deps | ForEach-Object {
    $p = $_.Split(':')
    @{ package = @{ name = "$($p[0]):$($p[1])"; ecosystem = 'Maven' }; version = $p[2] }
}
try {
    $body = @{ queries = @($queries) } | ConvertTo-Json -Depth 6 -Compress
    $resp = Invoke-RestMethod -Uri 'https://api.osv.dev/v1/querybatch' -Method Post -ContentType 'application/json' -Body $body
} catch {
    Write-Host "OSV could not be reached: $($_.Exception.Message)" -ForegroundColor Red
    exit 2
}

# --- 4. details per advisory, print, decide the exit code -------------------------------------------
$cache = @{}
$open = 0
$acceptedCount = 0
for ($i = 0; $i -lt $deps.Count; $i++) {
    $ids = @()
    foreach ($v in @($resp.results[$i].vulns)) { if ($v -and $v.id) { $ids += $v.id } }
    if ($ids.Count -eq 0) { continue }

    $libName = $deps[$i].Substring(0, $deps[$i].LastIndexOf(':'))
    Write-Host ''
    Write-Host "== $($deps[$i])" -ForegroundColor Yellow
    foreach ($id in $ids) {
        if (-not $cache.ContainsKey($id)) {
            try { $cache[$id] = Invoke-RestMethod -Uri "https://api.osv.dev/v1/vulns/$id" } catch { $cache[$id] = $null }
        }
        $v = $cache[$id]
        $sev = 'MODERATE'
        $cve = ''
        $fixed = @()
        $summary = ''
        if ($v) {
            if ($v.database_specific -and $v.database_specific.severity) { $sev = $v.database_specific.severity.ToUpper() }
            $cve = ($v.aliases | Where-Object { $_ -like 'CVE-*' } | Select-Object -First 1)
            $summary = $v.summary
            foreach ($a in $v.affected) {
                if ($a.package.name -eq $libName) {
                    foreach ($r in $a.ranges) { foreach ($e in $r.events) { if ($e.fixed) { $fixed += $e.fixed } } }
                }
            }
        }
        $line = ('   [{0,-8}] {1} {2} | fixed in: {3} | {4}' -f $sev, $id, $cve, (($fixed | Select-Object -Unique) -join ', '), $summary)
        if ($accepted.ContainsKey($id)) {
            $acceptedCount++
            Write-Host ($line + "`n              ACCEPTED: " + $accepted[$id]) -ForegroundColor DarkGray
        } elseif ($rank[$sev] -ge $rank[$FailOn]) {
            $open++
            Write-Host $line -ForegroundColor Red
        } else {
            Write-Host $line
        }
    }
}

Write-Host ''
Write-Host "Result: $open open advisories at level $FailOn or higher, $acceptedCount accepted." -ForegroundColor Cyan
if ($open -gt 0) { exit 1 }
exit 0
