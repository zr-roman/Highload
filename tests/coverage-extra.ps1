# Run the three non-.NET suites, or just one of them in its CI job.
[CmdletBinding()]
param(
    [ValidateSet('python', 'go', 'frontend')]
    [string[]]$Component = @('python', 'go', 'frontend'),
    [switch]$Race
)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$dirs = @{ python = 'src/antifraud-service'; go = 'src/bank-emulator'; frontend = 'frontend' }

function Invoke-Checked {
    param([string]$Command)
    & $Command @args
    if ($LASTEXITCODE -ne 0) { throw "$Command $($args[0]) failed ($LASTEXITCODE)" }
}

function Assert-GoCoverage([string]$Profile, [int]$Minimum) {
    # Weight blocks by statement count and compare before rounding.
    $total = $covered = 0L
    foreach ($line in (Get-Content $Profile | Select-Object -Skip 1)) {
        if ($line -notmatch ' (\d+) (\d+)$') { throw "Invalid Go coverage record: $line" }
        $total += [long]$Matches[1]
        if ([long]$Matches[2] -gt 0) { $covered += [long]$Matches[1] }
    }
    if (!$total) { throw 'No Go statements in coverage profile.' }
    if ($covered * 100 -lt $Minimum * $total) {
        throw "Go coverage below $Minimum% ($covered of $total statements covered)."
    }
}

foreach ($name in $Component) {
    $outDir = Join-Path $root "artifacts/coverage/$name"
    New-Item -ItemType Directory -Force -Path $outDir | Out-Null
    Push-Location (Join-Path $root $dirs[$name])
    try {
        switch ($name) {
            'python' {
                $previous = $env:COVERAGE_FILE
                try {
                    $env:COVERAGE_FILE = "$outDir/.coverage"
                    Invoke-Checked uv run --locked --with 'pytest-cov==7.0.0' pytest --cov=antifraud --cov-branch --cov-fail-under=95 --cov-precision=2 --cov-report=term-missing "--cov-report=xml:$outDir/coverage.xml" "--cov-report=html:$outDir/html"
                } finally {
                    $env:COVERAGE_FILE = $previous
                }
                $html = "$outDir/html/index.html"
            }
            'go' {
                $flags = @()
                if ($Race) { $flags += '-race' }
                $profile = "$outDir/coverage.out"
                Invoke-Checked go test @flags -covermode=atomic "-coverprofile=$profile" ./...
                Invoke-Checked go tool cover "-func=$profile"
                $html = "$outDir/index.html"
                Invoke-Checked go tool cover "-html=$profile" -o $html
                Assert-GoCoverage $profile 75
            }
            'frontend' {
                # npm.ps1 may reparse the wrapper invocation instead of forwarding its arguments.
                $npm = if ($env:OS -eq 'Windows_NT') { 'npm.cmd' } else { 'npm' }
                if (!(Test-Path 'node_modules/@vitest/coverage-v8/package.json')) { Invoke-Checked $npm ci }
                Invoke-Checked $npm run test:coverage
                $html = "$outDir/index.html"
            }
        }
        if (!(Test-Path $html)) { throw "Missing coverage report: $html" }
        Write-Host "HTML: $html"
    } finally {
        Pop-Location
    }
}
