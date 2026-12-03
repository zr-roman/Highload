[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    function Invoke-Dotnet {
        & dotnet @args
        if ($LASTEXITCODE -ne 0) { throw "dotnet $($args[0]) failed ($LASTEXITCODE)" }
    }

    Invoke-Dotnet tool restore
    # A fresh directory prevents previous runs from inflating merged coverage.
    $run = Join-Path $PWD "artifacts/coverage/raw/$([guid]::NewGuid())"
    $report = Join-Path $PWD 'artifacts/coverage/report'
    Invoke-Dotnet test --solution payments-platform.slnx --results-directory $run --coverage --coverage-output-format cobertura
    # MTP may already have combined the per-project reports.
    $merged = Join-Path $run 'merged'
    $inputDir = if (Test-Path "$merged/*.cobertura.xml") { $merged } else { $run }
    $files = @(Get-ChildItem $inputDir -Recurse -Filter '*.xml' | Where-Object {
        ([xml](Get-Content $_.FullName -Raw)).DocumentElement.LocalName -eq 'coverage'
    })
    if (!$files.Count) { throw 'No Cobertura reports found.' }
    $assemblies = 'Payments.Api', 'Ledger.Service', 'History.Service', 'Platform', 'Contracts'
    $filters = ($assemblies | ForEach-Object { "+$_" }) -join ';'
    $thresholds = @(
        '--minimumCoverageThresholds:lineCoverage=90'
        '--minimumCoverageThresholds:branchCoverage=75'
        '--minimumCoverageThresholds:methodCoverage=90'
    )
    Invoke-Dotnet reportgenerator @thresholds "-reports:$($files.FullName -join ';')" "-targetdir:$report" "-assemblyfilters:$filters" '-filefilters:-*/obj/*;-*\obj\*' '-reporttypes:Html;Cobertura;SonarQube;TextSummary;MarkdownSummaryGithub'
    Get-Content "$report/Summary.txt"
    $xml = [xml](Get-Content "$report/Cobertura.xml" -Raw)
    $missing = $assemblies | Where-Object { $_ -notin $xml.coverage.packages.package.name }
    if ($missing) { throw "Missing assemblies in coverage report: $missing" }
    if ($env:GITHUB_STEP_SUMMARY) {
        Get-Content "$report/SummaryGithub.md" | Add-Content $env:GITHUB_STEP_SUMMARY
    }
    Write-Host "HTML: $report/index.html"
}
finally {
    Pop-Location
}
