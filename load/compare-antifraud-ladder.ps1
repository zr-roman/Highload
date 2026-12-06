#requires -Version 7.0
[CmdletBinding()]
param(
    [switch] $Fresh,
    [string] $Resume,
    [ValidateRange(3, 20)][int] $Pairs = 3,
    [ValidateRange(10, 3600)][int] $Duration = 60,
    [ValidateRange(0, 3600)][int] $Warmup = 60
)

if (!$Fresh) { throw 'Pass -Fresh only on a disposable Matrix stand. Every run clears stand data.' }
$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    docker info --format '{{.ServerVersion}}'
    if ($LASTEXITCODE -ne 0) { throw 'Docker is unavailable.' }
    $folder = if ($Resume) { (Resolve-Path -LiteralPath $Resume).Path } else { Join-Path (Get-Location) ('load/reports/antifraud-ladder-' + (Get-Date -Format 'yyyyMMdd-HHmmss')) }
    if (!$Resume) {
    New-Item -ItemType Directory -Path $folder -ErrorAction Stop | Out-Null
    git rev-parse HEAD | Set-Content -Encoding utf8 (Join-Path $folder 'commit.txt')
    git status --short | Set-Content -Encoding utf8 (Join-Path $folder 'git-status.txt')
    git diff --binary HEAD | Set-Content -Encoding utf8 (Join-Path $folder 'tracked-changes.patch')
    git ls-files --cached --others --exclude-standard | Sort-Object -Unique |
        Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } |
        ForEach-Object { Get-FileHash -LiteralPath $_ -Algorithm SHA256 } |
        Export-Csv -Encoding utf8 (Join-Path $folder 'source-hashes.csv')
    "Each run uses --fresh. Started $(Get-Date -Format o)" | Set-Content -Encoding utf8 (Join-Path $folder 'runs.txt')
    } else {
        if (!(Test-Path -LiteralPath (Join-Path $folder 'results.csv'))) { throw 'Missing results.csv in resume folder.' }
        git rev-parse HEAD | Set-Content -Encoding utf8 (Join-Path $folder 'resume-commit.txt')
        git diff --binary HEAD | Set-Content -Encoding utf8 (Join-Path $folder 'resume-changes.patch')
        "Resumed $(Get-Date -Format o), pairs=$Pairs duration=$Duration warmup=$Warmup" | Add-Content -Encoding utf8 (Join-Path $folder 'runs.txt')
    }
    $rows = [Collections.Generic.List[object]]::new()
    if ($Resume) { Import-Csv (Join-Path $folder 'results.csv') | ForEach-Object { $rows.Add($_) } }
    function Measure-Pairs([int]$Rate, [string]$Left, [string]$Right, [string]$Phase) {
        for ($pair = 1; $pair -le $Pairs; $pair++) {
            $order = if ($pair % 2) { $Left, $Right } else { $Right, $Left }
            foreach ($mode in $order) {
                if (@($rows | Where-Object { $_.Phase -eq $Phase -and [int]$_.Rate -eq $Rate -and [int]$_.Pair -eq $pair -and $_.Mode -eq $mode }).Count) { continue }
                $log = Join-Path $folder "$Phase-$Rate-$pair-$mode.log"
                "$Phase $Rate/s pair $pair $mode $(Get-Date -Format o)" | Tee-Object -FilePath "$folder/runs.txt" -Append
                $flags = @(if ($mode -eq 'http') { '--antifraud' } else { '--antifraud-grpc', '--grpc-channels', $mode.Substring(4) })
                dotnet run --project load/Matrix -c Release -- --fresh --runs 3 --rate $Rate --repeats 1 --duration $Duration --warmup $Warmup @flags 2>&1 |
                    Tee-Object -FilePath $log
                if ($LASTEXITCODE) { throw "Matrix failed. See $log" }
                $path = (Select-String -LiteralPath $log -Pattern '^Done: (.+)table\.md\s*$' | Select-Object -Last 1).Matches[0].Groups[1].Value
                $row = & "$PSScriptRoot/read-antifraud-run.ps1" -Folder $path
                if ($row.Mode -ne $mode -or $row.Rate -ne $Rate) { throw "Unexpected Matrix configuration in $path" }
                $row | Add-Member Phase $Phase
                $row | Add-Member Pair $pair
                $rows.Add($row)
                $row | Export-Csv "$folder/results.csv" -Append -Encoding utf8
                if ($row.Issues -match 'invariants|diagnostics') { throw "Invalid run ($($row.Issues)). See $path" }
            }
        }
    }
    function Stable([int]$Rate, [string]$Mode) {
        $runs = @($rows | Where-Object { $_.Phase -eq 'channels' -and $_.Rate -eq $Rate -and $_.Mode -eq $Mode })
        $runs.Count -eq $Pairs -and !($runs | Where-Object Issues)
    }
    function Passed([int]$Rate) { (Stable $Rate grpc1) -or (Stable $Rate grpc4) }
    $rates = @(300, 600)
    foreach ($rate in $rates) { Measure-Pairs $rate grpc1 grpc4 channels }
    $extra = if (Passed 600) { 800 } elseif (Passed 300) { 450 } else { 150 }
    $rates += $extra
    Measure-Pairs $extra grpc1 grpc4 channels
    $best = $rates | Where-Object { Passed $_ } | Sort-Object -Descending | Select-Object -First 1
    if (!$best) { throw "No stable gRPC rate. See $folder/results.csv" }
    $chosen = if (Stable $best grpc1) { 'grpc1' } else { 'grpc4' }
    "Highest stable rate: $best/s. Selected $chosen." | Tee-Object -FilePath "$folder/runs.txt" -Append
    foreach ($rate in ($rates | Sort-Object)) { Measure-Pairs $rate http $chosen transport }
    $rows | Group-Object Phase, Rate, Mode | ForEach-Object {
        $group = $_.Group
        [pscustomobject]@{
            Phase=$group[0].Phase; Rate=$group[0].Rate; Mode=$group[0].Mode
            Passed=@($group | Where-Object { !$_.Issues }).Count; Runs=$group.Count
            MinDecisionPct=($group.DecisionPct | Measure-Object -Minimum).Minimum
            MaxFailOpenPct=($group.FailOpenPct | Measure-Object -Maximum).Maximum
            MaxP99OtherMs=($group.P99OtherMs | Measure-Object -Maximum).Maximum
            TotalDropped=($group.Dropped | Measure-Object -Sum).Sum
        }
    } | Export-Csv "$folder/summary.csv" -Encoding utf8
    Write-Host "Results: $folder/results.csv"
}
finally {
    Pop-Location
}
