[CmdletBinding()]
param(
    [ValidateRange(1, 20)][int] $Pairs = 3,
    [ValidateRange(10, 3600)][int] $Duration = 60,
    [ValidateRange(0, 3600)][int] $Warmup = 60
)

$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    docker info --format '{{.ServerVersion}}'
    if ($LASTEXITCODE -ne 0) { throw 'Docker is unavailable.' }
    $folder = Join-Path (Get-Location) ('load/reports/grpc-channels-' + (Get-Date -Format 'yyyyMMdd-HHmmss'))
    New-Item -ItemType Directory -Path $folder -ErrorAction Stop | Out-Null
    git rev-parse HEAD | Set-Content -Encoding utf8 (Join-Path $folder 'commit.txt')
    git status --short | Set-Content -Encoding utf8 (Join-Path $folder 'git-status.txt')
    git diff --binary HEAD | Set-Content -Encoding utf8 (Join-Path $folder 'tracked-changes.patch')
    git ls-files --cached --others --exclude-standard | Sort-Object -Unique |
        Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } |
        ForEach-Object { Get-FileHash -LiteralPath $_ -Algorithm SHA256 } |
        Export-Csv -NoTypeInformation -Encoding utf8 (Join-Path $folder 'source-hashes.csv')
    "Each run uses --fresh. Started $(Get-Date -Format o)" | Set-Content -Encoding utf8 (Join-Path $folder 'runs.txt')
    for ($pair = 1; $pair -le $Pairs; $pair++) {
        $order = if ($pair % 2 -eq 0) { @(4, 1) } else { @(1, 4) }
        foreach ($channels in $order) {
            $log = Join-Path $folder "pair-$pair-channels-$channels.log"
            "Pair $pair, channels $channels, $(Get-Date -Format o)" | Tee-Object -FilePath (Join-Path $folder 'runs.txt') -Append
            dotnet run --project load/Matrix -c Release -- --fresh --runs 3 --repeats 1 --duration $Duration --warmup $Warmup --antifraud-grpc --grpc-channels $channels 2>&1 | Tee-Object -FilePath $log
            if ($LASTEXITCODE -ne 0) { throw "Matrix failed in pair $pair with $channels channels. See $log." }
        }
    }
    Write-Host "Experiment logs and source hashes: $folder"
}
finally {
    Pop-Location
}
