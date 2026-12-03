[CmdletBinding()]
param([ValidateSet('Both','Direct','Matrix')] [string] $Series = 'Both')
$ErrorActionPreference = 'Stop'
Push-Location "$PSScriptRoot/.."
try {
    docker info --format '{{.ServerVersion}}'
    if ($LASTEXITCODE) { throw 'Docker unavailable' }
    foreach ($pair in 1..3) {
        $order = if ($pair -eq 2) { 'grpc','http' } else { 'http','grpc' }
        foreach ($mode in $order) {
            Write-Host "Pair $pair / $mode"
            if ($Series -ne 'Matrix') {
                $flags = @('--workers','4','--rates','300,600,1000','--duration','60','--warmup','15','--repeats','1')
                if ($mode -eq 'grpc') { $flags += '--grpc' }
                dotnet run --project load/AntifraudBench -c Release -- @flags
                if ($LASTEXITCODE) { throw "Direct failed ($pair / $mode)" }
            }
            if ($Series -ne 'Direct') {
                $flag = if ($mode -eq 'grpc') { '--antifraud-grpc' } else { '--antifraud' }
                dotnet run --project load/Matrix -c Release -- --fresh --runs 3 --repeats 1 --duration 60 $flag
                if ($LASTEXITCODE) { throw "Matrix failed ($pair / $mode)" }
            }
        }
    }
} finally {
    Pop-Location
}
