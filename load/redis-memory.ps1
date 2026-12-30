# How much memory the keys of the antifraud service take in Redis, and what happens at the limit (docs/redis.md, "Memory").
# Fills a Redis of its own, with the version and the limits of deploy/k8s/redis.yaml, with an hour of payments at each
# rate. No load on the services and no hour of waiting: only the keys are written. The container is removed at the end.
# From the repository root, under a minute, more for higher rates:
#   powershell -ExecutionPolicy Bypass -File load\redis-memory.ps1
#   powershell -ExecutionPolicy Bypass -File load\redis-memory.ps1 -Rates "50,500"
param(
    [string] $Rates = "50,100,200",
    [int] $TtlSeconds = 3600,
    [string] $Image = "redis:8.12-alpine"
)

$ErrorActionPreference = "Stop"
$steps = @($Rates -split '[,\s]+' | Where-Object { $_ } | ForEach-Object { [int]$_ })
$name = "redis-memory-probe"
$batch = 5000

function Get-Info([string] $section, [string] $field) {
    $line = docker exec $name redis-cli info $section | Where-Object { $_ -match "^${field}:" }
    if (-not $line) { throw "Redis gave no $field" }
    [long]($line.Trim() -split ':')[1]
}

docker run -d --name $name --memory 256m --memory-swap 256m $Image sh -c `
    "exec redis-server --save '' --appendonly no --maxmemory 192mb --maxmemory-policy volatile-lru" | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Cannot start ${name}: is Docker running, is a container of this name left over?" }

try {
    docker cp (Join-Path $PSScriptRoot "redis-memory.lua") "${name}:/tmp/fill.lua" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Cannot copy redis-memory.lua into $name" }
    Start-Sleep -Seconds 1

    $results = foreach ($rate in $steps) {
        docker exec $name redis-cli flushall | Out-Null
        docker exec $name redis-cli config resetstat | Out-Null
        $empty = Get-Info memory used_memory
        $payments = $rate * $TtlSeconds
        for ($first = 0; $first -lt $payments; $first += $batch) {
            $count = [Math]::Min($batch, $payments - $first)
            $reply = docker exec $name redis-cli --eval /tmp/fill.lua ',' $first $count $TtlSeconds
            if ("$reply".Trim() -ne "$count") {
                $killed = docker inspect -f '{{.State.OOMKilled}}' $name
                throw "Rate ${rate}: the write failed after $first payments (OOMKilled: $killed): $reply"
            }
        }
        $used = Get-Info memory used_memory
        [pscustomobject]@{
            ChecksPerSecond = $rate
            Payments        = $payments
            UsedMB          = [Math]::Round($used / 1MB, 1)
            ProcessMB       = [Math]::Round((Get-Info memory used_memory_rss) / 1MB, 1)
            # Of the three keys together; without meaning once keys were dropped.
            BytesPerPayment = [Math]::Round(($used - $empty) / $payments)
            EvictedKeys     = Get-Info stats evicted_keys
        }
    }
    # Out-String: without a console, as in CI, Format-Table alone may print nothing.
    $results | Format-Table -AutoSize | Out-String -Width 120
}
finally {
    docker rm -f $name | Out-Null
}
