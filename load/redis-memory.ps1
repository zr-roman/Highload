# How much memory the keys of the antifraud service take in Redis, and what happens at the limit (docs/redis.md, "Memory").
# Fills a Redis of its own, with the version and the limits of deploy/k8s/redis.yaml, with an hour of payments at each
# rate. No load on the services and no hour of waiting: only the keys are written. The container is removed at the end.
# From the repository root, under a minute, more for higher rates:
#   powershell -ExecutionPolicy Bypass -File load\redis-memory.ps1
#   powershell -ExecutionPolicy Bypass -File load\redis-memory.ps1 -Rates "50,500"
# An hour written at once has no expired keys in it, and under a constant load Redis removes them late: they take memory
# for a while longer. -Steady shows that: a constant load with the hour squeezed into a minute (60 times the rate, a
# 60th of the TTL, the same number of live keys), 2.5 minutes per rate. It overstates the effect: keys expire 60 times
# faster than on the stand, and Redis falls further behind.
#   powershell -ExecutionPolicy Bypass -File load\redis-memory.ps1 -Steady -Rates "50,75,100"
param(
    [string] $Rates = "50,100,200",
    [int] $TtlSeconds = 3600,
    [string] $Image = "redis:8.12-alpine",
    [switch] $Steady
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

    $squeeze = 60
    $results = foreach ($rate in $steps) {
        docker exec $name redis-cli flushall | Out-Null
        docker exec $name redis-cli config resetstat | Out-Null
        $empty = Get-Info memory used_memory
        $payments = $rate * $TtlSeconds
        if ($Steady) {
            $ttl = [int]($TtlSeconds / $squeeze)
            $perSecond = $rate * $squeeze
            $peak = 0; $peakProcess = 0; $peakKeys = 0; $first = 0
            $clock = [Diagnostics.Stopwatch]::StartNew()
            while ($clock.Elapsed.TotalSeconds -lt 2.5 * $ttl) {
                # As many payments as the clock says are due, so that a slow docker exec does not lower the rate.
                $due = [int]($clock.Elapsed.TotalSeconds * $perSecond) - $first
                if ($due -lt $perSecond / 2) { Start-Sleep -Milliseconds 50; continue }
                $reply = docker exec $name redis-cli --eval /tmp/fill.lua ',' $first $due $ttl
                if ("$reply".Trim() -ne "$due") { throw "Rate ${rate}: the write failed after $first payments: $reply" }
                $first += $due
                $reached = $first / $clock.Elapsed.TotalSeconds / $squeeze
                $peak = [Math]::Max($peak, (Get-Info memory used_memory))
                $peakProcess = [Math]::Max($peakProcess, (Get-Info memory used_memory_rss))
                $peakKeys = [Math]::Max($peakKeys, [long]("$(docker exec $name redis-cli dbsize)".Trim() -replace '\D'))
            }
            # The limit of the project for dropped iterations: with a slower load there are fewer keys than assumed, and
            # the memory comes out too small.
            if ($reached -lt 0.99 * $rate) { Write-Warning "Rate ${rate}: only $([Math]::Round($reached, 1)) reached" }
            $evicted = Get-Info stats evicted_keys
            [pscustomobject]@{
                ChecksPerSecond  = $rate
                ReachedPerSecond = [Math]::Round($reached, 1)
                LivePayments     = $payments
                PeakUsedMB       = [Math]::Round($peak / 1MB, 1)
                PeakProcessMB    = [Math]::Round($peakProcess / 1MB, 1)
                # Keys above the live ones: expired, but not removed yet. Once Redis drops keys at the limit, the live
                # ones are fewer than calculated, and the difference says nothing about the expired ones.
                PeakExpiredPct   = if ($evicted -gt 0) { "N/A" } else { [Math]::Round(100 * ($peakKeys / 3 / $payments - 1)) }
                EvictedKeys      = $evicted
            }
            continue
        }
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
