# Requires PowerShell 7. One Matrix report per invocation, run 3a, one Payments.Api instance.
param([Parameter(Mandatory)][string]$Folder)
$ErrorActionPreference = 'Stop'
function Read-Report($suffix) {
    Get-Content -LiteralPath (Join-Path $Folder "run-3a$suffix.json") -Raw | ConvertFrom-Json -AsHashtable
}
$s = Read-Report '-summary'
$d = Read-Report '-antifraud'
$m = (Read-Report '').metrics
$client = @($d.samples | Where-Object pid -eq 0)
$workers = @($d.samples | Where-Object pid -ne 0 | Group-Object pid)
$seconds = $d.end - $d.first
function Sum-Key($rows, $key) {
    $total = 0L
    foreach ($row in $rows) { $total += $row.counts[$key] }
    $total
}
function Complete($rows) {
    ($rows.second | Sort-Object -Unique | Measure-Object).Count -eq $seconds
}
$decided = (Sum-Key $client RequestAllow) + (Sum-Key $client RequestDeny)
$total = $decided + (Sum-Key $client RequestUnknown)
$protocol = if ($s.Grpc) { 'grpc' } else { 'http' }
$distribution = foreach ($w in $workers) { "$($w.Name)=$(Sum-Key $w.Group $protocol)" }
$peak = ($client | ForEach-Object { $_.counts.http2 } | Measure-Object -Maximum).Maximum
$lag = ($d.samples | ForEach-Object { $_.counts.lagUs } | Measure-Object -Maximum).Maximum
$incomplete = @($workers | Where-Object { !(Complete $_.Group) })
$cpu = Get-Content -LiteralPath (Join-Path $Folder 'run-3a-antifraud-cpu.log') -Raw
function Median-Cores([string]$name) {
    $values = @([regex]::Matches($cpu, "([0-9.]+)% $name\b") |
        Select-Object -Skip 1 | ForEach-Object { [double]$_.Groups[1].Value / 100 } | Sort-Object)
    if ($values.Count) { $values[[math]::Floor($values.Count / 2)] }
}
$issues = @(
    if ($d.invalid -or $seconds -lt 1 -or !(Complete $client) -or $workers.Count -ne 4 -or $incomplete.Count -or !$total -or
        !(Sum-Key $d.samples $protocol) -or ($s.Grpc -and !$peak)) { 'diagnostics' }
    if ($s.Invariants -ne $true) { 'invariants' }
    if ($s.CrossedThresholds.Count) { 'thresholds' }
    if ($s.Dropped) { 'dropped' }
    if ($m.iterations.rate -lt 0.99 * $s.Rate) { 'rate' }
    if ($s.OverLimit) { 'overLimit' }
    if (!$s.Made -or $s.FailOpen / $s.Made -gt 0.01) { 'failOpen' }
    if (!$total -or $decided / $total -lt 0.99) { 'decisions' }
)
[pscustomobject]@{
    Rate=$s.Rate; Mode=if ($s.Grpc) { "grpc$($s.GrpcChannels)" } else { 'http' }
    Actual=[math]::Round($m.iterations.rate,2); Dropped=$s.Dropped; P99OtherMs=$s.P99Other
    DecisionPct=if ($total) { 100 * $decided / $total }; RequestChecks=$total
    FailOpenPct=if ($s.Made) { 100 * $s.FailOpen / $s.Made }
    Attempts=Sum-Key $client attempt; Retries=Sum-Key $client retry; Rejected=Sum-Key $client breakerRejected
    Deadline=Sum-Key $client deadline; Timeout=Sum-Key $client pipelineTimeout; Cancelled=Sum-Key $client httpCancelled
    PeakHttp2=$peak; WorkerCalls=$distribution -join ' '; MaxLagMs=if ($null -ne $lag) { $lag / 1000 }
    RedisCores=Median-Cores 'payments-redis'; KafkaCores=Median-Cores 'payments-kafka'
    AntifraudCores=$s.AntifraudCores; Issues=$issues -join ','; Report=$Folder
}
