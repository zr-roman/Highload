param([Parameter(Mandatory)] [string]$ReportDirectory)
$ErrorActionPreference = 'Stop'
function Read-Result([string]$Path) {
    $lines = @(Get-Content -LiteralPath $Path | Where-Object { $_ -like 'PROFILE_RESULT *' })
    if ($lines.Count -ne 1) { throw "Expected one result in $Path" }
    return ($lines[0].Substring('PROFILE_RESULT '.Length) | ConvertFrom-Json)
}
function P99($Values) {
    $sorted = @($Values | Sort-Object)
    if (-not $sorted.Count) { return $null }
    return [Math]::Round(1000 * [double]$sorted[[Math]::Ceiling($sorted.Count * 0.99)-1], 3)
}
$summaries = @()
foreach ($file in Get-ChildItem -LiteralPath $ReportDirectory -Filter 'profile_*-driver.out' | Sort-Object Name) {
    $prefix = $file.FullName -replace '-driver\.out$', ''
    if (-not (Test-Path -LiteralPath "$prefix-final.txt")) { Write-Warning "Skipping incomplete profile $([IO.Path]::GetFileName($prefix))."; continue }
    $driver = Read-Result $file.FullName
    $claims = @(); $finishes = @(); $locks = @(); $acquires = @(); $workers = @()
    foreach ($workerFile in Get-ChildItem -Path "$prefix-worker-*.out") {
        $w = Read-Result $workerFile.FullName; $workers += $w
        $claims += @($w.claim_seconds); $finishes += @($w.finish_seconds)
        $locks += @($w.lock_seconds.claim) + @($w.lock_seconds.finish)
        $acquires += @($w.pool_seconds.claim) + @($w.pool_seconds.finish)
    }
    if ($workers.Count -eq 0) { throw "No worker results for $prefix" }
    $normalErrors = ($workers | Measure-Object -Property errors -Sum).Sum
    $hotTimeouts = ($workers | Measure-Object -Property expected_hot_timeouts -Sum).Sum
    $samples = @($driver.samples)
    $late = @($samples | Where-Object { $_.seconds -ge $driver.duration_seconds / 2 })
    $busy = @($samples | Where-Object { $_.hot_busy -gt 0 }).Count
    $final = @{}; foreach ($line in Get-Content "$prefix-final.txt") { $parts=$line -split '\|'; if($parts.Count -eq 2){$final[$parts[0]]=[int]$parts[1]} }
    $lastSample = if ($samples.Count) { $samples[-1] } else { $null }
    $serverLocks = @()
    if (Test-Path -LiteralPath "$prefix-server-lock.txt") {
        foreach ($line in Get-Content "$prefix-server-lock.txt") {
            if ($line -match 'duration:\s+([\d.]+) ms.*pg_advisory_xact_lock\(727065310605\)') {
                $serverLocks += [double]::Parse($Matches[1], [Globalization.CultureInfo]::InvariantCulture) / 1000
            }
        }
    }
    $generatorValid = ($driver.created -eq $driver.planned -and $driver.errors -eq 0 -and $normalErrors -eq 0)
    $isHot = $prefix -match '_hot$'
    $enoughSamples = $samples.Count -ge ([Math]::Floor([double]$driver.duration_seconds / 7) - 1)
    $hotObserved = -not $isHot -or ($samples.Count -gt 0 -and $busy -eq $samples.Count -and $hotTimeouts -gt 0)
    $serverComplete = ($serverLocks.Count -eq $locks.Count -and $locks.Count -gt 0)
    $delivered = if ($final.ContainsKey('delivered')) { $final.delivered } else { 0 }
    $summaries += [pscustomobject]@{
        profile = [IO.Path]::GetFileName($prefix); replicas = $workers.Count
        duration_seconds = [Math]::Round([double]$driver.duration_seconds,2); planned = $driver.planned; created = $driver.created
        generator_missed = [int]$driver.planned - [int]$driver.created; generator_errors = $driver.errors
        input_per_second = [Math]::Round([double]$driver.created / [double]$driver.duration_seconds, 3)
        output_per_second = if ($lastSample -and $lastSample.seconds -gt 0) { [Math]::Round([double]$lastSample.delivered / [double]$lastSample.seconds, 3) } else { $null }
        worker_errors = $normalErrors; expected_hot_timeouts = $hotTimeouts
        claim_p99_ms = P99 $claims; finish_p99_ms = P99 $finishes; lock_p99_ms = P99 $locks; pool_p99_ms = P99 $acquires
        server_lock_p99_ms = P99 $serverLocks; server_lock_samples = $serverLocks.Count
        server_log_complete = $serverComplete
        lock_samples = $locks.Count; pool_samples = $acquires.Count; queue_samples = $samples.Count
        hot_busy_samples = $busy; pending_late = @($late | ForEach-Object { $_.pending }); oldest_late_seconds = @($late | ForEach-Object { $_.oldest_seconds })
        final_statuses = $final
        valid_generator = $generatorValid; hot_observed = $hotObserved
        valid_measurements = ($generatorValid -and $serverComplete -and $enoughSamples -and $hotObserved -and $delivered -eq $driver.created)
    }
}
if (-not $summaries.Count) { throw 'No completed profiles found.' }
$summaries | ConvertTo-Json -Depth 20 | Set-Content -LiteralPath (Join-Path $ReportDirectory 'summary.json')
$summaries | Format-Table profile,replicas,planned,created,generator_missed,worker_errors,claim_p99_ms,finish_p99_ms,server_lock_p99_ms,lock_p99_ms,pool_p99_ms,hot_busy_samples,queue_samples -AutoSize
Write-Host 'Check queue trends and resources before accepting a result; valid_measurements is necessary but not sufficient.'
