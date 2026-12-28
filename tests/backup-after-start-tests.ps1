# Tests of deploy/backup-after-start.ps1 without a cluster: a function named kubectl answers instead of the program.
$ErrorActionPreference = 'Stop'
$script = Join-Path $PSScriptRoot '../deploy/backup-after-start.ps1'
$global:backupTest = $null

function global:kubectl {
    $test = $global:backupTest
    $global:LASTEXITCODE = 0
    if ($args[0] -ne '--context' -or $args[1] -ne 'k3d-highload') { throw "No context in: $($args -join ' ')" }
    if ($args -contains 'objectstores.barmancloud.cnpg.io') {
        $test.Polls++
        if ($test.Scenario -eq 'api-starting' -and $test.Polls -le 2) { $global:LASTEXITCODE = 1; return 'connection refused' }
        $hours = $test.AgeHours
        if ($test.Scenario -eq 'daily-finishes' -and $test.Polls -ge 3) { $hours = 0 }
        $window = if ($null -eq $hours) { @{} } else {
            @{ pg = @{ lastSuccessfulBackupTime = [DateTime]::UtcNow.AddHours(-$hours).ToString('yyyy-MM-ddTHH:mm:ssZ') } } }
        return @{ status = @{ serverRecoveryWindow = $window } } | ConvertTo-Json -Depth 5
    }
    if ($args -contains 'deployment') {
        $available = if ($test.Scenario -eq 'store-down' -and $args -contains 'backup-store') { 0 } else { 1 }
        return @{ status = @{ availableReplicas = $available } } | ConvertTo-Json
    }
    if ($args -contains 'clusters.postgresql.cnpg.io') {
        $ready = if ($test.Scenario -eq 'replica-down' -or ($test.Scenario -eq 'flapping' -and $test.Polls -eq 3)) { 2 } else { 3 }
        $archiving = if ($test.Scenario -eq 'archive-down') { 'False' } else { 'True' }
        return @{ spec = @{ instances = 3 }; status = @{ readyInstances = $ready; instanceNames = @('pg-1', 'pg-2', 'pg-3')
            conditions = @(@{ type = 'ContinuousArchiving'; status = $archiving }) } } | ConvertTo-Json -Depth 5
    }
    if ($args -contains 'exec') {
        if ($test.Scenario -eq 'stale-status' -and $args -contains 'pg-3') { $global:LASTEXITCODE = 1; return 'container not found' }
        return
    }
    if ($args -contains 'create') {
        $test.Manifest = @($input) -join "`n"
        $test.CreatedAtPoll = $test.Polls
        return
    }
    if ($args -contains 'backups.postgresql.cnpg.io') {
        if ("$args" -match 'pg-after-start-') {
            $test.BackupReads++
            if ($test.Scenario -eq 'lost-answer' -and $test.BackupReads -eq 1) { $global:LASTEXITCODE = 1; return 'timeout' }
            $phase = if ($test.Scenario -eq 'backup-fails') { 'failed' } elseif ($test.Scenario -eq 'backup-hangs') { 'started' }
                elseif ($test.BackupReads -le 2) { 'started' } else { 'completed' }
            return @{ status = @{ phase = $phase; error = 'exit status 1'; instanceID = @{ podName = 'pg-3' } } } | ConvertTo-Json -Depth 5
        }
        $phase = if ($test.Scenario -in @('daily-hangs', 'daily-finishes')) { 'started' } else { 'failed' }
        return @{ items = @(@{ metadata = @{ name = 'pg-daily-1' }; spec = @{ cluster = @{ name = 'pg' } }; status = @{ phase = $phase } }) } |
            ConvertTo-Json -Depth 6
    }
    throw "Unexpected call: kubectl $($args -join ' ')"
}

function Invoke-Scenario([string]$scenario, $ageHours, [hashtable]$parameters = @{}) {
    $global:backupTest = @{ Scenario = $scenario; AgeHours = $ageHours; Polls = 0; BackupReads = 0; Manifest = $null; CreatedAtPoll = 0; Error = '' }
    try { & $script -PollSeconds 0 @parameters 6>$null } catch { $global:backupTest.Error = $_.Exception.Message }
    return $global:backupTest
}

function Assert-That([string]$name, [bool]$condition, $test) {
    if (-not $condition) { throw "${name}: created at poll $($test.CreatedAtPoll) of $($test.Polls), error '$($test.Error)'" }
}

try {
    $t = Invoke-Scenario 'ok' 5
    Assert-That 'A fresh backup is not repeated' (-not $t.Manifest -and -not $t.Error) $t

    $t = Invoke-Scenario 'ok' 30
    Assert-That 'An old backup leads to a new one after three good checks' ($t.CreatedAtPoll -eq 3 -and -not $t.Error) $t
    Assert-That 'The backup goes through the plugin' ($t.Manifest -match 'kind: Backup' -and $t.Manifest -match 'name: barman-cloud\.cloudnative-pg\.io') $t

    $t = Invoke-Scenario 'ok' $null
    Assert-That 'No backup at all counts as an old one' ($t.Manifest -and -not $t.Error) $t

    $t = Invoke-Scenario 'ok' 1 @{ MaxAgeHours = 0 }
    Assert-That 'MaxAgeHours 0 always takes a backup' ($t.Manifest -and -not $t.Error) $t

    $t = Invoke-Scenario 'api-starting' 30
    Assert-That 'A silent API server is waited for' ($t.CreatedAtPoll -eq 5 -and -not $t.Error) $t

    $t = Invoke-Scenario 'flapping' 30
    Assert-That 'A restart starts the count of good checks again' ($t.CreatedAtPoll -eq 6 -and -not $t.Error) $t

    $t = Invoke-Scenario 'daily-finishes' 30
    Assert-That 'The daily backup that completes meanwhile is enough' (-not $t.Manifest -and -not $t.Error) $t

    $t = Invoke-Scenario 'lost-answer' 30
    Assert-That 'One unanswered request does not end the wait for the backup' ($t.Manifest -and -not $t.Error) $t

    $notReady = [ordered]@{
        'store-down'   = 'backup-store is not available'
        'replica-down' = '2 of 3 instances ready'
        'archive-down' = 'the WAL archive is not working'
        'daily-hangs'  = 'backup pg-daily-1 is still running'
        'stale-status' = 'pg-3 does not answer'
    }
    foreach ($scenario in $notReady.Keys) {
        $t = Invoke-Scenario $scenario 30 @{ ReadySeconds = 1 }
        Assert-That $scenario (-not $t.Manifest -and $t.Error.Contains($notReady[$scenario])) $t
    }

    $t = Invoke-Scenario 'backup-fails' 30
    Assert-That 'A failed backup is an error that names the pod' ($t.Error -match 'failed: exit status 1' -and $t.Error -match 'logs pg-3') $t

    $t = Invoke-Scenario 'backup-hangs' 30 @{ BackupSeconds = 1 }
    Assert-That 'A backup that hangs is an error' ($t.Error -match 'did not finish in 1 s') $t

    Write-Host 'Backup after start scenarios passed.'
} finally {
    Remove-Item Function:global:kubectl -ErrorAction SilentlyContinue
    Remove-Variable backupTest -Scope Global -ErrorAction SilentlyContinue
}
