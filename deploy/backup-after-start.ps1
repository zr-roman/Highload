# Base backup of PostgreSQL after the start of the k3d stand, if the last one is older than a day.
#
# The laptop is usually off at 03:00 UTC, the time of the daily backup (deploy/k8s/backups.yaml). CloudNativePG then
# starts the missed backup as soon as the cluster is up, while PostgreSQL and the store may still be starting. All six
# failed backups between 24 November and 28 December 2026 had started off schedule, the last one 18 seconds after a node
# came up; nothing tried again on those days. This script waits until the stand can really take a backup, and takes one.
#
#   k3d cluster start highload
#   .\deploy\backup-after-start.ps1                  # does nothing if there is a backup of the last 24 hours
#   .\deploy\backup-after-start.ps1 -MaxAgeHours 0   # a backup now, whatever the age of the last one
#
# Exit code 0: there is a fresh backup, an old one or the one just taken. Otherwise the script stops with an error.
# A backup that completed is not yet a backup that restores: load/backup-drill.ps1 checks that.

param(
    [ValidateRange(0, 8760)] [double]$MaxAgeHours = 24,
    # From "k3d cluster start" to a healthy PostgreSQL took about 7 minutes on 28 December 2026.
    [ValidateRange(1, 7200)] [int]$ReadySeconds = 900,
    # The backup of 28 December 2026 took two and a half minutes.
    [ValidateRange(1, 7200)] [int]$BackupSeconds = 900,
    [ValidateRange(0, 60)] [int]$PollSeconds = 10,
    # Checks in a row that must find the stand ready: components restart several times while it starts.
    [ValidateRange(1, 60)] [int]$StableChecks = 3,
    # Named, not the current context: a backup must not start in some other cluster.
    [string]$Context = 'k3d-highload',
    [string]$Namespace = 'highload',
    [string]$OperatorNamespace = 'cnpg-system',
    [string]$PostgresCluster = 'pg',
    [string]$ObjectStore = 'pg-backups',
    [string]$StoreDeployment = 'backup-store',
    [int]$StorePort = 9000
)

$ErrorActionPreference = 'Stop'

function Write-Step([string]$text) { Write-Host ('{0:HH:mm:ss}  {1}' -f (Get-Date), $text) }

function Invoke-Kubectl([string[]]$arguments, [string]$stdin) {
    # Windows PowerShell 5.1 turns the stderr of a program into an exception under 'Stop'; the exit code decides here.
    $ErrorActionPreference = 'Continue'
    $all = @('--context', $Context, '--request-timeout=15s') + $arguments
    $output = if ($stdin) { $stdin | & kubectl @all 2>&1 } else { & kubectl @all 2>&1 }
    if ($LASTEXITCODE -ne 0) { throw "kubectl $($arguments[0..3] -join ' '): $(($output | ForEach-Object { "$_" }) -join ' ')" }
    # Without stderr: a warning of kubectl would break the JSON.
    return ($output | Where-Object { $_ -isnot [Management.Automation.ErrorRecord] }) -join "`n"
}

function Read-Json([string[]]$arguments) { return Invoke-Kubectl ($arguments + @('-o', 'json')) | ConvertFrom-Json }

# PowerShell 7 makes a DateTime of a timestamp in JSON, 5.1 leaves a string: the cast takes both.
function Get-LastBackupTime {
    $store = Read-Json @('-n', $Namespace, 'get', 'objectstores.barmancloud.cnpg.io', $ObjectStore)
    $time = $store.status.serverRecoveryWindow.$PostgresCluster.lastSuccessfulBackupTime
    if ($time) { return ([DateTimeOffset]$time).ToUniversalTime() }
    return $null
}

function Test-Fresh($time) { return $null -ne $time -and ([DateTimeOffset]::UtcNow - $time).TotalHours -lt $MaxAgeHours }

function Format-Backup($time) {
    if ($null -eq $time) { return 'no successful backup yet' }
    return 'last successful backup {0:yyyy-MM-dd HH:mm} UTC, {1:n1} h ago' -f $time, ([DateTimeOffset]::UtcNow - $time).TotalHours
}

# Why a backup cannot be taken now; $null when it can.
function Get-Obstacle {
    $deployments = @(
        @{ Namespace = $OperatorNamespace; Name = 'cnpg-cloudnative-pg' },
        @{ Namespace = $OperatorNamespace; Name = 'plugin-barman-cloud' },
        @{ Namespace = $Namespace; Name = $StoreDeployment }
    )
    foreach ($item in $deployments) {
        $deployment = Read-Json @('-n', $item.Namespace, 'get', 'deployment', $item.Name)
        if ([int]$deployment.status.availableReplicas -lt 1) { return "$($item.Name) is not available" }
    }

    $cluster = Read-Json @('-n', $Namespace, 'get', 'clusters.postgresql.cnpg.io', $PostgresCluster)
    $ready = [int]$cluster.status.readyInstances
    if ($ready -ne [int]$cluster.spec.instances) { return "PostgreSQL: $ready of $($cluster.spec.instances) instances ready" }
    $archiving = @($cluster.status.conditions | Where-Object { $_.type -eq 'ContinuousArchiving' })
    if ($archiving.Count -ne 1 -or $archiving[0].status -ne 'True') { return 'the WAL archive is not working' }

    # The missed daily backup may be running right now: a second one beside it would only slow both down.
    $backups = Read-Json @('-n', $Namespace, 'get', 'backups.postgresql.cnpg.io')
    $running = @($backups.items | Where-Object {
        $_.spec.cluster.name -eq $PostgresCluster -and $_.status.phase -notin @('completed', 'failed') })
    if ($running.Count -gt 0) { return "backup $($running[0].metadata.name) is still running" }

    # Right after a start Kubernetes still shows the statuses from before the stop, all of them healthy. So ask the
    # instances themselves, and from each of them the store: any replica may be chosen for the backup.
    $probe = "pg_isready -q && timeout 5 bash -c '</dev/tcp/$StoreDeployment/$StorePort'"
    foreach ($pod in $cluster.status.instanceNames) {
        try { Invoke-Kubectl @('-n', $Namespace, 'exec', $pod, '-c', 'postgres', '--', 'bash', '-c', $probe) | Out-Null }
        catch { return "$pod does not answer or does not reach $StoreDeployment" }
    }
    return $null
}

# 1. Wait for the stand. A fresh backup ends the script at any point: the daily one may complete while it waits.
$watch = [Diagnostics.Stopwatch]::StartNew()
$stable = 0
$shown = ''
while ($true) {
    try {
        $last = Get-LastBackupTime
        if (Test-Fresh $last) { Write-Step "Nothing to do: $(Format-Backup $last)."; return }
        $obstacle = Get-Obstacle
    }
    # While the stand starts, the API server does not answer or does not know a kind yet: that is waiting, not failure.
    catch { $obstacle = $_.Exception.Message }

    if ($obstacle) { $stable = 0 } else { $stable++ }
    if ($stable -ge $StableChecks) { break }
    $state = if ($obstacle) { "Waiting: $obstacle" } else { 'The stand is ready, checking that it stays so' }
    if ($state -ne $shown) { Write-Step $state; $shown = $state }
    if ($watch.Elapsed.TotalSeconds -ge $ReadySeconds) {
        throw "No backup taken: the stand was not ready in $ReadySeconds s. Last state: $state"
    }
    Start-Sleep -Seconds $PollSeconds
}
Write-Step "The stand is ready; $(Format-Backup $last)."

# 2. The backup, the same way as the daily one.
$name = 'pg-after-start-{0:yyyyMMddHHmmss}' -f [DateTime]::UtcNow
$manifest = @"
apiVersion: postgresql.cnpg.io/v1
kind: Backup
metadata:
  name: $name
spec:
  cluster:
    name: $PostgresCluster
  method: plugin
  pluginConfiguration:
    name: barman-cloud.cloudnative-pg.io
"@
Invoke-Kubectl @('-n', $Namespace, 'create', '-f', '-') $manifest | Out-Null
Write-Step "Backup $name started."

$watch.Restart()
while ($true) {
    # One unanswered request does not mean that the backup failed.
    try { $status = (Read-Json @('-n', $Namespace, 'get', 'backups.postgresql.cnpg.io', $name)).status }
    catch { Write-Step "Cannot read the backup, trying again: $($_.Exception.Message)"; $status = $null }

    if ($status.phase -eq 'completed') { break }
    if ($status.phase -eq 'failed') {
        $pod = $status.instanceID.podName
        throw "Backup $name failed: $($status.error). The reason is in the log, until the pod restarts: " +
            "kubectl --context $Context -n $Namespace logs $pod -c plugin-barman-cloud --since=15m"
    }
    if ($watch.Elapsed.TotalSeconds -ge $BackupSeconds) {
        throw "Backup $name did not finish in $BackupSeconds s, last phase '$($status.phase)'. It may still be running."
    }
    Start-Sleep -Seconds $PollSeconds
}
Write-Step ('Backup {0} completed in {1:n0} s.' -f $name, $watch.Elapsed.TotalSeconds)
