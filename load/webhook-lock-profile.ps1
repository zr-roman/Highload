<#
Runs an isolated storage-and-HTTP profile in temporary k3d Pods.
It creates and deletes its own namespace and synthetic database only.
#>
param(
    [ValidateRange(3,900)] [int]$Seconds = 300,
    [ValidateRange(1,20)] [int]$Repeats = 3,
    [ValidateRange(1,100)] [int]$Rate = 5,
    [ValidateRange(0,2)] [int]$ReplicaCount = 0,
    [ValidateSet('both','base','hot')] [string]$Profile = 'both',
    [switch]$ReverseOrder,
    [ValidatePattern('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$')] [string]$Namespace = 'webhook-lock-profile',
    [ValidatePattern('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$')] [string]$Node = 'k3d-highload-agent-0'
)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$stamp = [DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss')
$report = Join-Path $root "load/reports/webhook-lock-profile-$stamp"
$binary = Join-Path $env:TEMP "webhook-profile-$stamp.test"
$processes = [System.Collections.Generic.List[object]]::new()
$created = $false
New-Item -ItemType Directory -Path $report | Out-Null
function Invoke-Kube([string[]]$Arguments) {
    & kubectl @Arguments
    if ($LASTEXITCODE -ne 0) { throw "kubectl failed (exit $LASTEXITCODE)" }
}
function Copy-Binary([string]$Pod) {
    cmd /c "kubectl -n $Namespace exec -i $Pod -- sh -c `"cat > /tmp/profile.test && chmod 755 /tmp/profile.test`" < `"$binary`""
    if ($LASTEXITCODE -ne 0) { throw "Cannot copy test binary to $Pod" }
}
function Assert-FreeSpace {
    $drives = @('C', ([IO.Path]::GetPathRoot($root).Substring(0,1))) | Select-Object -Unique
    foreach ($drive in $drives) {
        $info = Get-PSDrive -Name $drive -ErrorAction Stop
        if ($info.Free -lt 3GB) { throw "Less than 3 GiB free on drive ${drive}: stopping the isolated profile." }
    }
}
function Invoke-Profile([string]$Pod, [string]$Role, [string]$Dsn, [string]$Schema, [string]$Sink, [string]$Hot) {
    $args = @('-n',$Namespace,'exec',$Pod,'--','env','WEBHOOK_PROFILE_ALLOW=isolated-only',"WEBHOOK_PROFILE_ROLE=$Role", "WEBHOOK_PROFILE_DSN=$Dsn", "WEBHOOK_PROFILE_SCHEMA=$Schema", "WEBHOOK_PROFILE_SINK=$Sink", "WEBHOOK_PROFILE_HOT=$Hot", "WEBHOOK_PROFILE_SECONDS=$Seconds", "WEBHOOK_PROFILE_RATE=$Rate",'/tmp/profile.test','-test.run=^Test_Backlog14Profile$','-test.v','-test.timeout=20m')
    & kubectl @args
    if ($LASTEXITCODE -ne 0) { throw "Profile $Role failed on $Pod" }
}
function Start-Profile([string]$Pod, [string]$Role, [string]$Dsn, [string]$Schema, [string]$Sink, [string]$Hot, [string]$Prefix) {
    $args = @('-n',$Namespace,'exec',$Pod,'--','env','WEBHOOK_PROFILE_ALLOW=isolated-only',"WEBHOOK_PROFILE_ROLE=$Role", "WEBHOOK_PROFILE_DSN=$Dsn", "WEBHOOK_PROFILE_SCHEMA=$Schema", "WEBHOOK_PROFILE_SINK=$Sink", "WEBHOOK_PROFILE_HOT=$Hot", "WEBHOOK_PROFILE_SECONDS=$Seconds", "WEBHOOK_PROFILE_RATE=$Rate",'/tmp/profile.test','-test.run=^Test_Backlog14Profile$','-test.v','-test.timeout=90m')
    $p = Start-Process kubectl -ArgumentList $args -WindowStyle Hidden -PassThru -RedirectStandardOutput "$Prefix.out" -RedirectStandardError "$Prefix.err"
    $processes.Add($p)
    return $p
}
try {
    Assert-FreeSpace
    $existing = & kubectl get namespace $Namespace --ignore-not-found -o name
    if ($LASTEXITCODE -ne 0 -or $existing) { throw "Namespace $Namespace already exists or cannot be checked." }
    $env:GOOS='linux'; $env:GOARCH='amd64'; $env:CGO_ENABLED='0'
    Push-Location (Join-Path $root 'src/webhook-service')
    try { & go test -tags webhook_load -c -o $binary ./internal/delivery; if ($LASTEXITCODE -ne 0) { throw 'Profile build failed.' } }
    finally { Pop-Location; Remove-Item Env:GOOS,Env:GOARCH,Env:CGO_ENABLED -ErrorAction SilentlyContinue }
    & kubectl create namespace $Namespace
    if ($LASTEXITCODE -ne 0) { throw 'Namespace creation failed.' }; $created = $true
    $objects = @(
        @{apiVersion='networking.k8s.io/v1';kind='NetworkPolicy';metadata=@{name='isolate';namespace=$Namespace};spec=@{podSelector=@{};policyTypes=@('Ingress','Egress');ingress=@(@{from=@(@{podSelector=@{}})});egress=@(@{to=@(@{podSelector=@{}})})}},
        @{apiVersion='v1';kind='Pod';metadata=@{name='profile-db';namespace=$Namespace};spec=@{nodeName=$Node;restartPolicy='Never';containers=@(@{name='postgres';image='postgres:17-alpine';imagePullPolicy='Never';args=@('postgres','-c','log_min_duration_statement=0','-c','logging_collector=on','-c','log_directory=/tmp/profile-pglogs','-c','log_filename=profile.log','-c','log_rotation_age=0','-c','log_rotation_size=0');env=@(@{name='POSTGRES_PASSWORD';value='isolated-profile-only'},@{name='POSTGRES_DB';value='profile'});resources=@{requests=@{cpu='50m';memory='64Mi'};limits=@{memory='768Mi'}}})}}
    )
    foreach ($name in @('profile-worker-1','profile-worker-2','profile-driver','profile-sink')) { $objects += @{apiVersion='v1';kind='Pod';metadata=@{name=$name;namespace=$Namespace};spec=@{nodeName=$Node;restartPolicy='Never';containers=@(@{name='process';image='postgres:17-alpine';imagePullPolicy='Never';command=@('sleep','10000');resources=@{requests=@{cpu='50m';memory='64Mi'};limits=@{memory='256Mi'}}})}} }
    foreach ($o in $objects) { $o | ConvertTo-Json -Depth 50 -Compress | kubectl create -f -; if ($LASTEXITCODE -ne 0) { throw 'Profile resource creation failed.' } }
    foreach ($pod in @('profile-db','profile-worker-1','profile-worker-2','profile-driver','profile-sink')) { Invoke-Kube @('-n',$Namespace,'wait','--for=condition=Ready',"pod/$pod",'--timeout=120s') }
    for ($i=0; $i -lt 60; $i++) { & kubectl -n $Namespace exec profile-db -- pg_isready -U postgres -d profile *> $null; if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 1 }
    if ($LASTEXITCODE -ne 0) { throw 'Isolated PostgreSQL did not start.' }
    foreach ($pod in @('profile-db','profile-worker-1','profile-worker-2','profile-driver','profile-sink')) { Copy-Binary $pod }
    $ip = (& kubectl -n $Namespace get pod profile-db -o 'jsonpath={.status.podIP}')
    if ($LASTEXITCODE -ne 0 -or -not $ip) { throw 'Cannot read isolated database IP.' }
    $dsnLocal = 'postgres://postgres:isolated-profile-only@127.0.0.1:5432/profile?sslmode=disable'
    $dsnWorker = "postgres://postgres:isolated-profile-only@${ip}:5432/profile?sslmode=disable"
    $sinkIP = (& kubectl -n $Namespace get pod profile-sink -o 'jsonpath={.status.podIP}')
    if ($LASTEXITCODE -ne 0 -or -not $sinkIP) { throw 'Cannot read isolated receiver IP.' }
    $sink = "http://${sinkIP}:18080"
    $sinkProcess = Start-Profile 'profile-sink' 'sink' $dsnWorker 'profile_sink' $sink 'false' "$report/sink"
    Start-Sleep -Seconds 3
    if ($sinkProcess.HasExited) { throw 'Synthetic receiver failed to start.' }
    & kubectl top node | Set-Content "$report/nodes-before.txt"
    & git -C $root rev-parse HEAD | Set-Content "$report/revision.txt"
    & git -C $root status --short | Set-Content "$report/worktree.txt"
    Get-FileHash -Algorithm SHA256 -LiteralPath $binary, (Join-Path $root 'src/webhook-service/internal/delivery/backlog14_profile_test.go'), (Join-Path $root 'src/webhook-service/internal/delivery/profile_trace_test.go') | Format-Table -AutoSize | Out-String | Set-Content "$report/input-hashes.txt"
    "seconds=$Seconds repeats=$Repeats rate=$Rate node=$Node replicaCount=$ReplicaCount profile=$Profile reverseOrder=$ReverseOrder" | Set-Content "$report/parameters.txt"
    Invoke-Profile 'profile-driver' 'connect' $dsnWorker 'profile_connect' $sink 'false' | Set-Content "$report/connection-comparison.txt"
    $replicaCounts = if ($ReplicaCount -eq 0) { @(1,2) } else { @($ReplicaCount) }
    foreach ($replicas in $replicaCounts) {
        for ($repeat=1; $repeat -le $Repeats; $repeat++) {
            $order = if ($repeat % 2 -eq 0) { @('true','false') } else { @('false','true') }
            if ($ReverseOrder) { [array]::Reverse($order) }
            if ($Profile -eq 'hot') { $order = @('true') }
            elseif ($Profile -eq 'base') { $order = @('false') }
            foreach ($hot in $order) {
                Assert-FreeSpace
                $schema = "profile_r${replicas}_${repeat}_$(if($hot -eq 'true'){'hot'}else{'base'})"
                $prefix = Join-Path $report $schema
                Write-Host "Starting $schema ($Seconds seconds, $Rate events/s)"
                Invoke-Profile 'profile-db' 'prepare' $dsnLocal $schema $sink $hot | Set-Content "$prefix-prepare.txt"
                $priorLines = & kubectl -n $Namespace exec profile-db -- sh -c 'wc -l < /tmp/profile-pglogs/profile.log'
                if ($LASTEXITCODE -ne 0 -or "$priorLines" -notmatch '^\s*\d+\s*$') { throw 'Cannot read PostgreSQL log position.' }
                $firstLine = [int64]$priorLines + 1
                $workers = @()
                foreach ($n in 1..$replicas) { $workers += Start-Profile "profile-worker-$n" 'worker' $dsnWorker $schema $sink $hot "$prefix-worker-$n" }
                foreach ($n in 1..$replicas) {
                    $log = "$prefix-worker-$n.out"; $deadline = [DateTime]::UtcNow.AddSeconds(60)
                    do { Start-Sleep -Seconds 1; if ($workers[$n-1].HasExited) { throw "Worker $n exited before ready; see $prefix-worker-$n.err" }; $ready = (Test-Path $log) -and ((Get-Content $log -Raw) -match 'PROFILE_READY') } while (-not $ready -and [DateTime]::UtcNow -lt $deadline)
                    if (-not $ready) { throw "Worker $n did not become ready." }
                }
                $driver = Start-Profile 'profile-driver' 'driver' $dsnWorker $schema $sink $hot "$prefix-driver"
                $nextSample = [DateTime]::UtcNow
                while (-not $driver.HasExited) {
                    if ([DateTime]::UtcNow -ge $nextSample) {
                        Assert-FreeSpace
                        $drives = @('C', ([IO.Path]::GetPathRoot($root).Substring(0,1))) | Select-Object -Unique
                        Get-PSDrive -Name $drives | Select-Object Name,Free | Format-Table | Out-String | Add-Content "$prefix-resources.txt"
                        "UTC $([DateTime]::UtcNow.ToString('o'))" | Add-Content "$prefix-resources.txt"
                        & kubectl top node 2>&1 | Add-Content "$prefix-resources.txt"
                        & kubectl -n $Namespace top pod 2>&1 | Add-Content "$prefix-resources.txt"
                        $nextSample = [DateTime]::UtcNow.AddSeconds(30)
                    }
                    Start-Sleep -Seconds 2
                }
                if ($driver.ExitCode -ne 0 -or -not ((Get-Content "$prefix-driver.out" -Raw) -match 'PROFILE_RESULT ')) { throw "Driver failed; see $prefix-driver.err and .out." }
                foreach ($w in $workers) { if (-not $w.WaitForExit(30000)) { throw 'Worker did not stop.' }; if ($w.ExitCode -ne 0) { throw "Worker failed: $($w.ExitCode)." } }
                foreach ($n in 1..$replicas) { if (-not ((Get-Content "$prefix-worker-$n.out" -Raw) -match 'PROFILE_RESULT ')) { throw "Worker $n returned no measurements." } }
                $expectedLocks = 0
                foreach ($n in 1..$replicas) {
                    $resultLine = @(Get-Content "$prefix-worker-$n.out" | Where-Object { $_ -like 'PROFILE_RESULT *' })
                    if ($resultLine.Count -ne 1) { throw "Worker $n returned invalid measurements." }
                    $result = $resultLine[0].Substring('PROFILE_RESULT '.Length) | ConvertFrom-Json
                    $expectedLocks += @($result.lock_seconds.claim | Where-Object { $null -ne $_ }).Count + @($result.lock_seconds.finish | Where-Object { $null -ne $_ }).Count
                }
                $observedLocks = 0
                for ($attempt=0; $attempt -lt 10; $attempt++) {
                    & kubectl -n $Namespace exec profile-db -- sh -c "tail -n +$firstLine /tmp/profile-pglogs/profile.log" | Where-Object { $_ -match 'duration:\s+[\d.]+ ms.*pg_advisory_xact_lock\(727065310605\)' } | Set-Content "$prefix-server-lock.txt"
                    if ($LASTEXITCODE -ne 0) { throw 'Cannot read PostgreSQL lock timings.' }
                    $observedLocks = @(Get-Content "$prefix-server-lock.txt" -ErrorAction SilentlyContinue).Count
                    if ($observedLocks -ge $expectedLocks) { break }
                    Start-Sleep -Seconds 1
                }
                if ($expectedLocks -eq 0 -or $observedLocks -ne $expectedLocks) { throw "Server lock log incomplete: expected $expectedLocks, got $observedLocks." }
                & kubectl -n $Namespace exec profile-db -- psql -U postgres -d profile -At -c "SELECT status,count(*) FROM $schema.deliveries WHERE merchant_id BETWEEN 1 AND 10 GROUP BY status ORDER BY status" | Set-Content "$prefix-final.txt"
                if ($LASTEXITCODE -ne 0) { throw 'Final queue reconciliation failed.' }
                Write-Host "Completed $schema"
                Invoke-Kube @('-n',$Namespace,'exec','profile-db','--','psql','-U','postgres','-d','profile','-c',"DROP SCHEMA $schema CASCADE") | Out-Null
            }
        }
    }
    & kubectl top node | Set-Content "$report/nodes-after.txt"
    Write-Host "Raw results: $report"
} finally {
    foreach ($p in $processes) { if (-not $p.HasExited) { Stop-Process -Id $p.Id -ErrorAction SilentlyContinue } }
    if ($created) { & kubectl delete namespace $Namespace --wait=false | Out-Null }
    Remove-Item -LiteralPath $binary -Force -ErrorAction SilentlyContinue
}
