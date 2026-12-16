$ErrorActionPreference='Stop'
$root=(Resolve-Path '.').Path
$runId=[DateTimeOffset]::UtcNow.ToString('yyyyMMdd-HHmmss')
$output=Join-Path $root "load/reports/webhook-overhead-$runId"
New-Item -ItemType Directory -Path $output -Force | Out-Null
$merchantSet=[System.Collections.Generic.HashSet[long]]::new()
$subscriptions=[System.Collections.Generic.List[object]]::new()
$processes=[System.Collections.Generic.List[System.Diagnostics.Process]]::new()
$results=[System.Collections.Generic.List[object]]::new()
$paused=$false; $serviceDown=$false; $apiPort=15730; $k6=$null
$p=kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'
if ($LASTEXITCODE -ne 0 -or -not $p) { throw 'PostgreSQL primary unavailable' }
function Db([string]$db,[string]$sql) {
    $out=kubectl -n highload exec $p -c postgres -- psql -v ON_ERROR_STOP=1 -U postgres -d $db -t -A -c $sql
    if ($LASTEXITCODE -ne 0) { throw "Database query failed ($db)" }; return $out
}
function StartForward([string]$service,[int]$port,[int]$target) {
    $proc=Start-Process -FilePath 'kubectl' -ArgumentList @('-n','highload','port-forward',"svc/$service",("{0}:{1}" -f $port,$target)) -PassThru -WindowStyle Hidden
    $processes.Add($proc)
    foreach ($i in 1..40) { try { if ((Invoke-WebRequest "http://127.0.0.1:$port/healthz" -TimeoutSec 2).StatusCode -eq 200) { return } } catch { }; Start-Sleep -Milliseconds 500 }
    throw "Port-forward $service did not become ready"
}
function NewSubscription {
    do { $id=[long](Get-Random -Minimum 1000000000 -Maximum 1999999999) } while (-not $merchantSet.Add($id))
    $uri="http://127.0.0.1:$apiPort/merchants/$id/webhook"
    if ((Invoke-WebRequest $uri -SkipHttpErrorCheck -TimeoutSec 10).StatusCode -ne 404) { throw "Merchant $id already has a subscription" }
    $r=Invoke-WebRequest $uri -Method Put -ContentType 'application/json' -Body (@{url='http://webhook-sink:5600/webhook'}|ConvertTo-Json -Compress) -TimeoutSec 10
    if ($r.StatusCode -ne 201) { throw "Cannot create subscription $id" }
    $entry=[pscustomobject]@{id=$id;active=$true;registered=$false;touched=$false}; $subscriptions.Add($entry)
    $secret=($r.Content|ConvertFrom-Json).secret
    if (-not $secret) { throw "Secret missing for $id" }
    Invoke-WebRequest "http://127.0.0.1:15630/__test__/secrets/$id" -Method Put -ContentType 'application/json' -Body (@{secret=$secret}|ConvertTo-Json -Compress) -TimeoutSec 10 | Out-Null
    $entry.registered=$true
    return $entry
}
function RemoveSubscription($entry) {
    if ($entry.touched) { throw "Merchant $($entry.id) has not been reconciled" }
    if ($entry.active) {
        $remaining=@(Db 'webhooks' "SELECT count(*) FROM deliveries WHERE merchant_id=$($entry.id) AND status IN ('pending','in_flight');")
        if ($remaining.Count -ne 1 -or $remaining[0] -ne '0') { throw "Merchant $($entry.id) still has pending deliveries" }
        Invoke-WebRequest "http://127.0.0.1:$apiPort/merchants/$($entry.id)/webhook" -Method Delete -TimeoutSec 10 | Out-Null
        $entry.active=$false
    }
    if ($entry.registered) { Invoke-WebRequest "http://127.0.0.1:15630/__test__/secrets/$($entry.id)" -Method Delete -TimeoutSec 10 | Out-Null; $entry.registered=$false }
}
try {
    if ((Get-PSDrive -Name C).Free -lt 7GB) { throw 'Less than 7 GiB free on C:' }
    $app=kubectl -n argocd get application highload -o json|ConvertFrom-Json
    if ($LASTEXITCODE -ne 0 -or $app.status.sync.status -ne 'Synced' -or $app.status.health.status -ne 'Healthy' -or $app.metadata.annotations.'argocd.argoproj.io/skip-reconcile') { throw 'Argo CD not ready or paused' }
    $deploy=kubectl -n highload get deploy webhook-service -o json|ConvertFrom-Json
    if ($deploy.spec.replicas -ne 1 -or $deploy.status.availableReplicas -ne 1) { throw 'Expected one ready webhook replica' }
    $outstanding=@(Db 'webhooks' "SELECT count(*) FROM deliveries WHERE status IN ('pending','in_flight');")
    if ($outstanding.Count -ne 1 -or $outstanding[0] -ne '0') { throw "Queue not empty: $outstanding" }
    kubectl -n argocd annotate application highload argocd.argoproj.io/skip-reconcile=true --overwrite | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Cannot pause Argo CD' }; $paused=$true
    StartForward 'webhook-service' $apiPort 5700
    StartForward 'webhook-sink' 15630 5600
    Write-Host "OVERHEAD report=$output; normal=3/s, duration=60s; 3 alternating pairs; off means consumer and sender stopped"
    foreach ($repeat in 1..3) {
        $order=if ($repeat % 2 -eq 0) { @('on','off') } else { @('off','on') }
        foreach ($profile in $order) {
            if ((Get-PSDrive -Name C).Free -lt 7GB) { throw 'Stopped: less than 7 GiB free on C:' }
            $normal=@((NewSubscription),(NewSubscription),(NewSubscription)); $ids=@($normal|ForEach-Object id) -join ','
            $label="$repeat-$profile"
            if ($profile -eq 'off') {
                kubectl -n highload scale deploy/webhook-service --replicas=0 | Out-Null
                if ($LASTEXITCODE -ne 0) { throw 'Cannot stop webhook-service' }; $serviceDown=$true
                kubectl -n highload rollout status deploy/webhook-service --timeout=120s | Out-Null
                if ($LASTEXITCODE -ne 0) { throw 'Webhook-service did not stop' }
            }
            $replicasBefore=kubectl -n highload get deploy payments-api webhook-service -o jsonpath='{range .items[*]}{.metadata.name}{"="}{.status.availableReplicas}{";"}{end}'
            $summary=Join-Path $output "$label.json"; $stdout=Join-Path $output "$label.stdout.txt"; $stderr=Join-Path $output "$label.stderr.txt"
            $env:NORMAL_MERCHANTS=$ids; $env:HOT_MERCHANT=''; $env:RUN_ID="$runId-$label"; $env:DURATION='60s'
            foreach ($item in $normal) { $item.touched=$true }
            $k6=Start-Process -FilePath 'k6' -ArgumentList @('run','--summary-export',$summary,'load/webhook-pilot.js') -PassThru -WindowStyle Hidden -RedirectStandardOutput $stdout -RedirectStandardError $stderr
            while (-not $k6.HasExited) { Start-Sleep -Seconds 5; $k6.Refresh() }
            if ($k6.ExitCode -ne 0 -or -not (Test-Path $summary)) { throw "k6 failed for $label; see $stderr" }
            $replicasAfter=kubectl -n highload get deploy payments-api webhook-service -o jsonpath='{range .items[*]}{.metadata.name}{"="}{.status.availableReplicas}{";"}{end}'
            if ($profile -eq 'off') {
                kubectl -n highload scale deploy/webhook-service --replicas=1 | Out-Null
                if ($LASTEXITCODE -ne 0) { throw 'Cannot restore webhook-service' }
                kubectl -n highload rollout status deploy/webhook-service --timeout=180s | Out-Null
                if ($LASTEXITCODE -ne 0) { throw 'Webhook-service did not become ready' }; $serviceDown=$false
                $apiPort++; StartForward 'webhook-service' $apiPort 5700
            }
            $metrics=Get-Content $summary -Raw|ConvertFrom-Json
            $deadline=[DateTimeOffset]::UtcNow.AddMinutes(3)
            do {
                $pay=@(Db 'payments' "SELECT count(*)||'|'||count(*) FILTER (WHERE status IN ('captured','declined','voided')) FROM payments WHERE merchant_id IN ($ids);")
                $del=@(Db 'webhooks' "SELECT count(*)||'|'||count(*) FILTER (WHERE status='delivered') FROM deliveries WHERE merchant_id IN ($ids);")
                $a=$pay[0] -split '\|'; $b=$del[0] -split '\|'
                if ([int]$a[0] -gt 0 -and $a[0] -eq $a[1] -and $a[0] -eq $b[0] -and $b[0] -eq $b[1]) { break }
                Start-Sleep -Seconds 3
            } while ([DateTimeOffset]::UtcNow -lt $deadline)
            $sink=Invoke-RestMethod 'http://127.0.0.1:15630/received' -TimeoutSec 20
            $normalIds=@($normal|ForEach-Object id)
            $events=@($sink.events|Where-Object { $_.body.data.merchantId -in $normalIds })
            $paymentIds=@(Db 'payments' "SELECT id::text FROM payments WHERE merchant_id IN ($ids) ORDER BY id;")
            $seen=[System.Collections.Generic.HashSet[string]]::new()
            foreach ($event in $events) { if ($event.id -eq "evt_$($event.body.data.paymentId)") { $null=$seen.Add([string]$event.body.data.paymentId) } }
            $missing=@($paymentIds|Where-Object { -not $seen.Contains($_) }).Count
            $entry=[pscustomobject]@{repeat=$repeat;profile=$profile;normal=$normalIds;payments=$pay[0];deliveries=$del[0];signedEvents=$events.Count;missingSigned=$missing;replicasBefore=$replicasBefore;replicasAfter=$replicasAfter;k6=$metrics.metrics}
            $results.Add($entry); $entry|ConvertTo-Json -Depth 30|Set-Content -Path (Join-Path $output "$label.result.json") -Encoding utf8
            $metric=$metrics.metrics.'http_req_duration{merchant:normal}'; $dropped=$metrics.metrics.dropped_iterations.count; if ($null -eq $dropped) { $dropped=0 }
            Write-Host "OVERHEAD $label payment_p99_ms=$($metric.'p(99)') dropped=$dropped normal201=$($metrics.metrics.pilot_normal_201.count) normal202=$($metrics.metrics.pilot_normal_202.count) normal429=$($metrics.metrics.pilot_normal_429.count) normalErrors=$($metrics.metrics.pilot_normal_error.count) payments=$($pay[0]) deliveries=$($del[0]) signed=$($events.Count) missing=$missing"
            if ($a[0] -ne $a[1] -or $a[0] -ne $b[0] -or $b[0] -ne $b[1] -or $missing -ne 0) { throw "Deliveries not fully recovered in $label" }
            foreach ($item in $normal) { $item.touched=$false }
            foreach ($item in $normal) { RemoveSubscription $item }
        }
    }
    $inv=Invoke-RestMethod 'http://127.0.0.1:8080/invariants' -TimeoutSec 60
    if (-not $inv.ok) { throw 'Ledger invariants failed' }
    Write-Host "OVERHEAD ledger invariants OK; report=$output"
}
finally {
    if ($k6 -and -not $k6.HasExited) { Stop-Process -Id $k6.Id -ErrorAction SilentlyContinue }
    if ($serviceDown) {
        kubectl -n highload scale deploy/webhook-service --replicas=1 | Out-Null
        kubectl -n highload rollout status deploy/webhook-service --timeout=180s | Out-Null
        if ($LASTEXITCODE -eq 0) { $serviceDown=$false; $apiPort++; try { StartForward 'webhook-service' $apiPort 5700 } catch { Write-Warning 'Reconnect webhook API manually' } } else { Write-Warning 'Restore webhook-service manually' }
    }
    foreach ($entry in $subscriptions) { if ($entry.active -or $entry.registered) { try { RemoveSubscription $entry } catch { Write-Warning "Check test subscription $($entry.id) and sink secret manually" } } }
    if ($paused) { kubectl -n argocd annotate application highload argocd.argoproj.io/skip-reconcile- | Out-Null; if ($LASTEXITCODE -ne 0) { Write-Warning 'Resume Argo CD manually' } else { Write-Host 'OVERHEAD resumed Argo CD' } }
    foreach ($proc in $processes) { if (-not $proc.HasExited) { Stop-Process -Id $proc.Id -ErrorAction SilentlyContinue } }
    Remove-Item Env:NORMAL_MERCHANTS,Env:HOT_MERCHANT,Env:RUN_ID,Env:DURATION -ErrorAction SilentlyContinue
    $results|ConvertTo-Json -Depth 30|Set-Content -Path (Join-Path $output 'results.json') -Encoding utf8
}
