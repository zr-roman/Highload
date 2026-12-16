$ErrorActionPreference='Stop'
$root=(Resolve-Path '.').Path
$runId=[DateTimeOffset]::UtcNow.ToString('yyyyMMdd-HHmmss')
$output=Join-Path $root "load/reports/webhook-pilot-$runId"
New-Item -ItemType Directory -Path $output -Force | Out-Null
$merchantSet=[System.Collections.Generic.HashSet[long]]::new()
$subscriptions=[System.Collections.Generic.List[object]]::new()
$processes=[System.Collections.Generic.List[System.Diagnostics.Process]]::new()
$results=[System.Collections.Generic.List[object]]::new()
$paused=$false; $changed=$false; $resources=$false; $currentEnv=$null; $apiReady=$false; $k6=$null
$pilotRepeats=if ($env:PILOT_REPEATS) { [int]$env:PILOT_REPEATS } else { 3 }
$pilotDuration=if ($env:PILOT_DURATION) { $env:PILOT_DURATION } else { '60s' }
if ($pilotRepeats -lt 1 -or $pilotRepeats -gt 10 -or $pilotDuration -notmatch '^[1-9][0-9]*(s|m)$') { throw 'PILOT_REPEATS must be 1..10 and PILOT_DURATION a positive whole number of seconds or minutes' }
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
function NewSubscription([bool]$hot) {
    do { $id=[long](Get-Random -Minimum 1000000000 -Maximum 1999999999) } while (-not $merchantSet.Add($id))
    $uri="http://127.0.0.1:15720/merchants/$id/webhook"
    if ((Invoke-WebRequest $uri -SkipHttpErrorCheck -TimeoutSec 10).StatusCode -ne 404) { throw "Merchant $id already has a subscription" }
    $target=if ($hot) { 'http://webhook-pilot-hot:5600/webhook' } else { 'http://webhook-sink:5600/webhook' }
    $r=Invoke-WebRequest $uri -Method Put -ContentType 'application/json' -Body (@{url=$target}|ConvertTo-Json -Compress) -TimeoutSec 10
    if ($r.StatusCode -ne 201) { throw "Cannot create subscription $id" }
    $entry=[pscustomobject]@{ id=$id; hot=$hot; active=$true; registered=$false; touched=$false }
    $subscriptions.Add($entry)
    $secret=($r.Content|ConvertFrom-Json).secret
    if (-not $secret) { throw "Secret missing for $id" }
    $port=if ($hot) { 15621 } else { 15620 }
    Invoke-WebRequest "http://127.0.0.1:$port/__test__/secrets/$id" -Method Put -ContentType 'application/json' -Body (@{secret=$secret}|ConvertTo-Json -Compress) -TimeoutSec 10 | Out-Null
    $entry.registered=$true
    return $entry
}
function RemoveSubscription($entry) {
    if ($entry.touched -and -not $entry.hot) { throw "Normal merchant $($entry.id) has not been reconciled" }
    if ($entry.active) {
        if (-not $entry.hot) {
            $remaining=@(Db 'webhooks' "SELECT count(*) FROM deliveries WHERE merchant_id=$($entry.id) AND status IN ('pending','in_flight');")
            if ($remaining.Count -ne 1 -or $remaining[0] -ne '0') { throw "Normal merchant $($entry.id) still has pending deliveries" }
        }
        Invoke-WebRequest "http://127.0.0.1:15720/merchants/$($entry.id)/webhook" -Method Delete -TimeoutSec 10 | Out-Null
        $entry.active=$false
    }
    if ($entry.registered) {
        $port=if ($entry.hot) { 15621 } else { 15620 }
        Invoke-WebRequest "http://127.0.0.1:$port/__test__/secrets/$($entry.id)" -Method Delete -TimeoutSec 10 | Out-Null
        $entry.registered=$false
    }
}
try {
    if ((Get-PSDrive -Name C).Free -lt 7GB) { throw 'Less than 7 GiB free on C:' }
    $app=kubectl -n argocd get application highload -o json|ConvertFrom-Json
    if ($LASTEXITCODE -ne 0 -or $app.status.sync.status -ne 'Synced' -or $app.status.health.status -ne 'Healthy' -or $app.metadata.annotations.'argocd.argoproj.io/skip-reconcile') { throw 'Argo CD not ready or paused' }
    $deploy=kubectl -n highload get deploy webhook-service -o json|ConvertFrom-Json
    $currentEnv=@($deploy.spec.template.spec.containers[0].env|Where-Object name -eq 'WEBHOOK_DELIVERY_URLS')[0].value
    if ($deploy.spec.replicas -ne 1 -or $currentEnv -ne 'http://webhook-sink:5600/webhook') { throw 'Unexpected webhook-service configuration' }
    $outstanding=@(Db 'webhooks' "SELECT count(*) FROM deliveries WHERE status IN ('pending','in_flight');")
    if ($outstanding.Count -ne 1 -or $outstanding[0] -ne '0') { throw "Queue not empty: $outstanding" }
    $existing=kubectl -n highload get deploy webhook-pilot-hot --ignore-not-found -o name
    if ($existing) { throw 'Pilot resources already exist' }
    foreach ($kind in @('service','networkpolicy')) {
        $names=if ($kind -eq 'service') { @('webhook-pilot-hot') } else { @('webhook-pilot-hot-ingress','webhook-pilot-hot-egress') }
        foreach ($name in $names) { if (kubectl -n highload get $kind $name --ignore-not-found -o name) { throw "Pilot resource $kind/$name already exists" } }
    }
    $sink=kubectl -n highload get deploy webhook-sink -o json|ConvertFrom-Json
    $sinkImage=[string]$sink.spec.template.spec.containers[0].image
    if ($LASTEXITCODE -ne 0 -or $sinkImage -notmatch '^[a-zA-Z0-9][a-zA-Z0-9./_:@-]+$') { throw 'Invalid sink image' }
    kubectl -n argocd annotate application highload argocd.argoproj.io/skip-reconcile=true --overwrite | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Cannot pause Argo CD' }; $paused=$true
    $resources=$true
    $manifest=(Get-Content 'load/WebhookPilot/hot-sink.yaml' -Raw).Replace('ghcr.io/zr-roman/webhook-sink:f1ea3c8fcdea',$sinkImage)
    $manifest | kubectl apply -f - | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Cannot create temporary receiver' }
    kubectl -n highload rollout status deploy/webhook-pilot-hot --timeout=180s | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Temporary receiver not ready' }
    kubectl -n highload set env deploy/webhook-service 'WEBHOOK_DELIVERY_URLS=http://webhook-sink:5600/webhook,http://webhook-pilot-hot:5600/webhook' | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Cannot configure temporary receiver' }; $changed=$true
    kubectl -n highload rollout status deploy/webhook-service --timeout=180s | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Webhook service rollout failed' }
    StartForward 'webhook-service' 15720 5700; $apiReady=$true
    StartForward 'webhook-sink' 15620 5600
    StartForward 'webhook-pilot-hot' 15621 5600
    Write-Host "PILOT report=$output; baseline normal=3/s, hot profile normal=3/s + hot=1/s; duration=$pilotDuration; pairs=$pilotRepeats"
    foreach ($repeat in 1..$pilotRepeats) {
        $order=if ($repeat % 2 -eq 0) { @('hot','baseline') } else { @('baseline','hot') }
        foreach ($profile in $order) {
            if ((Get-PSDrive -Name C).Free -lt 7GB) { throw 'Stopped: less than 7 GiB free on C:' }
            $normal=@((NewSubscription $false),(NewSubscription $false),(NewSubscription $false))
            $hot=if ($profile -eq 'hot') { NewSubscription $true } else { $null }
            $normalIds=@($normal|ForEach-Object id)
            $ids=$normalIds -join ','
            $label="$repeat-$profile"
            $hotBefore=if ($hot) { (Invoke-RestMethod 'http://127.0.0.1:15621/received' -TimeoutSec 10).attempts } else { 0 }
            $replicasBefore=kubectl -n highload get deploy payments-api webhook-service -o jsonpath='{range .items[*]}{.metadata.name}{"="}{.status.availableReplicas}{";"}{end}'
            $summary=Join-Path $output "$label.json"; $stdout=Join-Path $output "$label.stdout.txt"; $stderr=Join-Path $output "$label.stderr.txt"
            $env:NORMAL_MERCHANTS=$ids; $env:HOT_MERCHANT=if ($hot) { [string]$hot.id } else { '' }; $env:RUN_ID="$runId-$label"; $env:DURATION=$pilotDuration
            foreach ($item in $normal) { $item.touched=$true }
            $k6=Start-Process -FilePath 'k6' -ArgumentList @('run','--summary-export',$summary,'load/webhook-pilot.js') -PassThru -WindowStyle Hidden -RedirectStandardOutput $stdout -RedirectStandardError $stderr
            $samples=[System.Collections.Generic.List[object]]::new()
            while (-not $k6.HasExited) {
                $sample=@(Db 'webhooks' "SELECT count(*) FILTER (WHERE d.status='pending' AND d.next_attempt_at<=now())||'|'||count(*) FILTER (WHERE d.status='in_flight') FROM deliveries d WHERE merchant_id IN ($ids);")
                $samples.Add([pscustomobject]@{utc=[DateTimeOffset]::UtcNow.ToString('O'); queue=$sample[0]})
                Start-Sleep -Seconds 10; $k6.Refresh()
            }
            if ($k6.ExitCode -ne 0 -or -not (Test-Path $summary)) { throw "k6 failed for $label; see $stderr" }
            $metrics=Get-Content $summary -Raw|ConvertFrom-Json
            $started=@(Db 'payments' "SELECT count(*)||'|'||count(*) FILTER (WHERE status IN ('captured','declined','voided')) FROM payments WHERE merchant_id IN ($ids);")
            $deadline=[DateTimeOffset]::UtcNow.AddMinutes(2)
            do {
                $pay=@(Db 'payments' "SELECT count(*)||'|'||count(*) FILTER (WHERE status IN ('captured','declined','voided')) FROM payments WHERE merchant_id IN ($ids);")
                $del=@(Db 'webhooks' "SELECT count(*)||'|'||count(*) FILTER (WHERE status='delivered')||'|'||COALESCE(round((1000*percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM (updated_at-created_at))) FILTER (WHERE status='delivered'))::numeric,2),0) FROM deliveries WHERE merchant_id IN ($ids);")
                $a=$pay[0] -split '\|'; $b=$del[0] -split '\|'
                if ([int]$a[0] -gt 0 -and $a[0] -eq $a[1] -and $a[0] -eq $b[0] -and $b[0] -eq $b[1]) { break }
                Start-Sleep -Seconds 3
            } while ([DateTimeOffset]::UtcNow -lt $deadline)
            $sink=Invoke-RestMethod 'http://127.0.0.1:15620/received' -TimeoutSec 20
            $events=@($sink.events|Where-Object { $_.body.data.merchantId -in $normalIds })
            $paymentIds=@(Db 'payments' "SELECT id::text FROM payments WHERE merchant_id IN ($ids) ORDER BY id;")
            $seen=[System.Collections.Generic.HashSet[string]]::new()
            foreach ($event in $events) { if ($event.id -eq "evt_$($event.body.data.paymentId)") { $null=$seen.Add([string]$event.body.data.paymentId) } }
            $missing=@($paymentIds|Where-Object { -not $seen.Contains($_) }).Count
            $hotStats=@(); $hotPayments=$null
            $hotAttempts=if ($hot) { (Invoke-RestMethod 'http://127.0.0.1:15621/received' -TimeoutSec 10).attempts - $hotBefore } else { 0 }
            if ($hot) {
                $deadline=[DateTimeOffset]::UtcNow.AddMinutes(2)
                do {
                    $hotPayments=@(Db 'payments' "SELECT count(*)||'|'||count(*) FILTER (WHERE status IN ('captured','declined','voided')) FROM payments WHERE merchant_id=$($hot.id);")
                    $hotCount=@(Db 'webhooks' "SELECT count(*) FROM deliveries WHERE merchant_id=$($hot.id);")
                    $h=$hotPayments[0] -split '\|'
                    if ([int]$h[0] -gt 0 -and $h[0] -eq $h[1] -and $h[0] -eq $hotCount[0]) { break }
                    Start-Sleep -Seconds 3
                } while ([DateTimeOffset]::UtcNow -lt $deadline)
                $hotStats=@(Db 'webhooks' "SELECT status||'|'||count(*) FROM deliveries WHERE merchant_id=$($hot.id) GROUP BY status ORDER BY status;")
            }
            $replicasAfter=kubectl -n highload get deploy payments-api webhook-service -o jsonpath='{range .items[*]}{.metadata.name}{"="}{.status.availableReplicas}{";"}{end}'
            $entry=[pscustomobject]@{repeat=$repeat;profile=$profile;normal=$normalIds;hot=if($hot){$hot.id}else{$null};payments=$pay[0];deliveries=$del[0];signedEvents=$events.Count;missingSigned=$missing;hotPayments=$hotPayments;hotStatuses=$hotStats;hotSinkAttempts=$hotAttempts;replicasBefore=$replicasBefore;replicasAfter=$replicasAfter;k6=$metrics.metrics;queueSamples=$samples}
            $results.Add($entry)
            $entry|ConvertTo-Json -Depth 30|Set-Content -Path (Join-Path $output "$label.result.json") -Encoding utf8
            $metric=$metrics.metrics.'http_req_duration{merchant:normal}'
            $dropped=$metrics.metrics.dropped_iterations.count
            if ($null -eq $dropped) { $dropped=0 }
            Write-Host "PILOT $label payment_p99_ms=$($metric.'p(99)') dropped=$dropped normal201=$($metrics.metrics.pilot_normal_201.count) normal202=$($metrics.metrics.pilot_normal_202.count) normal429=$($metrics.metrics.pilot_normal_429.count) normalErrors=$($metrics.metrics.pilot_normal_error.count) payments=$($pay[0]) deliveries=$($del[0]) signed=$($events.Count) missing=$missing hot=$($hotStats -join ',') hotSinkAttempts=$hotAttempts"
            if ($a[0] -ne $a[1] -or $a[0] -ne $b[0] -or $b[0] -ne $b[1] -or $missing -ne 0) { throw "Normal deliveries did not fully recover in $label; test subscriptions retained where needed" }
            if ($hot -and ($h[0] -ne $h[1] -or $h[0] -ne $hotCount[0])) { throw "Hot events did not reach the queue in $label" }
            if ($hot -and $hotAttempts -lt 1) { throw "No signed request reached the hanging test receiver in $label" }
            foreach ($item in $normal) { $item.touched=$false }
            foreach ($item in $normal) { RemoveSubscription $item }
            if ($hot) {
                RemoveSubscription $hot
                $null=@(Db 'webhooks' "BEGIN; SELECT pg_advisory_xact_lock(727065310605); DELETE FROM webhook_breakers WHERE url='http://webhook-pilot-hot:5600/webhook'; COMMIT;")
            }
        }
    }
    $inv=Invoke-RestMethod 'http://127.0.0.1:8080/invariants' -TimeoutSec 60
    if (-not $inv.ok) { throw 'Ledger invariants failed' }
    Write-Host "PILOT ledger invariants OK; report=$output"
}
finally {
    if ($k6 -and -not $k6.HasExited) { Stop-Process -Id $k6.Id -ErrorAction SilentlyContinue }
    foreach ($entry in $subscriptions) { if ($entry.active -or $entry.registered) { try { RemoveSubscription $entry } catch { Write-Warning "Check test subscription $($entry.id) and sink secret manually" } } }
    if ($changed) {
        kubectl -n highload set env deploy/webhook-service "WEBHOOK_DELIVERY_URLS=$currentEnv" | Out-Null
        kubectl -n highload rollout status deploy/webhook-service --timeout=180s | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Warning 'Restore webhook-service allowlist manually' } else { Write-Host 'PILOT restored webhook-service allowlist' }
    }
    if ($resources) { kubectl delete -f load/WebhookPilot/hot-sink.yaml --ignore-not-found | Out-Null; if ($LASTEXITCODE -ne 0) { Write-Warning 'Remove temporary pilot resources manually' } }
    if ($paused) { kubectl -n argocd annotate application highload argocd.argoproj.io/skip-reconcile- | Out-Null; if ($LASTEXITCODE -ne 0) { Write-Warning 'Resume Argo CD manually' } else { Write-Host 'PILOT resumed Argo CD' } }
    foreach ($proc in $processes) { if (-not $proc.HasExited) { Stop-Process -Id $proc.Id -ErrorAction SilentlyContinue } }
    Remove-Item Env:NORMAL_MERCHANTS,Env:HOT_MERCHANT,Env:RUN_ID,Env:DURATION -ErrorAction SilentlyContinue
    $results|ConvertTo-Json -Depth 30|Set-Content -Path (Join-Path $output 'results.json') -Encoding utf8
}
