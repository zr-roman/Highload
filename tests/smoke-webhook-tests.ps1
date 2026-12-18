# Exercise the webhook smoke flow with an isolated local HTTP stub; no cluster or real payment is used.
$ErrorActionPreference = 'Stop'
$global:smokeKafkaScenario = 'ok'
$global:smokeExpectedNamespace = $null
$global:smokeKubectlCalls = [System.Collections.Generic.List[string]]::new()
function global:kubectl {
    $global:LASTEXITCODE = 0
    if ($global:smokeExpectedNamespace) {
        if ($args[0] -ne '-n' -or $args[1] -ne $global:smokeExpectedNamespace) { throw "Unexpected kubectl namespace: $($args -join ' ')" }
        $global:smokeKubectlCalls.Add(($args -join ' '))
    }
    if ($args -contains 'deployment') {
        if ($global:smokeKafkaScenario -eq 'preflight-unavailable') { $global:LASTEXITCODE = 1; return }
        $name = $args[[array]::IndexOf($args, 'deployment') + 1]
        $envs = switch ($name) {
            'bank-emulator' { @(@{name='BANK_DECLINE_MERCHANTS';value='9800000000-9899999999'}) }
            'antifraud' { @(@{name='ANTIFRAUD_DENY_MERCHANTS';value='9900000000-9999999999'}) }
            'payments-api' { @(@{name='Antifraud__FailOpenBelowAmount';value='0'}) }
            default { $global:LASTEXITCODE = 1; return }
        }
        return @{spec=@{template=@{spec=@{containers=@(@{env=@($envs)})}}}} | ConvertTo-Json -Depth 10 -Compress
    }
    if ($args -contains 'rollout') { return }
    if ($args -contains '/opt/kafka/bin/kafka-get-offsets.sh') {
        if ($global:smokeKafkaScenario -in @('empty-partition','empty-missing','empty-group')) { return @('payments.captured:0:10','payments.captured:1:0') }
        return @('payments.captured:0:10','payments.captured:1:20')
    }
    if ($args -contains '/opt/kafka/bin/kafka-consumer-groups.sh') {
        if ($global:smokeKafkaScenario -in @('custom-group','custom-group-mismatch')) {
            $groupIndex = [array]::IndexOf($args, '--group')
            if ($groupIndex -lt 0 -or $args[$groupIndex + 1] -ne 'ledger.test-1') { throw 'Custom group was not passed to Kafka.' }
            $groupName = if ($global:smokeKafkaScenario -eq 'custom-group') { 'ledger.test-1' } else { 'ledgerXtest-1' }
            return @("$groupName payments.captured 0 10 10 0 member host client", "$groupName payments.captured 1 20 20 0 member host client")
        }
        if ($global:smokeKafkaScenario -eq 'command-error') { $global:LASTEXITCODE = 1; return }
        if ($global:smokeKafkaScenario -eq 'empty-group') { return 'GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET' }
        if ($global:smokeKafkaScenario -eq 'empty-partition') { return @('ledger payments.captured 0 10 10 0 member host client', 'ledger payments.captured 1 - 0 - member host client') }
        if ($global:smokeKafkaScenario -eq 'empty-missing') { return 'ledger payments.captured 0 10 10 0 member host client' }
        if ($global:smokeKafkaScenario -eq 'nonempty-uncommitted') { return @('ledger payments.captured 0 10 10 0 member host client', 'ledger payments.captured 1 - 20 - member host client') }
        if ($global:smokeKafkaScenario -eq 'missing-partition') { return 'ledger payments.captured 0 10 10 0 member host client' }
        return @('ledger payments.captured 0 10 10 0 member host client', 'ledger payments.captured 1 20 20 0 member host client')
    }
    if ($args -contains 'cluster') { return 'pg-test' }
    if ($args -contains 'psql') {
        return '0'
    }
    $global:LASTEXITCODE = 1
}
$listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, 0)
$listener.Start()
$port = $listener.LocalEndpoint.Port
$listener.Stop()
$job = Start-Job -ArgumentList $port -ScriptBlock {
    param($port)
    $server = [System.Net.HttpListener]::new()
    $server.Prefixes.Add("http://127.0.0.1:$port/")
    $server.Start()
    Write-Output 'ready'
    $paid = $false
    $failPayments = $false
    $pendingPayments = $false
    $failBankVoid = $false
    $subscriptionMode = ''
    $retryVoid = $false
    $voidKeys = [System.Collections.Generic.List[string]]::new()
    $declineObserved = $false
    $retriedBeforeObserved = $false
    $deleteCount = 0
    $retryDeclinedId = '00000000-0000-4000-8000-000000000004'
    $capturedId = '00000000-0000-4000-8000-000000000001'
    $declinedId = '00000000-0000-4000-8000-000000000002'
    $voidedId = '00000000-0000-4000-8000-000000000003'
    $capturedMerchant = 0
    $subscriptions = @{}
    $secrets = @{}
    $totalSubscriptions = 0
    $events = @{}
    while ($server.IsListening) {
        $ctx = $server.GetContext()
        $path = $ctx.Request.Url.AbsolutePath
        $method = $ctx.Request.HttpMethod
        Write-Output "$method $path"
        $text = ''
        if ($ctx.Request.HasEntityBody) { $reader = [System.IO.StreamReader]::new($ctx.Request.InputStream); $text = $reader.ReadToEnd(); $reader.Dispose() }
        $request = $null
        if ($text) { try { $request = $text | ConvertFrom-Json } catch { } }
        $status = 200
        $body = '{}'
        if ($path -eq '/ready') { $body = '{}' }
        elseif ($path -eq '/test-state') {
            $body = @{
                activeSubscriptions = $subscriptions.Count
                activeSecrets = $secrets.Count
                totalSubscriptions = $totalSubscriptions
                deleteCount = $deleteCount
                voidKeys = @($voidKeys.ToArray())
                declineObserved = $declineObserved
                retriedBeforeObserved = $retriedBeforeObserved
            } | ConvertTo-Json -Compress
        }
        elseif ($path -eq '/test-reset') {
            $paid = $false
            $failPayments = $false
            $pendingPayments = $false
            $failBankVoid = $false
            $subscriptionMode = ''
            $retryVoid = $false
            $voidKeys.Clear()
            $declineObserved = $false
            $retriedBeforeObserved = $false
            $deleteCount = 0
            $capturedMerchant = 0
            $subscriptions.Clear()
            $secrets.Clear()
            $events.Clear()
            $totalSubscriptions = 0
        }
        elseif ($path -eq '/test-fail') {
            $failPayments = $true
        }
        elseif ($path -eq '/test-pending') { $pendingPayments = $true }
        elseif ($path -eq '/test-fail-bank-void') { $failBankVoid = $true }
        elseif ($path -eq '/test-conflict') { $subscriptionMode = 'conflict' }
        elseif ($path -eq '/test-lost-put') { $subscriptionMode = 'lost' }
        elseif ($path -eq '/test-retry-void') { $retryVoid = $true }
        elseif ($path -match '^/merchants/(\d+)/webhook$' -and $method -eq 'GET') { $status = 404 }
        elseif ($path -match '^/merchants/(\d+)/webhook$' -and $method -eq 'PUT') {
            if ($ctx.Request.Headers['If-None-Match'] -ne '*') { $status = 400; $body = '{"error":"missing precondition"}' }
            elseif ($subscriptionMode -eq 'conflict') {
                $subscriptions[[long]$Matches[1]] = $true
                $status = 412
                $body = '{"error":"subscription already exists"}'
            }
            elseif ($subscriptionMode -eq 'lost') {
                $subscriptions[[long]$Matches[1]] = $true
                $totalSubscriptions++
                $ctx.Response.Abort()
                continue
            }
            else {
            $status = 201
            $body = '{"secret":"test-secret"}'
            $subscriptions[[long]$Matches[1]] = $true
            $totalSubscriptions++
            }
        }
        elseif ($path -match '^/merchants/(\d+)/webhook$' -and $method -eq 'DELETE') {
            $status = 204
            $deleteCount++
            $subscriptions.Remove([long]$Matches[1])
        }
        elseif ($path -match '^/__test__/secrets/(\d+)$' -and $method -eq 'PUT') {
            $status = 204
            $secrets[[long]$Matches[1]] = $true
        }
        elseif ($path -match '^/__test__/secrets/(\d+)$' -and $method -eq 'DELETE') {
            $status = 204
            $secrets.Remove([long]$Matches[1])
        }
        elseif ($path -match '^/balances/merchants/(\d+)$') {
            if ($paid -and [long]$Matches[1] -eq $capturedMerchant) { $body = '{"balance":980}' }
            else { $status = 404; $body = '{"error":"balance not found"}' }
        }
        elseif ($path -eq '/payments' -and $method -eq 'POST') {
            $merchant = [long]$request.merchantId
            if ($failPayments) {
                $status = 500
                $body = '{"error":"injected failure"}'
            }
            elseif ($pendingPayments) { $status = 202; $body = '{"status":"created"}' }
            elseif ($merchant -ge 9800000000 -and $merchant -le 9899999999) {
                $status = 201
                $body = @{ id=$declinedId; status='declined' } | ConvertTo-Json -Compress
                $events["evt_$declinedId"] = @{ id="evt_$declinedId"; body=@{ type='payment.declined'; data=@{ paymentId=$declinedId; status='declined' } } }
            }
            elseif ($merchant -ge 9900000000 -and $merchant -le 9999999999) {
                $status = 201
                $voidKeys.Add([string]$ctx.Request.Headers['Idempotency-Key'])
                if ($retryVoid -and $voidKeys.Count -eq 1) {
                    $body = @{ id=$retryDeclinedId; status='declined' } | ConvertTo-Json -Compress
                    $events["evt_$retryDeclinedId"] = @{ id="evt_$retryDeclinedId"; body=@{ type='payment.declined'; data=@{ paymentId=$retryDeclinedId; status='declined' } } }
                } else {
                if ($retryVoid -and -not $declineObserved) { $retriedBeforeObserved = $true }
                $body = @{ id=$voidedId; status='voided' } | ConvertTo-Json -Compress
                $events["evt_$voidedId"] = @{ id="evt_$voidedId"; body=@{ type='payment.voided'; data=@{ paymentId=$voidedId; status='voided' } } }
                }
            }
            else {
                $status = if ($paid) { 200 } else { 201 }
                $paid = $true
                $capturedMerchant = $merchant
                $body = @{ id=$capturedId; status='captured'; fee=20 } | ConvertTo-Json -Compress
                $events["evt_$capturedId"] = @{ id="evt_$capturedId"; body=@{ type='payment.captured'; data=@{ paymentId=$capturedId; status='captured' } } }
            }
        }
        elseif ($path -eq '/invariants') { $body = '{"ok":true}' }
        elseif ($path -eq "/v1/authorizations/$declinedId") { $body = @{ paymentId=$declinedId; status='declined' } | ConvertTo-Json -Compress }
        elseif ($path -eq "/v1/authorizations/$voidedId") {
            if ($failBankVoid) { $status = 404; $body = '{"error":"not found"}' }
            else { $body = @{ paymentId=$voidedId; status='voided'; voidedAt='2026-01-01T00:00:00Z'; authorizationCode='123456' } | ConvertTo-Json -Compress }
        }
        elseif ($path -match '^/history/merchants/') { $body = @{ items=@(@{ id=$capturedId }) } | ConvertTo-Json -Depth 5 -Compress }
        elseif ($path -eq '/received') {
            if ($events.ContainsKey("evt_$retryDeclinedId")) { $declineObserved = $true }
            $body = @{ attempts=$events.Count; events=@($events.Values) } | ConvertTo-Json -Depth 8 -Compress
        }
        else { $status = 404 }
        $ctx.Response.StatusCode = $status
        if ($status -ne 204) {
            $bytes = [System.Text.Encoding]::UTF8.GetBytes($body)
            $ctx.Response.ContentType = 'application/json'
            $ctx.Response.OutputStream.Write($bytes, 0, $bytes.Length)
        }
        $ctx.Response.Close()
        if ($path -eq '/__stop') { break }
    }
    $server.Stop()
}
try {
    $url = "http://127.0.0.1:$port"
    $ready = $false
    for ($i = 0; $i -lt 30; $i++) {
        if ($job.State -eq 'Failed') { Receive-Job $job; throw 'HTTP stub job failed to start' }
        if (-not (Receive-Job $job -Keep)) { Start-Sleep -Milliseconds 100; continue }
        try { Invoke-WebRequest "$url/ready" -TimeoutSec 1 | Out-Null; $ready = $true; break } catch { Start-Sleep -Milliseconds 100 }
    }
    if (-not $ready) { throw 'HTTP stub did not start' }
    Write-Host 'HTTP stub is ready.'
    $restoreWarnings = @(& (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -WebhookPreflight { } -Namespace 'stand-other' -ArgoNamespace 'argo-other' -ArgoApplication 'app-other' 3>&1)
    if (-not @($restoreWarnings | Where-Object { $_ -is [System.Management.Automation.WarningRecord] -and $_.Message -match 'restore the base manifests' -and $_.Message -match 'stand-other' -and $_.Message -match 'argo-other' -and $_.Message -match 'app-other' -and $_.Message -match 'does not verify restoration' }).Count) { throw 'Missing restoration reminder after successful full smoke.' }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    $warningsOnError = [System.Collections.Generic.List[object]]::new()
    $errorText = ''
    $previousWarningPreference = $WarningPreference
    $WarningPreference = 'Stop'
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -Webhook -WebhookPreflight { throw 'original smoke failure' } 3>&1 | ForEach-Object { $warningsOnError.Add($_) } }
    catch { $errorText = $_.Exception.Message }
    finally { $WarningPreference = $previousWarningPreference }
    if ($errorText -notmatch 'original smoke failure' -or -not @($warningsOnError | Where-Object { $_ -is [System.Management.Automation.WarningRecord] -and $_.Message -match 'restore the base manifests' }).Count) { throw "Reminder masked smoke error or was absent: $errorText" }
    $global:smokeKafkaScenario = 'preflight-unavailable'
    $errorText = ''
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -Webhook 3>$null }
    catch { $errorText = $_.Exception.Message }
    if ($errorText -notmatch 'cannot inspect deployment') { throw "Unavailable Kubernetes did not fail preflight: $errorText" }
    $global:smokeKafkaScenario = 'ok'
    Invoke-RestMethod "$url/test-reset" | Out-Null
    $global:smokeKafkaScenario = 'custom-group'
    & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -WebhookPreflight { } -LedgerGroup 'ledger.test-1' -LedgerSeconds 0
    Invoke-RestMethod "$url/test-reset" | Out-Null
    $global:smokeKafkaScenario = 'custom-group-mismatch'
    $groupError = ''
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -WebhookPreflight { } -LedgerGroup 'ledger.test-1' -LedgerSeconds 0 }
    catch { $groupError = $_.Exception.Message }
    if ($groupError -notmatch 'Ledger did not reach the captured-topic offset snapshot') { throw "Incorrect response to mismatched group: $groupError" }
    $global:smokeKafkaScenario = 'ok'
    foreach ($case in @('conflict','lost-put')) {
        Invoke-RestMethod "$url/test-reset" | Out-Null
        Invoke-RestMethod "$url/test-$case" | Out-Null
        $errorText = ''
        $warnings = @()
        try {
            & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -WebhookCaptured -WebhookApiUrl $url -WebhookSinkUrl $url 3>&1 | ForEach-Object { $warnings += $_ }
        } catch { $errorText = $_.Exception.Message }
        $state = Invoke-RestMethod "$url/test-state"
        if ($state.activeSubscriptions -ne 1 -or $state.deleteCount -ne 0 -or $state.activeSecrets -ne 0) { throw "Unexpected cleanup for ${case}: $($state | ConvertTo-Json -Compress)" }
        if ($case -eq 'conflict' -and $errorText -notmatch 'got 412') { throw "Expected 412 failure: $errorText" }
        if ($case -eq 'lost-put' -and (-not $errorText -or $state.totalSubscriptions -ne 1)) { throw "Lost PUT was not reported: $errorText" }
        if ($case -eq 'lost-put' -and -not @($warnings | Where-Object { $_ -is [System.Management.Automation.WarningRecord] -and $_.Message -match 'ownership=unknown' }).Count) { throw 'Missing warning about uncertain subscription ownership.' }
    }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    $warnings = @(& (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -WebhookCaptured -WebhookApiUrl $url -WebhookSinkUrl $url 3>&1)
    if (-not @($warnings | Where-Object { $_ -is [System.Management.Automation.WarningRecord] -and $_.Message -match 'not demonstrably external HTTPS' }).Count) { throw 'Missing warning for HTTP receiver.' }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    $global:smokeDnsAttempts = 0
    $messages = @(& (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -WebhookCaptured -WebhookApiUrl $url -WebhookSinkUrl $url -WebhookReceiverUrl 'https://receiver.example/webhook' -WebhookDnsCheck { param($hostName) $global:smokeDnsAttempts++; @{ Local = $true; Cluster = $global:smokeDnsAttempts -gt 1 } } 6>&1)
    if (-not @($messages | Where-Object { "$_" -match 'public connectivity is confirmed only by successful delivery from the cluster' }).Count) { throw 'Missing qualified HTTPS diagnostic.' }
    if ($global:smokeDnsAttempts -lt 2) { throw 'DNS check did not retry.' }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    $dnsError = ''
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -WebhookCaptured -WebhookApiUrl $url -WebhookSinkUrl $url -WebhookReceiverUrl 'https://receiver.example/webhook' -WebhookDnsSeconds 1 -WebhookDnsCheck { @{ Local = $true; Cluster = $false } } }
    catch { $dnsError = $_.Exception.Message }
    if ($dnsError -notmatch 'local=True, cluster=False') { throw "Missing cluster DNS failure: $dnsError" }
    $state = Invoke-RestMethod "$url/test-state"
    if ($state.totalSubscriptions -ne 0) { throw 'Subscription was created before DNS preflight passed.' }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    Invoke-RestMethod "$url/test-retry-void" | Out-Null
    & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -WebhookPreflight { }
    $state = Invoke-RestMethod "$url/test-state"
    if ($state.voidKeys.Count -ne 2 -or -not $state.voidKeys[0] -or -not $state.voidKeys[1] -or $state.voidKeys[0] -eq $state.voidKeys[1] -or -not $state.declineObserved -or $state.retriedBeforeObserved -or $state.activeSubscriptions -ne 0 -or $state.activeSecrets -ne 0) {
        throw "Void retry did not observe declined, use distinct keys and clean up: $($state | ConvertTo-Json -Compress)"
    }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -WebhookCaptured -WebhookApiUrl $url -WebhookSinkUrl $url -WebhookPreflight { throw 'captured mode must not use overlay preflight' } -WebhookLedgerCheck { throw 'captured mode must not check final payments' }
    $state = Invoke-RestMethod "$url/test-state"
    if ($state.activeSubscriptions -ne 0 -or $state.activeSecrets -ne 0 -or $state.totalSubscriptions -ne 1) {
        throw "Captured smoke did not create and clean up exactly one subscription: $($state | ConvertTo-Json -Compress)"
    }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    $rejected = $false
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -Webhook -WebhookCaptured } catch { $rejected = $true }
    if (-not $rejected) { throw 'Smoke accepted both webhook modes.' }
    $global:smokeExpectedNamespace = 'alternate-test'
    $global:smokeKubectlCalls.Clear()
    & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -Namespace $global:smokeExpectedNamespace
    foreach ($expected in @('get deployment bank-emulator', 'get deployment antifraud', 'get deployment payments-api', 'rollout status deployment/bank-emulator', 'rollout status deployment/antifraud', 'rollout status deployment/payments-api', 'kafka-get-offsets.sh', 'kafka-consumer-groups.sh', 'get cluster', 'psql')) {
        if (-not @($global:smokeKubectlCalls | Where-Object { $_.Contains($expected) }).Count) { throw "Missing kubectl call: $expected" }
    }
    $global:smokeExpectedNamespace = $null
    Invoke-RestMethod "$url/test-reset" | Out-Null
    Invoke-RestMethod "$url/test-pending" | Out-Null
    $errorText = ''
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Namespace 'alternate-test' }
    catch { $errorText = $_.Exception.Message }
    if ($errorText -notmatch 'kubectl -n alternate-test logs deploy/payments-api') { throw "Incorrect namespace in diagnostic: $errorText" }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -WebhookPreflight { }
    $state = Invoke-RestMethod "$url/test-state"
    if ($state.activeSubscriptions -ne 0 -or $state.activeSecrets -ne 0 -or $state.totalSubscriptions -ne 3) {
        throw "Smoke did not clean up all test subscriptions and secrets: $($state | ConvertTo-Json -Compress)"
    }
    foreach ($scenario in @('empty-partition','empty-missing')) {
        Invoke-RestMethod "$url/test-reset" | Out-Null
        $global:smokeKafkaScenario = $scenario
        & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -WebhookPreflight { } -LedgerSeconds 0
    }
    foreach ($scenario in @('missing-partition','nonempty-uncommitted','empty-group','command-error')) {
        Invoke-RestMethod "$url/test-reset" | Out-Null
        $global:smokeKafkaScenario = $scenario
        $failed = $false
        try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -WebhookPreflight { } -LedgerSeconds 0 }
        catch { $failed = $true }
        if (-not $failed) { throw "Smoke accepted Kafka/DB scenario $scenario" }
        # The mocked failed kubectl is expected; do not leak its native exit code into the CI shell.
        if ($scenario -eq 'command-error') { $global:LASTEXITCODE = 0 }
    }
    $global:smokeKafkaScenario = 'ok'
    Invoke-RestMethod "$url/test-reset" | Out-Null
    Invoke-RestMethod "$url/test-fail" | Out-Null
    $failed = $false
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -WebhookCaptured -WebhookApiUrl $url -WebhookSinkUrl $url }
    catch { $failed = $true }
    $state = Invoke-RestMethod "$url/test-state"
    if (-not $failed -or $state.activeSubscriptions -ne 1 -or $state.activeSecrets -ne 1 -or $state.totalSubscriptions -ne 1) {
        throw 'Captured smoke did not retain the uncertain payment subscription and secret.'
    }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    Invoke-RestMethod "$url/test-fail" | Out-Null
    $failed = $false
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -WebhookPreflight { } }
    catch { $failed = $true }
    $state = Invoke-RestMethod "$url/test-state"
    if (-not $failed -or $state.activeSubscriptions -ne 1 -or $state.activeSecrets -ne 1 -or $state.totalSubscriptions -ne 3) {
        throw "Smoke did not retain the uncertain payment's subscription and secret: $($state | ConvertTo-Json -Compress)"
    }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    Invoke-RestMethod "$url/test-fail-bank-void" | Out-Null
    $failed = $false
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -WebhookPreflight { } -WebhookLedgerCheck { } }
    catch { $failed = $true }
    $state = Invoke-RestMethod "$url/test-state"
    if (-not $failed -or $state.activeSubscriptions -ne 1 -or $state.activeSecrets -ne 1) {
        throw 'Smoke accepted a missing void decision from the bank or removed its resources.'
    }
    $rejected = $false
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url -BankUrl $url -WebhookPreflight { } -DeclinedMerchantMin 2 -DeclinedMerchantMax 1 }
    catch { $rejected = $true }
    if (-not $rejected) { throw 'Smoke accepted an invalid reserved merchant range.' }
    Write-Host 'Webhook smoke flow and cleanup passed with HTTP stub.'
}
finally {
    Remove-Item Function:global:kubectl -ErrorAction SilentlyContinue
    Receive-Job $job -Keep -ErrorAction SilentlyContinue | Out-Host
    try { Invoke-WebRequest "$url/__stop" -TimeoutSec 2 -SkipHttpErrorCheck | Out-Null } catch { }
    Wait-Job $job -Timeout 3 | Out-Null
    Remove-Job $job -Force -ErrorAction SilentlyContinue
}
