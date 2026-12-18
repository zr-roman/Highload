# Smoke test of the k3d stand: one payment through the whole path, as a client sees it, in a few seconds. Ready pods
# say only that /health/live answers: a wrong variable, a NetworkPolicy that keeps Payments.Api from the antifraud or
# a wrong address of Redis pass "rollout status" and show only under load. Here one payment must go through the bank,
# the antifraud and PostgreSQL (201 captured), its repeat must get the same payment, the Ledger must get it
# through the outbox and Kafka, with the money still adding up, and History.Service must have it in MongoDB.
#
#   .\deploy\smoke.ps1                  # after a push of manifests, once Argo CD has applied it
#   .\deploy\release.ps1                # runs it after the rollout
#
# The payment is 10 roubles from a merchant of its own, 999998: no load run uses it, so the balances and reports of
# the others stay as they are. The bank declines a share of payments at random: a declined one is tried again with
# a new key, up to three times.
#
# With -Webhook the script also checks the signed deliveries of real declined and voided payments. Those use
# fresh merchants from two reserved ranges: the bank always declines 9800000000-9899999999, and the antifraud
# always denies 9900000000-9999999999 (deploy/overlays/webhook-smoke). A fresh merchant
# gives each run its own subscription and secret returned by the API. Voided creates a new payment again if the
# bank randomly declined it (2%); a declined or voided payment must leave the merchant's balance unchanged.

param(
    [string]$BaseUrl = "http://localhost:8080",
    [long]$MerchantId = 999998,
    [long]$Amount = 1000,
    # How long the Ledger may take to get the payment: the outbox relay and the consumer take well under a second.
    [int]$LedgerSeconds = 20,
    # How long the history of MongoDB may take to get the payment: the outbox relay, Kafka and History.Service.
    [int]$HistorySeconds = 20,
    # Optional webhook check requires an isolated receiver and a setup callback.
    [switch]$Webhook,
    # Verify only captured delivery; does not require the deterministic-outcome overlay.
    [switch]$WebhookCaptured,
    [string]$WebhookApiUrl = "http://localhost:15700",
    [string]$WebhookSinkUrl = "http://localhost:15600",
    [string]$WebhookReceiverUrl = "http://webhook-sink:5600/webhook",
    [string]$BankUrl = "http://localhost:15300",
    [string]$KafkaPod = 'kafka-broker-0',
    [string]$KafkaBootstrap = 'kafka-kafka-bootstrap:9092',
    [ValidatePattern('^[A-Za-z0-9._-]+$')] [string]$LedgerGroup = 'ledger',
    [string]$PostgresCluster = 'pg',
    [string]$Namespace = 'highload',
    [string]$ArgoNamespace = 'argocd',
    [string]$ArgoApplication = 'highload',
    [int]$WebhookSeconds = 30,
    [ValidateRange(1, 300)] [int]$WebhookDnsSeconds = 30,
    [scriptblock]$WebhookDnsCheck,
    [scriptblock]$WebhookReceiverSetup,
    [scriptblock]$WebhookPreflight,
    [scriptblock]$WebhookLedgerCheck,
    # Reserved smoke ranges, matching the webhook-smoke overlay.
    [long]$DeclinedMerchantMin = 9800000000,
    [long]$DeclinedMerchantMax = 9899999999,
    [long]$VoidedMerchantMin = 9900000000,
    [long]$VoidedMerchantMax = 9999999999
)

$ErrorActionPreference = "Stop"
Add-Type -AssemblyName System.Net.Http
$http = [System.Net.Http.HttpClient]::new()
$http.Timeout = [TimeSpan]::FromSeconds(10)
$clock = [Diagnostics.Stopwatch]::StartNew()
if ($Webhook -and $WebhookCaptured) { throw 'Smoke: choose either -Webhook or -WebhookCaptured.' }
$checkWebhook = $Webhook -or $WebhookCaptured

# One request; the body as an object, or $null when it is empty or not JSON (a 502 page of Traefik).
function Send([string]$method, [string]$path, [string]$body = $null, [string]$key = $null) {
    $request = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::new($method), "$BaseUrl$path")
    if ($body) { $request.Content = [System.Net.Http.StringContent]::new($body, [Text.Encoding]::UTF8, "application/json") }
    if ($key) { $request.Headers.Add("Idempotency-Key", $key) }
    try {
        $response = $http.SendAsync($request).GetAwaiter().GetResult()
    }
    catch {
        throw "Smoke: $method $path got no answer from $BaseUrl ($($_.Exception.GetBaseException().Message)). Is the cluster up?"
    }
    $text = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
    $json = $null
    if ($text) { try { $json = $text | ConvertFrom-Json } catch { } }
    [pscustomobject]@{ Status = [int]$response.StatusCode; Json = $json; Text = $text }
}

function Ok([string]$what) { Write-Host ("ok    {0}  ({1:N1} s)" -f $what, $clock.Elapsed.TotalSeconds) }

function Balance([long]$id) {
    $answer = Send GET "/balances/merchants/$id"
    if ($answer.Status -eq 404) { return 0 }  # no payment of the merchant has reached the Ledger yet
    if ($answer.Status -ne 200) { throw "Smoke: the Ledger answered $($answer.Status) to the balance of merchant ${id}: $($answer.Text)" }
    [long]$answer.Json.balance
}

$webhookSubscriptions = [System.Collections.Generic.List[object]]::new()

function New-WebhookSubscription([long]$id) {
    # A fresh merchant prevents changing an existing subscription or its secret.
    $uri = "$WebhookApiUrl/merchants/$id/webhook"
    $existing = Invoke-WebRequest -Uri $uri -Method Get -SkipHttpErrorCheck -TimeoutSec 10
    if ($existing.StatusCode -ne 404) { throw "Smoke: chosen merchant $id already has a subscription or the subscription API is unavailable; retry with a fresh ID." }
    $subscriptionBody = @{ url = $WebhookReceiverUrl } | ConvertTo-Json -Compress
    # Conditional creation avoids changing a subscription created after the GET above.
    # A lost response is ambiguous: do not delete a subscription whose ownership is unknown.
    $entry = [pscustomobject]@{ MerchantId = $id; Uri = $uri; Cleanup = $null; Ownership = 'unknown'; Pending = $false; PaymentKey = $null; PaymentId = $null }
    $webhookSubscriptions.Add($entry)
    $subscriptionResponse = Invoke-WebRequest -Uri $uri -Method Put -Headers @{ 'If-None-Match' = '*' } -ContentType "application/json" -Body $subscriptionBody -TimeoutSec 10 -SkipHttpErrorCheck
    if ($subscriptionResponse.StatusCode -eq 412) { $entry.Ownership = 'other' }
    if ($subscriptionResponse.StatusCode -ne 201) { throw "Smoke: expected a new webhook subscription for merchant ${id} (201), got $($subscriptionResponse.StatusCode)." }
    $entry.Ownership = 'owned'
    $subscription = $subscriptionResponse.Content | ConvertFrom-Json
    if (-not $subscription.secret) { throw "Smoke: the new subscription for merchant $id did not return its secret." }
    if ($WebhookReceiverSetup) {
        $entry.Cleanup = & $WebhookReceiverSetup $subscription.secret $id
    }
    else {
        # The test-only sink keeps this secret per merchant without changing other tests.
        $secretUri = "$WebhookSinkUrl/__test__/secrets/$id"
        $secretBody = @{ secret = $subscription.secret } | ConvertTo-Json -Compress
        $entry.Cleanup = { Invoke-WebRequest -Uri $secretUri -Method Delete -TimeoutSec 10 | Out-Null }.GetNewClosure()
        Invoke-WebRequest -Uri $secretUri -Method Put -ContentType "application/json" -Body $secretBody -TimeoutSec 10 | Out-Null
    }
    if ($entry.Cleanup -isnot [scriptblock]) { throw "Smoke: receiver setup must return a cleanup scriptblock." }
}

function Send-TestPayment([long]$merchant, [string]$body, [string]$key) {
    $entry = $webhookSubscriptions | Where-Object MerchantId -eq $merchant | Select-Object -First 1
    if ($entry) { $entry.Pending = $true; $entry.PaymentKey = $key }
    $result = Send POST "/payments" $body $key
    # Keep the subscription on ambiguous or unexpected responses, or until the webhook is verified.
    if ($entry -and $result.Status -eq 201 -and $result.Json.id) { $entry.PaymentId = $result.Json.id }
    return $result
}

function Confirm-TestEvent([long]$merchant, [string]$paymentId, [string]$type, [string]$status) {
    Wait-WebhookEvent $paymentId $type $status
    $entry = $webhookSubscriptions | Where-Object MerchantId -eq $merchant | Select-Object -First 1
    $entry.Pending = $false
}

function Check-BankDecision([string]$paymentId, [string]$status) {
    $decision = Invoke-RestMethod -Uri "$BankUrl/v1/authorizations/$paymentId" -TimeoutSec 10
    if ($decision.paymentId -ne $paymentId -or $decision.status -ne $status -or
        ($status -eq 'voided' -and (-not $decision.voidedAt -or -not $decision.authorizationCode))) {
        throw "Smoke: bank did not confirm $status for payment $paymentId."
    }
}

function Check-LedgerFinalPayments([string]$declinedId, [string]$voidedId) {
    if ($WebhookLedgerCheck) { & $WebhookLedgerCheck $declinedId $voidedId; return }
    foreach ($paymentId in @($declinedId, $voidedId)) {
        if ($paymentId -notmatch '^[0-9a-fA-F-]{36}$') { throw 'Smoke: invalid payment ID for Ledger check.' }
    }
    # Record Kafka's log end after both final outcomes, then wait until Ledger has committed
    # at least those offsets. This is a bounded observation, not a promise about future events.
    $targets = @{}
    $offsetLines = @(kubectl -n $Namespace exec $KafkaPod -- /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server $KafkaBootstrap --topic payments.captured 2>$null)
    if ($LASTEXITCODE -ne 0) { throw 'Smoke: cannot read captured-topic partition offsets.' }
    foreach ($line in $offsetLines) {
        if ($line -match '^payments\.captured:(\d+):(\d+)\s*$') {
            $partition = [int]$Matches[1]
            if ($targets.ContainsKey($partition)) { throw 'Smoke: duplicate captured-topic partition.' }
            $targets[$partition] = [long]$Matches[2]
        } elseif ($line.Trim()) { throw 'Smoke: unexpected captured-topic metadata.' }
    }
    if ($targets.Count -eq 0) { throw 'Smoke: captured-topic metadata is empty.' }
    $deadline = (Get-Date).AddSeconds($LedgerSeconds)
    do {
        $lines = @(kubectl -n $Namespace exec $KafkaPod -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server $KafkaBootstrap --describe --group $LedgerGroup 2>$null)
        if ($LASTEXITCODE -ne 0) { throw 'Smoke: cannot inspect Ledger Kafka offsets.' }
        $current = @{}
        foreach ($line in $lines) {
            if ($line -match ('^\s*' + [regex]::Escape($LedgerGroup) + '\s+payments\.captured\s+(\d+)\s+(\d+|-)\s+(\d+|-)\s+')) {
                $partition = [int]$Matches[1]
                if ($current.ContainsKey($partition)) { throw 'Smoke: duplicate Ledger Kafka partition.' }
                $current[$partition] = if ($Matches[2] -eq '-') { $null } else { [long]$Matches[2] }
            }
        }
        # A successful command with no group rows is not evidence of a healthy group.
        $ready = $true
        $observedTarget = $false
        foreach ($partition in $targets.Keys) {
            if ($current.ContainsKey($partition)) { $observedTarget = $true }
            if ($targets[$partition] -gt 0 -and (-not $current.ContainsKey($partition) -or
                $null -eq $current[$partition] -or $current[$partition] -lt $targets[$partition])) { $ready = $false }
        }
        if (-not $observedTarget) { $ready = $false }
        if ($ready) { break }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)
    if (-not $ready) { throw 'Smoke: Ledger did not reach the captured-topic offset snapshot on every partition.' }
    $primary = (kubectl -n $Namespace get cluster $PostgresCluster -o jsonpath='{.status.currentPrimary}').Trim()
    if ($LASTEXITCODE -ne 0 -or -not $primary) { throw 'Smoke: cannot locate PostgreSQL primary.' }
    $sql = "SELECT (SELECT count(*) FROM postings WHERE payment_id IN ('$declinedId'::uuid,'$voidedId'::uuid)) + (SELECT count(*) FROM processed_payments WHERE payment_id IN ('$declinedId'::uuid,'$voidedId'::uuid));"
    $count = @(kubectl -n $Namespace exec $primary -c postgres -- psql -U postgres -d ledger -t -A -c $sql)
    if ($LASTEXITCODE -ne 0 -or ($count -join '').Trim() -ne '0') { throw "Smoke: Ledger has postings or processed records for declined/voided, or the query failed: $count" }
}

function Wait-WebhookEvent([string]$paymentId, [string]$type, [string]$status) {
    $eventId = "evt_$paymentId"
    $deadline = (Get-Date).AddSeconds($WebhookSeconds)
    $receivedEvent = $null
    do {
        # The receiver must verify the signature before adding an event to /received.
        $received = Invoke-RestMethod -Uri "$WebhookSinkUrl/received" -TimeoutSec 10
        $receivedEvent = @($received.events | Where-Object { $_.id -eq $eventId }) | Select-Object -First 1
        if ($receivedEvent) { break }
        Start-Sleep -Milliseconds 500
    } while ((Get-Date) -lt $deadline)
    if (-not $receivedEvent -or $receivedEvent.body.type -ne $type -or $receivedEvent.body.data.paymentId -ne $paymentId -or $receivedEvent.body.data.status -ne $status) {
        throw "Smoke: signed $type webhook $eventId was not received within $WebhookSeconds s."
    }
}

function Wait-WebhookDns([string]$hostname) {
    $deadline = [Diagnostics.Stopwatch]::StartNew()
    $localReady = $false
    $clusterReady = $false
    do {
        if ($WebhookDnsCheck) {
            $result = & $WebhookDnsCheck $hostname
            $localReady = [bool]$result.Local
            $clusterReady = [bool]$result.Cluster
        } else {
            $localReady = $false
            try {
                $lookup = [System.Net.Dns]::GetHostAddressesAsync($hostname)
                if ($lookup.Wait(2000)) {
                    $localReady = @($lookup.Result | Where-Object AddressFamily -eq 'InterNetwork').Count -gt 0
                }
            } catch { $localReady = $false }
            $clusterReady = $false
            if ($localReady) {
                $addresses = @(kubectl -n $Namespace --request-timeout=5s exec $KafkaPod -- timeout 3 getent ahostsv4 $hostname 2>$null)
                $clusterReady = $LASTEXITCODE -eq 0 -and $addresses.Count -gt 0
            }
        }
        if ($localReady -and $clusterReady) { return }
        if ($deadline.Elapsed.TotalSeconds -lt $WebhookDnsSeconds) { Start-Sleep -Seconds 1 }
    } while ($deadline.Elapsed.TotalSeconds -lt $WebhookDnsSeconds)
    throw "Smoke: receiver DNS did not resolve to IPv4 within $WebhookDnsSeconds s (local=$localReady, cluster=$clusterReady). Check local DNS and DNS from the Kafka pod in namespace $Namespace."
}

$cleanupFailed = $false
try {
if ($Webhook) {
    if ($WebhookPreflight) { & $WebhookPreflight }
    else {
        if ($DeclinedMerchantMin -ne 9800000000 -or $DeclinedMerchantMax -ne 9899999999 -or
            $VoidedMerchantMin -ne 9900000000 -or $VoidedMerchantMax -ne 9999999999) {
            throw 'Smoke: merchant ranges do not match the webhook-smoke overlay.'
        }
        foreach ($item in @(
            @('bank-emulator', 'BANK_DECLINE_MERCHANTS', '9800000000-9899999999'),
            @('antifraud', 'ANTIFRAUD_DENY_MERCHANTS', '9900000000-9999999999'),
            @('payments-api', 'Antifraud__FailOpenBelowAmount', '0')
        )) {
            $deployment = kubectl -n $Namespace get deployment $item[0] -o json | ConvertFrom-Json
            if ($LASTEXITCODE -ne 0) { throw "Smoke: cannot inspect deployment $($item[0])." }
            $setting = @($deployment.spec.template.spec.containers[0].env | Where-Object name -eq $item[1])
            if ($setting.Count -ne 1 -or $setting[0].value -ne $item[2]) { throw "Smoke: apply the webhook-smoke overlay and wait for rollout; $($item[1]) is not configured." }
            kubectl -n $Namespace rollout status "deployment/$($item[0])" --timeout=120s | Out-Null
            if ($LASTEXITCODE -ne 0) { throw "Smoke: rollout of $($item[0]) is incomplete." }
        }
    }
    foreach ($range in @(
        @($DeclinedMerchantMin, $DeclinedMerchantMax),
        @($VoidedMerchantMin, $VoidedMerchantMax)
    )) {
        if ($range[0] -lt 1 -or $range[1] -lt $range[0]) {
            throw "Smoke: invalid reserved merchant range $($range[0])-$($range[1])."
        }
    }
}
if ($checkWebhook) {
    $receiver = $null
    $parsedReceiver = [uri]::TryCreate($WebhookReceiverUrl, [UriKind]::Absolute, [ref]$receiver)
    $literalIP = $null
    $isLiteralIP = $parsedReceiver -and [System.Net.IPAddress]::TryParse($receiver.DnsSafeHost, [ref]$literalIP)
    if (-not $parsedReceiver -or $receiver.Scheme -ne 'https' -or $receiver.IsLoopback -or $isLiteralIP -or
        $receiver.Host -notmatch '\.' -or $receiver.Host.EndsWith('.local')) {
        Write-Warning 'Smoke: this receiver is not demonstrably external HTTPS; successful delivery does not establish external HTTPS connectivity.'
    } else {
        Write-Host 'Smoke: HTTPS URL supplied; public connectivity is confirmed only by successful delivery from the cluster.'
        Wait-WebhookDns $receiver.DnsSafeHost
    }
    $MerchantId = Get-Random -Minimum 1000000000 -Maximum 2000000000
    $ids = @($MerchantId)
    if ($Webhook) {
    $declinedMerchant = Get-Random -Minimum $DeclinedMerchantMin -Maximum ($DeclinedMerchantMax + 1)
    $voidedMerchant = Get-Random -Minimum $VoidedMerchantMin -Maximum ($VoidedMerchantMax + 1)
    $ids += @($declinedMerchant, $voidedMerchant)
    }
    foreach ($id in $ids) {
        New-WebhookSubscription $id
    }
    Ok "webhook subscriptions and test receiver are ready for merchants $($ids -join ', ')"
}

# 1. The balance before: what the payment will add to.
$before = Balance $MerchantId
if ($Webhook) {
    $declinedBefore = Balance $declinedMerchant
    $voidedBefore = Balance $voidedMerchant
}

# 2. One payment through the bank, the antifraud and PostgreSQL.
$body = @{ merchantId = $MerchantId; amount = $Amount; currency = "RUB" } | ConvertTo-Json -Compress
foreach ($attempt in 1..3) {
    $key = "smoke-$([guid]::NewGuid())"
    $payment = if ($checkWebhook) { Send-TestPayment $MerchantId $body $key } else { Send POST "/payments" $body $key }
    if (-not ($payment.Status -eq 201 -and $payment.Json.status -eq "declined")) { break }
    if ($checkWebhook) { Confirm-TestEvent $MerchantId $payment.Json.id 'payment.declined' 'declined' }
    Write-Host "      the bank declined payment $($payment.Json.id), trying again"
}
if ($payment.Status -eq 202) {
    throw "Smoke: the payment is still $($payment.Json.status) (202): the bank or the antifraud did not answer in time. " +
        "kubectl -n $Namespace logs deploy/payments-api --since=2m"
}
if ($payment.Status -ne 201 -or $payment.Json.status -ne "captured") {
    throw "Smoke: POST /payments answered $($payment.Status), want 201 captured: $($payment.Text)"
}
$id = $payment.Json.id
$fee = [long]$payment.Json.fee
Ok "payment $id captured, fee $fee"

# 3. The same request with the same key: the same payment, not a second one.
$repeat = Send POST "/payments" $body $key
if ($repeat.Status -ne 200 -or $repeat.Json.id -ne $id) {
    throw "Smoke: the repeat with the same Idempotency-Key answered $($repeat.Status), want 200 with payment ${id}: $($repeat.Text)"
}
Ok "the repeat with the same Idempotency-Key got the same payment"

# 4. The Ledger: the merchant's balance grows by the amount less the fee once the payment comes through Kafka.
$want = $before + $Amount - $fee
$deadline = (Get-Date).AddSeconds($LedgerSeconds)
while (($now = Balance $MerchantId) -ne $want) {
    if ((Get-Date) -gt $deadline) {
        throw "Smoke: after $LedgerSeconds s the balance of merchant $MerchantId is $now, want $want ($before + $Amount - $fee): " +
            "is the outbox relay or the Ledger stuck? kubectl -n $Namespace logs deploy/ledger-service --since=2m"
    }
    Start-Sleep -Milliseconds 500
}
Ok "the Ledger has it: balance of merchant $MerchantId $before -> $now"

# 5. The money adds up: every payment balanced, every account matching its postings, the balances summing to zero.
$invariants = Send GET "/invariants"
if ($invariants.Status -ne 200 -or -not $invariants.Json.ok) {
    throw "Smoke: /invariants answered $($invariants.Status): $($invariants.Text)"
}
Ok "the invariants of the Ledger hold"

# 6. The history: History.Service reads the same event from Kafka and writes the payment to MongoDB, so it must come
# up in the merchant's list there (the route /history of Traefik). A payment finalised after the last backfill can
# reach the history by this way alone: this is the check that the consumer is alive, not only the copy whole.
$seen = $false
$historyStarted = $clock.Elapsed
$historyDeadline = (Get-Date).AddSeconds($HistorySeconds)
do {
    $page = Send GET "/history/merchants/$MerchantId/payments?status=captured&limit=20"
    if ($page.Status -eq 200 -and ($page.Json.items | Where-Object { $_.id -eq $id })) { $seen = $true; break }
    Start-Sleep -Milliseconds 500
} while ((Get-Date) -lt $historyDeadline)
if (-not $seen) {
    throw "Smoke: after $HistorySeconds s payment $id is not in the history of merchant $MerchantId (last answer $($page.Status)). " +
        "Is History.Service behind? kubectl -n $Namespace logs deploy/history-service --since=2m"
}
Ok ("the history has it, {0:N1} s after the Ledger step" -f ($clock.Elapsed - $historyStarted).TotalSeconds)

if ($checkWebhook) {
    Confirm-TestEvent $MerchantId $id "payment.captured" "captured"
    Ok "the isolated receiver accepted the signed captured webhook evt_$id"
}

if ($Webhook) {
    # 7. Declined: the bank always declines the reserved range, so the saga writes declined and PaymentFinalized.
    $declinedBody = @{ merchantId = $declinedMerchant; amount = $Amount; currency = "RUB" } | ConvertTo-Json -Compress
    $declined = Send-TestPayment $declinedMerchant $declinedBody "smoke-$([guid]::NewGuid())"
    if ($declined.Status -ne 201 -or $declined.Json.status -ne "declined") {
        throw "Smoke: the declined test payment answered $($declined.Status) $($declined.Json.status), want 201 declined: $($declined.Text)"
    }
    $declinedId = $declined.Json.id
    Check-BankDecision $declinedId 'declined'
    Confirm-TestEvent $declinedMerchant $declinedId "payment.declined" "declined"
    Ok "payment $declinedId declined and the receiver accepted the signed webhook evt_$declinedId"

    # 8. Voided: the antifraud always denies the reserved range after the bank approves it, and the saga voids it.
    # If the bank randomly declined this payment first (2%), try again with a new key.
    $voidedBody = @{ merchantId = $voidedMerchant; amount = $Amount; currency = "RUB" } | ConvertTo-Json -Compress
    $voided = $null
    foreach ($attempt in 1..3) {
        $voided = Send-TestPayment $voidedMerchant $voidedBody "smoke-$([guid]::NewGuid())"
        if (-not ($voided.Status -eq 201 -and $voided.Json.status -eq "declined")) { break }
        Confirm-TestEvent $voidedMerchant $voided.Json.id 'payment.declined' 'declined'
        Write-Host "      the bank declined voided test payment $($voided.Json.id), trying again"
    }
    if ($voided.Status -eq 202) {
        throw "Smoke: the voided test payment is still $($voided.Json.status) (202): the bank or the antifraud did not answer in time. " +
            "kubectl -n $Namespace logs deploy/payments-api --since=2m"
    }
    if ($voided.Status -ne 201 -or $voided.Json.status -ne "voided") {
        throw "Smoke: the voided test payment answered $($voided.Status) $($voided.Json.status), want 201 voided: $($voided.Text)"
    }
    $voidedId = $voided.Json.id
    Check-BankDecision $voidedId 'voided'
    Confirm-TestEvent $voidedMerchant $voidedId "payment.voided" "voided"
    Ok "payment $voidedId voided and the receiver accepted the signed webhook evt_$voidedId"

    Check-LedgerFinalPayments $declinedId $voidedId
    Ok 'Ledger caught up to the Kafka snapshot; declined and voided have no postings or processed records'

    # 9. Neither declined nor voided moves money: the balances stay, and the Ledger invariants still hold.
    $declinedAfter = Balance $declinedMerchant
    $voidedAfter = Balance $voidedMerchant
    if ($declinedAfter -ne $declinedBefore -or $voidedAfter -ne $voidedBefore) {
        throw "Smoke: a declined or voided payment changed a merchant balance: " +
            "declined ${declinedBefore}->${declinedAfter}, voided ${voidedBefore}->${voidedAfter}."
    }
    $invariants = Send GET "/invariants"
    if ($invariants.Status -ne 200 -or -not $invariants.Json.ok) {
        throw "Smoke: /invariants after declined and voided answered $($invariants.Status): $($invariants.Text)"
    }
    Ok "declined and voided left the balances unchanged and the invariants hold"
}

}
finally {
    foreach ($sub in $webhookSubscriptions) {
        if ($sub.Ownership -eq 'other') { continue }
        if ($sub.Ownership -eq 'unknown' -or $sub.Pending) {
            $cleanupFailed = $true
            Write-Warning "Smoke: retained resources for merchant $($sub.MerchantId): ownership=$($sub.Ownership), payment key=$($sub.PaymentKey). Check subscription and payment before cleanup."
            continue
        }
        try { Invoke-WebRequest -Uri $sub.Uri -Method Delete -TimeoutSec 10 | Out-Null }
        catch { $cleanupFailed = $true; Write-Warning "Smoke: could not disable test subscription for merchant $($sub.MerchantId); check it manually." }
    }
    foreach ($sub in $webhookSubscriptions) {
        if ($sub.Ownership -ne 'owned' -or $sub.Pending) { continue }
        if ($sub.Cleanup -is [scriptblock]) {
            try { & $sub.Cleanup | Out-Null }
            catch { $cleanupFailed = $true; Write-Warning "Smoke: receiver cleanup failed for merchant $($sub.MerchantId); restore the isolated receiver manually." }
        }
        else {
            $cleanupFailed = $true
            Write-Warning "Smoke: receiver cleanup was not registered for merchant $($sub.MerchantId); restore the isolated receiver manually."
        }
    }
    $http.Dispose()
    if ($Webhook) {
        Write-Warning "Smoke: restore the base manifests for namespace '$Namespace' and resume reconciliation of Argo CD application '$ArgoApplication' in '$ArgoNamespace'. Then check with deploy/release-guard.ps1 -CheckPods -Namespace '$Namespace' -ArgoNamespace '$ArgoNamespace' -ArgoApplication '$ArgoApplication'. Smoke does not verify restoration." -WarningAction Continue
    }
}
if ($cleanupFailed) { throw 'Smoke: test resources were not cleaned up completely.' }
Write-Host ("Smoke passed in {0:N1} s" -f $clock.Elapsed.TotalSeconds)
