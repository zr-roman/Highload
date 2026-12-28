[CmdletBinding()]
param([switch]$Preflight)

$ErrorActionPreference = 'Stop'
$id = [guid]::NewGuid().ToString()
$folder = Join-Path 'load/reports' "recovery-drill-$([DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss'))-$id"
New-Item -ItemType Directory -Path $folder -Force | Out-Null
$report = Join-Path $folder 'report.md'
$paused = $false
$changed = $false
$locked = $false
$inserted = $false
$processes = @()
$result = 1

function Note([string]$message) {
    $line = "$(Get-Date -Format o) $message"
    Write-Host $line
    Add-Content -LiteralPath $report -Value $line -Encoding utf8
}

function Kube([string[]]$arguments) {
    $output = & kubectl @arguments 2>&1
    if ($LASTEXITCODE -ne 0) { throw "kubectl $($arguments -join ' '): $($output -join ' ')" }
    return ($output -join "`n").Trim()
}

function Sql([string]$query, [string]$database = 'payments') {
    $primary = Kube @('-n', 'highload', 'get', 'cluster', 'pg', '-o', 'jsonpath={.status.currentPrimary}')
    if (-not $primary) { throw 'Не найден основной PostgreSQL.' }
    return Kube @('-n', 'highload', 'exec', $primary, '-c', 'postgres', '--', 'psql', '-U', 'postgres', '-d', $database, '-v', 'ON_ERROR_STOP=1', '-qAt', '-c', $query)
}

function OpenForward([string]$namespace, [string]$service, [int]$targetPort, [string]$name) {
    $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, 0)
    $listener.Start()
    $port = ([System.Net.IPEndPoint]$listener.LocalEndpoint).Port
    $listener.Stop()
    $out = Join-Path (Resolve-Path $folder) "$name-out.log"
    $err = Join-Path (Resolve-Path $folder) "$name-err.log"
    $proc = Start-Process kubectl -ArgumentList @('-n', $namespace, 'port-forward', $service, "${port}:${targetPort}") -WindowStyle Hidden -RedirectStandardOutput $out -RedirectStandardError $err -PassThru
    $script:processes += $proc
    return $port
}

function Prom([int]$port, [string]$query) {
    $uri = "http://127.0.0.1:$port/api/v1/query?query=$([uri]::EscapeDataString($query))"
    $response = Invoke-RestMethod -Uri $uri -TimeoutSec 10
    if ($response.status -ne 'success') { throw "Ошибка запроса Prometheus: $query" }
    return @($response.data.result)
}

function BankStatus([int]$port, [string]$paymentId) {
    try {
        $response = Invoke-WebRequest -Uri "http://127.0.0.1:$port/v1/authorizations/$paymentId" -SkipHttpErrorCheck -TimeoutSec 10
        return [int]$response.StatusCode
    } catch { throw "Эмулятор банка недоступен: $($_.Exception.Message)" }
}

function BankDecision([int]$port, [string]$paymentId) {
    try {
        $response = Invoke-WebRequest -Uri "http://127.0.0.1:$port/v1/authorizations/$paymentId" -SkipHttpErrorCheck -TimeoutSec 10
    } catch { throw "Эмулятор банка недоступен: $($_.Exception.Message)" }
    if ($response.StatusCode -eq 404) { throw 'Банк не знает платёж после отмены. Эмулятор хранит решения в памяти: проверьте, не перезапускался ли его под.' }
    if ($response.StatusCode -ne 200) { throw "Банк ответил HTTP $($response.StatusCode) на запрос решения." }
    return ($response.Content | ConvertFrom-Json).status
}

try {
    Note "Учение восстановления. ID: $id."
    if ((Kube @('config', 'current-context')) -ne 'k3d-highload') { throw 'Нужен контекст k3d-highload.' }
    $app = (Kube @('-n', 'argocd', 'get', 'application', 'highload', '-o', 'json')) | ConvertFrom-Json
    if ($app.status.sync.status -ne 'Synced' -or $app.status.health.status -ne 'Healthy') { throw 'Argo CD должен быть Synced и Healthy.' }
    if ($null -ne $app.metadata.annotations -and $null -ne $app.metadata.annotations.PSObject.Properties['argocd.argoproj.io/skip-reconcile']) { throw 'Аннотация skip-reconcile уже задана.' }
    $deployment = (Kube @('-n', 'highload', 'get', 'deployment', 'payments-api', '-o', 'json')) | ConvertFrom-Json
    if ($deployment.status.availableReplicas -lt 1 -or $deployment.status.availableReplicas -ne $deployment.status.replicas) { throw 'Payments API не готов.' }
    $container = @($deployment.spec.template.spec.containers | Where-Object name -eq 'payments-api')
    if ($container.Count -ne 1) { throw 'Контейнер payments-api не найден.' }
    if (@($container[0].env | Where-Object { $_.name -in @('ASPNETCORE_ENVIRONMENT', 'DOTNET_ENVIRONMENT', 'Recovery__DrillPaymentId') }).Count -gt 0) { throw 'Настройки окружения или учения уже заданы; исходное состояние не изменено.' }
    if ((Sql 'SELECT count(*) FROM pending_payments WHERE manual_review OR recovery_attempts > 0') -ne '0') { throw 'В очереди уже есть платежи с ошибками или на ручном разборе.' }

    $promPort = OpenForward 'monitoring' 'svc/monitoring-prometheus' 9090 'prometheus'
    $bankPort = OpenForward 'highload' 'svc/bank-emulator' 5300 'bank'
    $ready = $false
    for ($i = 0; $i -lt 30; $i++) {
        try {
            $metric = @(Prom $promPort 'payments_recovery_manual_review')
            $bankReady = (Invoke-WebRequest -Uri "http://127.0.0.1:$bankPort/healthz" -TimeoutSec 2).StatusCode -eq 200
            if ($metric.Count -gt 0 -and $bankReady) { $ready = $true; break }
        } catch { }
        Start-Sleep -Seconds 1
    }
    if (-not $ready) { throw 'Prometheus или банк недоступен; см. журналы port-forward.' }
    if (@($metric | Where-Object { [double]$_.value[1] -ne 0 }).Count -gt 0) { throw 'Метрика ручного разбора уже ненулевая.' }
    $rules = Invoke-RestMethod -Uri "http://127.0.0.1:$promPort/api/v1/rules?type=alert" -TimeoutSec 10
    $rule = @($rules.data.groups.rules | Where-Object name -eq 'PaymentsRecoveryManualReview')
    if ($rule.Count -ne 1 -or $rule[0].health -ne 'ok' -or $rule[0].state -ne 'inactive') { throw 'Правило ручного разбора отсутствует, нездорово или активно.' }
    if ((BankStatus $bankPort $id) -ne 404) { throw 'Банк уже знает случайный ID или вернул ошибку.' }
    if ($Preflight) { Note 'Предварительная проверка пройдена. Стенд не изменялся.'; $result = 0; return }

    # A fixed lock prevents two copies of this drill. Other drill tools must not run concurrently.
    Kube @('-n', 'highload', 'create', 'configmap', 'recovery-drill-lock', "--from-literal=owner=$id") | Out-Null
    $locked = $true
    $paused = $true
    Kube @('-n', 'argocd', 'annotate', 'application', 'highload', 'argocd.argoproj.io/skip-reconcile=true', '--overwrite') | Out-Null
    $changed = $true
    Kube @('-n', 'highload', 'set', 'env', 'deployment/payments-api', 'ASPNETCORE_ENVIRONMENT=RecoveryDrill', "Recovery__DrillPaymentId=$id") | Out-Null
    Kube @('-n', 'highload', 'rollout', 'status', 'deployment/payments-api', '--timeout=240s') | Out-Null

    # The rollout is done when the new pods are ready, while an old one is still shutting down. It has no simulated failure
    # and would recover the payment as an ordinary one, so the payment is created only after the last old pod is gone.
    $deadline = [DateTime]::UtcNow.AddSeconds(90)
    do {
        $pods = (Kube @('-n', 'highload', 'get', 'pods', '-l', 'app.kubernetes.io/name=payments-api', '-o', 'json')) | ConvertFrom-Json
        $old = @($pods.items | Where-Object {
            $_.status.phase -notin @('Succeeded', 'Failed') -and
            @($_.spec.containers.env | Where-Object { $_.name -eq 'Recovery__DrillPaymentId' -and $_.value -eq $id }).Count -eq 0
        })
        if ($old.Count -eq 0) { break }
        Start-Sleep -Seconds 1
    } while ([DateTime]::UtcNow -lt $deadline)
    if ($old.Count -gt 0) { throw "Старые поды Payments API не остановились: $($old.metadata.name -join ', ')." }

    # Synthetic created payment: never sent to the bank. Its 404 makes recovery void it after the drill (timeout reversal).
    $sql = "WITH p AS (INSERT INTO payments (id, merchant_id, idempotency_key, request_hash, amount, currency, status, created_at) VALUES ('$id', 889945673, '$id', 'recovery-drill', 10000, 'RUB', 'created', now() - interval '2 minutes') RETURNING id, created_at) INSERT INTO pending_payments (id, created_at) SELECT id, created_at FROM p;"
    $inserted = $true
    Sql $sql | Out-Null
    Note 'Создан синтетический платёж; он не отправлялся в банк. Ожидание пяти ошибок.'
    $last = 0
    $deadline = [DateTime]::UtcNow.AddMinutes(12)
    while ([DateTime]::UtcNow -lt $deadline) {
        $row = Sql "SELECT recovery_attempts || '|' || manual_review || '|' || coalesce(retry_after::text,'') FROM pending_payments WHERE id='$id'"
        if (-not $row) { throw 'Платёж исчез из очереди до завершения проверки; проверьте версию образа Payments API.' }
        $fields = $row -split '\|'
        $attempt = [int]$fields[0]
        if ($attempt -ne $last) {
            if ($attempt -ne ($last + 1)) { throw "Не удалось наблюдать каждую попытку: было $last, стало $attempt." }
            if (($attempt -lt 5 -and $fields[1] -ne 'false') -or -not $fields[2]) { throw 'Некорректные поля отсрочки или ручного разбора.' }
            Note "Попыток: $attempt; manual_review=$($fields[1]); retry_after=$($fields[2])"
            $last = $attempt
        }
        if ($attempt -eq 5 -and $fields[1] -eq 'true') { break }
        if ($attempt -gt 5) { throw 'Неожиданное количество попыток.' }
        Start-Sleep -Seconds 5
    }
    if ($last -ne 5 -or $fields[1] -ne 'true') { throw 'Платёж не перешёл на ручной разбор за отведённое время.' }
    $deadline = [DateTime]::UtcNow.AddMinutes(3)
    $firing = $false
    while ([DateTime]::UtcNow -lt $deadline) {
        if ((Sql "SELECT count(*) FROM pending_payments WHERE manual_review AND id <> '$id'") -ne '0') { throw 'Другой платёж тоже требует ручного разбора; нельзя однозначно подтвердить алерт.' }
        if (@(Prom $promPort 'ALERTS{alertname="PaymentsRecoveryManualReview",alertstate="firing"}' | Where-Object { [double]$_.value[1] -eq 1 }).Count -gt 0) { $firing = $true; break }
        Start-Sleep -Seconds 5
    }
    if (-not $firing) { throw 'Алерт не сработал за отведённое время.' }
    Note 'Алерт PaymentsRecoveryManualReview сработал.'

    if ((BankStatus $bankPort $id) -ne 404) { throw 'Состояние банка изменилось. Платёж оставлен на ручном разборе.' }
    Kube @('-n', 'highload', 'set', 'env', 'deployment/payments-api', 'ASPNETCORE_ENVIRONMENT-', 'Recovery__DrillPaymentId-') | Out-Null
    Kube @('-n', 'highload', 'rollout', 'status', 'deployment/payments-api', '--timeout=240s') | Out-Null
    $changed = $false
    if ((BankStatus $bankPort $id) -ne 404) { throw 'Состояние банка изменилось. Платёж оставлен на ручном разборе.' }
    $updated = Sql "UPDATE pending_payments SET recovery_attempts=0, retry_after=NULL, manual_review=false WHERE id='$id' AND manual_review RETURNING id"
    if ($updated -ne $id) { throw 'Не удалось вернуть именно тестовый платёж в очередь.' }
    $deadline = [DateTime]::UtcNow.AddMinutes(3)
    do {
        $status = Sql "SELECT status FROM payments WHERE id='$id'"
        if ($status -eq 'voided') { break }
        Start-Sleep -Seconds 5
    } while ([DateTime]::UtcNow -lt $deadline)
    if ($status -ne 'voided') { throw "Ожидался статус voided, получен $status." }
    # The status is written before the void is sent. Until the bank answers, the row in pending_payments is the debt to it.
    $deadline = [DateTime]::UtcNow.AddMinutes(3)
    do {
        $debt = Sql "SELECT recovery_attempts || '|' || manual_review || '|' || bank_void_owed FROM pending_payments WHERE id='$id'"
        if (-not $debt) { break }
        Start-Sleep -Seconds 5
    } while ([DateTime]::UtcNow -lt $deadline)
    if ($debt) { throw "Платёж voided, но не ушёл из pending_payments: отмена в банке не подтверждена (recovery_attempts|manual_review|bank_void_owed = $debt)." }
    # The row also goes away when the bank had declined the payment, so the bank is asked for its own decision.
    $decision = BankDecision $bankPort $id
    if ($decision -ne 'voided') { throw "Ожидалось решение банка voided, получено $decision." }
    Note 'Отмена дошла до банка: запись ушла из pending_payments, решение банка — voided.'
    $ledger = Sql "SELECT (SELECT count(*) FROM postings WHERE payment_id='$id') || '|' || (SELECT count(*) FROM processed_payments WHERE payment_id='$id')" 'ledger'
    if ($ledger -ne '0|0') { throw "Для отменённого платежа обнаружены записи Ledger: $ledger." }
    Note 'На момент проверки проводок и отметки обработки Ledger для платежа нет.'
    # OTLP series for the previous pods remain queryable for up to five minutes after a rollout.
    # The alert takes their last non-zero value into account until they become stale.
    $deadline = [DateTime]::UtcNow.AddMinutes(8)
    do {
        $alert = @(Prom $promPort 'ALERTS{alertname="PaymentsRecoveryManualReview",alertstate="firing"}')
        $values = @(Prom $promPort 'payments_recovery_manual_review')
        if ($alert.Count -eq 0 -and $values.Count -gt 0 -and @($values | Where-Object { [double]$_.value[1] -ne 0 }).Count -eq 0) { break }
        Start-Sleep -Seconds 5
    } while ([DateTime]::UtcNow -lt $deadline)
    if ($alert.Count -ne 0 -or $values.Count -eq 0 -or @($values | Where-Object { [double]$_.value[1] -ne 0 }).Count -ne 0) {
        $details = ($values | ForEach-Object { "$($_.metric.instance)=$($_.value[1])" }) -join ', '
        throw "Алерт не погас или метрика отсутствует: активных рядов алерта $($alert.Count), значения метрики [$details]."
    }
    Note 'Платёж завершён: voided. Алерт погас.'
    $result = 0
} catch {
    Note "Ошибка: $($_.Exception.Message)"
    if ($inserted) { Note "Проверьте платёж $id и решение банка до любого ручного возврата в обработку." }
} finally {
    if ($changed) {
        try {
            Kube @('-n', 'highload', 'set', 'env', 'deployment/payments-api', 'ASPNETCORE_ENVIRONMENT-', 'Recovery__DrillPaymentId-') | Out-Null
            Kube @('-n', 'highload', 'rollout', 'status', 'deployment/payments-api', '--timeout=240s') | Out-Null
            Note 'Настройки Payments API восстановлены.'
        } catch { Note "ОШИБКА восстановления Payments API: $($_.Exception.Message)"; $result = 1 }
    }
    if ($paused) {
        try { Kube @('-n', 'argocd', 'annotate', 'application', 'highload', 'argocd.argoproj.io/skip-reconcile-') | Out-Null; Note 'Синхронизация Argo CD возобновлена.' }
        catch { Note "ОШИБКА восстановления Argo CD: $($_.Exception.Message)"; $result = 1 }
    }
    if ($locked) {
        try {
            $owner = Kube @('-n', 'highload', 'get', 'configmap', 'recovery-drill-lock', '-o', 'jsonpath={.data.owner}')
            if ($owner -ne $id) { throw 'Блокировка принадлежит другому запуску; удаление пропущено.' }
            Kube @('-n', 'highload', 'delete', 'configmap', 'recovery-drill-lock') | Out-Null
        }
        catch { Note "ОШИБКА удаления блокировки: $($_.Exception.Message)"; $result = 1 }
    }
    foreach ($process in $processes) { if (-not $process.HasExited) { Stop-Process -Id $process.Id -ErrorAction SilentlyContinue } }
    Note "Отчёт: $report"
}
exit $result
