param(
    [switch]$CheckPods,
    [string]$Namespace = 'highload',
    [string]$ArgoNamespace = 'argocd',
    [string]$ArgoApplication = 'highload',
    # The base manifest has no environment override; an intentional override must be explicit.
    [string]$ExpectedFailOpen = 'default'
)

$ErrorActionPreference = 'Stop'

function Read-Kubernetes([string[]]$arguments) {
    $result = & kubectl @arguments 2>&1
    if ($LASTEXITCODE -ne 0) { throw "Cannot read Kubernetes state: kubectl $($arguments -join ' ') failed." }
    try { return ($result | Out-String | ConvertFrom-Json -ErrorAction Stop) }
    catch { throw "Cannot parse Kubernetes state: kubectl $($arguments -join ' ')." }
}

function Get-Container($spec, [string]$name) {
    $containers = @($spec.containers | Where-Object name -eq $name)
    if ($containers.Count -ne 1) { throw "Expected exactly one container named $name." }
    # envFrom can introduce any of the guarded variables without their names appearing in the Pod spec.
    if (@($containers[0].envFrom | Where-Object { $null -ne $_ }).Count -gt 0) { throw "Cannot verify environment of $name while envFrom is configured." }
    return $containers[0]
}

function Check-Environment($container, [string]$name) {
    $entries = @($container.env | Where-Object name -eq $name)
    if ($entries.Count -gt 1) { throw "Duplicate environment variable $name." }
    if ($entries.Count -eq 1 -and $null -ne $entries[0].valueFrom) { throw "Cannot verify ${name}: it uses valueFrom." }
    if ($entries.Count -eq 0) { return $null }
    return [string]$entries[0].value
}

$app = Read-Kubernetes @('-n',$ArgoNamespace,'get','application',$ArgoApplication,'-o','json')
$annotation = $app.metadata.annotations.'argocd.argoproj.io/skip-reconcile'
if ($annotation -and $annotation -ne 'false') { throw 'Argo CD reconciliation is paused or has an unrecognised skip-reconcile value.' }

foreach ($name in @('bank-emulator', 'antifraud', 'payments-api')) {
    $deployment = Read-Kubernetes @('-n',$Namespace,'get','deployment',$name,'-o','json')
    $containers = @((Get-Container $deployment.spec.template.spec $name))
    if ($CheckPods) {
        $desired = [int]$deployment.spec.replicas
        if ($desired -lt 1 -or $deployment.status.observedGeneration -lt $deployment.metadata.generation -or
            [int]$deployment.status.updatedReplicas -ne $desired -or [int]$deployment.status.availableReplicas -ne $desired -or
            [int]$deployment.status.replicas -ne $desired) { throw "Deployment $name has not fully rolled out." }
        $pods = Read-Kubernetes @('-n',$Namespace,'get','pods','-l',"app.kubernetes.io/name=$name",'-o','json')
        if (@($pods.items).Count -ne $desired) { throw "Deployment $name has unexpected Pods, including possible old replicas." }
        foreach ($pod in $pods.items) {
            if ($pod.metadata.deletionTimestamp -or $pod.status.phase -ne 'Running' -or
                @($pod.status.conditions | Where-Object { $_.type -eq 'Ready' -and $_.status -eq 'True' }).Count -ne 1) {
                throw "Pod $($pod.metadata.name) is not ready."
            }
            $containers += Get-Container $pod.spec $name
        }
    }
    foreach ($container in $containers) {
        if ($name -eq 'bank-emulator' -and (Check-Environment $container 'BANK_DECLINE_MERCHANTS')) { throw 'BANK_DECLINE_MERCHANTS is enabled; remove the smoke overlay before release.' }
        if ($name -eq 'antifraud' -and (Check-Environment $container 'ANTIFRAUD_DENY_MERCHANTS')) { throw 'ANTIFRAUD_DENY_MERCHANTS is enabled; remove the smoke overlay before release.' }
        if ($name -eq 'payments-api') {
            $actual = Check-Environment $container 'Antifraud__FailOpenBelowAmount'
            if ($ExpectedFailOpen -eq 'default') {
                if ($null -ne $actual) { throw 'Unexpected fail-open override; restore the base manifest or specify the expected value explicitly.' }
            } elseif ($actual -ne $ExpectedFailOpen) { throw 'The Payments API fail-open override does not match the expected value.' }
        }
    }
}
Write-Host 'Release guard passed: no deterministic smoke rules or paused reconciliation detected.'
