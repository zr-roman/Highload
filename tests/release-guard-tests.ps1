$ErrorActionPreference = 'Stop'
$guard = Join-Path $PSScriptRoot '../deploy/release-guard.ps1'
$global:releaseGuardTestScenario = 'ok'

function global:kubectl {
    $global:LASTEXITCODE = 0
    if ($global:releaseGuardTestScenario -eq 'namespace') {
        $expected = if ($args -contains 'application') { 'argo-other' } else { 'stand-other' }
        if ($args[0] -ne '-n' -or $args[1] -ne $expected) { throw "Unexpected namespace $($args -join ' ')" }
        if ($args -contains 'application' -and $args[[array]::IndexOf($args, 'application') + 1] -ne 'app-other') { throw 'Unexpected Argo application' }
    }
    if ($global:releaseGuardTestScenario -eq 'read-error') { $global:LASTEXITCODE = 1; return }
    if ($args -contains 'application') {
        $value = if ($global:releaseGuardTestScenario -eq 'paused') { 'true' } else { 'false' }
        return @{ metadata = @{ annotations = @{ 'argocd.argoproj.io/skip-reconcile' = $value } } } | ConvertTo-Json -Depth 10
    }
    $name = if ($args -contains 'deployment') { $args[[array]::IndexOf($args, 'deployment') + 1] } else { (($args | Where-Object { $_ -like 'app.kubernetes.io/name=*' }) -split '=')[1] }
    $envs = @()
    if ($name -eq 'bank-emulator' -and $global:releaseGuardTestScenario -eq 'bank') { $envs += @{name='BANK_DECLINE_MERCHANTS';value='1-2'} }
    if ($name -eq 'antifraud' -and $global:releaseGuardTestScenario -eq 'antifraud') { $envs += @{name='ANTIFRAUD_DENY_MERCHANTS';value='1-2'} }
    if ($name -eq 'payments-api' -and $global:releaseGuardTestScenario -eq 'failopen') { $envs += @{name='Antifraud__FailOpenBelowAmount';value='0'} }
    if ($name -eq 'bank-emulator' -and $global:releaseGuardTestScenario -eq 'valuefrom') { $envs += @{name='BANK_DECLINE_MERCHANTS';valueFrom=@{secretKeyRef=@{name='secret';key='key'}}} }
    if ($name -eq 'bank-emulator' -and $global:releaseGuardTestScenario -eq 'duplicate-env') { $envs += @{name='BANK_DECLINE_MERCHANTS';value=''}, @{name='BANK_DECLINE_MERCHANTS';value=''} }
    $container = @{name=$name;env=$envs}
    if ($name -eq 'bank-emulator' -and $global:releaseGuardTestScenario -eq 'envfrom') { $container.envFrom = @(@{configMapRef=@{name='test'}}) }
    $containers = @($container)
    if ($name -eq 'bank-emulator' -and $global:releaseGuardTestScenario -eq 'sidecar') { $containers += @{name='sidecar';env=@()} }
    if ($name -eq 'bank-emulator' -and $global:releaseGuardTestScenario -eq 'missing-container') { $containers = @(@{name='sidecar';env=@()}) }
    if ($name -eq 'bank-emulator' -and $global:releaseGuardTestScenario -eq 'duplicate-container') { $containers += $container }
    if ($args -contains 'deployment') {
        $deployment = @{metadata=@{generation=1};spec=@{replicas=1;template=@{spec=@{containers=$containers}}};status=@{observedGeneration=1;replicas=1;updatedReplicas=1;availableReplicas=1}}
        if ($name -eq 'bank-emulator' -and $global:releaseGuardTestScenario -eq 'rollout') { $deployment.status.updatedReplicas = 0 }
        return $deployment | ConvertTo-Json -Depth 12
    }
    if ($global:releaseGuardTestScenario -eq 'old-pod' -and $name -eq 'bank-emulator') { $container.env += @{name='BANK_DECLINE_MERCHANTS';value='1-2'} }
    $pod = @{metadata=@{name="$name-pod"};spec=@{containers=$containers};status=@{phase='Running';conditions=@(@{type='Ready';status='True'})}}
    if ($name -eq 'bank-emulator' -and $global:releaseGuardTestScenario -eq 'terminating-pod') { $pod.metadata.deletionTimestamp = '2026-01-01T00:00:00Z' }
    $items = @($pod)
    if ($name -eq 'bank-emulator' -and $global:releaseGuardTestScenario -eq 'extra-pod') { $items += $pod }
    return @{items=$items} | ConvertTo-Json -Depth 12
}

try {
    & $guard -CheckPods
    $failures = [ordered]@{
        'read-error' = 'Cannot read Kubernetes state'
        'paused' = 'Argo CD reconciliation is paused'
        'bank' = 'BANK_DECLINE_MERCHANTS is enabled'
        'antifraud' = 'ANTIFRAUD_DENY_MERCHANTS is enabled'
        'failopen' = 'Unexpected fail-open override'
        'old-pod' = 'BANK_DECLINE_MERCHANTS is enabled'
        'valuefrom' = 'Cannot verify BANK_DECLINE_MERCHANTS'
        'envfrom' = 'Cannot verify environment of bank-emulator while envFrom is configured'
        'duplicate-env' = 'Duplicate environment variable BANK_DECLINE_MERCHANTS'
        'rollout' = 'Deployment bank-emulator has not fully rolled out'
        'extra-pod' = 'Deployment bank-emulator has unexpected Pods'
        'terminating-pod' = 'Pod bank-emulator-pod is not ready'
        'missing-container' = 'Expected exactly one container named bank-emulator'
        'duplicate-container' = 'Expected exactly one container named bank-emulator'
    }
    foreach ($scenario in $failures.Keys) {
        $global:releaseGuardTestScenario = $scenario
        $errorText = ''
        try { & $guard -CheckPods } catch { $errorText = $_.Exception.Message }
        if (-not $errorText.Contains($failures[$scenario])) { throw "Guard scenario ${scenario}: expected '$($failures[$scenario])', got '$errorText'" }
    }
    $global:releaseGuardTestScenario = 'sidecar'
    & $guard -CheckPods
    $global:releaseGuardTestScenario = 'namespace'
    & $guard -CheckPods -Namespace 'stand-other' -ArgoNamespace 'argo-other' -ArgoApplication 'app-other'
    $global:releaseGuardTestScenario = 'failopen'
    & $guard -CheckPods -ExpectedFailOpen '0'
    Write-Host 'Release guard scenarios passed.'
} finally { Remove-Item Function:global:kubectl -ErrorAction SilentlyContinue }
