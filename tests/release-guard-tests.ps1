$ErrorActionPreference = 'Stop'
$guard = Join-Path $PSScriptRoot '../deploy/release-guard.ps1'
$global:releaseGuardTestScenario = 'ok'

function global:kubectl {
    $global:LASTEXITCODE = 0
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
    $container = @{name=$name;env=$envs}
    if ($args -contains 'deployment') {
        return @{metadata=@{generation=1};spec=@{replicas=1;template=@{spec=@{containers=@($container)}}};status=@{observedGeneration=1;replicas=1;updatedReplicas=1;availableReplicas=1}} | ConvertTo-Json -Depth 12
    }
    if ($global:releaseGuardTestScenario -eq 'old-pod' -and $name -eq 'bank-emulator') { $container.env += @{name='BANK_DECLINE_MERCHANTS';value='1-2'} }
    return @{items=@(@{metadata=@{name="$name-pod"};spec=@{containers=@($container)};status=@{phase='Running';conditions=@(@{type='Ready';status='True'})}})} | ConvertTo-Json -Depth 12
}

try {
    & $guard -CheckPods
    foreach ($scenario in @('read-error','paused','bank','antifraud','failopen','old-pod','valuefrom')) {
        $global:releaseGuardTestScenario = $scenario
        $failed = $false
        try { & $guard -CheckPods } catch { $failed = $true }
        if (-not $failed) { throw "Guard accepted $scenario" }
    }
    $global:releaseGuardTestScenario = 'failopen'
    & $guard -CheckPods -ExpectedFailOpen '0'
    Write-Host 'Release guard scenarios passed.'
} finally { Remove-Item Function:global:kubectl -ErrorAction SilentlyContinue }
