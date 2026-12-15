# Exercise the webhook smoke flow with an isolated local HTTP stub; no cluster or real payment is used.
$ErrorActionPreference = 'Stop'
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
    $id = '00000000-0000-4000-8000-000000000001'
    $disabled = $false
    $secretRemoved = $false
    while ($server.IsListening) {
        $ctx = $server.GetContext()
        $path = $ctx.Request.Url.AbsolutePath
        $method = $ctx.Request.HttpMethod
        Write-Output "$method $path"
        if ($ctx.Request.HasEntityBody) { $reader = [System.IO.StreamReader]::new($ctx.Request.InputStream); $null = $reader.ReadToEnd(); $reader.Dispose() }
        $status = 200
        $body = '{}'
        if ($path -eq '/ready') { $body = '{}' }
        elseif ($path -eq '/test-state') { $body = @{ disabled=$disabled; secretRemoved=$secretRemoved } | ConvertTo-Json -Compress }
        elseif ($path -eq '/test-reset') { $disabled = $false; $secretRemoved = $false }
        elseif ($path -match '^/merchants/\d+/webhook$' -and $method -eq 'GET') { $status = 404 }
        elseif ($path -match '^/merchants/\d+/webhook$' -and $method -eq 'PUT') { $status = 201; $body = '{"secret":"test-secret"}' }
        elseif ($path -match '^/merchants/\d+/webhook$' -and $method -eq 'DELETE') { $status = 204; $disabled = $true }
        elseif ($path -match '^/__test__/secrets/\d+$' -and $method -eq 'PUT') { $status = 204 }
        elseif ($path -match '^/__test__/secrets/\d+$' -and $method -eq 'DELETE') { $status = 204; $secretRemoved = $true }
        elseif ($path -match '^/balances/merchants/') { $body = if ($paid) { '{"balance":980}' } else { '{"balance":0}' } }
        elseif ($path -eq '/payments' -and $method -eq 'POST') {
            $status = if ($paid) { 200 } else { 201 }
            $paid = $true
            $body = @{ id=$id; status='captured'; fee=20 } | ConvertTo-Json -Compress
        }
        elseif ($path -eq '/invariants') { $body = '{"ok":true}' }
        elseif ($path -match '^/history/merchants/') { $body = @{ items=@(@{ id=$id }) } | ConvertTo-Json -Depth 5 -Compress }
        elseif ($path -eq '/received') { $body = @{ events=@(@{ id="evt_$id"; body=@{ type='payment.captured'; data=@{ paymentId=$id } } }) } | ConvertTo-Json -Depth 6 -Compress }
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
    & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url
    $state = Invoke-RestMethod "$url/test-state"
    if (-not $state.disabled -or -not $state.secretRemoved) { throw 'Smoke did not clean up the test subscription and secret' }
    Invoke-RestMethod "$url/test-reset" | Out-Null
    $failed = $false
    try { & (Join-Path $PSScriptRoot '../deploy/smoke.ps1') -BaseUrl $url -Webhook -WebhookApiUrl $url -WebhookSinkUrl $url }
    catch { $failed = $true }
    $state = Invoke-RestMethod "$url/test-state"
    if (-not $failed -or -not $state.disabled -or -not $state.secretRemoved) { throw 'Smoke did not clean up after a failed payment' }
    Write-Host 'Webhook smoke flow and cleanup passed with HTTP stub.'
}
finally {
    Receive-Job $job -Keep -ErrorAction SilentlyContinue | Out-Host
    try { Invoke-WebRequest "$url/__stop" -TimeoutSec 2 -SkipHttpErrorCheck | Out-Null } catch { }
    Wait-Job $job -Timeout 3 | Out-Null
    Remove-Job $job -Force -ErrorAction SilentlyContinue
}
