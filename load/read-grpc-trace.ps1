param([Parameter(Mandatory)][string]$Folder)
$ErrorActionPreference = 'Stop'
$events = foreach ($file in @((Get-ChildItem $Folder -Filter 'payments-api*-limiter-*.log'), (Get-Item "$Folder/antifraud.log"))) {
    foreach ($line in [System.IO.File]::ReadLines($file.FullName)) {
        foreach ($piece in ($line -split 'AF_TRACE ' | Select-Object -Skip 1)) {
            try { $piece.Trim() | ConvertFrom-Json } catch { Write-Warning "Invalid trace record in $($file.Name)" }
        }
    }
}
$rows = foreach ($group in ($events | Group-Object id)) {
    $cs = @($group.Group | Where-Object { $_.side -eq 'client' -and $_.phase -eq 'start' })
    $cf = @($group.Group | Where-Object { $_.side -eq 'client' -and $_.phase -eq 'finish' })
    $ss = @($group.Group | Where-Object { $_.side -eq 'server' -and $_.phase -eq 'start' })
    $sf = @($group.Group | Where-Object { $_.side -eq 'server' -and $_.phase -eq 'finish' })
    [pscustomobject]@{Id=$group.Name; ClientStartMs=$cs[0].unixMs; ServerStartMs=$ss[0].unixMs
        ApparentBeforeServerMs=if($cs.Count -and $ss.Count){$ss[0].unixMs-$cs[0].unixMs}
        ClientElapsedMs=$cf[0].elapsedMs; ServerElapsedMs=$sf[0].elapsedMs; Status=$cf[0].status; Pid=$ss[0].pid
        ClientStartCount=$cs.Count; ClientFinishCount=$cf.Count; ServerStartCount=$ss.Count; ServerFinishCount=$sf.Count }
}
$rows | Export-Csv "$Folder/grpc-attempts.csv" -Encoding utf8
"Attempts: $($rows.Count); server starts: $( @($rows | Where-Object ServerStartCount -gt 0).Count ); client finishes: $( @($rows | Where-Object ClientFinishCount -gt 0).Count )"
'Clock differences and logging latency affect ApparentBeforeServerMs. Missing server events do not prove that a request never arrived.'
'Includes warm-up, measurement and recovery; use ClientStartMs to select the desired interval.'
'Output: ' + (Join-Path $Folder 'grpc-attempts.csv')
