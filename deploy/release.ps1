# Release of services to the k3d stand through git: build the image tagged with the commit, load it into the nodes,
# write the tag into deploy/k8s/kustomization.yaml, commit and push, then wait until Argo CD has applied the commit
# and the pods have rolled, and one payment goes through the whole path (deploy/smoke.ps1).
# The usual way is CI: Backend CI or Frontend CI builds the image in GitHub Actions, pushes it to ghcr.io and commits
# the tag. This script is the way without CI or without the internet: the image gets the same name as from
# CI, but it is built here and loaded into the nodes; imagePullPolicy IfNotPresent keeps the cluster from pulling it.
#
#   .\deploy\release.ps1 -Services payments-api                  # one service
#   .\deploy\release.ps1 -Services payments-api,ledger-service
#   .\deploy\release.ps1                                         # all five
#   .\deploy\release.ps1 -Services payments-api -NoPush          # commit only, push later
#
# The image is built from the working tree, but tagged with HEAD: so the sources of a service must be committed,
# otherwise the tag would name a commit the image does not match. The script refuses to release a service whose
# sources have uncommitted changes.

param(
    [ValidateSet("payments-api", "ledger-service", "history-service", "bank-emulator", "antifraud", "frontend")]
    [string[]]$Services = @("payments-api", "ledger-service", "history-service", "bank-emulator", "antifraud", "frontend"),
    [string]$Cluster = "highload",
    [switch]$NoPush,
    [string]$ExpectedFailOpen = 'default'
)

$ErrorActionPreference = "Stop"
# The same names as the images CI pushes (deploy/ci-release.py).
$registry = "ghcr.io/zr-roman"
$root = Split-Path $PSScriptRoot -Parent
Set-Location $root

# What each image is built from: its Dockerfile and the sources that go into it.
$buildContext = @(".dockerignore")
$dotnetShared = @("src/Platform", "src/Contracts", "Directory.Build.props", "Directory.Packages.props")
$catalog = @{
    "payments-api"   = @{ Dockerfile = "src/Payments.Api/Dockerfile";        Sources = @("src/Payments.Api") + $dotnetShared + $buildContext }
    "ledger-service" = @{ Dockerfile = "src/Ledger.Service/Dockerfile";      Sources = @("src/Ledger.Service") + $dotnetShared + $buildContext }
    "history-service" = @{ Dockerfile = "src/History.Service/Dockerfile";   Sources = @("src/History.Service") + $dotnetShared + $buildContext }
    "bank-emulator"  = @{ Dockerfile = "src/bank-emulator/Dockerfile";       Sources = @("src/bank-emulator") + $buildContext }
    "antifraud"      = @{ Dockerfile = "src/antifraud-service/Dockerfile";   Sources = @("src/antifraud-service") + $buildContext }
    "frontend"       = @{ Dockerfile = "frontend/Dockerfile";                 Sources = @("frontend") + $buildContext }
}

function Invoke-Checked([string]$what, [scriptblock]$command) {
    & $command
    if ($LASTEXITCODE -ne 0) { throw "$what failed (exit code $LASTEXITCODE)" }
}

& (Join-Path $PSScriptRoot 'release-guard.ps1') -ExpectedFailOpen $ExpectedFailOpen

# 1. Committed sources only.
foreach ($service in $Services) {
    $dirty = git status --porcelain -- $catalog[$service].Sources
    if ($dirty) {
        throw "Uncommitted changes in the sources of ${service}:`n$($dirty -join "`n")`nCommit them first, or leave $service out."
    }
}
$tag = (git rev-parse --short=12 HEAD).Trim()
Write-Host "Release $($Services -join ', ') as $tag"

# 2. Build. The layers of an unchanged service come from the cache: only the tag is new.
# @(...): with one service the loop yields a single string, and @images would then pass it to k3d letter by letter.
$images = @(foreach ($service in $Services) {
    $image = "$registry/${service}:$tag"
    # Out-Host: the build log goes to the screen, not into $images (in PowerShell all output of the loop is its result).
    Invoke-Checked "docker build $image" { docker build -t $image -f $catalog[$service].Dockerfile . | Out-Host }
    $image
})

# 3. Into the nodes before the tag reaches git: once Argo CD sees the tag, the pods must find the image at once.
Invoke-Checked "k3d image import" { k3d image import $images -c $Cluster | Out-Host }

# 4. The image in kustomization.yaml: after "- name: <service>" in the images block, newTag and then newName, the same
# lines CI writes (deploy/ci-release.py).
$path = "deploy/k8s/kustomization.yaml"
$text = Get-Content $path -Raw
$nl = if ($text.Contains("`r`n")) { "`r`n" } else { "`n" }
foreach ($service in $Services) {
    $pattern = "(?m)^(?<indent>[ \t]*)- name: $([regex]::Escape($service))[ \t]*\r?\n(?<inner>[ \t]*)newTag:[ \t]*\S+(?:\r?\n[ \t]*newName:[ \t]*\S+)?"
    if ($text -notmatch $pattern) { throw "No images entry for $service in $path" }
    $text = [regex]::Replace($text, $pattern, {
        param($m)
        $indent = $m.Groups["indent"].Value; $inner = $m.Groups["inner"].Value
        "$indent- name: $service$nl${inner}newTag: $tag$nl${inner}newName: $registry/$service"
    })
}
Set-Content $path $text -NoNewline

# 5. Commit the tag alone, whatever else is staged or changed.
Invoke-Checked "git commit" { git commit -m "Release: $($Services -join ', ') $tag" -- $path }
if ($NoPush) {
    Write-Host "Committed, not pushed: git push"
    return
}
Invoke-Checked "git push" { git push }
$commit = (git rev-parse HEAD).Trim()

# 6. Wait until Argo CD has applied this very commit, then until the pods have rolled. Without the refresh Argo CD
# reads the repository every 3 minutes; the annotation is the Refresh button of its UI.
Write-Host "Pushed $($commit.Substring(0, 12)). Waiting for Argo CD to sync it"
Invoke-Checked "argocd refresh" { kubectl -n argocd annotate application highload argocd.argoproj.io/refresh=normal --overwrite | Out-Null }
$deadline = (Get-Date).AddMinutes(5)
while ($true) {
    $app = kubectl -n argocd get application highload -o json | ConvertFrom-Json
    if ($app.status.sync.revision -eq $commit -and $app.status.sync.status -eq "Synced") { break }
    if ((Get-Date) -gt $deadline) {
        throw "Argo CD has not synced $commit in 5 minutes: sync $($app.status.sync.status) at $($app.status.sync.revision)"
    }
    Start-Sleep 3
}
foreach ($service in $Services) {
    # A new pod that does not get ready fails the rollout here, not five minutes later in someone's browser.
    Invoke-Checked "rollout of $service" { kubectl -n highload rollout status deployment/$service --timeout=180s }
}
& (Join-Path $PSScriptRoot 'release-guard.ps1') -ExpectedFailOpen $ExpectedFailOpen -CheckPods
# 7. One payment through the whole path, as a client sees it (deploy/smoke.ps1): Ready pods mean only that the
# health check answers, and a broken variable or NetworkPolicy shows here, not under the next load.
& (Join-Path $PSScriptRoot "smoke.ps1")
Write-Host "Released: $($Services -join ', ') $tag"
