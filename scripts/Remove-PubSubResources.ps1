[CmdletBinding(SupportsShouldProcess)]
param(
    [Parameter(Mandatory)][string]$Project,
    [string]$Prefix,
    [switch]$All
)

if (-not $Prefix -and -not $All) { throw "Specify -Prefix, or -All to delete everything in $Project." }

# Call the real executable, not gcloud.ps1, so -WhatIf doesn't leak into it
$gcloud = (Get-Command gcloud -CommandType Application | Select-Object -First 1).Source

# gcloud.cmd runs through cmd.exe, which limits a command line to 8191 characters
function Remove-Resources([string]$Kind, [string[]]$Names) {
    $batch = [System.Collections.Generic.List[string]]::new()
    $length = 0
    foreach ($name in $Names) {
        if ($batch.Count -and $length + $name.Length -gt 6000) {
            & $gcloud pubsub $Kind delete @batch --project=$Project --quiet
            $batch.Clear()
            $length = 0
        }
        $batch.Add($name)
        $length += $name.Length + 1
    }
    if ($batch.Count) { & $gcloud pubsub $Kind delete @batch --project=$Project --quiet }
}

# Without a bundled Python, gcloud.cmd runs every python on PATH to find one, including the Microsoft Store stub
$bundledPython = Join-Path (Split-Path (Split-Path $gcloud)) platform/bundledpython/python.exe
$setPython = $IsWindows -and -not $env:CLOUDSDK_PYTHON -and -not (Test-Path $bundledPython)
if ($setPython) {
    $env:CLOUDSDK_PYTHON = Get-Command python3, python -CommandType Application -ErrorAction Ignore |
        Where-Object Source -notlike '*\WindowsApps\*' | Select-Object -First 1 -ExpandProperty Source
}

try {
    $filter = if ($Prefix) { "name:$Prefix" } else { $null }
    $subs   = @(& $gcloud pubsub subscriptions list --project=$Project --format="value(name.basename())" --filter=$filter --verbosity=error)
    $topics = @(& $gcloud pubsub topics list --project=$Project --format="value(name.basename())" --filter=$filter --verbosity=error)

    if ($subs.Count + $topics.Count -eq 0) { Write-Host "Nothing to delete."; return }

    if ($All -and -not $WhatIfPreference) {
        $choices = '&Yes', '&No'
        $answer = $Host.UI.PromptForChoice("Confirm", "Delete ALL $($subs.Count) subscriptions and $($topics.Count) topics in ${Project}?", $choices, 1)
        if ($answer -ne 0) { return }
    }

    if ($PSCmdlet.ShouldProcess($Project, "Delete $($subs.Count) subscriptions and $($topics.Count) topics")) {
        Remove-Resources subscriptions $subs
        Remove-Resources topics $topics
    }
}
finally {
    if ($setPython) { $env:CLOUDSDK_PYTHON = $null }
}
