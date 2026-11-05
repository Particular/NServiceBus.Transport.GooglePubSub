[CmdletBinding(SupportsShouldProcess)]
param(
    [Parameter(Mandatory)][string]$Project,
    [string]$Prefix,
    [switch]$All
)

if (-not $Prefix -and -not $All) { throw "Specify -Prefix, or -All to delete everything in $Project." }

# Call the real executable, not gcloud.ps1, so -WhatIf doesn't leak into it
$gcloud = (Get-Command gcloud -CommandType Application | Select-Object -First 1).Source

# gcloud deletes the names in one call sequentially, so run several calls at once.
# gcloud.cmd runs through cmd.exe, which limits a command line to 8191 characters.
function Remove-Resources([string]$Kind, [string[]]$Names) {
    $batches = [System.Collections.Generic.List[object]]::new()
    $batch = [System.Collections.Generic.List[string]]::new()
    $length = 0
    foreach ($name in $Names) {
        if ($batch.Count -eq 20 -or ($batch.Count -and $length + $name.Length -gt 6000)) {
            $batches.Add($batch.ToArray())
            $batch.Clear()
            $length = 0
        }
        $batch.Add($name)
        $length += $name.Length + 1
    }
    if ($batch.Count) { $batches.Add($batch.ToArray()) }

    # gcloud reports deletions on stderr, which -Parallel would surface as errors, so print it as host output.
    # Return the number of failed calls, because the caller cannot see the workers' exit codes.
    @($batches | ForEach-Object -ThrottleLimit 8 -Parallel {
        $names = $_
        & $using:gcloud pubsub $using:Kind delete @names --project=$using:Project --quiet 2>&1 | ForEach-Object { Write-Host $_ }
        if ($LASTEXITCODE) { $true }
    }).Count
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
        $failed = (Remove-Resources subscriptions $subs) + (Remove-Resources topics $topics)
        if ($failed) { throw "$failed gcloud delete calls failed. See the errors above." }
    }
}
finally {
    if ($setPython) { $env:CLOUDSDK_PYTHON = $null }
}
