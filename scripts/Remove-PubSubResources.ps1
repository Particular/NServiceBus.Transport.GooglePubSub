[CmdletBinding(SupportsShouldProcess)]
param(
    [Parameter(Mandatory)][string]$Project,
    [string]$Prefix,
    [switch]$All
)

if (-not $Prefix -and -not $All) { throw "Specify -Prefix, or -All to delete everything in $Project." }

# Call the real executable, not gcloud.ps1, so -WhatIf doesn't leak into it
$gcloud = (Get-Command gcloud -CommandType Application | Select-Object -First 1).Source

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
    $subs   | ForEach-Object -Parallel { & $using:gcloud pubsub subscriptions delete $_ --project=$using:Project --quiet } -ThrottleLimit 10
    $topics | ForEach-Object -Parallel { & $using:gcloud pubsub topics delete $_ --project=$using:Project --quiet } -ThrottleLimit 10
}