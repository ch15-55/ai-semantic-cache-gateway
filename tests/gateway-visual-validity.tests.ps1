#Requires -Version 7.0
. (Join-Path $PSScriptRoot 'compare-validity.ps1')

function Assert-Validity([object[]]$Rows, [bool]$Expected, [string]$Name) {
    $result = Test-CompareRoundSet -Rows $Rows -Rounds 1 -Requests 3
    if ($result.valid -ne $Expected) { throw "${Name}: got valid=$($result.valid), expected $Expected; $($result | ConvertTo-Json -Compress)" }
}

$good = @(
    [pscustomobject]@{ round=1; face='direct'; ok=$true; n=3; failed=0; incomplete=0; dispatch_lag_p95=5 },
    [pscustomobject]@{ round=1; face='gateway'; ok=$true; n=3; failed=0; incomplete=0; dispatch_lag_p95=8 }
)
Assert-Validity $good $true 'complete control'
Assert-Validity @($good | Where-Object face -ne 'gateway') $false 'missing face'
$failed = @(
    [pscustomobject]@{ round=1; face='direct'; ok=$true; n=3; failed=1; incomplete=0; dispatch_lag_p95=5 },
    $good[1]
)
Assert-Validity $failed $false 'failed sample'
$partial = @(
    [pscustomobject]@{ round=1; face='direct'; ok=$true; n=2; failed=0; incomplete=0; dispatch_lag_p95=5 },
    $good[1]
)
Assert-Validity $partial $false 'partial sample count'
$late = @(
    [pscustomobject]@{ round=1; face='direct'; ok=$true; n=3; failed=0; incomplete=0; dispatch_lag_p95=101 },
    $good[1]
)
Assert-Validity $late $false 'dispatch lateness'
$duplicate = @($good) + @($good[0])
Assert-Validity $duplicate $false 'duplicate cell'
Write-Output 'gateway visual comparison validity tests passed'
