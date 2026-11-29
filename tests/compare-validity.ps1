function Test-CompareRoundSet {
    param([object[]]$Rows, [int]$Rounds, [int]$Requests, [double]$MaxDispatchLagP95Ms = 100)
    $missing = [System.Collections.Generic.List[string]]::new()
    $invalid = [System.Collections.Generic.List[string]]::new()
    foreach ($rd in 1..$Rounds) {
        foreach ($face in @('direct', 'gateway')) {
            $cell = @($Rows | Where-Object { $_.round -eq $rd -and $_.face -eq $face })
            if ($cell.Count -ne 1) {
                $missing.Add("$rd/$face")
                continue
            }
            $row = $cell[0]
            if (-not $row.ok -or $row.n -ne $Requests -or $row.failed -ne 0 -or $row.incomplete -ne 0 -or
                [double]::IsNaN([double]$row.dispatch_lag_p95) -or $row.dispatch_lag_p95 -gt $MaxDispatchLagP95Ms) {
                $invalid.Add("round=$rd face=$face n=$($row.n) failed=$($row.failed) incomplete=$($row.incomplete) dispatch_lag_p95=$($row.dispatch_lag_p95)")
            }
        }
    }
    return [pscustomobject]@{ valid = ($missing.Count -eq 0 -and $invalid.Count -eq 0); missing = $missing.ToArray(); invalid = $invalid.ToArray() }
}
