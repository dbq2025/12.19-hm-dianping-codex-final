param(
    [Parameter(Mandatory=$true)][string]$RunDirectory
)

$ErrorActionPreference = 'Stop'
$directory = Get-Item -LiteralPath $RunDirectory
$latest = @{}
$orders = @{}
$counts = @{}
$durations = @{ reserve = [Collections.Generic.List[long]]::new(); request = [Collections.Generic.List[long]]::new(); final = [Collections.Generic.List[long]]::new() }
$stock = [Collections.Generic.List[string]]::new()
$asOf = [DateTimeOffset]::new((Get-Item -LiteralPath (Join-Path $directory.FullName "regression.log")).LastWriteTimeUtc).ToUnixTimeMilliseconds()
foreach ($file in (Get-ChildItem -LiteralPath $directory.FullName -File -Filter '*.log' | Where-Object Name -NotMatch '^(nginx|browser)')) {
    foreach ($line in [IO.File]::ReadLines($file.FullName)) {
        if ($line -match 'T13_COUNTS instance=([\w-]+) counts=\{([^}]*)\}') {
            $instance = $Matches[1]
            $snapshot = @{}
            foreach ($pair in ($Matches[2] -split ', ')) {
                if ($pair -match '^([a-z._]+)=(\d+)$') { $snapshot[$Matches[1]] = [long]$Matches[2] }
            }
            $latest[$instance] = $snapshot
        }
        if ($line -match 'T13_EVENT instance=([\w-]+) event=(\w+) result=(\w+) voucher=(\d+) order=(\d+) acceptedAt=(\d+) durationMs=(-?\d+)') {
            $event = $Matches[2]
            $result = $Matches[3]
            $key = $Matches[5]
            $accepted = [long]$Matches[6]
            $duration = [long]$Matches[7]
            if (!$orders.ContainsKey($key)) {
                $orders[$key] = @{ order = $key; voucher = $Matches[4]; acceptedAt = $accepted; new = $false; created = $false; terminated = $false; retries = 0; replay = 0; finalDurationMs = $null }
            }
            $order = $orders[$key]
            if ($accepted -gt 0) { $order.acceptedAt = $accepted }
            switch ("$event.$result") {
                'reserve.new' { if (!$order.new -and $duration -ge 0) { $durations.reserve.Add($duration) }; $order.new = $true }
                'request.accepted' { if ($duration -ge 0) { $durations.request.Add($duration) } }
                'consume.created' { $order.created = $true; if ($duration -ge 0) { $order.finalDurationMs = $duration } }
                'consume.replay' { $order.replay++ }
                'recovery.retry' { $order.retries++ }
                'recovery.terminated' { $order.terminated = $true; if ($duration -ge 0 -and $null -eq $order.finalDurationMs) { $order.finalDurationMs = $duration } }
                'recovery.complete' { $order.created = $true; if ($duration -ge 0 -and $null -eq $order.finalDurationMs) { $order.finalDurationMs = $duration } }
            }
        }
        if ($line -match 'T13_STOCK (.+)$') { $stock.Add($Matches[1]) }
    }
}
foreach ($snapshot in $latest.Values) {
    foreach ($key in $snapshot.Keys) { $counts[$key] = [long]$counts[$key] + $snapshot[$key] }
}
foreach ($order in $orders.Values) {
    if ($null -ne $order.finalDurationMs) { $durations.final.Add($order.finalDurationMs) }
    if ($order.new -and !$order.created -and !$order.terminated -and $order.acceptedAt -gt 0) { $order.pendingAgeMs = [Math]::Max(0, $asOf - $order.acceptedAt) }
}
function Percentiles($values) {
    $sorted = @($values | Sort-Object)
    $result = @{ samples = $sorted.Count }
    foreach ($percentile in @(50, 95, 99)) {
        $result["p$percentile"] = if ($sorted.Count) { $sorted[[Math]::Ceiling($sorted.Count*$percentile/100)-1] } else { $null }
    }
    $result
}
[ordered]@{
    warning = 'Log-derived counts and snapshots may omit events at process exit. Verify final counts with durable order and reservation records.'
    instances = $latest.Count
    counters = $counts
    orders = @($orders.Values | Sort-Object order)
    newOrders = @($orders.Values | Where-Object new).Count
    createdOrders = @($orders.Values | Where-Object created).Count
    terminatedOrders = @($orders.Values | Where-Object terminated).Count
    unresolvedOrders = @($orders.Values | Where-Object { $_.new -and !$_.created -and !$_.terminated }).Count
    reserveDurationMs = Percentiles $durations.reserve
    requestDurationMs = Percentiles $durations.request
    finalDurationMs = Percentiles $durations.final
    stock = $stock
} | ConvertTo-Json -Depth 6
