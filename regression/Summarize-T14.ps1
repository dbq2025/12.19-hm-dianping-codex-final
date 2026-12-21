param([Parameter(Mandatory=$true)][string]$RunDirectory)

$ErrorActionPreference = 'Stop'
$cache = Get-Content -LiteralPath (Join-Path $RunDirectory 't14-cache.json') -Raw | ConvertFrom-Json
$seckill = Get-Content -LiteralPath (Join-Path $RunDirectory 't14-seckill.json') -Raw | ConvertFrom-Json -AsHashtable
$events = Get-Content -LiteralPath (Join-Path $RunDirectory 't13-summary.json') -Raw | ConvertFrom-Json
$orders = @($events.orders | Where-Object voucher -eq ([string]$seckill.voucherId))
$expected = @($seckill.acceptedOrderToUser.Keys | Sort-Object)
$actual = @($orders | Where-Object { $_.new -and $_.created -and !$_.terminated } |
    ForEach-Object order | Sort-Object)
if ($expected.Count -ne 48 -or $orders.Count -ne 48 -or (Compare-Object $expected $actual)) {
    throw 'T14 observation does not match the 48 durable order IDs'
}
$times = @($orders | Where-Object { $null -ne $_.finalDurationMs } | ForEach-Object finalDurationMs | Sort-Object)
if (!$times.Count) { throw 'T14 has no usable final latency samples' }
if ($cache.Count -ne 18 -or @($cache | Where-Object { $_.failures -ne 0 }).Count) {
    throw 'T14 cache windows incomplete or failed'
}
$rows = foreach ($group in ($cache | Group-Object mode,phase)) {
    $windows = @($group.Group)
    if ($windows.Count -ne 3 -or @($windows.round | Sort-Object -Unique).Count -ne 3) {
        throw "Expected three rounds: $($group.Name)"
    }
    $samples = @($windows | ForEach-Object latenciesMicros | Sort-Object)
    $first = @($windows | ForEach-Object firstRequestMicros | Sort-Object)
    $requests = ($windows.requests | Measure-Object -Sum).Sum
    $queries = ($windows.sqlQueries | Measure-Object -Sum).Sum
    [ordered]@{
        mode = $windows[0].mode
        phase = $windows[0].phase
        rounds = $windows.Count
        requests = $requests
        failures = 0
        successPerSecond = [Math]::Round($requests / ($windows.seconds | Measure-Object -Sum).Sum, 2)
        p95Micros = $samples[[Math]::Ceiling($samples.Count * .95) - 1]
        p99Micros = $samples[[Math]::Ceiling($samples.Count * .99) - 1]
        firstP95Micros = $first[[Math]::Ceiling($first.Count * .95) - 1]
        sqlQueries = $queries
        effectiveCacheHitRate = 1 - $queries / $requests
    }
}
$seckill['finalSamples'] = $times.Count
$seckill['finalMissingSamples'] = $orders.Count - $times.Count
$seckill['finalP95Ms'] = $times[[Math]::Ceiling($times.Count * .95) - 1]
$seckill['finalP99Ms'] = $times[[Math]::Ceiling($times.Count * .99) - 1]
$seckill['finalMaxMs'] = $times[-1]
[ordered]@{cache = @($rows); seckill = $seckill} | ConvertTo-Json -Depth 8
