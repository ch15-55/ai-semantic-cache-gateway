# 初赛一键性能验收与可视化。
#
# 这个脚本会在独立端口启动两个同规格 Mock 后端、普通轮询基线和完整网关，
# 使用同一份固定请求轨迹做低/常规/压力三档 A/B 测试，然后自动生成 HTML 报告。
#
# 默认用法（约 7 分钟）：
#   pwsh -File tests/preliminary-benchmark.ps1
#
# 快速检查（约 40 秒）：
#   pwsh -File tests/preliminary-benchmark.ps1 -Quick
#
# 自定义：
#   pwsh -File tests/preliminary-benchmark.ps1 -Rates "20,26,32" -Rounds 5 -Duration 30s

[CmdletBinding()]
param(
    [string]$Rates = '20,26,32',
    [string]$Duration = '20s',
    [string]$Warmup = '4s',
    [int]$Rounds = 3,
    [int]$Concurrency = 160,
    [int]$DatasetSize = 10,
    [double]$RepeatRatio = 0.5,
    [switch]$Quick,
    [switch]$SkipBuild,
    [switch]$OpenReport
)

$ErrorActionPreference = 'Stop'

# --- 跨设备路径规则（对应 docs/governance/path-and-naming-standard.md）---
# 根目录只从绝对路径来源获得：MAAS_GATEWAY_PROJECT_ROOT（绝对路径），或脚本自身位置。
if ($env:MAAS_GATEWAY_PROJECT_ROOT -and -not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_PROJECT_ROOT)) { throw "MAAS_GATEWAY_PROJECT_ROOT 必须是绝对路径: $env:MAAS_GATEWAY_PROJECT_ROOT" }
$Root = if ($env:MAAS_GATEWAY_PROJECT_ROOT) {
    [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_PROJECT_ROOT)
} else {
    Split-Path -Parent $PSScriptRoot
}
if (-not [System.IO.Path]::IsPathRooted($Root)) { throw "仓库根目录必须是绝对路径: $Root" }
Set-Location $Root

if ($Quick) {
    $Rates = '20,26,32'
    $Duration = '6s'
    $Warmup = '2s'
    $Rounds = 1
}
if ($Rounds -lt 1) { throw 'Rounds 必须大于 0' }
if ($RepeatRatio -lt 0 -or $RepeatRatio -gt 1) { throw 'RepeatRatio 必须在 0~1 之间' }

$RateList = @()
foreach ($part in $Rates.Split(',')) {
    $value = 0.0
    if ([double]::TryParse($part.Trim(), [ref]$value) -and $value -gt 0) {
        $RateList += $value
    }
}
if ($RateList.Count -lt 2) { throw '至少需要两个有效速率，例如 -Rates "30,40,50"' }
$RateList = @($RateList | Sort-Object -Unique)

$GatewayPort = 8180
$BaselinePort = 8190
$MockAPort = 9101
$MockBPort = 9102
$GatewayURL = "http://127.0.0.1:$GatewayPort"
$BaselineURL = "http://127.0.0.1:$BaselinePort"
$MockAURL = "http://127.0.0.1:$MockAPort"
$MockBURL = "http://127.0.0.1:$MockBPort"
$ApiKey = 'sk-preliminary-demo'
$Model = 'qwen2.5-14b-instruct'
if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT -and -not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_ARTIFACTS_ROOT)) { throw "MAAS_GATEWAY_ARTIFACTS_ROOT 必须是绝对路径: $env:MAAS_GATEWAY_ARTIFACTS_ROOT" }
$ArtifactsRoot = if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT) {
    [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_ARTIFACTS_ROOT)
} else {
    Join-Path $Root 'artifacts'
}
$OutputDir = Join-Path $ArtifactsRoot 'preliminary'
$BinDir = Join-Path $OutputDir 'bin'
$ConfigPath = Join-Path $Root 'config\config.preliminary.yaml'
$Headers = @{ Authorization = "Bearer $ApiKey" }

New-Item -ItemType Directory -Force -Path $OutputDir, $BinDir | Out-Null

function Write-Step([string]$Text, [string]$Color = 'Gray') {
    Write-Host $Text -ForegroundColor $Color
}

function Test-Port([int]$Port) {
    $client = [System.Net.Sockets.TcpClient]::new()
    try {
        $task = $client.ConnectAsync('127.0.0.1', $Port)
        if (-not $task.Wait(200)) { return $false }
        return $client.Connected
    } catch {
        return $false
    } finally {
        $client.Dispose()
    }
}

foreach ($port in $GatewayPort, $BaselinePort, $MockAPort, $MockBPort) {
    if (Test-Port $port) {
        throw "端口 $port 已被占用。请先结束占用进程后重试；脚本不会关闭非本脚本启动的进程。"
    }
}

$GoExe = (Get-Command go -ErrorAction SilentlyContinue).Source
if (-not $GoExe -and $env:MAAS_GATEWAY_GO_BIN) {
    # Go 的位置只允许由环境变量提供，仓库内不写入任何本机绝对路径。
    if (-not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_GO_BIN)) { throw "MAAS_GATEWAY_GO_BIN 必须是绝对路径: $env:MAAS_GATEWAY_GO_BIN" }
    $candidate = [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_GO_BIN)
    if (Test-Path $candidate) { $GoExe = $candidate }
}
if (-not $GoExe -or -not (Test-Path $GoExe)) {
    throw '未找到 Go 工具链。请安装 Go 1.24+，或设置 MAAS_GATEWAY_GO_BIN 指向 go.exe 的绝对路径。'
}

$GatewayExe = Join-Path $BinDir 'gateway.exe'
$MockExe = Join-Path $BinDir 'mock-backend.exe'
$BaselineExe = Join-Path $BinDir 'baseline.exe'
$LoadgenExe = Join-Path $BinDir 'loadgen.exe'

if (-not $SkipBuild) {
    Write-Step "`n[1/5] 编译测试组件" 'Cyan'
    $targets = @(
        @($GatewayExe, 'maas-smart-gateway/cmd/gateway'),
        @($MockExe, 'maas-smart-gateway/services/mock-backend'),
        @($BaselineExe, 'maas-smart-gateway/tools/baseline'),
        @($LoadgenExe, 'maas-smart-gateway/tools/loadgen')
    )
    foreach ($target in $targets) {
        & $GoExe build -o $target[0] $target[1]
        if ($LASTEXITCODE -ne 0) { throw "编译失败: $($target[1])" }
    }
} else {
    foreach ($exe in $GatewayExe, $MockExe, $BaselineExe, $LoadgenExe) {
        if (-not (Test-Path $exe)) { throw "缺少 $exe，不能使用 -SkipBuild" }
    }
}

$Processes = @()
function Start-TestProcess {
    param([string]$Name, [string]$FilePath, [string[]]$ArgumentList)
    $stdout = Join-Path $OutputDir "$Name.out.log"
    $stderr = Join-Path $OutputDir "$Name.err.log"
    $nativeArguments = @($ArgumentList | ForEach-Object {
        $value = [string]$_
        if ($value.Contains('"')) { throw "进程参数不得包含双引号: $value" }
        if ($value -match '\s') { '"{0}"' -f $value } else { $value }
    })
    $process = Start-Process -FilePath $FilePath -ArgumentList $nativeArguments -PassThru `
        -WindowStyle Hidden -RedirectStandardOutput $stdout -RedirectStandardError $stderr
    $script:Processes += $process
    return $process
}

function Wait-Http([string]$URL, [int]$TimeoutSeconds = 15) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    do {
        try {
            Invoke-RestMethod -Uri $URL -TimeoutSec 2 | Out-Null
            return
        } catch {
            Start-Sleep -Milliseconds 250
        }
    } while ((Get-Date) -lt $deadline)
    throw "服务未在 ${TimeoutSeconds}s 内就绪: $URL"
}

function Reset-State {
    foreach ($url in $MockAURL, $MockBURL) {
        Invoke-RestMethod -Uri "$url/admin/up" -Method POST -TimeoutSec 5 | Out-Null
        Invoke-RestMethod -Uri "$url/admin/reset" -Method POST -TimeoutSec 5 | Out-Null
    }
    Invoke-RestMethod -Uri "$GatewayURL/debug/cache?action=reset" -Method POST -Headers $Headers -TimeoutSec 8 | Out-Null
    Invoke-RestMethod -Uri "$GatewayURL/debug/instances?action=reset" -Method POST -Headers $Headers -TimeoutSec 8 | Out-Null
    Start-Sleep -Milliseconds 500
}

function Get-Median([double[]]$Values) {
    if (-not $Values -or $Values.Count -eq 0) { return 0.0 }
    $sorted = @($Values | Sort-Object)
    $middle = [math]::Floor($sorted.Count / 2)
    if ($sorted.Count % 2 -eq 1) { return [double]$sorted[$middle] }
    return ([double]$sorted[$middle - 1] + [double]$sorted[$middle]) / 2.0
}

function Get-Percentile([double[]]$Values, [double]$Percentile) {
    if (-not $Values -or $Values.Count -eq 0) { return 0.0 }
    $sorted = @($Values | Sort-Object)
    if ($sorted.Count -eq 1) { return [double]$sorted[0] }
    $rank = ($Percentile / 100.0) * ($sorted.Count - 1)
    $lower = [math]::Floor($rank)
    $upper = [math]::Ceiling($rank)
    if ($lower -eq $upper) { return [double]$sorted[$lower] }
    $weight = $rank - $lower
    return [double]$sorted[$lower] * (1.0 - $weight) + [double]$sorted[$upper] * $weight
}

function Get-ComparablePairSummary {
    param(
        [string]$BaselineCsv,
        [string]$GatewayCsv,
        [ValidateSet('ttft_ms', 'tpot_ms')][string]$Field,
        [switch]$OnlyGatewayGpuPath
    )

    $gatewayByTrace = @{}
    foreach ($row in (Import-Csv -LiteralPath $GatewayCsv)) {
        if ($row.warmup -eq 'True' -or $row.in_flight -eq 'True' -or -not [string]::IsNullOrEmpty($row.error)) { continue }
        if ($OnlyGatewayGpuPath -and $row.cache_status -ne 'MISS' -and $row.cache_status -ne 'BYPASS') { continue }
        $value = [double]$row.$Field
        if ($Field -eq 'tpot_ms' -and $value -le 0) { continue }
        $gatewayByTrace[[int]$row.trace_index] = $value
    }

    $baselineValues = @()
    $gatewayValues = @()
    foreach ($row in (Import-Csv -LiteralPath $BaselineCsv)) {
        if ($row.warmup -eq 'True' -or $row.in_flight -eq 'True' -or -not [string]::IsNullOrEmpty($row.error)) { continue }
        $traceIndex = [int]$row.trace_index
        if (-not $gatewayByTrace.ContainsKey($traceIndex)) { continue }
        $value = [double]$row.$Field
        if ($Field -eq 'tpot_ms' -and $value -le 0) { continue }
        $baselineValues += $value
        $gatewayValues += [double]$gatewayByTrace[$traceIndex]
    }

    $baselineP99 = Get-Percentile -Values $baselineValues -Percentile 99
    $gatewayP99 = Get-Percentile -Values $gatewayValues -Percentile 99
    return [pscustomobject]@{
        n = $baselineValues.Count
        baseline_p99_ms = $baselineP99
        gateway_p99_ms = $gatewayP99
        improvement_pct = if ($baselineP99 -gt 0) { 100.0 * ($baselineP99 - $gatewayP99) / $baselineP99 } else { 0.0 }
    }
}

function New-ReportHtml([string]$Json) {
    $template = @'
<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>RouteCache 初赛性能对照</title>
  <style>
    :root { color-scheme: light; --bg:#f4f6f8; --surface:#ffffff; --text:#17202a; --muted:#66727f; --line:#dfe4e8; --base:#c2410c; --gateway:#0f766e; --accent:#2563eb; --bad:#b42318; }
    * { box-sizing:border-box; }
    body { margin:0; background:var(--bg); color:var(--text); font-family:"Microsoft YaHei UI","Segoe UI",sans-serif; letter-spacing:0; }
    header { background:#18212b; color:#fff; padding:28px max(24px,calc((100% - 1160px)/2)); }
    h1 { margin:0 0 8px; font-size:28px; font-weight:500; }
    header p { margin:0; color:#c8d0d8; font-size:14px; }
    main { width:min(1160px,calc(100% - 32px)); margin:24px auto 40px; }
    .meta { display:flex; justify-content:space-between; align-items:center; gap:16px; margin-bottom:18px; color:var(--muted); font-size:13px; }
    button { border:1px solid var(--line); background:var(--surface); color:var(--text); border-radius:5px; padding:8px 12px; font:inherit; }
    .stats { display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:12px; margin-bottom:26px; }
    .stat { background:var(--surface); border:1px solid var(--line); border-radius:6px; padding:16px; min-width:0; }
    .stat-label { color:var(--muted); font-size:13px; }
    .stat-value { margin-top:6px; font-size:28px; font-weight:500; font-variant-numeric:tabular-nums; }
    .stat-note { margin-top:5px; color:var(--muted); font-size:12px; }
    section { margin-top:28px; }
    h2 { margin:0 0 12px; font-size:18px; font-weight:500; }
    .chart-wrap { background:var(--surface); border:1px solid var(--line); border-radius:6px; padding:12px 12px 6px; }
    svg { display:block; width:100%; height:auto; min-height:320px; }
    .legend { display:flex; gap:20px; flex-wrap:wrap; margin:4px 0 8px 58px; font-size:13px; color:var(--muted); }
    .legend span::before { content:""; display:inline-block; width:14px; height:3px; margin-right:7px; vertical-align:middle; background:var(--swatch); }
    .bars { display:grid; gap:10px; }
    .bar-row { display:grid; grid-template-columns:90px minmax(0,1fr) 80px; align-items:center; gap:12px; }
    .track { height:18px; background:#e9edf0; position:relative; }
    .bar { height:100%; background:var(--accent); min-width:2px; }
    .bar.negative { background:var(--bad); }
    .bar-value { text-align:right; font-variant-numeric:tabular-nums; }
    .table-wrap { overflow-x:auto; background:var(--surface); border:1px solid var(--line); border-radius:6px; }
    table { width:100%; border-collapse:collapse; font-size:13px; }
    th,td { padding:11px 12px; text-align:right; border-bottom:1px solid var(--line); white-space:nowrap; }
    th { color:var(--muted); font-weight:500; background:#fafbfc; }
    th:first-child,td:first-child { text-align:left; }
    tbody tr:last-child td { border-bottom:0; }
    .good { color:var(--gateway); font-weight:500; }
    .bad { color:var(--bad); font-weight:500; }
    .scope { border-left:4px solid var(--accent); background:var(--surface); padding:12px 14px; color:var(--muted); font-size:13px; line-height:1.7; }
    footer { margin-top:26px; color:var(--muted); font-size:12px; }
    @media (max-width:720px) { .stats { grid-template-columns:1fr; } .bar-row { grid-template-columns:72px minmax(0,1fr) 66px; } h1 { font-size:23px; } main { width:min(100% - 20px,1160px); } }
    @media print { body { background:#fff; } button { display:none; } main { width:100%; margin:18px 0; } header { padding:20px; } .chart-wrap,.stat,.table-wrap { break-inside:avoid; } }
  </style>
</head>
<body>
  <header>
    <h1>RouteCache 初赛性能对照</h1>
    <p>固定请求轨迹 · 基线/网关交替顺序 · 双节点 Mock · TTFT P99</p>
  </header>
  <main>
    <div class="meta"><span id="generated"></span><button type="button" onclick="window.print()">打印 / 导出 PDF</button></div>
    <div class="stats">
      <div class="stat"><div class="stat-label">中等负载 P99 变化</div><div class="stat-value" id="normal-value"></div><div class="stat-note" id="normal-note"></div></div>
      <div class="stat"><div class="stat-label">压力档最大降幅</div><div class="stat-value" id="max-value"></div><div class="stat-note">仅代表压力边界，不外推为普遍收益</div></div>
      <div class="stat"><div class="stat-label">有效性检查</div><div class="stat-value" id="valid-value"></div><div class="stat-note" id="valid-note"></div></div>
    </div>

    <section>
      <h2>负载升高时的 TTFT P99</h2>
      <div class="chart-wrap">
        <div class="legend"><span style="--swatch:var(--base)">普通轮询基线</span><span style="--swatch:var(--gateway)">RouteCache 网关</span></div>
        <svg id="line-chart" viewBox="0 0 960 340" role="img" aria-label="不同请求速率下基线和网关的TTFT P99对比"></svg>
      </div>
    </section>

    <section>
      <h2>各负载档 P99 降低率</h2>
      <div class="bars" id="improvement-bars"></div>
    </section>

    <section>
      <h2>可复核数据</h2>
      <div class="table-wrap">
        <table>
          <thead><tr><th>场景</th><th>速率</th><th>基线 P99</th><th>网关 P99</th><th>降低率</th><th>网关命中率</th><th>失败数</th></tr></thead>
          <tbody id="result-body"></tbody>
        </table>
      </div>
    </section>

    <section class="scope">
      网关优化的是缓存命中、排队和故障规避，不会改变模型本身的逐 Token 计算速度。低负载时两者接近是正常现象；压力升高后，减少后端工作量会显著缩短排队时间。最大降幅必须与对应负载条件一起引用。
    </section>
    <footer id="method"></footer>
  </main>
  <script>
    const report = __REPORT_DATA__;
    const rows = report.summary;
    const normal = rows[Math.floor(rows.length / 2)];
    const maximum = rows.reduce((a,b) => b.improvement_pct > a.improvement_pct ? b : a, rows[0]);
    const fmt = (n,d=1) => Number(n).toFixed(d);
    document.getElementById('generated').textContent = `生成时间：${new Date(report.generated_at).toLocaleString('zh-CN')}`;
    const normalValue = document.getElementById('normal-value');
    normalValue.textContent = `${normal.improvement_pct >= 0 ? '↓' : '↑'} ${fmt(Math.abs(normal.improvement_pct))}%`;
    normalValue.className = `stat-value ${normal.improvement_pct >= 0 ? 'good' : 'bad'}`;
    document.getElementById('normal-note').textContent = `${normal.rate} req/s：${fmt(normal.baseline_p99_ms)}ms → ${fmt(normal.gateway_p99_ms)}ms`;
    document.getElementById('max-value').textContent = `↓ ${fmt(Math.max(0,maximum.improvement_pct))}%`;
    document.getElementById('max-value').className = 'stat-value good';
    document.getElementById('valid-value').textContent = report.valid ? '通过' : '未通过';
    document.getElementById('valid-value').className = `stat-value ${report.valid ? 'good' : 'bad'}`;
    document.getElementById('valid-note').textContent = report.valid ? '零失败，派发速率达标' : '存在失败或派发速率未达标';
    document.getElementById('method').textContent = `每档 ${report.rounds} 轮；重复请求占比 ${fmt(report.repeat_ratio*100,0)}%；并发上限 ${report.concurrency}；两面共用固定轨迹并交替执行。`;

    const tbody = document.getElementById('result-body');
    rows.forEach(r => {
      const tr = document.createElement('tr');
      tr.innerHTML = `<td>${r.phase}</td><td>${fmt(r.rate,0)} req/s</td><td>${fmt(r.baseline_p99_ms)} ms</td><td>${fmt(r.gateway_p99_ms)} ms</td><td class="${r.improvement_pct >= 0 ? 'good' : 'bad'}">${r.improvement_pct >= 0 ? '↓' : '↑'} ${fmt(Math.abs(r.improvement_pct))}%</td><td>${fmt(r.gateway_hit_rate_pct)}%</td><td>${r.failed}</td>`;
      tbody.appendChild(tr);
    });

    const bars = document.getElementById('improvement-bars');
    rows.forEach(r => {
      const item = document.createElement('div');
      item.className = 'bar-row';
      const magnitude = Math.min(100, Math.abs(r.improvement_pct));
      item.innerHTML = `<div>${r.phase}</div><div class="track"><div class="bar ${r.improvement_pct < 0 ? 'negative' : ''}" style="width:${magnitude}%"></div></div><div class="bar-value ${r.improvement_pct >= 0 ? 'good' : 'bad'}">${r.improvement_pct >= 0 ? '↓' : '↑'} ${fmt(Math.abs(r.improvement_pct))}%</div>`;
      bars.appendChild(item);
    });

    function drawLineChart() {
      const svg = document.getElementById('line-chart');
      const W=960,H=340,L=72,R=28,T=26,B=54;
      const minX=Math.min(...rows.map(r=>r.rate)), maxX=Math.max(...rows.map(r=>r.rate));
      const maxY=Math.max(...rows.flatMap(r=>[r.baseline_p99_ms,r.gateway_p99_ms]))*1.12;
      const x=v=>L+(v-minX)/Math.max(1,maxX-minX)*(W-L-R);
      const y=v=>H-B-v/Math.max(1,maxY)*(H-T-B);
      const esc=s=>String(s).replace(/[&<>]/g,m=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[m]));
      let out='<title>TTFT P99 随负载变化</title><desc>橙色为普通轮询基线，绿色为RouteCache网关。</desc>';
      for(let i=0;i<=4;i++){
        const val=maxY*i/4, py=y(val);
        out+=`<line x1="${L}" y1="${py}" x2="${W-R}" y2="${py}" stroke="#dfe4e8"/><text x="${L-10}" y="${py+4}" text-anchor="end" fill="#66727f" font-size="12">${fmt(val,0)}</text>`;
      }
      out+=`<line x1="${L}" y1="${T}" x2="${L}" y2="${H-B}" stroke="#87919b"/><line x1="${L}" y1="${H-B}" x2="${W-R}" y2="${H-B}" stroke="#87919b"/>`;
      rows.forEach(r=>{out+=`<text x="${x(r.rate)}" y="${H-B+24}" text-anchor="middle" fill="#66727f" font-size="12">${fmt(r.rate,0)}</text>`;});
      out+=`<text x="${(L+W-R)/2}" y="${H-10}" text-anchor="middle" fill="#66727f" font-size="12">请求速率（req/s）</text><text x="16" y="${(T+H-B)/2}" transform="rotate(-90 16 ${(T+H-B)/2})" text-anchor="middle" fill="#66727f" font-size="12">TTFT P99（ms）</text>`;
      const series=[['baseline_p99_ms','#c2410c','基线'],['gateway_p99_ms','#0f766e','网关']];
      series.forEach(([key,color,label])=>{
        const points=rows.map(r=>`${x(r.rate)},${y(r[key])}`).join(' ');
        out+=`<polyline points="${points}" fill="none" stroke="${color}" stroke-width="3"/>`;
        rows.forEach(r=>{out+=`<circle cx="${x(r.rate)}" cy="${y(r[key])}" r="5" fill="${color}"><title>${esc(label)} ${fmt(r.rate,0)} req/s：${fmt(r[key])} ms</title></circle>`;});
      });
      const last=rows[rows.length-1];
      out+=`<text x="${x(last.rate)-8}" y="${y(last.baseline_p99_ms)-10}" text-anchor="end" fill="#17202a" font-size="12">${fmt(last.baseline_p99_ms)} ms</text>`;
      out+=`<text x="${x(last.rate)-8}" y="${y(last.gateway_p99_ms)-10}" text-anchor="end" fill="#17202a" font-size="12">${fmt(last.gateway_p99_ms)} ms</text>`;
      svg.innerHTML=out;
    }
    drawLineChart();
  </script>
</body>
</html>
'@
    return $template.Replace('__REPORT_DATA__', $Json)
}

function New-ReportHtmlV2([string]$Json) {
    $templatePath = Join-Path $Root 'tools/documents/templates/preliminary-report-template.html'
    if (-not (Test-Path -LiteralPath $templatePath)) {
        throw "缺少报告模板: $templatePath"
    }
    $template = Get-Content -Raw -LiteralPath $templatePath
    return $template.Replace('__REPORT_DATA__', $Json)
}

try {
    Write-Step "`n[2/5] 启动隔离测试环境" 'Cyan'
    Start-TestProcess 'mock-a' $MockExe @(
        '-addr', "127.0.0.1:$MockAPort", '-node-id', 'preliminary-a',
        '-base-latency-ms', '120', '-tpot-ms', '8', '-tokens-min', '24', '-tokens-max', '48',
        '-queue-threshold', '16', '-queue-slope-ms', '40', '-max-queue-delay-ms', '800', '-max-inflight', '200'
    ) | Out-Null
    Start-TestProcess 'mock-b' $MockExe @(
        '-addr', "127.0.0.1:$MockBPort", '-node-id', 'preliminary-b',
        '-base-latency-ms', '120', '-tpot-ms', '8', '-tokens-min', '24', '-tokens-max', '48',
        '-queue-threshold', '16', '-queue-slope-ms', '40', '-max-queue-delay-ms', '800', '-max-inflight', '200'
    ) | Out-Null
    Start-TestProcess 'gateway' $GatewayExe @('-config', $ConfigPath) | Out-Null
    Start-TestProcess 'baseline' $BaselineExe @(
        '-addr', "127.0.0.1:$BaselinePort",
        '-backends', "$MockAURL,$MockBURL"
    ) | Out-Null

    Wait-Http "$MockAURL/health"
    Wait-Http "$MockBURL/health"
    Wait-Http "$GatewayURL/healthz"
    Wait-Http "$BaselineURL/healthz"
    Start-Sleep -Seconds 2

    Write-Step "`n[3/5] 固定轨迹 A/B 测试" 'Cyan'
    $Runs = @()
    foreach ($rate in $RateList) {
        $rateTag = ([string]$rate).Replace('.', '_')
        $trace = Join-Path $OutputDir "trace_${rateTag}rps.jsonl"
        & $LoadgenExe -trace-out $trace -rps $rate -duration $Duration -warmup $Warmup `
            -repeat-ratio $RepeatRatio -dataset-size $DatasetSize -max-tokens 48 `
            -system-prompt-repeats 30 -prefix-pool 4 2>&1 | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "生成 ${rate} req/s 固定轨迹失败" }
        $traceHash = (Get-FileHash -LiteralPath $trace -Algorithm SHA256).Hash

        for ($round = 1; $round -le $Rounds; $round++) {
            $order = if ($round % 2 -eq 1) { @('baseline','gateway') } else { @('gateway','baseline') }
            foreach ($face in $order) {
                Reset-State
                $url = if ($face -eq 'gateway') { $GatewayURL } else { $BaselineURL }
                $tag = "preliminary_${rateTag}rps_r${round}_${face}"
                $csv = Join-Path $OutputDir "$tag.csv"
                & $LoadgenExe -trace $trace -url $url -key $ApiKey -model $Model `
                    -concurrency $Concurrency -tenant 'preliminary' -label $tag -csv $csv -quiet 2>&1 | Out-Null
                if ($LASTEXITCODE -ne 0) { throw "测试失败: $tag" }
                $summaryPath = $csv -replace '\.csv$', '_summary.json'
                $result = Get-Content -Raw -LiteralPath $summaryPath | ConvertFrom-Json
                $Runs += [pscustomobject]@{
                    rate = [double]$rate
                    round = $round
                    face = $face
                    trace_sha256 = $traceHash
                    total = [int]$result.total
                    success = [int]$result.success
                    failed = [int]$result.failed
                    rate_ok = [bool]$result.rate_ok
                    offered_rate = [double]$result.offered_rate
                    qps = [double]$result.qps
                    ttft_p50_ms = [double]$result.ttft_ms.p50
                    ttft_p99_ms = [double]$result.ttft_ms.p99
                    tpot_p99_ms = [double]$result.tpot_ms.p99
                    cache_hit = [int]$result.cache.hit
                    cache_merged = [int]$result.cache.merged
                    cache_miss = [int]$result.cache.miss
                    cache_bypass = [int]$result.cache.bypass
                }
                Write-Step ("  {0,3} req/s  r{1} {2,-8} P99={3,7:N1}ms  QPS={4,5:N1}  失败={5}" -f `
                    $rate, $round, $face, $result.ttft_ms.p99, $result.qps, $result.failed) `
                    $(if ($face -eq 'gateway') { 'Green' } else { 'Gray' })
            }
        }
    }

    Write-Step "`n[4/5] 汇总并校验" 'Cyan'
    $Summary = @()
    for ($i = 0; $i -lt $RateList.Count; $i++) {
        $rate = $RateList[$i]
        $baseline = @($Runs | Where-Object { $_.rate -eq $rate -and $_.face -eq 'baseline' })
        $gateway = @($Runs | Where-Object { $_.rate -eq $rate -and $_.face -eq 'gateway' })
        $baseP99Values = @($baseline | ForEach-Object { [double]$_.ttft_p99_ms })
        $gatewayP99Values = @($gateway | ForEach-Object { [double]$_.ttft_p99_ms })
        $baseP99 = Get-Median $baseP99Values
        $gatewayP99 = Get-Median $gatewayP99Values
        $improvement = if ($baseP99 -gt 0) { 100.0 * ($baseP99 - $gatewayP99) / $baseP99 } else { 0 }

        # TPOT 不能直接拿两面的聚合值相减：缓存命中请求没有逐 Token 时间序列。
        # 这里按相同 trace_index 配对，并把网关侧未真正进入后端的请求排除。
        $pairedGpu = @()
        $pairedTpot = @()
        for ($round = 1; $round -le $Rounds; $round++) {
            $rateTag = ([string]$rate).Replace('.', '_')
            $baselineCsv = Join-Path $OutputDir "preliminary_${rateTag}rps_r${round}_baseline.csv"
            $gatewayCsv = Join-Path $OutputDir "preliminary_${rateTag}rps_r${round}_gateway.csv"
            $pairedGpu += Get-ComparablePairSummary -BaselineCsv $baselineCsv -GatewayCsv $gatewayCsv -Field 'ttft_ms' -OnlyGatewayGpuPath
            $pairedTpot += Get-ComparablePairSummary -BaselineCsv $baselineCsv -GatewayCsv $gatewayCsv -Field 'tpot_ms' -OnlyGatewayGpuPath
        }
        $pairedGpuBase = Get-Median @($pairedGpu | ForEach-Object { [double]$_.baseline_p99_ms })
        $pairedGpuGateway = Get-Median @($pairedGpu | ForEach-Object { [double]$_.gateway_p99_ms })
        $pairedTpotBase = Get-Median @($pairedTpot | ForEach-Object { [double]$_.baseline_p99_ms })
        $pairedTpotGateway = Get-Median @($pairedTpot | ForEach-Object { [double]$_.gateway_p99_ms })
        $pairedGpuImprovement = if ($pairedGpuBase -gt 0) { 100.0 * ($pairedGpuBase - $pairedGpuGateway) / $pairedGpuBase } else { 0 }
        $pairedTpotImprovement = if ($pairedTpotBase -gt 0) { 100.0 * ($pairedTpotBase - $pairedTpotGateway) / $pairedTpotBase } else { 0 }
        $hit = ($gateway | Measure-Object -Property cache_hit -Sum).Sum
        $merged = ($gateway | Measure-Object -Property cache_merged -Sum).Sum
        $miss = ($gateway | Measure-Object -Property cache_miss -Sum).Sum
        $bypass = ($gateway | Measure-Object -Property cache_bypass -Sum).Sum
        $cacheTotal = [math]::Max(1, $hit + $merged + $miss + $bypass)
        $phase = if ($i -eq 0) { '未饱和区' } elseif ($i -eq $RateList.Count - 1) { '排队压力区' } else { '容量拐点区' }
        $Summary += [pscustomobject]@{
            phase = $phase
            rate = [double]$rate
            baseline_p99_ms = [math]::Round($baseP99, 2)
            baseline_p99_min_ms = [math]::Round(($baseP99Values | Measure-Object -Minimum).Minimum, 2)
            baseline_p99_max_ms = [math]::Round(($baseP99Values | Measure-Object -Maximum).Maximum, 2)
            gateway_p99_ms = [math]::Round($gatewayP99, 2)
            gateway_p99_min_ms = [math]::Round(($gatewayP99Values | Measure-Object -Minimum).Minimum, 2)
            gateway_p99_max_ms = [math]::Round(($gatewayP99Values | Measure-Object -Maximum).Maximum, 2)
            improvement_pct = [math]::Round($improvement, 2)
            paired_gpu_n = [int](($pairedGpu | Measure-Object -Property n -Sum).Sum)
            paired_ttft_baseline_p99_ms = [math]::Round($pairedGpuBase, 2)
            paired_ttft_gateway_p99_ms = [math]::Round($pairedGpuGateway, 2)
            paired_ttft_improvement_pct = [math]::Round($pairedGpuImprovement, 2)
            paired_tpot_baseline_p99_ms = [math]::Round($pairedTpotBase, 3)
            paired_tpot_gateway_p99_ms = [math]::Round($pairedTpotGateway, 3)
            paired_tpot_improvement_pct = [math]::Round($pairedTpotImprovement, 2)
            baseline_completed_qps = [math]::Round((Get-Median @($baseline | ForEach-Object { [double]$_.qps })), 2)
            gateway_completed_qps = [math]::Round((Get-Median @($gateway | ForEach-Object { [double]$_.qps })), 2)
            offered_rate = [math]::Round((Get-Median @(($baseline + $gateway) | ForEach-Object { [double]$_.offered_rate })), 2)
            gateway_hit_rate_pct = [math]::Round(100.0 * ($hit + $merged) / $cacheTotal, 2)
            failed = [int](($baseline + $gateway | Measure-Object -Property failed -Sum).Sum)
            rate_ok = -not [bool](($baseline + $gateway | Where-Object { -not $_.rate_ok }).Count)
        }
    }

    $Valid = -not [bool](($Summary | Where-Object { $_.failed -gt 0 -or -not $_.rate_ok }).Count)
    $Report = [ordered]@{
        generated_at = (Get-Date).ToString('o')
        environment = '双节点可控 Mock 环境'
        dataset_role = '同构容量曲线（正式主对照的补充验证）'
        rates = $RateList
        rounds = $Rounds
        duration = $Duration
        warmup = $Warmup
        concurrency = $Concurrency
        repeat_ratio = $RepeatRatio
        valid = $Valid
        summary = $Summary
        runs = $Runs
    }

    $JsonPath = Join-Path $OutputDir 'preliminary_result.json'
    $CsvPath = Join-Path $OutputDir 'preliminary_summary.csv'
    $HtmlPath = Join-Path $OutputDir 'preliminary_report.html'
    $Json = $Report | ConvertTo-Json -Depth 8
    $Json | Set-Content -LiteralPath $JsonPath -Encoding UTF8
    $Summary | Export-Csv -LiteralPath $CsvPath -NoTypeInformation -Encoding UTF8
    (New-ReportHtmlV2 ($Report | ConvertTo-Json -Depth 8 -Compress)) | Set-Content -LiteralPath $HtmlPath -Encoding UTF8

    $Summary | Format-Table phase, rate, baseline_p99_ms, gateway_p99_ms, improvement_pct, paired_tpot_improvement_pct, gateway_hit_rate_pct, failed -AutoSize
    Write-Step "`n[5/5] 报告已生成" 'Cyan'
    Write-Step "  JSON : $JsonPath"
    Write-Step "  CSV  : $CsvPath"
    Write-Step "  HTML : $HtmlPath" 'Green'
    if (-not $Valid) { throw '结果有效性检查未通过：存在失败请求或派发速率不足' }

    if ($OpenReport) {
        Start-Process -FilePath $HtmlPath -WindowStyle Hidden
    }
} finally {
    foreach ($process in $Processes) {
        if ($null -ne $process -and -not $process.HasExited) {
            Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue
        }
    }
}
