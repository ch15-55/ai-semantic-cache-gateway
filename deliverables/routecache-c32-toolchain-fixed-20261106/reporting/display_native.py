"""Render all native aggregate metric fields from already sealed arm summaries.

This reads small summaries/aggregate JSON only. It never reads a live arm, copies
raw request records, changes a receipt, or treats requested-vs-Mock OSL as error.
"""
from __future__ import annotations

import argparse
import csv
import io
import gzip
import hashlib
import html
import json
import math
from pathlib import Path

HERE = Path(__file__).resolve().parent
LIMIT = 4 * 1024**2


def read(path):
    base=Path(str(path).removesuffix('.gz'))
    found=[p for p in (base,Path(str(base)+'.gz')) if p.is_file()]
    if len(found)!=1:raise ValueError(f'Expected exactly one plain/archive artifact: {path}; found {len(found)}')
    path=found[0]
    with path.open('rb') as f:compressed=f.read(2)==b'\x1f\x8b'
    with (gzip.open(path,'rt',encoding='utf-8-sig') if compressed else path.open(encoding='utf-8-sig')) as f:return json.load(f)


def text(value):
    if value is None:
        return "—"
    return html.escape(json.dumps(value, ensure_ascii=False, allow_nan=False))


def write(path, value):
    payload = value.encode("utf-8")
    if len(payload) > LIMIT:
        raise ValueError("display exceeds 4 MiB")
    path.write_bytes(payload)


def export_native_tables(loaded,out):
    complete={f"{arm['role']}{arm['arm']}":native for arm,native,_ in loaded}
    write(out/'all-native-metrics.json',json.dumps(complete,ensure_ascii=False,indent=2)+'\n')
    stream=io.StringIO(newline=''); writer=csv.writer(stream);writer.writerow(['arm','metric','field','value'])
    def walk(prefix,value):
        if isinstance(value,dict):
            for key,item in value.items():yield from walk(prefix+[key],item)
        else:yield prefix,value
    for name,native in complete.items():
        for path,value in walk([],native):writer.writerow([name,path[0],'.'.join(path[1:]),json.dumps(value,ensure_ascii=False)])
    write(out/'all-native-metrics.csv',stream.getvalue())


def csv_source(source):
    plain=Path(str(source).removesuffix('.gz')).with_suffix('.csv')
    for path in (plain,Path(str(plain)+'.gz')):
        if path.is_file():return str(path)
    return None


def render(summary_path, out):
    report = read(summary_path)
    arms = report["arms"]
    if not arms or len({a["arm"] for a in arms}) != len(arms):
        raise ValueError("missing or duplicate sealed summaries")
    index = {"source_summary": str(summary_path.resolve()), "scope": "Read-only native aggregate display; no new performance run", "arms": []}
    rows = ["<!doctype html><html lang='zh-CN'><meta charset='utf-8'><title>C32 全原生指标</title>",
            "<style>body{font:14px system-ui;margin:24px;color:#17212e;background:#f6f8fb}h1{font-size:24px}table{border-collapse:collapse;background:white;margin:16px 0;font-variant-numeric:tabular-nums}th,td{border:1px solid #d9e0e9;padding:7px 10px;text-align:right;white-space:nowrap}th{background:#e9eff7}td:first-child,th:first-child{text-align:left}.scroll{overflow-x:auto}.bad{color:#ad1e19}.note{max-width:1100px;line-height:1.6}code{font-size:12px}</style>",
            "<h1>C32 原生 AIPerf：全部原生聚合指标</h1>",
            "<p class='note'>D＝原生 AIPerf 直接轮询快慢双 Mock；G＝DG22＋解析补丁 P＋完整缓存。TPOT 的服务端计数为 Mock 工作单位，不代表真实模型 tokenizer 词元。原生聚合字段逐项原值展示，空白统计不补零。发行 600 秒，RPS 沿用原生观察时长并包含排空。</p>",
            "<p class='note'>原生 OSL mismatch 反映请求输出上限 512 与固定 Mock 实际输出的差别，本身不判请求失败。effective_concurrency 是另一种时间平均口径；实测峰值并发见主表。这里只有一次 D→G 配对时，不能证明跨次或顺序稳定。</p>",
            "<div class='scroll'><table><tr><th>臂</th><th>全部成功/发出</th><th>峰值并发</th><th>TTFT P99 ms</th><th>原生 TPOT ms/Mock单位</th><th>正文独立重算 TPOT</th><th>两种 TPOT 一致</th><th>成功 RPS</th></tr>"]
    loaded = []
    if any(not a['passed'] for a in arms):
        rows.insert(-1, "<p class='bad'><b>完整性未通过。</b>缺项与失败记录见主报告；本表保留全部原生值，不能代替验收。</p>")
    for arm in arms:
        source = Path(arm["evidence"]["native_aggregate"])
        if not source.is_file():source=Path(str(source)+'.gz')
        native = read(source)
        metrics = {k: v for k, v in native.items() if isinstance(v, dict) and "unit" in v}
        if not metrics or not native.get("is_complete") or native.get("was_cancelled"):
            raise ValueError(f"incomplete native aggregate for arm {arm['arm']}")
        if native.get("request_count", {}).get("avg") != arm["issued"]:
            raise ValueError("summary/native denominator differs")
        tpot = native.get("inter_token_latency", {})
        recompute = arm["all_request_TPOT_ms_per_Mock_unit"]["mean"]
        consistent = tpot.get("count") == arm["issued"] and isinstance(tpot.get("avg"), (int, float)) and math.isclose(tpot["avg"], recompute, rel_tol=1e-10, abs_tol=1e-9)
        status = "PASS" if consistent else "DIFFERENT/UNKNOWN：分列保留"
        rows.append("<tr>" + "".join(f"<td>{text(v)}</td>" for v in [f"{arm['role']}{arm['arm']}", f"{arm['success']}/{arm['issued']}", arm["actual_peak"] if arm["actual_peak"] is not None else 'UNKNOWN', native["time_to_first_token"]["p99"], tpot.get("avg"), recompute, status, native["request_throughput"]["avg"]]) + "</tr>")
        item = {"arm": arm["arm"], "role": arm["role"], "aggregate_path": str(source.resolve()), "aggregate_sha256": hashlib.sha256(source.read_bytes()).hexdigest(), "aggregate_size_bytes": source.stat().st_size, "native_csv": csv_source(source), "native_TPOT_count": tpot.get("count"), "native_TPOT_mean": tpot.get("avg"), "independent_TPOT_mean": recompute, "native_TPOT_matches_full_request_recompute": consistent, "metric_count": len(metrics), "displayed_field_count": sum(len(v) for v in metrics.values()), "metric_fields": {k: list(v) for k, v in metrics.items()}, "all_numeric_fields_preserved": True, "arm_verifier_passed": arm["passed"]}
        index["arms"].append(item)
        loaded.append((arm, native, metrics))
    rows.append("</table></div>")
    for pair in report["comparison"]["pairs"]:
        verdict=('完整性 PASS' if pair['gates']['full_evidence'] else '完整性 FAIL')+'；数值目标'+('达到' if pair['numerical_target_met'] else '未达到')+'；跨轮稳定未验证'
        rows.append(f"<p><b>D{pair['direct_arm']}→G{pair['gateway_arm']}</b>：TTFT P99 降低 {pair['TTFT_P99_reduction']:.4%}；全请求平均 TPOT 降低 {pair['TPOT_reduction']:.4%}；RPS 增加 {pair['RPS_gain']:.4%}。验收与稳定性结论：{verdict}。</p>")
    preferred = ["avg", "count", "min", "p1", "p5", "p10", "p25", "p50", "p75", "p90", "p95", "p99", "max", "std", "sum"]
    columns = [x for x in preferred if any(x in v for _, _, metrics in loaded for v in metrics.values())]
    extras = sorted({k for _, _, metrics in loaded for v in metrics.values() for k in v} - {"unit", *columns})
    columns += extras
    names = list(dict.fromkeys(k for _, _, metrics in loaded for k in metrics))
    rows += ["<h2>全部原生指标（字段原值）</h2>", "<div class='scroll'><table><tr><th>metric</th><th>arm</th><th>unit</th>" + "".join(f"<th>{html.escape(k)}</th>" for k in columns) + "</tr>"]
    for name in names:
        for arm, _, metrics in loaded:
            if name not in metrics:
                continue
            metric = metrics[name]
            rows.append("<tr><td>" + html.escape(name) + "</td><td>" + html.escape(f"{arm['role']}{arm['arm']}") + "</td><td>" + html.escape(str(metric["unit"])) + "</td>" + "".join("<td>" + (text(metric[k]) if k in metric else "—") + "</td>" for k in columns) + "</tr>")
    rows += ["</table></div><h2>来源与可复核边界</h2>", "<p>每臂原生 aggregate JSON/CSV、SHA-256、完整指标字段覆盖、TPOT 口径核对见 native-metric-index.json。原始逐请求记录由主 SUMMARY.json 索引，未重复复制。所有完整性与功能门以主报告为准，展示器不把失败变成通过。</p>"]
    for arm, native, _ in loaded:
        rows += [f"<p><b>{arm['role']}{arm['arm']}</b>：AIPerf {html.escape(str(native.get('aiperf_version')))}；schema {html.escape(str(native.get('schema_version')))}；主校验 {'PASS' if arm['passed'] else 'FAIL'}。<br><code>{html.escape(arm['evidence']['native_aggregate'])}</code></p>"]
    rows.append("</html>")
    out.mkdir(parents=True, exist_ok=True)
    export_native_tables(loaded,out)
    write(out / "complete-metrics.html", "\n".join(rows))
    write(out / "native-metric-index.json", json.dumps(index, ensure_ascii=False, indent=2) + "\n")
    return index


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--summary", type=Path, default=HERE / "results/SUMMARY.json")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    result = render(args.summary, args.out or args.summary.parent)
    print(json.dumps({"arms": [{k: a[k] for k in ["arm", "metric_count", "displayed_field_count", "native_TPOT_matches_full_request_recompute"]} for a in result["arms"]]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
