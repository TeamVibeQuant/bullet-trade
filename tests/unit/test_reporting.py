"""
报告生成模块测试
"""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pandas as pd
import pytest

from bullet_trade.core import analysis as analysis_module
from bullet_trade.core.analysis import generate_html_report, generate_report, load_results_from_directory
from bullet_trade.reporting import ReportGenerationError, generate_cli_report

pytestmark = pytest.mark.unit


def _prepare_results_dir(tmp_path: Path) -> Path:
    target_dir = tmp_path / "results"
    target_dir.mkdir(parents=True)

    df = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04"]),
            "total_value": [100000.0, 101000.0, 102500.0],
            "cash": [100000.0, 50000.0, 40000.0],
            "positions_value": [0.0, 51000.0, 62500.0],
            "returns": [0.0, 1000.0, 2500.0],
            "returns_pct": [0.0, 1.0, 2.5],
            "daily_returns": [0.0, 0.01, 0.0148514851],
            "benchmark_price": [4000.0, 4040.0, 4080.0],
            "benchmark_value": [100000.0, 101000.0, 102000.0],
            "benchmark_returns_pct": [0.0, 1.0, 2.0],
            "excess_returns_pct": [0.0, 0.0, 0.5],
        }
    ).set_index("date")
    df.to_csv(target_dir / "daily_records.csv", encoding="utf-8-sig")

    metrics_payload = {
        "generated_at": "2024-01-01T00:00:00Z",
        "meta": {
            "start_date": "2024-01-02",
            "end_date": "2024-01-04",
            "run_started_at": "2024-01-05 09:30:00",
            "run_finished_at": "2024-01-05 09:30:03",
            "runtime_seconds": 3.21,
            "benchmark": "000300.XSHG",
            "initial_total_value": 100000.0,
        },
        "metrics": {
            "策略收益": 2.50,
            "策略年化收益": 10.11,
            "基准收益": 2.00,
            "累计超额收益": 0.50,
            "最大回撤": -0.80,
            "胜率": 55.0,
            "盈亏比": 1.23,
            "交易天数": 3,
        },
    }
    (target_dir / "metrics.json").write_text(
        json.dumps(metrics_payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return target_dir


def test_generate_cli_report_html(tmp_path):
    results_dir = _prepare_results_dir(tmp_path)
    report_path = generate_cli_report(input_dir=str(results_dir), fmt="html")
    assert report_path.exists()
    content = report_path.read_text(encoding="utf-8")
    assert content.count("data:image/png;base64") >= 4
    assert "<table" in content
    assert "Benchmark" in content
    assert "000300.XSHG" in content
    assert "累计超额收益" in content
    assert "回测启动时间" in content


def test_generate_cli_report_pdf(tmp_path):
    results_dir = _prepare_results_dir(tmp_path)
    report_path = generate_cli_report(input_dir=str(results_dir), fmt="pdf")
    assert report_path.exists()
    assert report_path.read_bytes().startswith(b"%PDF")


def test_generate_cli_report_with_metric_filter(tmp_path):
    results_dir = _prepare_results_dir(tmp_path)
    custom_path = results_dir / "custom.html"
    report_path = generate_cli_report(
        input_dir=str(results_dir),
        output_path=str(custom_path),
        fmt="html",
        metrics_keys=["胜率", "策略收益"],
    )
    html = report_path.read_text(encoding="utf-8")
    assert html.index("胜率") < html.index("策略收益")


def test_generate_cli_report_missing_metrics(tmp_path):
    source_dir = _prepare_results_dir(tmp_path / "source")
    target_dir = tmp_path / "results"
    target_dir.mkdir()
    shutil.copy(source_dir / "daily_records.csv", target_dir / "daily_records.csv")
    with pytest.raises(ReportGenerationError):
        generate_cli_report(input_dir=str(target_dir), fmt="html")


def test_generate_report_exports_metrics_json(tmp_path, monkeypatch):
    actual_sample_dir = _prepare_results_dir(tmp_path)
    monkeypatch.setattr(
        "bullet_trade.data.api.get_all_securities",
        lambda types=None: pd.DataFrame(),
        raising=False,
    )
    results = load_results_from_directory(str(actual_sample_dir))
    output_dir = tmp_path / "output"
    generate_report(
        results=results,
        output_dir=str(output_dir),
        gen_images=False,
        gen_csv=False,
        gen_html=False,
    )
    metrics_path = output_dir / "metrics.json"
    assert metrics_path.exists()
    payload = json.loads(metrics_path.read_text(encoding="utf-8"))
    assert "metrics" in payload
    assert payload["meta"]["benchmark"] == "000300.XSHG"
    assert payload["meta"]["run_started_at"] == "2024-01-05 09:30:00"


def test_load_results_from_directory_merges_metrics_meta(tmp_path):
    results_dir = _prepare_results_dir(tmp_path)
    results = load_results_from_directory(str(results_dir))
    assert results["meta"]["benchmark"] == "000300.XSHG"
    assert results["meta"]["run_started_at"] == "2024-01-05 09:30:00"


def test_generate_html_report_includes_benchmark_and_run_context(tmp_path):
    results_dir = _prepare_results_dir(tmp_path)
    html = generate_html_report(results_dir=str(results_dir))
    assert "Benchmark: 000300.XSHG" in html
    assert "回测启动: 2024-01-05 09:30:00" in html
    assert "BulletTrade 回测" in html
    assert "https://bullettrade.cn/favicon.svg" in html
    assert '"autorange":"reversed"' in html
    assert "return raw.toFixed(1) + '%'" in html
    assert "回撤 / 超额收益 (%)" not in html
    assert '"yaxis3"' not in html
    assert '"text":"回撤 (%)"' in html
    assert '"text":"资产 / 超额资产 (元)"' in html
    assert '超额资产 (元)' in html


def test_analysis_resample_aliases_work_across_supported_pandas_versions():
    series = pd.Series(
        [0.01, 0.02, -0.01],
        index=pd.to_datetime(["2023-12-29", "2024-01-03", "2024-02-01"]),
    )

    annual = series.resample(analysis_module._YEAR_END_FREQ).sum()
    monthly = series.resample(analysis_module._MONTH_END_FREQ).sum()

    assert annual.index.year.tolist() == [2023, 2024]
    assert annual.round(4).tolist() == [0.01, 0.01]
    assert monthly.index.year.tolist() == [2023, 2024, 2024]
    assert monthly.index.month.tolist() == [12, 1, 2]
    assert monthly.round(4).tolist() == [0.01, 0.02, -0.01]


def test_window_controls_preserve_original_metrics_and_precision(tmp_path):
    results_dir = _prepare_results_dir(tmp_path)
    results = load_results_from_directory(str(results_dir))
    daily = results["daily_records"]
    daily.loc[daily.index[1], "benchmark_value"] = 101000.004
    html = generate_html_report(results=results)
    for name in ("window-start", "window-end"):
        assert f'id="{name}" type="range"' in html
    assert 'data-mode="pnl"' in html
    assert 'data-mode="pct"' in html
    payload = json.loads(re.search(r'<script id="report-data" type="application/json">(.*?)</script>', html, re.S)[1])
    assert payload["daily"]["benchmark_value"][1] == pytest.approx(101000.004, abs=1e-8)
    assert payload["daily"]["returns_pct"] == [0.0, 1.0, 2.5]
    assert payload["metrics_map"]["策略收益"]["value"] == pytest.approx(2.5)


@pytest.mark.skipif(not shutil.which("node"), reason="Node.js is needed to execute the report's JavaScript")
def test_report_window_rebases_both_curves_and_drawdown(tmp_path):
    html = generate_html_report(results_dir=str(_prepare_results_dir(tmp_path)))
    # Exercise the very same JavaScript used for sliders, date inputs and Plotly zoom.
    js = html[html.index("function windowReturns("):html.index("let currentWindow =")]
    program = js + """
    const daily = {
      dates: ["2024-04-01", "2024-04-02", "2024-04-03", "2024-04-08"],
      total_value: [250, 120, 150, 135],
      benchmark_value: [130, 80, 72, 88],
    };
    const original = JSON.stringify(daily);
    const middle = windowComparison(daily, 1, 3);
    const single = windowComparison(daily, 2, 2);
    const full = windowComparison(daily, 0, 3);
    const missing = windowComparison({...daily, benchmark_value: []}, 0, 1);
    console.log(JSON.stringify({middle, single, full, missing,
      invalid: windowReturns([0, 1, null]), unchanged: JSON.stringify(daily) === original}));
    """
    data = json.loads(subprocess.check_output(["node", "-e", program], text=True))
    selected = data["middle"]
    assert selected["strategy"]["amount"] == [0, 30, 15]
    assert selected["strategy"]["pct"] == pytest.approx([0, 25, 12.5])
    assert selected["bench"]["amount"] == [0, -8, 8]
    assert selected["bench"]["pct"] == pytest.approx([0, -10, 10])
    assert selected["excess"]["amount"] == [0, 38, 7]
    assert selected["excess"]["pct"] == pytest.approx([0, 35, 2.5])
    assert selected["drawdown"] == pytest.approx([0, 0, -10])
    assert selected["drops"][0]["start"] == "2024-04-03"
    for key in ("strategy", "bench", "excess"):
        assert data["single"][key] == {"amount": [0], "pct": [0]}
    assert data["full"]["strategy"]["pct"] == pytest.approx([0, -52, -40, -46])
    assert data["missing"]["excess"]["pct"] == [None, None]
    assert data["invalid"]["pct"] == [None, None, None]
    assert data["unchanged"]


@pytest.mark.skipif(not shutil.which("node"), reason="Node.js is needed to execute the report's JavaScript")
def test_report_state_bands_cover_single_days_and_session_gaps(tmp_path):
    html = generate_html_report(results_dir=str(_prepare_results_dir(tmp_path)))
    js = html[html.index("function windowBoundary("):html.index("function renderEquityChart(")]
    program = js + """
    const DATES = ["2026-02-12", "2026-02-13", "2026-02-24", "2026-02-25", "2026-02-26"];
    const DATE_IDX = new Map(DATES.map((d, i) => [d, i]));
    const tradingTimes = DATES.map(d => Date.parse(d));
    const state = {lo: 0, hi: 4, bgBand: "regime"};
    const window = {innerWidth: 1200};
    const ATTR = {timing_regime: {log_available: true, regime_bands: [
      {start: DATES[0], end: DATES[1], label: "bull"},
      {start: DATES[2], end: DATES[2], label: "bear"},
      {start: DATES[3], end: DATES[4], label: "bull"},
    ]}};
    function view(lo, hi) {
      state.lo = lo; state.hi = hi;
      return {axis: windowAxis({}).range, shapes: stateBandShapes()};
    }
    console.log(JSON.stringify([view(0, 4), view(1, 3), view(2, 2), view(4, 4)]));
    """
    views = json.loads(subprocess.check_output(["node", "-e", program], text=True))
    for view, count in zip(views, [3, 3, 1, 1]):
        shapes = view["shapes"]
        assert len(shapes) == count
        assert [shapes[0]["x0"], shapes[-1]["x1"]] == view["axis"]
        assert all(s["x0"] < s["x1"] for s in shapes)
        assert all(a["x1"] == b["x0"] for a, b in zip(shapes, shapes[1:]))
    assert views[0]["shapes"][1]["x0"] == "2026-02-18T12:00:00"
    assert views[0]["shapes"][1]["x1"] == "2026-02-24T12:00:00"
    assert views[2]["axis"] == ["2026-02-23T12:00:00", "2026-02-24T12:00:00"]
    assert views[2]["shapes"][0]["fillcolor"] != views[3]["shapes"][0]["fillcolor"]


def test_interactive_html_report_payload_compounding_and_linked_views(tmp_path):

    results_dir = _prepare_results_dir(tmp_path)
    pd.DataFrame(
        [
            {
                "时间": "2024-01-02 09:34:00",
                "标的": "600000.XSHG",
                "数量": 1000,
                "价格": 10.0,
                "金额": 10000.0,
                "手续费": 5.0,
                "印花税": 0.0,
                "总费用": 5.0,
                "方向": "买入",
            },
            {
                "时间": "2024-01-04 09:34:00",
                "标的": "600000.XSHG",
                "数量": -1000,
                "价格": 11.0,
                "金额": 11000.0,
                "手续费": 5.0,
                "印花税": 5.5,
                "总费用": 10.5,
                "方向": "卖出",
            },
        ]
    ).to_csv(results_dir / "trades.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame(
        [
            {
                "date": "2024-01-03 15:05:00",
                "code": "600000.XSHG",
                "amount": 1000,
                "avg_cost": 10.0,
                "price": 10.5,
                "value": 10500.0,
                "floating_pnl": 500.0,
                "floating_pnl_pct": 5.0,
            }
        ]
    ).to_csv(results_dir / "daily_positions.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame([{"标的": "600000.XSHG", "盈亏(元)": 984.5, "名称": "浦发银行"}]).to_csv(
        results_dir / "instrument_pnl.csv", index=False, encoding="utf-8-sig"
    )

    html = generate_html_report(results_dir=str(results_dir))
    match = re.search(r'<script id="report-data" type="application/json">(.*?)</script>', html, re.S)
    assert match is not None
    payload = json.loads(match.group(1).replace("<\\/", "</"))

    # 年度/月度收益率应为复利口径：(1 + 0.01) * (1 + 0.0148514851) - 1 = 2.50%
    assert payload["annual"][0]["year"] == 2024
    assert payload["annual"][0]["strategy"] == pytest.approx(2.5, abs=0.02)
    assert payload["monthly"]["matrix"][0][0] == pytest.approx(2.5, abs=0.02)
    assert payload["monthly"]["matrix"][0][1] is None  # 无交易月份不填 0.0%

    # 标的中文名与交易归因
    assert payload["names"]["600000.XSHG"] == "浦发银行"
    assert len(payload["trades"]) == 2
    assert "2024-01-03" in payload["positions"]
    inst = payload["instruments"][0]
    assert inst["code"] == "600000.XSHG"
    assert inst["name"] == "浦发银行"
    assert inst["pnl"] == pytest.approx(984.5, abs=0.01)
    assert inst["buy_count"] == 1
    assert inst["sell_count"] == 1

    # 波动率指标应正确格式化百分号
    assert payload["metrics_map"]["策略波动率"]["formatted"].endswith("%")
    assert payload["metrics_map"]["下行波动率"]["formatted"].endswith("%")

    # 五维归因数据结构完整
    attr = payload["attribution"]
    assert attr["concentration"]["positive_stock_count"] == 1
    assert attr["roundtrips"]["total_count"] == 1
    assert attr["roundtrips"]["win_rate"] == pytest.approx(100.0)
    assert len(attr["timing_regime"]["full_invested"]["returns_pct"]) == 3
    assert len(attr["execution"]["slots"]) >= 2
    assert "cash_drag" in attr["execution"]


def test_attribution_parses_regime_and_dynamic_position_log(tmp_path):

    results_dir = _prepare_results_dir(tmp_path)
    (results_dir / "backtest.log").write_text(
        "\n".join(
            [
                "2026-01-01 09:00:00 [INFO] [CSI300] 策略初始化完成, pindex=1, 初始资金=100000, 换手模式=原始排名替换, 动态MA=True, 当前MA=100, 当前判定的市场状态=bear, 动态控仓=True, 仓位状态=stabilizing, 动态系数=0.8800, 有效仓位比例=0.8800",
                "2026-01-01 09:34:00 [INFO] [2024-01-02 09:34:00] [CSI300] MA牛熊识别: date=2024-01-01, index=000300.XSHG, close=3400.0, MA100=3500.0, market_state=defensive, regime=bear",
                "2026-01-01 09:34:00 [WARNING] [2024-01-03 09:34:00] [CSI300 动态仓位切换] 乘数 0.88 -> 1.00, state=offensive(bull_trend), regime_mult=1.00, dd_mult=1.00(回撤=0.00%)",
                "2026-01-01 09:34:00 [INFO] [2024-01-03 09:34:00] [CSI300] MA牛熊识别: date=2024-01-02, index=000300.XSHG, close=3600.0, MA30=3500.0, market_state=bull_trend, regime=bull",
            ]
        ),
        encoding="utf-8",
    )

    html = generate_html_report(results_dir=str(results_dir))
    match = re.search(r'<script id="report-data" type="application/json">(.*?)</script>', html, re.S)
    assert match is not None
    payload = json.loads(match.group(1).replace("<\\/", "</"))
    tr = payload["attribution"]["timing_regime"]
    assert tr["log_available"] is True
    assert tr["has_dynamic_pos"] is True
    assert tr["switch_count"] == 1
    assert {row["label"] for row in tr["regime_table"]} == {"bear", "bull"}
    assert {row["label"] for row in tr["pos_state_table"]} == {"stabilizing", "offensive"}
    assert tr["target_mults"] == [0.88, 1.0, 1.0]


