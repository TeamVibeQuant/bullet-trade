"""
报告生成模块测试
"""

import json
import shutil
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


def test_interactive_html_report_payload_compounding_and_linked_views(tmp_path):
    import re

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
    import re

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


