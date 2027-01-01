# -*- coding: utf-8 -*-
import os
import sqlite3
import sys
import types
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

os.environ.setdefault("FMP_API_KEY", "test-key")
if "yfinance" not in sys.modules:
    yfs = types.ModuleType("yfinance")
    yfs.download = lambda *a, **k: None
    sys.modules["yfinance"] = yfs

import update_data as ud  # noqa: E402
import market_rules as mr  # noqa: E402


# ---------------- H3 ----------------
def test_h3_coverage_guard_thresholds():
    assert ud.minimum_coverage_required(5000) == 4000
    assert ud.coverage_guard_failed(3999, 5000) is True
    assert ud.coverage_guard_failed(4000, 5000) is False
    assert ud.minimum_coverage_required(100) == 500
    assert ud.coverage_guard_failed(499, 100) is True
    assert ud.coverage_guard_failed(500, 100) is False


def test_h3_update_database_aborts_without_overwriting_repo_results(tmp_path, monkeypatch):
    db_path = tmp_path / "us_test.db"
    monkeypatch.setattr(ud, "DB_PATH", str(db_path))
    ud.init_db()
    conn = sqlite3.connect(str(db_path))
    conn.execute("CREATE TABLE repo_results (symbol TEXT PRIMARY KEY, price REAL)")
    conn.execute("INSERT INTO repo_results VALUES ('SENTINEL', 123.0)")
    conn.commit()
    conn.close()

    monkeypatch.setattr(ud, "calculate_market_distribution_days", lambda: None)
    base = pd.DataFrame(
        {
            "symbol": [f"T{i:04d}" for i in range(1000)],
            "name": [f"Name{i}" for i in range(1000)],
            "industry": ["Tech"] * 1000,
        }
    )
    monkeypatch.setattr(ud, "get_pure_exchange_stocks", lambda: base.copy())

    def fail_download(*a, **k):
        raise RuntimeError("network down")

    monkeypatch.setattr(ud.yf, "download", fail_download)
    monkeypatch.setattr(ud.time, "sleep", lambda *_: None)

    with pytest.raises(SystemExit) as exc:
        ud.update_database()
    assert exc.value.code == 1

    conn = sqlite3.connect(str(db_path))
    rows = conn.execute("SELECT symbol, price FROM repo_results").fetchall()
    conn.close()
    assert rows == [("SENTINEL", 123.0)]


# ---------------- M6 ----------------
def test_m6_smr_valid_zero_seven_day_cooldown():
    now = datetime(2027, 1, 1, 12, 0, 0)
    df = pd.DataFrame(
        [
            # A: valid0, 3일 전 시도, NaN -> 7일 쿨다운으로 제외
            {"symbol": "A", "sales_growth": np.nan, "pre_tax_margin": np.nan,
             "after_tax_margin": np.nan, "roe": np.nan, "smr_valid": 0,
             "last_updated_dt": pd.Timestamp(now - timedelta(days=3))},
            # B: valid0, 8일 전 시도 -> 쿨다운 지나 재시도 대상
            {"symbol": "B", "sales_growth": np.nan, "pre_tax_margin": np.nan,
             "after_tax_margin": np.nan, "roe": np.nan, "smr_valid": 0,
             "last_updated_dt": pd.Timestamp(now - timedelta(days=8))},
            # C: valid1, 최근, 정상 -> 제외
            {"symbol": "C", "sales_growth": 0.1, "pre_tax_margin": 0.1,
             "after_tax_margin": 0.1, "roe": 0.1, "smr_valid": 1,
             "last_updated_dt": pd.Timestamp(now - timedelta(days=3))},
            # D: 미수집 -> 포함
            {"symbol": "D", "sales_growth": np.nan, "pre_tax_margin": np.nan,
             "after_tax_margin": np.nan, "roe": np.nan, "smr_valid": 0,
             "last_updated_dt": pd.NaT},
            # E: 100일 초과(90일 캐시 만료) -> 포함
            {"symbol": "E", "sales_growth": 0.1, "pre_tax_margin": 0.1,
             "after_tax_margin": 0.1, "roe": 0.1, "smr_valid": 1,
             "last_updated_dt": pd.Timestamp(now - timedelta(days=100))},
        ]
    )
    targets = ud.select_smr_refresh_targets(df, now)
    assert targets == ["B", "D", "E"]
    # 정확히 7일 경계에서도 쿨다운 적용(최근 7일 이내)
    df2 = df.copy()
    df2.loc[df2["symbol"] == "B", "last_updated_dt"] = pd.Timestamp(now - timedelta(days=7))
    assert "B" not in ud.select_smr_refresh_targets(df2, now)


# ---------------- M7 ----------------
def test_m7_ad_grade_requires_date_ok():
    rows = []
    for i in range(6):
        rows.append({"ad_valid": 1, "ad_raw": 0.1 * (i + 1), "date_ok": 1})
    rows.append({"ad_valid": 1, "ad_raw": 9.9, "date_ok": 0})
    rows.append({"ad_valid": 0, "ad_raw": np.nan, "date_ok": 1})
    df = pd.DataFrame(rows)
    grades = ud.compute_ad_grades(df)
    assert grades.iloc[6] == "N/A"  # date_ok=0 은 백분위 제외
    assert grades.iloc[7] == "N/A"
    assert grades.iloc[:6].isin(["A", "B", "C", "D", "E"]).all()
    assert grades.iloc[5] == "A"  # 스테일 9.9가 아니라 신선 6개 중 최고가 A

    # 신선이 4개뿐이면 5개 미만 -> 전부 N/A
    df_small = pd.concat([df.iloc[:4], df.iloc[6:7]], ignore_index=True)
    assert (ud.compute_ad_grades(df_small) == "N/A").all()


# ---------------- Trend Template / VCP / ATR ----------------
def test_trend_template_8_conditions_boundaries():
    assert ud.compute_trend_template(
        close=100.0, ma_50=95.0, ma_150=90.0, ma_200=85.0, ma_200_up=1,
        high_52w=120.0, low_52w=70.0, rs_score=70.0, history_len=252,
    ) == (7, 1)
    # RS 69 -> 7조건이어도 미통과
    assert ud.compute_trend_template(100, 95, 90, 85, 1, 120, 70, 69.9, 252) == (7, 0)
    # low*1.30 = 91 정확히 통과, 90.99 실패
    assert ud.compute_trend_template(91.0, 85, 80, 75, 1, 120, 70, 80, 252) == (7, 1)
    assert ud.compute_trend_template(90.99, 85, 80, 75, 1, 120, 70, 80, 252) == (6, 0)
    # high*0.75 = 90 정확히 통과, 89.99 실패 (다른 조건은 모두 참)
    assert ud.compute_trend_template(90.0, 85, 80, 75, 1, 120, 60, 80, 252) == (7, 1)
    assert ud.compute_trend_template(89.99, 85, 80, 75, 1, 120, 60, 80, 252) == (6, 0)
    # ma200_up=0 -> 6조건
    assert ud.compute_trend_template(100, 95, 90, 85, 0, 120, 70, 90, 252) == (6, 0)
    # 252일 미만 또는 결측 -> (0,0)
    assert ud.compute_trend_template(100, 95, 90, 85, 1, 120, 70, 90, 251) == (0, 0)
    assert ud.compute_trend_template(100, 95, 90, np.nan, 1, 120, 70, 90, 300) == (0, 0)


def test_vcp_ready_boundaries():
    assert ud.compute_vcp_ready(1, 0.85, 0.85, 80.0, 100.0) == 1
    assert ud.compute_vcp_ready(1, 0.851, 0.85, 80.0, 100.0) == 0
    assert ud.compute_vcp_ready(1, 0.85, 0.851, 80.0, 100.0) == 0
    assert ud.compute_vcp_ready(1, 0.85, 0.85, 79.99, 100.0) == 0
    assert ud.compute_vcp_ready(0, 0.5, 0.5, 100.0, 100.0) == 0
    assert ud.compute_vcp_ready(1, np.nan, 0.5, 100.0, 100.0) == 0
    assert ud.compute_vcp_ready(1, 0.5, np.nan, 100.0, 100.0) == 0


def test_atr_and_volume_dry_ratios_zero_division():
    high = pd.Series([101.0] * 50 + [100.5] * 10)
    low = pd.Series([100.0] * 50 + [100.0] * 10)
    close = pd.Series([100.5] * 50 + [100.2] * 10)
    assert ud.compute_atr_ratio(high, low, close) == pytest.approx(0.5 / 0.9)
    high_exp = pd.Series([101.0] * 50 + [104.0] * 10)
    assert ud.compute_atr_ratio(high_exp, low, close) > 0.85
    flat = pd.Series([100.0] * 60)
    assert pd.isna(ud.compute_atr_ratio(flat, flat, flat))
    assert pd.isna(ud.compute_atr_ratio(high.tail(20), low.tail(20), close.tail(20)))

    vol = pd.Series([1000.0] * 40 + [500.0] * 10)
    assert ud.compute_volume_dry_ratio(vol) == pytest.approx(500.0 / 900.0)
    assert pd.isna(ud.compute_volume_dry_ratio(pd.Series([0.0] * 60)))
    assert pd.isna(ud.compute_volume_dry_ratio(pd.Series([100.0] * 20)))


def test_apply_trend_template_sets_tt_and_vcp_columns():
    df = pd.DataFrame(
        [
            {
                "symbol": "GOOD",
                "price": 100.0,
                "rs_score": 85.0,
                "ma_50": 95.0,
                "ma_150": 90.0,
                "ma_200": 85.0,
                "ma_200_up": 1,
                "high_52w": 120.0,
                "low_52w": 70.0,
                "atr_ratio": 0.8,
                "vol_dry_ratio": 0.7,
                "history_len": 300,
            },
            {
                "symbol": "SHORT",
                "price": 100.0,
                "rs_score": 99.0,
                "ma_50": 95.0,
                "ma_150": 90.0,
                "ma_200": 85.0,
                "ma_200_up": 1,
                "high_52w": 120.0,
                "low_52w": 70.0,
                "atr_ratio": 0.5,
                "vol_dry_ratio": 0.5,
                "history_len": 120,
            },
        ]
    )
    out = ud.apply_trend_template(df).set_index("symbol")
    assert (out.loc["GOOD", "tt_score"], out.loc["GOOD", "tt_pass"], out.loc["GOOD", "vcp_ready"]) == (7, 1, 1)
    assert (out.loc["SHORT", "tt_score"], out.loc["SHORT", "tt_pass"], out.loc["SHORT", "vcp_ready"]) == (0, 0, 0)


# ---------------- L6 / FTD ----------------
def _index_df(n=30):
    dates = pd.bdate_range(end="2026-12-30", periods=n)
    return pd.DataFrame(
        {
            "Date": dates.strftime("%Y-%m-%d"),
            "Close": 100.0,
            "Volume": 1000.0,
            "PrevVolume": 900.0,
            "PctChange": 0.0,
            "IsAccumulation": 0,
            "IsDistribution": 0,
            "IsStalling": 0,
        }
    )


def test_l6_distribution_early_expiry_with_stalling():
    df = _index_df(30)
    n = len(df)
    df.loc[n - 10, "IsDistribution"] = 1
    df.loc[n - 10, "Close"] = 100.0
    df.loc[n - 4, "Close"] = 106.0
    df.loc[n - 2, "IsDistribution"] = 1
    df.loc[n - 2, "Close"] = 106.0
    df.loc[n - 1, "Close"] = 108.0
    df.loc[n - 3, "IsAccumulation"] = 1
    res = mr.evaluate_distribution_days(df, lookback=25, threshold_pct=5.0)
    assert (res["distribution_count"], res["expired_count"], res["effective_count"]) == (2, 1, 1)
    assert res["accumulation_count"] == 1

    df2 = _index_df(30)
    df2.loc[n - 5, "IsStalling"] = 1
    df2.loc[n - 5, "Close"] = 100.0
    df2.loc[n - 2, "Close"] = 105.0
    res2 = mr.evaluate_distribution_days(df2, lookback=25, threshold_pct=5.0)
    assert (res2["distribution_count"], res2["stalling_count"], res2["expired_count"], res2["effective_count"]) == (1, 1, 1, 0)

    df3 = _index_df(30)
    df3.loc[0, "IsDistribution"] = 1
    assert mr.evaluate_distribution_days(df3, lookback=25)["distribution_count"] == 0


def _ftd_df(lows, pcts, vols, prev_vols=None):
    n = len(lows)
    dates = pd.bdate_range(end="2026-12-30", periods=n)
    if prev_vols is None:
        prev_vols = [100.0] * n
    close = [100.0]
    for p in pcts[1:]:
        close.append(close[-1] * (1 + p / 100.0))
    return pd.DataFrame(
        {
            "Date": dates.strftime("%Y-%m-%d"),
            "Low": lows,
            "Close": close,
            "PctChange": pcts,
            "Volume": vols,
            "PrevVolume": prev_vols,
        }
    )


def test_ftd_rally_day4_and_low_break_reset():
    n = 10
    lows = [100.0] * n
    pcts = [0.0] + [0.5] * (n - 1)
    vols = [100.0] * n
    pcts[3] = 1.5
    vols[3] = 200.0
    df = _ftd_df(lows, pcts, vols)
    res = mr.detect_follow_through_day(df, lookback=25, min_day=4, min_pct=1.5)
    assert res["detected"] is True
    assert res["date"] == df.loc[3, "Date"]
    assert res["day_number"] == 4
    assert res["pct_change"] == pytest.approx(1.5)

    # Day 3 신호는 무시
    pcts2 = [0.0] + [0.5] * (n - 1)
    vols2 = [100.0] * n
    pcts2[2] = 1.8
    vols2[2] = 300.0
    assert mr.detect_follow_through_day(_ftd_df(lows, pcts2, vols2))["detected"] is False

    # 1.49% / 거래량 미증가 무시
    pcts3 = [0.0] + [0.5] * (n - 1)
    vols3 = [100.0] * n
    pcts3[3] = 1.49
    vols3[3] = 200.0
    assert mr.detect_follow_through_day(_ftd_df(lows, pcts3, vols3))["detected"] is False
    pcts4 = [0.0] + [0.5] * (n - 1)
    vols4 = [100.0] * n
    pcts4[3] = 1.6
    assert mr.detect_follow_through_day(_ftd_df(lows, pcts4, vols4))["detected"] is False

    # 저가 이탈 시 Day 1 리셋
    lows_r = [100.0, 102.0, 99.0, 101.0, 102.0, 103.0, 104.0, 104.0, 104.0, 104.0]
    pcts_r = [0.0, 0.5, 0.5, 1.6, 0.5, 1.5, 0.5, 0.5, 0.5, 0.5]
    vols_r = [100.0] * n
    vols_r[3] = 200.0  # 리셋 후 Day 2
    vols_r[5] = 200.0  # 리셋 후 Day 4
    df_r = _ftd_df(lows_r, pcts_r, vols_r)
    res_r = mr.detect_follow_through_day(df_r, lookback=25, min_day=4, min_pct=1.5)
    assert res_r["detected"] is True
    assert res_r["date"] == df_r.loc[5, "Date"]
    assert res_r["day_number"] == 4
    assert res_r["rally_start_date"] == df_r.loc[2, "Date"]
    assert res_r["rally_low"] == pytest.approx(99.0)


def test_ftd_outside_recent_25_sessions_ignored():
    n = 35
    lows = [100.0] * n
    pcts = [0.0] + [0.3] * (n - 1)
    vols = [100.0] * n
    pcts[3] = 1.6
    vols[3] = 200.0
    df = _ftd_df(lows, pcts, vols)
    assert mr.detect_follow_through_day(df, lookback=25)["detected"] is False

    pcts[33] = 1.8
    vols[33] = 300.0
    df2 = _ftd_df(lows, pcts, vols)
    res2 = mr.detect_follow_through_day(df2, lookback=25)
    assert res2["detected"] is True
    assert res2["date"] == df2.loc[33, "Date"]
