# -*- coding: utf-8 -*-
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import requests
import yfinance as yf

FMP_API_KEY = os.environ.get("FMP_API_KEY", "").strip()

if not FMP_API_KEY:
    print("🚨 치명적 에러: FMP_API_KEY를 찾을 수 없습니다!")
    sys.exit(1)
else:
    print("🔑 FMP API 키 로드 완료.")

DB_PATH = "ibd_system.db"
REPORT_PATH = "verify_report.json"

EPS = 1e-5
MIN_INDUSTRY_STOCKS = 5
SMR_CACHE_MAX_AGE_DAYS = 90
SMR_STALE_MAX_AGE_DAYS = 120
SMR_VALID_RETRY_DAYS = 7
MIN_COVERAGE_FLOOR = 500
MIN_COVERAGE_RATIO = 0.8
RS_WEIGHTS = {
    63: 0.4,
    126: 0.2,
    189: 0.2,
    252: 0.2,
}
SMR_COLS = ["sales_growth", "pre_tax_margin", "after_tax_margin", "roe"]


def init_db():
    conn = sqlite3.connect(DB_PATH)
    try:
        cursor = conn.cursor()

        cursor.execute("PRAGMA table_info(smr_cache)")
        columns = [info[1] for info in cursor.fetchall()]
        if "sales_growth" not in columns and columns:
            print("💡 SMR 알고리즘 업그레이드 감지. 기존 캐시를 초기화하고 새로운 스키마를 적용합니다.")
            conn.execute("DROP TABLE IF EXISTS smr_cache")

        conn.execute(
            "CREATE TABLE IF NOT EXISTS company_profiles (symbol TEXT PRIMARY KEY, industry TEXT, description TEXT)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS smr_cache (
                symbol TEXT PRIMARY KEY,
                sales_growth REAL,
                pre_tax_margin REAL,
                after_tax_margin REAL,
                roe REAL,
                smr_valid INTEGER DEFAULT 0,
                period_end_date TEXT,
                last_updated DATE
            )
            """
        )
        cursor.execute("PRAGMA table_info(smr_cache)")
        smr_cols = [info[1] for info in cursor.fetchall()]
        if "smr_valid" not in smr_cols:
            conn.execute("ALTER TABLE smr_cache ADD COLUMN smr_valid INTEGER DEFAULT 0")
        if "period_end_date" not in smr_cols:
            conn.execute("ALTER TABLE smr_cache ADD COLUMN period_end_date TEXT")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS security_snapshot (
                date TEXT, price_date TEXT, symbol TEXT, company_name TEXT, industry TEXT,
                price REAL, volume REAL, adv_50 REAL,
                ad_grade TEXT, ad_positive INTEGER, smr_grade TEXT, smr_status TEXT,
                rs_score INTEGER, rs_eligible INTEGER, date_ok INTEGER, industry_rs_score INTEGER
            )
            """
        )

        cursor.execute("PRAGMA table_info(rs_history)")
        columns_rs = [info[1] for info in cursor.fetchall()]
        if columns_rs:
            if "industry_rs_score" not in columns_rs:
                print("💡 rs_history 테이블 마이그레이션 (industry_rs_score 컬럼 추가)")
                conn.execute("ALTER TABLE rs_history ADD COLUMN industry_rs_score INTEGER DEFAULT 0")
        else:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS rs_history (symbol TEXT, date TEXT, rs_score INTEGER, industry_rs_score INTEGER)"
            )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS market_index_daily (
                index_code TEXT,
                Date TEXT,
                Close REAL,
                Volume REAL,
                PrevClose REAL,
                PrevVolume REAL,
                PctChange REAL,
                IsAccumulation INTEGER,
                IsDistribution INTEGER,
                IsStalling INTEGER,
                PRIMARY KEY (index_code, Date)
            )
            """
        )

        # 기존 market_index_daily에 PK가 없거나 중복이 쌓인 경우 자동 복구
        cursor.execute("PRAGMA table_info(market_index_daily)")
        pk_cols = [info[1] for info in cursor.fetchall() if info[5] > 0]
        dup_cnt = cursor.execute(
            "SELECT COUNT(*) - COUNT(DISTINCT index_code || '|' || Date) FROM market_index_daily"
        ).fetchone()[0]

        if set(pk_cols) != {"index_code", "Date"} or dup_cnt > 0:
            print(f"💡 market_index_daily PK 복구 및 중복 {dup_cnt}건 제거 중...")
            conn.execute("DROP TABLE IF EXISTS market_index_daily_new")
            conn.execute(
                """
                CREATE TABLE market_index_daily_new (
                    index_code TEXT,
                    Date TEXT,
                    Close REAL,
                    Volume REAL,
                    PrevClose REAL,
                    PrevVolume REAL,
                    PctChange REAL,
                    IsAccumulation INTEGER,
                    IsDistribution INTEGER,
                    IsStalling INTEGER,
                    PRIMARY KEY (index_code, Date)
                )
                """
            )
            conn.execute(
                """
                INSERT OR REPLACE INTO market_index_daily_new
                (index_code, Date, Close, Volume, PrevClose, PrevVolume, PctChange, IsAccumulation, IsDistribution, IsStalling)
                SELECT index_code, Date, Close, Volume, PrevClose, PrevVolume,
                       PctChange, IsAccumulation, IsDistribution, IsStalling
                FROM market_index_daily
                """
            )
            conn.execute("DROP TABLE market_index_daily")
            conn.execute("ALTER TABLE market_index_daily_new RENAME TO market_index_daily")

        conn.commit()
    finally:
        conn.close()


def backfill_smr_cache_validity(conn: sqlite3.Connection):
    """기존 smr_cache 행의 smr_valid를 실제 4대 지표 유효성 기준으로 재판정."""
    smr_db = pd.read_sql("SELECT * FROM smr_cache", conn)
    if smr_db.empty:
        return smr_db

    for col in SMR_COLS:
        if col not in smr_db.columns:
            smr_db[col] = np.nan
        smr_db[col] = pd.to_numeric(smr_db[col], errors="coerce")

    finite_mask = np.isfinite(smr_db[SMR_COLS].to_numpy(dtype=float)).all(axis=1)
    computed_valid = finite_mask.astype(int)

    if "smr_valid" not in smr_db.columns:
        smr_db["smr_valid"] = computed_valid
    else:
        old_valid = pd.to_numeric(smr_db["smr_valid"], errors="coerce").fillna(-1).astype(int)
        mismatch_idx = smr_db.index[old_valid != computed_valid].tolist()
        if mismatch_idx:
            print(f"💡 smr_cache 유효성 백필: {len(mismatch_idx)}개 행의 smr_valid를 재판정합니다.")
            updates = [
                (int(computed_valid[i]), str(smr_db.loc[i, "symbol"]))
                for i in mismatch_idx
            ]
            conn.executemany(
                "UPDATE smr_cache SET smr_valid = ? WHERE symbol = ?",
                updates,
            )
            conn.commit()
            smr_db["smr_valid"] = computed_valid

    return smr_db


def upsert_market_index_daily(df: pd.DataFrame):
    if df.empty:
        return
    conn = sqlite3.connect(DB_PATH)
    try:
        rows = [
            (
                r["index_code"], r["Date"],
                None if pd.isna(r["Close"]) else float(r["Close"]),
                None if pd.isna(r["Volume"]) else float(r["Volume"]),
                None if pd.isna(r["PrevClose"]) else float(r["PrevClose"]),
                None if pd.isna(r["PrevVolume"]) else float(r["PrevVolume"]),
                None if pd.isna(r["PctChange"]) else float(r["PctChange"]),
                int(r["IsAccumulation"]), int(r["IsDistribution"]), int(r["IsStalling"]),
            )
            for _, r in df.iterrows()
        ]
        conn.executemany(
            """
            INSERT OR REPLACE INTO market_index_daily
            (index_code, Date, Close, Volume, PrevClose, PrevVolume, PctChange, IsAccumulation, IsDistribution, IsStalling)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        conn.commit()
    finally:
        conn.close()


def calculate_market_distribution_days():
    print(" 🚀 [0/4] 미국 듀얼 대표 지수(나스닥 '^IXIC' & S&P 500 '^GSPC') 매집일/분산일 분석 중...")
    target_indices = {"NASDAQ": "^IXIC", "SP500": "^GSPC"}
    combined_dfs = []

    for idx_name, ticker in target_indices.items():
        try:
            idx_df = yf.download(ticker, period="1y", interval="1d", progress=False)
            if idx_df.empty:
                print(f" ⚠️ {idx_name}({ticker}) 지수 데이터를 불러오지 못했습니다.")
                continue

            if isinstance(idx_df.columns, pd.MultiIndex):
                idx_df.columns = idx_df.columns.get_level_values(0)

            idx_df = idx_df.sort_index().reset_index()
            idx_df = idx_df.dropna(subset=["Close", "Volume"])

            idx_df["PrevClose"] = idx_df["Close"].shift(1)
            idx_df["PrevVolume"] = idx_df["Volume"].shift(1)
            idx_df["PctChange"] = idx_df["Close"].pct_change() * 100

            idx_df["IsAccumulation"] = (
                (idx_df["PctChange"] >= 0.2) & (idx_df["Volume"] > idx_df["PrevVolume"])
            ).astype(int)
            idx_df["IsDistribution"] = (
                (idx_df["PctChange"] <= -0.2) & (idx_df["Volume"] > idx_df["PrevVolume"])
            ).astype(int)

            if "High" in idx_df.columns and "Low" in idx_df.columns:
                rng = (idx_df["High"] - idx_df["Low"]).replace(0, np.nan)
                upper_wick_ratio = (idx_df["High"] - idx_df["Close"]) / rng
                idx_df["IsStalling"] = (
                    (idx_df["PctChange"] > 0)
                    & (idx_df["PctChange"] < 0.5)
                    & (idx_df["Volume"] > idx_df["PrevVolume"])
                    & (upper_wick_ratio >= 0.5)
                ).fillna(0).astype(int)
            else:
                idx_df["IsStalling"] = 0

            idx_df["index_code"] = idx_name
            idx_df["Date"] = pd.to_datetime(idx_df["Date"]).dt.strftime("%Y-%m-%d")

            save_cols = [
                "index_code", "Date", "Close", "Volume", "PrevClose", "PrevVolume",
                "PctChange", "IsAccumulation", "IsDistribution", "IsStalling",
            ]
            combined_dfs.append(idx_df[save_cols])
        except Exception as e:
            print(f" ⚠️ {idx_name} 수급 분석 중 오류 발생: {e}")

    if combined_dfs:
        upsert_market_index_daily(pd.concat(combined_dfs, ignore_index=True))
        print("    ✅ 미국 나스닥 및 S&P 500 시장 지수 매집일/분산일/스톨링 DB 저장 완료(PK 유지)")


def get_pure_exchange_stocks():
    try:
        stocks = []
        for exch in ["NASDAQ", "NYSE"]:
            url = (
                f"https://financialmodelingprep.com/stable/company-screener"
                f"?exchange={exch}&isEtf=false&isFund=false&isActivelyTrading=true&limit=10000&apikey={FMP_API_KEY}"
            )
            res = requests.get(url, timeout=15)
            res.raise_for_status()
            data = res.json()
            if data:
                stocks.append(pd.DataFrame(data))

        if not stocks:
            return pd.DataFrame()

        df = pd.concat(stocks, ignore_index=True)
        df["symbol"] = df["symbol"].astype(str).str.upper().str.replace(".", "-", regex=False)

        name_col = "companyName" if "companyName" in df.columns else "name"
        ind_col = "industry" if "industry" in df.columns else "sector"

        result_df = df[["symbol", name_col, ind_col]].rename(
            columns={name_col: "name", ind_col: "industry"}
        )
        result_df["industry"] = result_df["industry"].fillna("Unknown")
        return result_df.drop_duplicates(subset=["symbol"]).copy()
    except Exception as e:
        print(f"🚨 FMP 스크리너 API 로드 실패: {e}")
        return pd.DataFrame()


def compute_rs_raw(close_series: pd.Series):
    n = len(close_series)
    if n < 64:
        return np.nan, 0

    c_0 = float(close_series.iloc[-1])
    if c_0 <= 0:
        return np.nan, 0

    weighted_sum = 0.0
    weight_sum = 0.0
    for lookback, weight in RS_WEIGHTS.items():
        idx = -(lookback + 1)
        if n >= (lookback + 1):
            c_prev = float(close_series.iloc[idx])
            if c_prev > 0:
                weighted_sum += weight * ((c_0 / c_prev) - 1.0)
                weight_sum += weight

    if weight_sum == 0:
        return np.nan, 0

    return weighted_sum / weight_sum, int(n >= 253)


def sort_statements_desc(rows):
    if not rows:
        return []
    return sorted(rows, key=lambda x: str(x.get("date") or x.get("calendarDate") or ""), reverse=True)


def parse_date_safe(val):
    if not val:
        return None
    dt = pd.to_datetime(val, errors="coerce")
    return None if pd.isna(dt) else dt


def compute_smr_from_fmp(qf_raw, bf_raw):
    qf = sort_statements_desc(qf_raw or [])
    bf = sort_statements_desc(bf_raw or [])

    if not qf:
        return np.nan, np.nan, np.nan, np.nan, 0, None

    period_end_date = str(qf[0].get("date") or qf[0].get("calendarDate") or "")

    sales_growth = np.nan
    d0 = parse_date_safe(qf[0].get("date") or qf[0].get("calendarDate"))
    rev_0 = qf[0].get("revenue")
    if len(qf) >= 5 and d0 is not None and rev_0 is not None:
        d4 = parse_date_safe(qf[4].get("date") or qf[4].get("calendarDate"))
        rev_4 = qf[4].get("revenue")
        if d4 is not None and rev_4 not in (None, 0):
            days_gap = abs((d0 - d4).days)
            if 270 <= days_gap <= 460:
                sales_growth = (float(rev_0) - float(rev_4)) / abs(float(rev_4))

    pre_tax_margin = np.nan
    after_tax_margin = np.nan
    if rev_0 not in (None, 0):
        rev_0_f = float(rev_0)
        ebt = qf[0].get("incomeBeforeTax")
        ni = qf[0].get("netIncome")
        if ebt is not None:
            pre_tax_margin = float(ebt) / rev_0_f
        if ni is not None:
            after_tax_margin = float(ni) / rev_0_f

    roe = np.nan
    ni_4 = [q.get("netIncome") for q in qf[:4]]
    if len(qf) >= 4 and all(x is not None for x in ni_4) and len(bf) >= 5:
        eq_end = bf[0].get("totalStockholdersEquity")
        eq_beg = bf[4].get("totalStockholdersEquity")
        if eq_end is not None and eq_beg is not None:
            eq_end_f = float(eq_end)
            eq_beg_f = float(eq_beg)
            if eq_end_f > 0 and eq_beg_f > 0:
                avg_eq = (eq_end_f + eq_beg_f) / 2.0
                roe = sum(float(x) for x in ni_4) / avg_eq

    vals = [sales_growth, pre_tax_margin, after_tax_margin, roe]
    smr_valid = int(np.isfinite(np.array(vals, dtype=float)).all())
    return sales_growth, pre_tax_margin, after_tax_margin, roe, smr_valid, period_end_date


def minimum_coverage_required(universe_size):
    return max(MIN_COVERAGE_FLOOR, int(MIN_COVERAGE_RATIO * int(universe_size)))


def coverage_guard_failed(collected, universe_size):
    """수집 종목이 최소 기준(80%, 최소 500) 미만이면 True."""
    return int(collected) < minimum_coverage_required(universe_size)


def compute_atr_ratio(high, low, close, short_window: int = 10, long_window: int = 50) -> float:
    """최근 short일 일평균 True Range ÷ 최근 long일 일평균 True Range (0나누기 방어)."""
    high = pd.to_numeric(pd.Series(high), errors="coerce").reset_index(drop=True)
    low = pd.to_numeric(pd.Series(low), errors="coerce").reset_index(drop=True)
    close = pd.to_numeric(pd.Series(close), errors="coerce").reset_index(drop=True)
    n = len(close)
    if n < long_window or n == 0:
        return np.nan
    prev_close = close.shift(1)
    tr = pd.concat(
        [
            (high - low).abs(),
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1, skipna=True)
    atr_short = tr.tail(short_window).mean()
    atr_long = tr.tail(long_window).mean()
    if pd.isna(atr_short) or pd.isna(atr_long) or float(atr_long) <= 0:
        return np.nan
    return float(atr_short / atr_long)


def compute_volume_dry_ratio(volume, short_window: int = 10, long_window: int = 50) -> float:
    """최근 short일 평균 거래량 ÷ 최근 long일 평균 거래량 (0나누기 방어)."""
    vol = pd.to_numeric(pd.Series(volume), errors="coerce").reset_index(drop=True)
    if len(vol) < long_window or len(vol) == 0:
        return np.nan
    short_avg = vol.tail(short_window).mean()
    long_avg = vol.tail(long_window).mean()
    if pd.isna(short_avg) or pd.isna(long_avg) or float(long_avg) <= 0:
        return np.nan
    return float(short_avg / long_avg)


def compute_trend_template(
    close,
    ma_50,
    ma_150,
    ma_200,
    ma_200_up,
    high_52w,
    low_52w,
    rs_score,
    history_len=252,
):
    """미너비니 Trend Template 7조건 + RS>=70(8조건) -> (tt_score, tt_pass)."""
    vals = [close, ma_50, ma_150, ma_200, high_52w, low_52w]
    if history_len is None or int(history_len) < 252:
        return 0, 0
    if any(v is None or pd.isna(v) for v in vals):
        return 0, 0
    close = float(close)
    ma_50 = float(ma_50)
    ma_150 = float(ma_150)
    ma_200 = float(ma_200)
    high_52w = float(high_52w)
    low_52w = float(low_52w)
    up = 1 if (ma_200_up is not None and not pd.isna(ma_200_up) and int(ma_200_up) == 1) else 0

    conditions = [
        close > ma_150 and close > ma_200,
        ma_150 > ma_200,
        up == 1,
        ma_50 > ma_150 and ma_50 > ma_200,
        close > ma_50,
        close >= low_52w * 1.30,
        close >= high_52w * 0.75,
    ]
    tt_score = int(sum(bool(c) for c in conditions))
    rs_ok = rs_score is not None and not pd.isna(rs_score) and float(rs_score) >= 70
    tt_pass = int(tt_score == 7 and rs_ok)
    return tt_score, tt_pass


def compute_vcp_ready(tt_pass, atr_ratio, vol_dry_ratio, close, high_52w) -> int:
    """TT 통과 + ATR 수축/거래량 마름 + 52주 고가 -20% 이내 -> VCP 후보."""
    if int(tt_pass or 0) != 1:
        return 0
    vals = [atr_ratio, vol_dry_ratio, close, high_52w]
    if any(v is None or pd.isna(v) for v in vals):
        return 0
    close = float(close)
    return int(
        float(atr_ratio) <= 0.85
        and float(vol_dry_ratio) <= 0.85
        and close >= float(high_52w) * 0.80
    )


def apply_trend_template(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    tt_scores, tt_passes, vcp_flags = [], [], []
    for _, row in df.iterrows():
        tt_score, tt_pass = compute_trend_template(
            row.get("price"),
            row.get("ma_50"),
            row.get("ma_150"),
            row.get("ma_200"),
            row.get("ma_200_up"),
            row.get("high_52w"),
            row.get("low_52w"),
            row.get("rs_score"),
            history_len=row.get("history_len", 252),
        )
        tt_scores.append(tt_score)
        tt_passes.append(tt_pass)
        vcp_flags.append(
            compute_vcp_ready(
                tt_pass,
                row.get("atr_ratio"),
                row.get("vol_dry_ratio"),
                row.get("price"),
                row.get("high_52w"),
            )
        )
    df["tt_score"] = tt_scores
    df["tt_pass"] = tt_passes
    df["vcp_ready"] = vcp_flags
    return df


def compute_ad_grades(df: pd.DataFrame) -> pd.Series:
    """AD 등급 백분위: 기준일 일치(date_ok == 1) 종목만 순위에 포함."""
    grades = pd.Series("N/A", index=df.index, dtype=object)
    ad_mask = (df["ad_valid"] == 1) & df["ad_raw"].notna() & (df["date_ok"] == 1)
    if ad_mask.sum() >= 5:
        ad_ranks = df.loc[ad_mask, "ad_raw"].rank(pct=True, method="average")
        grades.loc[ad_mask] = pd.cut(
            ad_ranks,
            bins=[-0.001, 0.2, 0.4, 0.6, 0.8, 1.001],
            labels=["E", "D", "C", "B", "A"],
        ).astype(str)
    return grades


def select_smr_refresh_targets(
    df: pd.DataFrame,
    now_dt,
    cache_max_age_days=SMR_CACHE_MAX_AGE_DAYS,
    valid_retry_days=SMR_VALID_RETRY_DAYS,
):
    """FMP SMR 재수집 대상 선정.

    smr_valid == 0 인 종목은 최근 valid_retry_days(7일) 이내에 시도했으면 제외해
    구조적 NaN 종목의 매 실행 재호출(쿼터 낭비)을 막는다.
    """
    if df is None or df.empty:
        return []
    if "last_updated_dt" in df.columns:
        last_dt = pd.to_datetime(df["last_updated_dt"], errors="coerce")
    else:
        last_dt = pd.Series(pd.NaT, index=df.index)
    cache_cutoff = now_dt - timedelta(days=cache_max_age_days)
    overdue = last_dt.isna() | (last_dt < cache_cutoff)
    cols_missing = df[SMR_COLS].isna().any(axis=1) if all(c in df.columns for c in SMR_COLS) else pd.Series(False, index=df.index)
    if "smr_valid" in df.columns:
        valid_num = pd.to_numeric(df["smr_valid"], errors="coerce").fillna(0).astype(int)
    else:
        valid_num = pd.Series(0, index=df.index, dtype=int)
    recent_cutoff = now_dt - timedelta(days=valid_retry_days)
    valid_zero_recent = (valid_num == 0) & last_dt.notna() & (last_dt >= recent_cutoff)
    needs = (overdue | cols_missing) & ~valid_zero_recent
    return df.loc[needs, "symbol"].tolist()


def verify_database(diagnostics: dict):
    conn = sqlite3.connect(DB_PATH)
    try:
        cur = conn.cursor()
        tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]

        report = {
            "checked_at": datetime.now().isoformat(),
            "db_path": os.path.abspath(DB_PATH),
            "db_size_bytes": os.path.getsize(DB_PATH) if os.path.exists(DB_PATH) else 0,
            "tables": tables,
            "pipeline_diagnostics": diagnostics,
            "table_counts": {},
            "repo_results_summary": {},
            "top_price_dates": [],
            "smr_status_counts": {},
            "smr_grade_counts": {},
            "ad_grade_counts": {},
            "potential_zero_row_causes": [],
        }

        for t in ["repo_results", "security_snapshot", "smr_cache", "rs_history", "market_index_daily"]:
            report["table_counts"][t] = cur.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] if t in tables else -1

        if "repo_results" in tables and report["table_counts"]["repo_results"] > 0:
            repo_df = pd.read_sql("SELECT * FROM repo_results", conn)
            total = len(repo_df)
            date_ok_cnt = int(repo_df["date_ok"].fillna(0).eq(1).sum()) if "date_ok" in repo_df else 0
            rs_elig_cnt = int(repo_df["rs_eligible"].fillna(0).eq(1).sum()) if "rs_eligible" in repo_df else 0
            rs_non_null = int(repo_df["rs_score"].notna().sum()) if "rs_score" in repo_df else 0
            ind_non_null = int(repo_df["industry_rs_score"].notna().sum()) if "industry_rs_score" in repo_df else 0
            smr_ab_cnt = int(repo_df["smr_grade"].isin(["A", "B"]).sum()) if "smr_grade" in repo_df else 0
            ad_ab_cnt = int(repo_df["ad_grade"].isin(["A", "B"]).sum()) if "ad_grade" in repo_df else 0

            strict_combo = int(
                (
                    repo_df.get("date_ok", pd.Series(0, index=repo_df.index)).fillna(0).eq(1)
                    & repo_df.get("rs_score", pd.Series(np.nan, index=repo_df.index)).notna()
                    & repo_df.get("industry_rs_score", pd.Series(np.nan, index=repo_df.index)).notna()
                    & repo_df["smr_grade"].isin(["A", "B"])
                    & repo_df["ad_grade"].isin(["A", "B"])
                ).sum()
            )

            report["repo_results_summary"] = {
                "total": total,
                "date_ok_cnt": date_ok_cnt,
                "rs_eligible_cnt": rs_elig_cnt,
                "rs_non_null": rs_non_null,
                "industry_rs_non_null": ind_non_null,
                "smr_AB_cnt": smr_ab_cnt,
                "ad_AB_cnt": ad_ab_cnt,
                "strict_combo_cnt": strict_combo,
            }
            if "price_date" in repo_df:
                vc = repo_df["price_date"].fillna("NULL").value_counts().head(5)
                report["top_price_dates"] = [{"price_date": k, "cnt": int(v)} for k, v in vc.items()]
            if "smr_status" in repo_df:
                report["smr_status_counts"] = repo_df["smr_status"].fillna("NULL").value_counts().to_dict()
            if "smr_grade" in repo_df:
                report["smr_grade_counts"] = repo_df["smr_grade"].fillna("NULL").value_counts().to_dict()
            if "ad_grade" in repo_df:
                report["ad_grade_counts"] = repo_df["ad_grade"].fillna("NULL").value_counts().to_dict()

            if date_ok_cnt == 0:
                report["potential_zero_row_causes"].append("date_ok=1 종목이 0개(기준 거래일 불일치)")
            if rs_non_null == 0:
                report["potential_zero_row_causes"].append("rs_score 유효 종목이 0개(253거래일 미만 또는 기준일 불일치)")
            if ind_non_null == 0:
                report["potential_zero_row_causes"].append("industry_rs_score 유효 종목이 0개(MIN_INDUSTRY_STOCKS 미달)")
            if strict_combo == 0:
                report["potential_zero_row_causes"].append("대시보드 AND 필터(date_ok & RS & IndustryRS & SMR A/B & AD A/B) 교집합 0개")
        else:
            report["potential_zero_row_causes"].append("repo_results 테이블이 비어 있거나 없음")

        with open(REPORT_PATH, "w", encoding="utf-8") as f:
            json.dump(report, f, ensure_ascii=False, indent=2)

        print("\n🔎 [검증 리포트 요약]")
        print(f" - DB 크기: {report['db_size_bytes']:,} bytes | 테이블 건수: {report['table_counts']}")
        print(f" - repo_results 요약: {report['repo_results_summary']}")
        print(f" - 상위 price_date: {report['top_price_dates']}")
        print(f" - SMR 상태/등급: {report['smr_status_counts']} / {report['smr_grade_counts']}")
        print(f" - AD 등급: {report['ad_grade_counts']}")
        if report["potential_zero_row_causes"]:
            print(" - ⚠️ 0건 유발 의심 원인:", report["potential_zero_row_causes"])
        print(f" - 상세 리포트 저장됨: {REPORT_PATH}")
    finally:
        conn.close()


def update_database():
    init_db()
    calculate_market_distribution_days()

    diagnostics = {
        "screener_count": 0,
        "yf_chunks_failed": 0,
        "price_rows_collected": 0,
        "ticker_errors": 0,
        "smr_targets": 0,
        "smr_failed": 0,
    }

    base_df = get_pure_exchange_stocks()
    diagnostics["screener_count"] = len(base_df)
    if base_df.empty:
        print("⚠️ 스크리너 종목이 비어 있어 기존 DB를 유지하고 검증만 수행합니다.")
        verify_database(diagnostics)
        return

    conn = sqlite3.connect(DB_PATH)
    try:
        for _, row in base_df.iterrows():
            conn.execute(
                "INSERT OR IGNORE INTO company_profiles (symbol, industry, description) VALUES (?, ?, ?)",
                (row["symbol"], row["industry"], ""),
            )
            conn.execute(
                "UPDATE company_profiles SET industry = ? WHERE symbol = ? AND (industry = 'Unknown' OR industry IS NULL)",
                (row["industry"], row["symbol"]),
            )
        conn.commit()

        master_profiles = pd.read_sql("SELECT symbol, industry FROM company_profiles", conn)
        base_df = base_df.drop(columns=["industry"]).merge(master_profiles, on="symbol", how="left")
        base_df["industry"] = base_df["industry"].fillna("Unknown")

        industry_map = dict(zip(base_df["symbol"], base_df["industry"]))
        name_map = dict(zip(base_df["symbol"], base_df["name"]))
        tickers = base_df["symbol"].tolist()

        all_results = []
        snapshot_rows = []
        price_dates = []
        ticker_errors = 0

        print(f"🚀 1단계: 전체 {len(tickers)}개 종목 가격 추세(2Y 수집 / ADV50 / RS) 및 AD 수급 분석 시작...")

        chunk_size = 100
        for i in range(0, len(tickers), chunk_size):
            chunk = tickers[i : i + chunk_size]
            try:
                price_data = yf.download(
                    chunk, period="2y", interval="1d", progress=False, group_by="ticker"
                )
            except Exception:
                diagnostics["yf_chunks_failed"] += 1
                time.sleep(2)
                continue

            for ticker in chunk:
                try:
                    if len(chunk) == 1:
                        hist = price_data.copy()
                    elif isinstance(price_data.columns, pd.MultiIndex) and ticker in price_data.columns.levels[0]:
                        hist = price_data[ticker].copy()
                    else:
                        hist = pd.DataFrame()

                    hist = hist.sort_index().dropna(subset=["Close", "High", "Low", "Volume"])
                    if len(hist) < 65:
                        continue

                    p = hist["Close"]
                    v = hist["Volume"]
                    high_s = hist["High"]
                    low_s = hist["Low"]
                    c_0 = float(p.iloc[-1])
                    price_date = pd.to_datetime(hist.index[-1]).strftime("%Y-%m-%d")
                    price_dates.append(price_date)

                    recent_pv = (p.tail(50) * v.tail(50)).dropna()
                    if recent_pv.empty:
                        continue
                    adv_50 = float(recent_pv.mean())

                    rs_raw, rs_eligible = compute_rs_raw(p)

                    df_ad = hist.tail(65).copy()
                    total_vol = float(df_ad["Volume"].sum())
                    if total_vol > 0 and len(df_ad) >= 65:
                        hl_range = (df_ad["High"] - df_ad["Low"]).clip(lower=EPS)
                        clv = ((df_ad["Close"] - df_ad["Low"]) - (df_ad["High"] - df_ad["Close"])) / hl_range
                        ad_raw = float((clv * df_ad["Volume"]).sum() / (total_vol + EPS))
                        ad_valid = 1
                    else:
                        ad_raw = np.nan
                        ad_valid = 0

                    # Trend Template + VCP 수축 지표
                    n_hist = len(hist)
                    ma_50 = float(p.tail(50).mean())
                    ma_150 = float(p.tail(150).mean()) if n_hist >= 150 else np.nan
                    ma_200 = float(p.tail(200).mean()) if n_hist >= 200 else np.nan
                    ma_200_series = p.rolling(200).mean()
                    ma_200_up = 0
                    if n_hist >= 221:
                        prev_ma_200 = ma_200_series.iloc[-22]
                        if pd.notna(ma_200) and pd.notna(prev_ma_200):
                            ma_200_up = int(float(ma_200) > float(prev_ma_200))
                    high_52w = float(high_s.tail(252).max()) if n_hist >= 252 else np.nan
                    low_52w = float(low_s.tail(252).min()) if n_hist >= 252 else np.nan
                    atr_ratio = compute_atr_ratio(high_s, low_s, p)
                    vol_dry_ratio = compute_volume_dry_ratio(v)

                    industry = industry_map.get(ticker, "Unknown")
                    all_results.append(
                        {
                            "symbol": ticker,
                            "price_date": price_date,
                            "price": c_0,
                            "rs_raw": rs_raw,
                            "rs_eligible": rs_eligible,
                            "industry": industry,
                            "adv_50": adv_50,
                            "ad_raw": ad_raw,
                            "ad_valid": ad_valid,
                            "history_len": int(n_hist),
                            "ma_50": ma_50,
                            "ma_150": ma_150,
                            "ma_200": ma_200,
                            "ma_200_up": ma_200_up,
                            "high_52w": high_52w,
                            "low_52w": low_52w,
                            "atr_ratio": atr_ratio,
                            "vol_dry_ratio": vol_dry_ratio,
                        }
                    )
                    snapshot_rows.append(
                        {
                            "price_date": price_date,
                            "symbol": ticker,
                            "company_name": name_map.get(ticker, ticker),
                            "industry": industry,
                            "price": c_0,
                            "volume": float(v.iloc[-1]),
                            "adv_50": adv_50,
                            "ad_positive": int(ad_valid == 1 and ad_raw > 0),
                            "rs_eligible": rs_eligible,
                        }
                    )
                except Exception:
                    ticker_errors += 1
                    continue

            if i % 500 == 0 and i > 0:
                print(f" > {i}개 완료...")
            time.sleep(0.5)

        diagnostics["price_rows_collected"] = len(all_results)
        diagnostics["ticker_errors"] = ticker_errors
        required_rows = minimum_coverage_required(len(base_df))
        print(
            f" > 가격 수집 커버리지: {len(all_results)}/{len(base_df)}종목 "
            f"(최소 기준 {required_rows}) | 종목별 예외 {ticker_errors}건 | "
            f"청크 실패 {diagnostics['yf_chunks_failed']}건"
        )
        if coverage_guard_failed(len(all_results), len(base_df)):
            print(
                f"🚨 수집 커버리지 부족: {len(all_results)}종목 < 최소 기준 {required_rows}종목. "
                "부분 수집 결과로 백분위를 재계산해 repo_results를 덮어쓰지 않고 "
                "실패(exit 1)로 중단합니다."
            )
            sys.exit(1)

        as_of_date = pd.Series(price_dates).mode().iloc[0]
        df = pd.DataFrame(all_results)
        df["date_ok"] = (df["price_date"] == as_of_date).astype(int)

        df["rs_score"] = np.nan
        elig_mask = (df["date_ok"] == 1) & (df["rs_eligible"] == 1) & df["rs_raw"].notna()
        if elig_mask.any():
            pct = df.loc[elig_mask, "rs_raw"].rank(pct=True, method="average")
            df.loc[elig_mask, "rs_score"] = np.clip((pct * 98 + 1).round(), 1, 99).astype(int)

        df["ad_grade"] = compute_ad_grades(df)
        df = apply_trend_template(df)

        print("🚀 2단계: FMP API 기반 SMR(재무) 캐시 백필·정렬 검증 및 STALE 관리 중...")

        smr_db = backfill_smr_cache_validity(conn)
        if not smr_db.empty:
            smr_db = smr_db.drop_duplicates(subset=["symbol"]).copy()
            smr_db["last_updated_dt"] = pd.to_datetime(smr_db["last_updated"], errors="coerce")
            keep_cols = ["symbol", *SMR_COLS, "smr_valid", "period_end_date", "last_updated", "last_updated_dt"]
            keep_cols = [c for c in keep_cols if c in smr_db.columns]
            df = pd.merge(df, smr_db[keep_cols], on="symbol", how="left")
        else:
            for col in [*SMR_COLS, "smr_valid", "period_end_date", "last_updated", "last_updated_dt"]:
                df[col] = np.nan

        now_dt = datetime.now()
        needs_smr_update = select_smr_refresh_targets(df, now_dt)
        diagnostics["smr_targets"] = len(needs_smr_update)

        failed_smr = 0
        if needs_smr_update:
            print(f" > {len(needs_smr_update)}개 종목 재무 데이터 갱신 중 (IS/BS 5분기)...")
            for idx, ticker in enumerate(needs_smr_update):
                try:
                    url_is = (
                        f"https://financialmodelingprep.com/stable/income-statement"
                        f"?symbol={ticker}&period=quarter&limit=5&apikey={FMP_API_KEY}"
                    )
                    url_bs = (
                        f"https://financialmodelingprep.com/stable/balance-sheet-statement"
                        f"?symbol={ticker}&period=quarter&limit=5&apikey={FMP_API_KEY}"
                    )
                    res_is = requests.get(url_is, timeout=5)
                    res_bs = requests.get(url_bs, timeout=5)

                    if res_is.status_code != 200 or res_bs.status_code != 200:
                        failed_smr += 1
                        continue

                    sg, ptm, atm, roe, smr_valid, period_end = compute_smr_from_fmp(
                        res_is.json(), res_bs.json()
                    )
                    now_str = now_dt.strftime("%Y-%m-%d")

                    conn.execute(
                        """
                        INSERT OR REPLACE INTO smr_cache
                        (symbol, sales_growth, pre_tax_margin, after_tax_margin, roe, smr_valid, period_end_date, last_updated)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (ticker, sg, ptm, atm, roe, smr_valid, period_end, now_str),
                    )

                    mask = df["symbol"] == ticker
                    df.loc[mask, [*SMR_COLS, "smr_valid", "period_end_date", "last_updated_dt"]] = [
                        sg, ptm, atm, roe, smr_valid, period_end, pd.to_datetime(now_str)
                    ]
                except Exception:
                    failed_smr += 1

                if (idx + 1) % 100 == 0:
                    conn.commit()
                    print(f"    ... {idx + 1}개 재무 처리 (실패 누적: {failed_smr})")
                time.sleep(0.4)
            conn.commit()
        diagnostics["smr_failed"] = failed_smr

        stale_cutoff = now_dt - timedelta(days=SMR_STALE_MAX_AGE_DAYS)
        df["smr_status"] = np.where(
            df["last_updated_dt"].isna(),
            "MISSING",
            np.where(df["last_updated_dt"] < stale_cutoff, "STALE", "FRESH"),
        )

        df["smr_grade"] = "N/A"
        smr_mask = (
            (df["smr_status"] == "FRESH")
            & pd.to_numeric(df["smr_valid"], errors="coerce").fillna(0).eq(1)
            & df[SMR_COLS].notna().all(axis=1)
        )

        if smr_mask.sum() >= 5:
            r_sg = df.loc[smr_mask, "sales_growth"].rank(pct=True, method="average")
            r_ptm = df.loc[smr_mask, "pre_tax_margin"].rank(pct=True, method="average")
            r_atm = df.loc[smr_mask, "after_tax_margin"].rank(pct=True, method="average")
            r_roe = df.loc[smr_mask, "roe"].rank(pct=True, method="average")

            margin_rank = 0.5 * r_ptm + 0.5 * r_atm
            smr_val = 0.35 * r_sg + 0.35 * margin_rank + 0.30 * r_roe
            smr_pct = smr_val.rank(pct=True, method="average")

            df.loc[smr_mask, "smr_grade"] = pd.cut(
                smr_pct,
                bins=[-0.001, 0.2, 0.4, 0.6, 0.8, 1.001],
                labels=["E", "D", "C", "B", "A"],
            ).astype(str)

        df["weight_adv"] = np.log1p(df["adv_50"].clip(lower=0))
        ind_rows = []
        for ind, grp in df.groupby("industry"):
            if pd.isna(ind) or str(ind).strip() in ("", "Unknown"):
                continue
            valid_grp = grp[
                (grp["date_ok"] == 1)
                & (grp["rs_eligible"] == 1)
                & grp["rs_raw"].notna()
                & grp["adv_50"].notna()
                & (grp["weight_adv"] > 0)
            ]
            if len(valid_grp) >= MIN_INDUSTRY_STOCKS and valid_grp["weight_adv"].sum() > 0:
                w_rs = float((valid_grp["rs_raw"] * valid_grp["weight_adv"]).sum() / valid_grp["weight_adv"].sum())
                breadth_80 = float((valid_grp["rs_score"] >= 80).mean())
                ind_rows.append({"industry": ind, "ind_rs_raw": w_rs, "ind_breadth_80": breadth_80, "ind_valid": 1})
            else:
                ind_rows.append({"industry": ind, "ind_rs_raw": np.nan, "ind_breadth_80": np.nan, "ind_valid": 0})

        ind_df = pd.DataFrame(ind_rows)
        if not ind_df.empty:
            ind_df["industry_rs_score"] = np.nan
            ind_mask = (ind_df["ind_valid"] == 1) & ind_df["ind_rs_raw"].notna()
            if ind_mask.any():
                ind_pct = ind_df.loc[ind_mask, "ind_rs_raw"].rank(pct=True, method="average")
                ind_df.loc[ind_mask, "industry_rs_score"] = np.clip((ind_pct * 98 + 1).round(), 1, 99).astype(int)

            final_df = pd.merge(
                df,
                ind_df[["industry", "industry_rs_score", "ind_breadth_80"]],
                on="industry",
                how="left",
            )
        else:
            final_df = df.copy()
            final_df["industry_rs_score"] = np.nan
            final_df["ind_breadth_80"] = np.nan

        final_df["date"] = as_of_date
        save_cols = [
            "date", "price_date", "date_ok", "symbol", "price", "rs_score", "rs_eligible",
            "smr_grade", "smr_status", "ad_grade", "industry_rs_score", "ind_breadth_80",
            "industry", "adv_50",
            "ma_50", "ma_150", "ma_200", "ma_200_up", "high_52w", "low_52w",
            "tt_score", "tt_pass", "atr_ratio", "vol_dry_ratio", "vcp_ready",
        ]
        final_df[save_cols].to_sql("repo_results", conn, if_exists="replace", index=False)

        rs_history_df = final_df[["symbol", "rs_score", "industry_rs_score"]].copy()
        rs_history_df["date"] = as_of_date
        conn.execute("DELETE FROM rs_history WHERE date = ?", (as_of_date,))
        rs_history_df[["symbol", "date", "rs_score", "industry_rs_score"]].to_sql(
            "rs_history", conn, if_exists="append", index=False
        )

        if snapshot_rows:
            snap_df = pd.DataFrame(snapshot_rows)
            snap_df["date"] = as_of_date
            snap_df = snap_df.merge(
                final_df[["symbol", "date_ok", "ad_grade", "smr_grade", "smr_status", "industry_rs_score", "rs_score"]],
                on="symbol",
                how="left",
            )
            snap_cols = [
                "date", "price_date", "symbol", "company_name", "industry",
                "price", "volume", "adv_50", "ad_grade", "ad_positive",
                "smr_grade", "smr_status", "rs_score", "rs_eligible", "date_ok", "industry_rs_score",
            ]
            snap_df[snap_cols].to_sql("security_snapshot", conn, if_exists="replace", index=False)

        conn.execute(
            """
            DELETE FROM rs_history
            WHERE rowid NOT IN (
                SELECT MAX(rowid)
                FROM rs_history
                GROUP BY symbol, date
            )
            """
        )
        conn.execute("DELETE FROM rs_history WHERE date < date('now', '-180 days')")
        conn.commit()

        conn.isolation_level = None
        conn.execute("VACUUM")
        print(
            f"✅ 완료! 기준일={as_of_date}, 전체={len(final_df)}, "
            f"기준일일치={int(final_df['date_ok'].sum())}, SMR_FRESH={int((final_df['smr_status']=='FRESH').sum())}, "
            f"SMR_STALE={int((final_df['smr_status']=='STALE').sum())}, "
            f"SMR_GRADED={int(final_df['smr_grade'].isin(['A','B','C','D','E']).sum())}, FMP실패={failed_smr}"
        )
    finally:
        conn.close()

    verify_database(diagnostics)


if __name__ == "__main__":
    update_database()
