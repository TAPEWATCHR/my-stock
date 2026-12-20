# -*- coding: utf-8 -*-
import yfinance as yf
import pandas as pd
import sqlite3
import time
import numpy as np
from datetime import datetime, timedelta
import requests
import os
import sys

FMP_API_KEY = os.environ.get("FMP_API_KEY", "").strip()

if not FMP_API_KEY:
    print("🚨 치명적 에러: FMP_API_KEY를 찾을 수 없습니다!")
    sys.exit(1)
else:
    print("🔑 FMP API 키 로드 완료.")

EPS = 1e-5
MIN_INDUSTRY_STOCKS = 5
SMR_CACHE_MAX_AGE_DAYS = 90
SMR_STALE_MAX_AGE_DAYS = 120
RS_WEIGHTS = {
    63: 0.4,
    126: 0.2,
    189: 0.2,
    252: 0.2,
}


def init_db():
    conn = sqlite3.connect("ibd_system.db")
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

        # 기본키(index_code, Date)를 유지하는 시장 지수 테이블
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
        conn.commit()
    finally:
        conn.close()


def upsert_market_index_daily(df: pd.DataFrame):
    if df.empty:
        return
    conn = sqlite3.connect("ibd_system.db")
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
    """📈 [미국 듀얼 시장 지수 분석] 나스닥('^IXIC') 및 S&P 500('^GSPC') 매집일/분산일/스톨링 계산 후 DB 저장"""
    print(" 🚀 [0/4] 미국 듀얼 대표 지수(나스닥 '^IXIC' & S&P 500 '^GSPC') 매집일/분산일 분석 중...")

    target_indices = {
        "NASDAQ": "^IXIC",
        "SP500": "^GSPC",
    }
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
        final_idx_df = pd.concat(combined_dfs, ignore_index=True)
        upsert_market_index_daily(final_idx_df)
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

    # YoY 매출 성장률: 5개 분기 확보 및 날짜 간격(약 270~460일) 검증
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

    # 최근 분기 마진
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

    # TTM ROE: 4개 분기 순이익 / (기초 bf[4] + 기말 bf[0]) 평균 자기자본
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

    smr_valid = int(not any(np.isnan(v) for v in [sales_growth, pre_tax_margin, after_tax_margin, roe]))
    return sales_growth, pre_tax_margin, after_tax_margin, roe, smr_valid, period_end_date


def update_database():
    init_db()
    calculate_market_distribution_days()

    base_df = get_pure_exchange_stocks()
    if base_df.empty:
        print("⚠️ 스크리너 종목이 비어 있어 기존 DB를 유지하고 종료합니다.")
        return

    conn = sqlite3.connect("ibd_system.db")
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

        print(f"🚀 1단계: 전체 {len(tickers)}개 종목 가격 추세(2Y 수집 / ADV50 / RS) 및 AD 수급 분석 시작...")

        chunk_size = 100
        for i in range(0, len(tickers), chunk_size):
            chunk = tickers[i : i + chunk_size]
            try:
                price_data = yf.download(
                    chunk, period="2y", interval="1d", progress=False, group_by="ticker"
                )
            except Exception:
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
                    continue

            if i % 500 == 0 and i > 0:
                print(f" > {i}개 완료...")
            time.sleep(0.5)

        if not all_results:
            print("⚠️ 유효 가격 데이터가 없어 기존 DB를 유지하고 종료합니다.")
            return

        # 공통 기준 거래일: 최빈 거래일(시장 휴장/지연 종목과 분리)
        as_of_date = pd.Series(price_dates).mode().iloc[0]
        df = pd.DataFrame(all_results)
        df["date_ok"] = (df["price_date"] == as_of_date).astype(int)

        # RS 점수: 기준일 일치 + 정식 RS 대상만 1~99 산정
        df["rs_score"] = np.nan
        elig_mask = (df["date_ok"] == 1) & (df["rs_eligible"] == 1) & df["rs_raw"].notna()
        if elig_mask.any():
            pct = df.loc[elig_mask, "rs_raw"].rank(pct=True, method="average")
            df.loc[elig_mask, "rs_score"] = np.clip((pct * 98 + 1).round(), 1, 99).astype(int)

        # AD 등급: 유효 종목 상대 5분위, 결측은 'N/A'
        df["ad_grade"] = "N/A"
        ad_mask = (df["ad_valid"] == 1) & df["ad_raw"].notna()
        if ad_mask.sum() >= 5:
            ad_ranks = df.loc[ad_mask, "ad_raw"].rank(pct=True, method="average")
            df.loc[ad_mask, "ad_grade"] = pd.cut(
                ad_ranks,
                bins=[-0.001, 0.2, 0.4, 0.6, 0.8, 1.001],
                labels=["E", "D", "C", "B", "A"],
            ).astype(str)

        print("🚀 2단계: FMP API 기반 SMR(재무) 수집, 정렬 검증 및 STALE 관리 중...")

        smr_db = pd.read_sql("SELECT * FROM smr_cache", conn)
        if not smr_db.empty:
            smr_db["last_updated_dt"] = pd.to_datetime(smr_db["last_updated"], errors="coerce")
            df = pd.merge(df, smr_db, on="symbol", how="left")
        else:
            for col in ["sales_growth", "pre_tax_margin", "after_tax_margin", "roe", "smr_valid", "last_updated", "last_updated_dt"]:
                df[col] = np.nan

        now_dt = datetime.now()
        cache_cutoff = now_dt - timedelta(days=SMR_CACHE_MAX_AGE_DAYS)
        needs_smr_update = df[
            (df["last_updated_dt"].isna()) | (df["last_updated_dt"] < cache_cutoff)
        ]["symbol"].tolist()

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
                    df.loc[mask, ["sales_growth", "pre_tax_margin", "after_tax_margin", "roe", "smr_valid", "last_updated_dt"]] = [
                        sg, ptm, atm, roe, smr_valid, pd.to_datetime(now_str)
                    ]
                except Exception:
                    failed_smr += 1

                if (idx + 1) % 100 == 0:
                    conn.commit()
                    print(f"    ... {idx + 1}개 재무 처리 (실패 누적: {failed_smr})")
                time.sleep(0.4)
            conn.commit()

        # STALE 판정: 갱신 실패로 오래된 캐시가 남은 종목은 등급 산정에서 제외
        stale_cutoff = now_dt - timedelta(days=SMR_STALE_MAX_AGE_DAYS)
        df["smr_status"] = np.where(
            df["last_updated_dt"].isna(),
            "MISSING",
            np.where(df["last_updated_dt"] < stale_cutoff, "STALE", "FRESH"),
        )

        df["smr_grade"] = "N/A"
        smr_cols = ["sales_growth", "pre_tax_margin", "after_tax_margin", "roe"]
        smr_mask = (
            (df["smr_status"] == "FRESH")
            & df["smr_valid"].fillna(0).eq(1)
            & df[smr_cols].notna().all(axis=1)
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

        # Industry RS: 기준일 일치 + 정식 RS 대상 + Unknown 제외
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
                final_df[["symbol", "date_ok", "ad_grade", "smr_grade", "smr_status", "industry_rs_score"]],
                on="symbol",
                how="left",
            )
            snap_df = snap_df.merge(
                final_df[["symbol", "rs_score"]],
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
            f"SMR_STALE={int((final_df['smr_status']=='STALE').sum())}, FMP실패={failed_smr}"
        )
    finally:
        conn.close()


if __name__ == "__main__":
    update_database()
