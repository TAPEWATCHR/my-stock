# -*- coding: utf-8 -*-
"""시장 지수 수급 보조 규칙.

- O'Neil 분산일 +5% 조기 만료 규칙
- Follow-Through Day (FTD) 감지

Streamlit/DB 의존 없이 pandas/numpy만 사용해 단위 테스트가 가능하도록 분리했다.
"""
import numpy as np
import pandas as pd

DISTRIBUTION_LOOKBACK_DAYS = 25
DISTRIBUTION_EXPIRY_RISE_PCT = 5.0
FTD_LOOKBACK_DAYS = 25
FTD_MIN_DAY = 4
FTD_MIN_PCT = 1.5


def _prepare_index_frame(df_index):
    df = df_index.copy()
    if "Date" in df.columns:
        sort_key = pd.to_datetime(df["Date"], errors="coerce")
        df = df.assign(_sort_key=sort_key)
        df = df.sort_values("_sort_key", kind="mergesort").drop(columns=["_sort_key"])
    df = df.reset_index(drop=True)
    return df


def _date_label(value):
    if value is None:
        return ""
    try:
        if pd.isna(value):
            return ""
    except Exception:
        pass
    try:
        ts = pd.to_datetime(value, errors="coerce")
        if not pd.isna(ts):
            return ts.strftime("%Y-%m-%d")
    except Exception:
        pass
    return str(value)


def _flag_series(df, col):
    if col not in df.columns:
        return pd.Series(False, index=df.index)
    return pd.to_numeric(df[col], errors="coerce").fillna(0).eq(1)


def evaluate_distribution_days(
    df_index,
    lookback: int = DISTRIBUTION_LOOKBACK_DAYS,
    threshold_pct: float = DISTRIBUTION_EXPIRY_RISE_PCT,
):
    """최근 lookback 거래일의 분산일(스톨링 포함)과 +threshold% 조기 만료를 계산한다.

    분산일 후보 = IsDistribution == 1 또는 IsStalling == 1.
    후보일의 종가 대비 이후 거래일 종가가 +threshold_pct% 이상 상승한 적이 있으면
    해당 분산일은 만료(유효 분산일에서 제외)된다.
    """
    empty_result = {
        "window_size": 0,
        "accumulation_count": 0,
        "distribution_count": 0,
        "effective_count": 0,
        "expired_count": 0,
        "stalling_count": 0,
        "expired_dates": [],
        "effective_dates": [],
        "details": [],
    }
    if df_index is None or len(df_index) == 0:
        return empty_result

    df = _prepare_index_frame(df_index)
    n = len(df)
    start = max(0, n - int(lookback))
    window = df.iloc[start:].reset_index(drop=True)

    is_dist = _flag_series(df, "IsDistribution")
    is_stall = _flag_series(df, "IsStalling")
    candidate = is_dist | is_stall
    is_acc = _flag_series(df, "IsAccumulation")

    price_col = "Close" if "Close" in df.columns else ("close" if "close" in df.columns else None)
    close = pd.to_numeric(df[price_col], errors="coerce") if price_col else pd.Series(np.nan, index=df.index)
    date_col = "Date" if "Date" in df.columns else None

    details = []
    for pos in range(start, n):
        if not bool(candidate.iloc[pos]):
            continue
        c_i = close.iloc[pos]
        expired = False
        max_rise_pct = np.nan
        if pd.notna(c_i) and float(c_i) > 0:
            future = close.iloc[pos + 1:]
            if len(future) > 0 and future.notna().any():
                rises = (future.astype(float) / float(c_i) - 1.0) * 100.0
                max_rise_pct = float(rises.max())
                threshold_price = float(c_i) * (1.0 + float(threshold_pct) / 100.0) - 1e-9
                expired = bool((future.astype(float) >= threshold_price).any())
        date_val = _date_label(df[date_col].iloc[pos]) if date_col else str(pos)
        details.append(
            {
                "date": date_val,
                "is_distribution": bool(is_dist.iloc[pos]),
                "is_stalling": bool(is_stall.iloc[pos]),
                "expired": bool(expired),
                "max_rise_pct": None if pd.isna(max_rise_pct) else float(max_rise_pct),
            }
        )

    distribution_count = len(details)
    expired_dates = [d["date"] for d in details if d["expired"]]
    effective_dates = [d["date"] for d in details if not d["expired"]]
    return {
        "window_size": int(len(window)),
        "accumulation_count": int(is_acc.iloc[start:].sum()),
        "distribution_count": int(distribution_count),
        "effective_count": int(len(effective_dates)),
        "expired_count": int(len(expired_dates)),
        "stalling_count": int(is_stall.iloc[start:].sum()),
        "expired_dates": expired_dates,
        "effective_dates": effective_dates,
        "details": details,
    }


def detect_follow_through_day(
    df_index,
    lookback: int = FTD_LOOKBACK_DAYS,
    min_day: int = FTD_MIN_DAY,
    min_pct: float = FTD_MIN_PCT,
):
    """최근 lookback 거래일 내 Follow-Through Day(FTD)를 감지한다.

    Rally Attempt Day 1은 저가(Low) 기준으로 추적하며, 장중 저가가 시작일 저가를
    이탈하면 그날을 새로운 Day 1로 리셋한다. Day 4 이상인 날에
    PctChange >= min_pct(1.5%) AND Volume > PrevVolume 이면 FTD로 판정한다.
    """
    not_found = {
        "detected": False,
        "date": None,
        "pct_change": None,
        "day_number": None,
        "rally_start_date": None,
        "rally_low": None,
        "occurrences": [],
    }
    if df_index is None or len(df_index) == 0:
        return not_found

    df = _prepare_index_frame(df_index)
    n = len(df)
    if n < 2:
        return not_found

    price_col = "Close" if "Close" in df.columns else ("close" if "close" in df.columns else None)
    if price_col is None:
        return not_found
    close = pd.to_numeric(df[price_col], errors="coerce")
    low_col = "Low" if "Low" in df.columns else ("low" if "low" in df.columns else None)
    low = pd.to_numeric(df[low_col], errors="coerce") if low_col else close.copy()
    low = low.fillna(close)

    vol_col = "Volume" if "Volume" in df.columns else ("volume" if "volume" in df.columns else None)
    volume = pd.to_numeric(df[vol_col], errors="coerce") if vol_col else pd.Series(np.nan, index=df.index)
    if "PrevVolume" in df.columns:
        prev_volume = pd.to_numeric(df["PrevVolume"], errors="coerce")
    else:
        prev_volume = volume.shift(1)
    prev_volume = prev_volume.where(prev_volume.notna(), volume.shift(1))

    computed_pct = close.pct_change() * 100.0
    if "PctChange" in df.columns:
        pct = pd.to_numeric(df["PctChange"], errors="coerce")
        pct = pct.where(pct.notna(), computed_pct)
    else:
        pct = computed_pct

    date_col = "Date" if "Date" in df.columns else None
    recent_start = max(0, n - int(lookback))

    rally_start_pos = None
    rally_low = np.nan
    occurrences = []
    for i in range(n):
        li = low.iloc[i]
        if pd.isna(li):
            continue
        li = float(li)
        if rally_start_pos is None:
            rally_start_pos = i
            rally_low = li
            continue
        if li < rally_low:
            # 저가 이탈 -> 반등 시도 리셋(Day 1)
            rally_start_pos = i
            rally_low = li
            continue

        day_number = i - rally_start_pos + 1
        p_chg = pct.iloc[i]
        vol_i = volume.iloc[i]
        prev_vol_i = prev_volume.iloc[i]
        if (
            day_number >= int(min_day)
            and pd.notna(p_chg)
            and float(p_chg) >= float(min_pct)
            and pd.notna(vol_i)
            and pd.notna(prev_vol_i)
            and float(vol_i) > float(prev_vol_i)
        ):
            occurrences.append(
                {
                    "position": i,
                    "date": _date_label(df[date_col].iloc[i]) if date_col else str(i),
                    "pct_change": float(p_chg),
                    "day_number": int(day_number),
                    "rally_start_date": _date_label(df[date_col].iloc[rally_start_pos])
                    if date_col
                    else str(rally_start_pos),
                    "rally_low": float(rally_low),
                }
            )

    recent_occurrences = [o for o in occurrences if o["position"] >= recent_start]
    if not recent_occurrences:
        return {**not_found, "occurrences": occurrences}

    latest = recent_occurrences[-1]
    return {
        "detected": True,
        "date": latest["date"],
        "pct_change": latest["pct_change"],
        "day_number": latest["day_number"],
        "rally_start_date": latest["rally_start_date"],
        "rally_low": latest["rally_low"],
        "occurrences": occurrences,
    }
