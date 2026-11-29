# -*- coding: utf-8 -*-
import os
import sqlite3
import altair as alt
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components
import FinanceDataReader as fdr
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from datetime import datetime, timedelta
from deep_translator import GoogleTranslator
from streamlit_gsheets import GSheetsConnection
from kr_financials import (
    DB_NAME,
    build_financial_display_table,
    ensure_ticker_financials,
    init_financials_table,
    load_quarterly_df,
)

# 환경 변수에서 API 키 로드
FMP_API_KEY = os.environ.get("FMP_API_KEY", "").strip()
DEEPL_API_KEY = os.environ.get("DEEPL_API_KEY", "").strip()

GRADES = ["A", "B", "C", "D", "E"]

def init_db():
    conn = sqlite3.connect('ibd_system.db')
    conn.execute("CREATE TABLE IF NOT EXISTS favorites (symbol TEXT PRIMARY KEY)")
    conn.close()

def get_data():
    if not os.path.exists(DB_NAME):
        return pd.DataFrame()
    conn = sqlite3.connect(DB_NAME)
    try:
        df = pd.read_sql("SELECT * FROM repo_results", conn)
        if "smr_grade" in df.columns:
            df["smr_grade"] = df["smr_grade"].astype(str)
        if "ad_grade" in df.columns:
            df["ad_grade"] = df["ad_grade"].astype(str)
    except Exception:
        df = pd.DataFrame()
    finally:
        conn.close()
    return df

def get_rs_history(ticker):
    if not os.path.exists(DB_NAME):
        return pd.DataFrame()
    conn = sqlite3.connect(DB_NAME)
    try:
        hist = pd.read_sql(
            "SELECT * FROM rs_history WHERE symbol = ? ORDER BY date ASC",
            conn,
            params=(ticker,),
        )
    except Exception:
        hist = pd.DataFrame()
    conn.close()
    return hist

@st.cache_data(ttl=86400)
def _market_by_ticker():
    if not os.path.exists(DB_NAME):
        return {}
    conn = sqlite3.connect(DB_NAME)
    try:
        df = pd.read_sql("SELECT * FROM krx_tickers_cache", conn)
        t_col = "Code" if "Code" in df.columns else "Symbol"
        market_dict = df.set_index(df[t_col].astype(str).str.zfill(6))["Market"].to_dict()
    except Exception:
        market_dict = {}
    finally:
        conn.close()
    return market_dict

def tradingview_symbol(ticker):
    """한국 주식 TradingView 심볼 (KOSPI→KRX, KOSDAQ→KOSDAQ)."""
    code = str(ticker).strip().zfill(6)
    market = _market_by_ticker().get(code, "KOSPI")
    prefix = "KOSDAQ" if market == "KOSDAQ" else "KRX"
    return f"{prefix}:{code}"

def format_adv(val):
    try:
        val = float(val)
        if val >= 1e12:
            return f"{val/1e12:.2f}조 원"
        if val >= 1e8:
            return f"{val/1e8:.2f}억 원"
        return f"{val:,.0f}원"
    except Exception:
        return "0원"

def grade_filter_ui(label, session_key, default=None):
    """A~E 등급을 동그라미 버튼으로 노출·토글."""
    if default is None:
        default = ["A", "B", "C"]
    if session_key not in st.session_state:
        st.session_state[session_key] = list(default)
    st.caption(label)
    cols = st.columns(len(GRADES) + 1)
    for i, g in enumerate(GRADES):
        with cols[i]:
            sel = g in st.session_state[session_key]
            if st.button(f"{'●' if sel else '○'} {g}", key=f"{session_key}_{g}", use_container_width=True):
                if sel:
                    st.session_state[session_key].remove(g)
                else:
                    st.session_state[session_key].append(g)
                st.rerun()
    with cols[-1]:
        all_on = len(st.session_state[session_key]) == len(GRADES)
        if st.button(f"{'●' if all_on else '○'} 전체", key=f"{session_key}_all", use_container_width=True):
            st.session_state[session_key] = [] if all_on else list(GRADES)
            st.rerun()
    return st.session_state[session_key]

def sector_filter_ui(all_sectors):
    """섹터(업종) 멀티 선택 - 접기/펼치기 및 전체선택 기능 적용"""
    if "sector_sel" not in st.session_state:
        st.session_state.sector_sel = list(all_sectors)

    with st.expander("📊 섹터(업종) 필터", expanded=False):
        is_all = len(st.session_state.sector_sel) == len(all_sectors)
        
        if st.button(f"{'●' if is_all else '○'} 전체 선택 / 해제", key="sector_all_btn", use_container_width=True):
            st.session_state.sector_sel = [] if is_all else list(all_sectors)
            st.rerun()
            
        cols = st.columns(2)
        for idx, sec in enumerate(all_sectors):
            with cols[idx % 2]:
                sel = sec in st.session_state.sector_sel
                label = (str(sec)[:14] + "…") if len(str(sec)) > 14 else str(sec)
                if st.button(f"{'●' if sel else '○'} {label}", key=f"sec_{sec}", use_container_width=True):
                    if sel:
                        st.session_state.sector_sel.remove(sec)
                    else:
                        st.session_state.sector_sel.append(sec)
                    st.rerun()
                    
    return st.session_state.sector_sel

def get_gsheet_conn():
    return st.connection("gsheets", type=GSheetsConnection)

def get_favorites_from_gsheet():
    try:
        conn = get_gsheet_conn()
        df = conn.read(worksheet="시트1", ttl=0)
        if 'symbol' in df.columns:
            return df['symbol'].dropna().tolist()
        return []
    except Exception as e:
        return []

def toggle_favorite_gsheet(symbol):
    try:
        conn = get_gsheet_conn()
        favs = get_favorites_from_gsheet()
        
        if symbol in favs:
            favs.remove(symbol)
        else:
            favs.append(symbol)
            
        new_df = pd.DataFrame(favs, columns=['symbol'])
        conn.update(worksheet="시트1", data=new_df)
        st.cache_data.clear()
        return True
    except Exception as e:
        st.error(f"🚨 구글 시트 저장 실패: {e}")
        return False

@st.cache_data(ttl=3600)
def get_fin_data(ticker):
    if not FMP_API_KEY: return [], [], [], {}
    try:
        url_is_ann = f"https://financialmodelingprep.com/stable/income-statement?symbol={ticker}&period=annual&limit=5&apikey={FMP_API_KEY}"
        is_ann = requests.get(url_is_ann).json()
        
        url_bs_ann = f"https://financialmodelingprep.com/stable/balance-sheet-statement?symbol={ticker}&period=annual&limit=5&apikey={FMP_API_KEY}"
        bs_ann = requests.get(url_bs_ann).json()
        
        url_is_qtr = f"https://financialmodelingprep.com/stable/income-statement?symbol={ticker}&period=quarter&limit=12&apikey={FMP_API_KEY}"
        is_qtr = requests.get(url_is_qtr).json()
        
        url_prof = f"https://financialmodelingprep.com/stable/profile?symbol={ticker}&apikey={FMP_API_KEY}"
        p_res = requests.get(url_prof).json()
        info = p_res[0] if p_res and isinstance(p_res, list) else {}
        
        return is_ann, bs_ann, is_qtr, info
    except: return [], [], [], {}
```[cite: 1, 2, 3, 4]
