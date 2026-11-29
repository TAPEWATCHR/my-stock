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

# 환경 변수에서 API 키 로드
FMP_API_KEY = os.environ.get("FMP_API_KEY", "").strip()
DEEPL_API_KEY = os.environ.get("DEEPL_API_KEY", "").strip()

DB_NAME = "ibd_system.db"
GRADES = ["A", "B", "C", "D", "E"]

def init_db():
    conn = sqlite3.connect(DB_NAME)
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
    except Exception:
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

def render_custom_plotly_chart(ticker, tf_choice="일간"):
    """Plotly 커스텀 캔들스틱 및 거래량 차트 렌더링"""
    try:
        start_date = (datetime.now() - timedelta(days=365)).strftime('%Y-%m-%d')
        df_price = fdr.DataReader(ticker, start_date)
        if df_price.empty:
            st.warning("차트 데이터를 불러올 수 없습니다.")
            return

        if tf_choice == "주간":
            df_price = df_price.resample('W').agg({
                'Open': 'first',
                'High': 'max',
                'Low': 'min',
                'Close': 'last',
                'Volume': 'sum'
            }).dropna()

        df_price['MA50'] = df_price['Close'].rolling(window=50).mean()
        df_price['MA200'] = df_price['Close'].rolling(window=200).mean()

        fig = make_subplots(rows=2, cols=1, shared_xaxes=True, row_heights=[0.7, 0.3], vertical_spacing=0.03)

        fig.add_trace(go.Candlestick(
            x=df_price.index,
            open=df_price['Open'],
            high=df_price['High'],
            low=df_price['Low'],
            close=df_price['Close'],
            name='OHLC',
            increasing_line_color='#ffffff', increasing_fillcolor='#161C27',
            decreasing_line_color='#ef5350', decreasing_fillcolor='#ef5350'
        ), row=1, col=1)

        fig.add_trace(go.Scatter(x=df_price.index, y=df_price['MA50'], line=dict(color='#ffa726', width=1.5), name='MA 50'), row=1, col=1)
        fig.add_trace(go.Scatter(x=df_price.index, y=df_price['MA200'], line=dict(color='#29b6f6', width=1.5), name='MA 200'), row=1, col=1)

        colors = ['#ef5350' if row['Close'] >= row['Open'] else '#26a69a' for index, row in df_price.iterrows()]
        fig.add_trace(go.Bar(x=df_price.index, y=df_price['Volume'], marker_color=colors, name='Volume'), row=2, col=1)

        fig.update_layout(
            template='plotly_dark',
            paper_bgcolor='#161C27',
            plot_bgcolor='#161C27',
            margin=dict(l=10, r=10, t=30, b=10),
            height=500,
            xaxis_rangeslider_visible=False,
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
        )
        fig.update_xaxes(rangebreaks=[dict(bounds=["sat", "sun"])])
        st.plotly_chart(fig, use_container_width=True)
    except Exception as e:
        st.error(f"차트 렌더링 중 오류 발생: {e}")

def run_dashboard():
    st.set_page_config(layout="wide", page_title="한국 주도주 수급 종합 터미널")
    st.markdown("""
        <style>
        .block-container { padding-top: 1rem; padding-bottom: 1rem; }
        </style>
    """, unsafe_allow_html=True)

    init_db()
    df = get_data()
    if df.empty:
        st.warning("데이터가 없습니다. 데이터 업데이트를 먼저 실행해주세요.")
        return

    all_sectors = sorted(df["industry"].dropna().unique().tolist())

    with st.sidebar:
        is_mobile = st.toggle("📱 모바일 화면 최적화", value=False)
        st.header("필터링 기준 설정")
        min_p = st.number_input("최소 주가 (원)", value=1000.0)
        min_adv_m = st.number_input("최소 거래대금 (억원)", value=10.0)
        rs_m = st.slider("최소 가중 RS 점수", 1, 99, 80)
        ind_rs_m = st.slider("최소 세부 섹터 RS 점수", 1, 99, 70)
        sector_sel = sector_filter_ui(all_sectors)
        smr_sel = grade_filter_ui("SMR 등급", "smr_sel", default=["A", "B", "C"])
        ad_sel = grade_filter_ui("AD 수급 등급", "ad_sel", default=["A", "B", "C", "D", "E"])

        st.markdown("---")
        st.subheader("🛡️ 하방 지지 & 돌파 대기")
        use_ma50_filter = st.checkbox("50일 이동평균선 상회 (하방 지지)", value=False)
        use_high52w_filter = st.checkbox("52주 신고가 대비 -15% 이내 (돌파 임박)", value=False)

    mask = (
        (df["price"] >= min_p)
        & (df["rs_score"] >= rs_m)
        & (df["adv_50"] >= min_adv_m * 100000000)
        & (df["industry_rs_score"] >= ind_rs_m)
        & (df["smr_grade"].isin(smr_sel))
        & (df["ad_grade"].isin(ad_sel))
        & (df["industry"].isin(sector_sel))
    )

    if use_ma50_filter and "ma_50" in df.columns:
        mask = mask & (df["price"] >= df["ma_50"])
    if use_high52w_filter and "high_52w" in df.columns:
        mask = mask & (df["price"] >= df["high_52w"] * 0.85)

    f_df = df[mask].sort_values("rs_score", ascending=False).copy()
    display_df = f_df.copy()
    display_df["adv_50"] = display_df["adv_50"].apply(format_adv)
    display_df = display_df[
        [
            "symbol", "name", "price", "rs_score", "industry_rs_score",
            "smr_grade", "ad_grade", "adv_50", "industry",
        ]
    ]
    display_df.rename(
        columns={
            "symbol": "종목코드",
            "name": "종목명",
            "price": "현재가",
            "adv_50": "50일평균대금",
            "rs_score": "가중RS",
            "industry_rs_score": "섹터RS",
            "smr_grade": "SMR",
            "ad_grade": "AD등급",
            "industry": "섹터",
        },
        inplace=True,
    )

    if is_mobile:
        st.subheader(f"주도주 스크리닝 결과 ({len(display_df)})")
        sel_row = st.dataframe(
            display_df, hide_index=True, on_select="rerun",
            selection_mode="single-row", height=300, use_container_width=True,
        )
        detail_container = st.container()
    else:
        col_l, col_r = st.columns([4, 5])
        with col_l:
            st.subheader(f"주도주 스크리닝 결과 ({len(display_df)})")
            sel_row = st.dataframe(
                display_df, hide_index=True, on_select="rerun",
                selection_mode="single-row", height=750, use_container_width=True,
            )
        detail_container = col_r

    selected_ticker = None
    if sel_row and "selection" in sel_row and "rows" in sel_row["selection"]:
        selected_rows = sel_row["selection"]["rows"]
        if selected_rows:
            idx = selected_rows[0]
            if idx < len(f_df):
                selected_ticker = f_df.iloc[idx]["symbol"]

    with detail_container:
        if selected_ticker:
            t_info = f_df[f_df["symbol"] == selected_ticker].iloc[0]
            st.markdown(f"### 📌 {t_info['name']} ({t_info['symbol']}) 상세 분석")
            
            t_chart, t_fin = st.tabs(["📊 차트 분석", "📋 재무 정보"])
            
            with t_chart:
                tf_choice = st.radio("주기 선택", ["일간", "주간"], horizontal=True, key="tf_choice_radio")
                render_custom_plotly_chart(selected_ticker, tf_choice)
                
            with t_fin:
                st.write("재무 정보 및 FMP 연동 영역")
                is_ann, bs_ann, is_qtr, info = get_fin_data(selected_ticker)
                if info:
                    st.json(info)
                else:
                    st.info("FMP 재무 데이터를 불러올 수 없습니다.")
        else:
            st.info("👈 왼쪽 스크리닝 결과 테이블에서 종목을 선택하면 상세 차트와 재무 정보를 확인할 수 있습니다.")

if __name__ == "__main__":
    run_dashboard()
