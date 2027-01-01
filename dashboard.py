# -*- coding: utf-8 -*-
import os
import sqlite3
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components
import requests
import altair as alt
from market_rules import detect_follow_through_day, evaluate_distribution_days

FMP_API_KEY = os.environ.get("FMP_API_KEY", "").strip()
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
        try:
            profiles = pd.read_sql("SELECT symbol, description FROM company_profiles", conn)
            df = pd.merge(df, profiles, on="symbol", how="left")
        except Exception:
            df["description"] = ""

        try:
            snapshot = pd.read_sql("SELECT symbol, company_name FROM security_snapshot", conn)
            df = pd.merge(df, snapshot, on="symbol", how="left")
            df["name"] = df["company_name"].fillna(df["symbol"])
        except Exception:
            df["name"] = df["symbol"]

        if "smr_grade" in df.columns:
            df["smr_grade"] = df["smr_grade"].astype(str)
        if "ad_grade" in df.columns:
            df["ad_grade"] = df["ad_grade"].astype(str)
    except Exception:
        df = pd.DataFrame()
    finally:
        conn.close()
    return df


def get_market_distribution_data():
    if not os.path.exists(DB_NAME):
        return pd.DataFrame()
    conn = sqlite3.connect(DB_NAME)
    try:
        df = pd.read_sql("SELECT * FROM market_index_daily ORDER BY Date DESC", conn)
        if not df.empty:
            # 같은 거래일 중복 행이 있어도 지수별·날짜별 1행만 유지
            df = df.drop_duplicates(subset=["index_code", "Date"], keep="first")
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
    finally:
        conn.close()
    return hist


@st.cache_data(ttl=86400)
def translate_text(text):
    """패키지 충돌 없이 구글 무료 API를 활용해 한글 번역"""
    if not text:
        return ""
    try:
        url = "https://translate.googleapis.com/translate_a/single"
        params = {
            "client": "gtx",
            "sl": "en",
            "tl": "ko",
            "dt": "t",
            "q": text[:4000],
        }
        res = requests.get(url, params=params, timeout=5)
        if res.status_code == 200:
            data = res.json()
            translated_sentences = [item[0] for item in data[0] if item[0]]
            return "".join(translated_sentences)
    except Exception:
        pass
    return text


def format_adv(val):
    try:
        val = float(val)
        if val >= 1e12:
            return f"${val/1e12:.2f}T"
        if val >= 1e9:
            return f"${val/1e9:.2f}B"
        if val >= 1e6:
            return f"${val/1e6:.2f}M"
        return f"${val:,.0f}"
    except Exception:
        return "$0"


def grade_filter_ui(label, session_key, default=None):
    if default is None:
        default = ["A", "B", "C", "D", "E"]
    if session_key not in st.session_state:
        st.session_state[session_key] = list(default)

    st.markdown(f"**{label}**")

    top_row = GRADES[:3]  # A, B, C
    bottom_row = GRADES[3:]  # D, E

    cols1 = st.columns(len(top_row))
    for i, g in enumerate(top_row):
        with cols1[i]:
            sel = g in st.session_state[session_key]
            if st.button(f"{'●' if sel else '○'} {g}", key=f"{session_key}_{g}", use_container_width=True):
                if sel:
                    st.session_state[session_key].remove(g)
                else:
                    st.session_state[session_key].append(g)
                st.rerun()

    cols2 = st.columns(len(bottom_row) + 1)
    for i, g in enumerate(bottom_row):
        with cols2[i]:
            sel = g in st.session_state[session_key]
            if st.button(f"{'●' if sel else '○'} {g}", key=f"{session_key}_{g}", use_container_width=True):
                if sel:
                    st.session_state[session_key].remove(g)
                else:
                    st.session_state[session_key].append(g)
                st.rerun()

    with cols2[-1]:
        all_on = len(st.session_state[session_key]) == len(GRADES)
        if st.button(f"{'●' if all_on else '○'} 전체", key=f"{session_key}_all", use_container_width=True):
            st.session_state[session_key] = [] if all_on else list(GRADES)
            st.rerun()

    return st.session_state[session_key]


def sector_filter_ui(all_sectors):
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


def render_tradingview_chart(ticker):
    tv_symbol = ticker.replace("-", ".")
    widget_html = f"""
    <div class="tradingview-widget-container" style="height:500px;width:100%">
      <div id="tradingview_chart" style="height:100%;width:100%"></div>
      <script type="text/javascript" src="https://s3.tradingview.com/tv.js"></script>
      <script type="text/javascript">
      new TradingView.widget(
      {{
        "width": "100%",
        "height": "500",
        "symbol": "{tv_symbol}",
        "interval": "D",
        "timezone": "Etc/UTC",
        "theme": "dark",
        "style": "1",
        "locale": "kr",
        "toolbar_bg": "#f1f3f6",
        "enable_publishing": false,
        "allow_symbol_change": true,
        "container_id": "tradingview_chart"
      }});
      </script>
    </div>
    """
    components.html(widget_html, height=520)


@st.cache_data(ttl=3600)
def get_fin_data(ticker):
    if not FMP_API_KEY:
        return [], [], [], {}
    try:
        url_is_ann = f"https://financialmodelingprep.com/stable/income-statement?symbol={ticker}&period=annual&limit=6&apikey={FMP_API_KEY}"
        is_ann = requests.get(url_is_ann, timeout=10).json()

        url_bs_ann = f"https://financialmodelingprep.com/stable/balance-sheet-statement?symbol={ticker}&period=annual&limit=5&apikey={FMP_API_KEY}"
        bs_ann = requests.get(url_bs_ann, timeout=10).json()

        url_is_qtr = f"https://financialmodelingprep.com/stable/income-statement?symbol={ticker}&period=quarter&limit=12&apikey={FMP_API_KEY}"
        is_qtr = requests.get(url_is_qtr, timeout=10).json()

        url_prof = f"https://financialmodelingprep.com/stable/profile?symbol={ticker}&apikey={FMP_API_KEY}"
        p_res = requests.get(url_prof, timeout=10).json()
        info = p_res[0] if p_res and isinstance(p_res, list) else {}

        return is_ann, bs_ann, is_qtr, info
    except Exception:
        return [], [], [], {}


def format_financial_table(raw_list, shift_periods=1):
    if not raw_list or not isinstance(raw_list, list):
        return pd.DataFrame()

    df_fin = pd.DataFrame(raw_list)
    for col in ["revenue", "operatingIncome", "netIncome", "eps"]:
        if col not in df_fin.columns:
            df_fin[col] = 0.0
        df_fin[col] = pd.to_numeric(df_fin[col], errors="coerce").fillna(0.0)

    df_fin["매출액($K)"] = df_fin["revenue"] / 1000.0
    df_fin["영업이익($K)"] = df_fin["operatingIncome"] / 1000.0
    df_fin["순이익($K)"] = df_fin["netIncome"] / 1000.0
    df_fin["EPS($)"] = df_fin["eps"]

    prev_rev = df_fin["revenue"].shift(-shift_periods)
    prev_op = df_fin["operatingIncome"].shift(-shift_periods)

    df_fin["매출액성장률(%)"] = ((df_fin["revenue"] - prev_rev) / prev_rev.abs()) * 100
    df_fin["영업이익성장률(%)"] = ((df_fin["operatingIncome"] - prev_op) / prev_op.abs()) * 100

    df_fin = df_fin.rename(columns={"date": "기준일"})
    cols = [
        "기준일",
        "매출액($K)",
        "매출액성장률(%)",
        "영업이익($K)",
        "영업이익성장률(%)",
        "순이익($K)",
        "EPS($)",
    ]
    return df_fin[[c for c in cols if c in df_fin.columns]]


def run_dashboard():
    st.set_page_config(layout="wide", page_title="미국 주도주 수급 종합 터미널 (IBD)")
    st.markdown(
        """
        <style>
        .block-container { padding-top: 2rem; padding-bottom: 2rem; max-width: 100%; }
        header[data-testid="stHeader"] { background: transparent; }
        .overview-panel { background-color: #1e2530; padding: 15px; border-radius: 8px; border: 1px solid #2d3748; color: #e2e8f0; }
        </style>
        """,
        unsafe_allow_html=True,
    )

    init_db()
    df = get_data()
    if df.empty:
        st.warning("데이터베이스가 비어 있습니다. 터미널에서 python update_data.py를 실행해 주세요.")
        return

    all_sectors = sorted(df["industry"].dropna().unique().tolist()) if "industry" in df.columns else []
    df_market = get_market_distribution_data()

    with st.sidebar:
        st.header("📊 시장 수급 상태 (오닐 IBD)")
        if not df_market.empty:
            for idx_code in df_market["index_code"].unique():
                sub_m = df_market[df_market["index_code"] == idx_code].sort_values("Date")
                dist_res = evaluate_distribution_days(sub_m, lookback=25, threshold_pct=5.0)
                ftd_res = detect_follow_through_day(sub_m, lookback=25, min_day=4, min_pct=1.5)
                acc_cnt = dist_res["accumulation_count"]
                dist_cnt = dist_res["effective_count"]
                expired_cnt = dist_res["expired_count"]
                stall_cnt = dist_res["stalling_count"]

                status_text = "✅ 정상"
                if dist_cnt >= 5:
                    status_text = "🚨 위험 (상승추세 꺾임)"
                elif dist_cnt >= 3:
                    status_text = "⚠️ 경계 (주의 필요)"

                st.markdown(f"**[{idx_code}]** 상태: {status_text}")
                expired_note = f"만료 {expired_cnt}건 제외"
                if ftd_res["detected"]:
                    ftd_text = (
                        f"FTD {ftd_res['date']} "
                        f"(+{ftd_res['pct_change']:.2f}%, Day {ftd_res['day_number']})"
                    )
                else:
                    ftd_text = "FTD 없음"
                st.caption(
                    f"최근 25거래일 | 유효 분산일: {dist_cnt}회 ({expired_note}) | "
                    f"매집일: {acc_cnt}회 | 스톨링: {stall_cnt}회 | {ftd_text}"
                )
        else:
            st.info("시장 지수 수급 데이터가 없습니다.")

        st.markdown("---")
        is_mobile = st.toggle("📱 모바일 화면 최적화", value=False)
        st.header("필터링 기준 설정")

        min_p = st.number_input("최소 주가 ($)", value=10.0, format="%.2f")
        min_adv = st.number_input("최소 50일 평균 거래대금 ($)", value=10000000.0, step=1000000.0, format="%.0f")

        rs_m = st.slider("최소 가중 RS 점수", 1, 99, 80)
        ind_rs_m = st.slider("최소 세부 섹터 RS 점수", 1, 99, 80)
        sector_sel = sector_filter_ui(all_sectors)

        smr_sel = grade_filter_ui("SMR 등급", "smr_sel", default=["A", "B", "C", "D", "E"])
        ad_sel = grade_filter_ui("AD 수급 등급", "ad_sel", default=["A", "B", "C", "D", "E"])

        tt_only = st.checkbox("📈 Trend Template 통과만", value=False, key="tt_only")
        vcp_only = st.checkbox("🌀 VCP 수축 후보만", value=False, key="vcp_only")

    mask = (
        (df["price"] >= min_p)
        & (df["rs_score"] >= rs_m)
        & (df["adv_50"] >= min_adv)
        & (df["industry_rs_score"] >= ind_rs_m)
        & (df["smr_grade"].isin(smr_sel))
        & (df["ad_grade"].isin(ad_sel))
        & (df["industry"].isin(sector_sel))
    )
    if tt_only and "tt_pass" in df.columns:
        mask = mask & (pd.to_numeric(df["tt_pass"], errors="coerce").fillna(0) == 1)
    if vcp_only and "vcp_ready" in df.columns:
        mask = mask & (pd.to_numeric(df["vcp_ready"], errors="coerce").fillna(0) == 1)

    f_df = df[mask].sort_values("rs_score", ascending=False).copy()
    display_df = f_df.copy()
    display_df["adv_50"] = display_df["adv_50"].apply(format_adv)
    display_base_cols = [
        "symbol",
        "name",
        "price",
        "rs_score",
        "industry_rs_score",
        "smr_grade",
        "ad_grade",
        "adv_50",
        "industry",
    ]
    extra_cols = [
        c
        for c in ["tt_score", "tt_pass", "vcp_ready", "atr_ratio", "vol_dry_ratio"]
        if c in display_df.columns
    ]
    display_df = display_df[display_base_cols + extra_cols].rename(
        columns={
            "symbol": "종목코드",
            "name": "종목명",
            "price": "현재가($)",
            "adv_50": "50일평균대금",
            "rs_score": "가중RS",
            "industry_rs_score": "섹터RS",
            "smr_grade": "SMR",
            "ad_grade": "AD등급",
            "industry": "섹터",
            "tt_score": "TT점수(0~7)",
            "tt_pass": "TT통과",
            "vcp_ready": "VCP",
            "atr_ratio": "ATR수축비",
            "vol_dry_ratio": "거래량마름비",
        }
    )

    if is_mobile:
        st.subheader(f"미국 주도주 스크리닝 결과 ({len(display_df)})")
        sel_row = st.dataframe(
            display_df,
            hide_index=True,
            on_select="rerun",
            selection_mode="single-row",
            height=300,
            use_container_width=True,
        )
        detail_container = st.container()
    else:
        col_l, col_r = st.columns([4, 5])
        with col_l:
            st.subheader(f"미국 주도주 스크리닝 결과 ({len(display_df)})")
            sel_row = st.dataframe(
                display_df,
                hide_index=True,
                on_select="rerun",
                selection_mode="single-row",
                height=750,
                use_container_width=True,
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
            st.markdown(f"### 📌 {selected_ticker} ({t_info.get('name', '')}) 상세 분석")

            t_chart, t_hist, t_fin, t_canslim, t_biz = st.tabs(
                [
                    "📊 트레이딩뷰 차트",
                    "📈 RS & 산업군RS 이력",
                    "📋 재무 정보",
                    "☑️ 캔슬림 체크리스트",
                    "🏢 기업 개요",
                ]
            )

            with t_chart:
                render_tradingview_chart(selected_ticker)

            with t_hist:
                st.subheader("상대강도(RS) 및 산업군 RS 이력 추이")
                hist_df = get_rs_history(selected_ticker)
                if not hist_df.empty:
                    hist_melted = hist_df.melt(
                        id_vars=["date"],
                        value_vars=["rs_score", "industry_rs_score"],
                        var_name="구분",
                        value_name="점수",
                    )
                    hist_melted["구분"] = hist_melted["구분"].replace(
                        {"rs_score": "종목 RS", "industry_rs_score": "산업군 RS"}
                    )
                    chart = (
                        alt.Chart(hist_melted)
                        .mark_line(point=True)
                        .encode(
                            x=alt.X("date:T", title="날짜"),
                            y=alt.Y("점수:Q", title="RS 점수", scale=alt.Scale(domain=[0, 100])),
                            color=alt.Color("구분:N", title="지표"),
                            tooltip=["date", "구분", "점수"],
                        )
                        .properties(height=350)
                    )
                    st.altair_chart(chart, use_container_width=True)
                else:
                    st.info("저장된 RS 이력 데이터가 없습니다.")

            with t_fin:
                is_ann, _, is_qtr, _ = get_fin_data(selected_ticker)
                fmt_dict = {
                    "매출액($K)": "{:,.0f}",
                    "매출액성장률(%)": "{:+.1f}%",
                    "영업이익($K)": "{:,.0f}",
                    "영업이익성장률(%)": "{:+.1f}%",
                    "순이익($K)": "{:,.0f}",
                    "EPS($)": "${:.2f}",
                }

                st.markdown("#### 최근 연간 실적 (단위: 천미불 $1K)")
                df_ann_clean = format_financial_table(is_ann, shift_periods=1)
                if not df_ann_clean.empty:
                    st.dataframe(
                        df_ann_clean.head(5).style.format(fmt_dict, na_rep="-"),
                        use_container_width=True,
                        hide_index=True,
                    )
                else:
                    st.info("연간 재무 데이터를 불러올 수 없습니다.")

                st.markdown("#### 최근 분기 실적 (단위: 천미불 $1K)")
                df_qtr_clean = format_financial_table(is_qtr, shift_periods=4)
                if not df_qtr_clean.empty:
                    st.dataframe(
                        df_qtr_clean.head(8).style.format(fmt_dict, na_rep="-"),
                        use_container_width=True,
                        hide_index=True,
                    )
                else:
                    st.info("분기 재무 데이터를 불러올 수 없습니다.")

            with t_canslim:
                st.markdown("### 🏆 CANSLIM 핵심 체크리스트")
                rs_val = t_info["rs_score"]
                ind_rs_val = t_info["industry_rs_score"]
                ad_val = t_info["ad_grade"]
                smr_val = t_info["smr_grade"]

                c_check = "✅ 통과" if smr_val in ["A", "B"] else "⚠️ 보통/미흡"
                n_check = "✅ 통과" if rs_val >= 80 else "⚠️ 보통"
                s_check = "✅ 통과" if ad_val in ["A", "B"] else "⚠️ 보통/미흡"
                l_check = f"✅ 주도주 (종목 RS {rs_val} / 섹터 RS {ind_rs_val})" if rs_val >= 80 else "⚠️ 추세 관망"
                i_check = "✅ 양호 (기관 수급 유입)" if ad_val in ["A", "B"] else "⚠️ 확인 필요"

                st.markdown(
                    f"""
- **C (Current Earnings - 분기 실적 및 SMR):** {c_check} (현재 SMR 등급: **{smr_val}**)
- **A (Annual Earnings - 연간 성장):** 재무 정보 탭의 연간 YoY 성장률 추이 참고
- **N (New New New - 신고가 및 모멘텀):** {n_check} (현재 가중 RS: **{rs_val}**)
- **S (Supply & Demand - 수급 및 거래대금):** {s_check} (AD 수급 등급: **{ad_val}**)
- **L (Leader vs Laggard - 주도주 여부):** {l_check}
- **I (Institutional Sponsorship - 기관 매집):** {i_check}
- **M (Market Direction - 시장 방향성):** 사이드바의 오닐 IBD 시장 수급 판정 참고
                """
                )

            with t_biz:
                _, _, _, info = get_fin_data(selected_ticker)
                if info and isinstance(info, dict):
                    desc_en = info.get("description", "")
                    mkt_cap = info.get("mktCap", 0) or 0
                    st.markdown(
                        f"**회사명:** {info.get('companyName', selected_ticker)} | **섹터:** {info.get('sector', '')} | **시가총액:** ${mkt_cap:,.0f}"
                    )
                    if desc_en:
                        st.markdown(
                            f'<div class="overview-panel" style="margin-bottom: 15px;"><strong>[영문 원문 개요]</strong><br><br>{desc_en}</div>',
                            unsafe_allow_html=True,
                        )
                        with st.spinner("AI가 회사 개요를 번역 중입니다..."):
                            desc_ko = translate_text(desc_en)
                        if desc_ko:
                            st.markdown(
                                f'<div class="overview-panel"><strong>[🇰🇷 한글 번역 개요]</strong><br><br>{desc_ko}</div>',
                                unsafe_allow_html=True,
                            )
                    else:
                        st.info("해당 기업의 개요 정보가 제공되지 않습니다.")
                else:
                    st.info("FMP API에서 상세 프로필 정보를 불러올 수 없습니다.")
        else:
            st.info("👈 왼쪽 스크리닝 결과 테이블에서 종목을 선택하면 상세 분석을 확인할 수 있습니다.")


if __name__ == "__main__":
    run_dashboard()
