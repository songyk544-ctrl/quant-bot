import pandas as pd
import numpy as np
import requests
import time
from datetime import datetime, timedelta, timezone 
from bs4 import BeautifulSoup, FeatureNotFound
import os
from google import genai
from google.genai import types
import yfinance as yf
import re
from email.utils import parsedate_to_datetime
from pathlib import Path
import tomllib
import argparse
import io
from db_utils import (
    csv_exists, migrate_csv_to_sqlite_once, read_csv_preserving_stock_codes,
    read_table, resolve_csv_path, write_table,
)
from news_utils import (
    normalize_text as _normalize_text,
    extract_source as _extract_source,
    event_tags as _event_tags,
    title_signature as _title_signature,
    is_similar_title as _is_similar_title,
    score_news_candidate as _score_news_candidate_base,
)
from services.kis_client import (
    URL_BASE,
    collect_kis_history_backfill as _collect_kis_history_backfill,
    get_kis_access_token,
    history_row_from_kis_daily,
    resolve_kis_credentials,
    safe_api_float,
)
from services.backtest_generation_service import build_backtest_candidate_scores
from services.regular_prices import (
    CONFIRMED, MIN_SIGNAL_SESSIONS, REGULAR_HISTORY, bind_regular_days,
    load_scraper_reference, price_columns,
)
from services.scoring_service import (
    blend_quant_qual_score,
    calculate_market_leadership_score,
    calculate_size_aware_flow_score,
    calculate_dynamic_score,
    calculate_qualitative_score,
    calculate_rsi,
    calculate_trend_quality,
    evaluate_v5_entry_setup,
    score_disclosures_and_reports,
    score_v5_disclosures,
)
from services.telegram_service import build_telegram_action_message, send_telegram_message
from services.source_health_service import record_source_health
from services.stock_universe_service import (
    TARGET_STOCK_COLUMNS,
    fetch_kis_master_universe,
)

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")

def resolve_gemini_api_key():
    """
    실행 환경별 키 로딩 통합:
    1) OS 환경변수 GEMINI_API_KEY
    2) 프로젝트 .streamlit/secrets.toml
    3) 프로젝트 secrets.toml
    """
    env_key = os.environ.get("GEMINI_API_KEY")
    if env_key:
        return env_key

    candidate_files = [
        Path(".streamlit/secrets.toml"),
        Path("secrets.toml"),
    ]
    for p in candidate_files:
        try:
            if p.exists():
                with p.open("rb") as f:
                    parsed = tomllib.load(f)
                key = parsed.get("GEMINI_API_KEY")
                if key:
                    return str(key)
        except Exception:
            continue
    return None

def safe_read_csv_with_conflict_guard(path, **kwargs):
    """
    git merge conflict 마커가 섞인 CSV를 최대한 복구해 읽습니다.
    복구 불가 시 빈 DataFrame 반환.
    """
    try:
        return read_csv_preserving_stock_codes(path, **kwargs)
    except Exception:
        pass
    try:
        with open(path, "r", encoding="utf-8-sig", errors="ignore") as f:
            lines = f.readlines()
        cleaned = []
        for line in lines:
            s = line.lstrip()
            if s.startswith("<<<<<<<") or s.startswith("=======") or s.startswith(">>>>>>>"):
                continue
            cleaned.append(line)
        if not cleaned:
            return pd.DataFrame()
        return read_csv_preserving_stock_codes(io.StringIO("".join(cleaned)), **kwargs)
    except Exception:
        return pd.DataFrame()


def _table_name_for(csv_path):
    return Path(csv_path).stem


def read_table_prefer_db(csv_path, **kwargs):
    return read_table(
        _table_name_for(csv_path),
        csv_fallback=csv_path,
        read_csv_kwargs=kwargs,
    )


def write_table_dual(df, csv_path, **kwargs):
    write_table(
        _table_name_for(csv_path),
        df,
        csv_path=csv_path,
        csv_kwargs=kwargs,
    )


SWING_HORIZONS = (5, 10)
PRIMARY_SWING_HORIZON = 10
DEFAULT_INITIAL_CASH = 5_000_000.0
DEFAULT_MAX_POSITIONS = 3
NORMAL_LOOKBACK_DAYS = 20
FULL_PARSE_LOOKBACK_DAYS = 120
SUPER_PARSE_DEFAULT_MONTHS = 6
SUPER_PARSE_MAX_YEARS = 2
SIGNAL_MAX_HOLD_DAYS = 20
SOFT_TARGET_RETURN = 8.0
HARD_TARGET_RETURN = 15.0
STOP_LOSS_RETURN = -4.0


def _normalize_history_frame(df):
    if df is None or df.empty:
        return pd.DataFrame()
    out = df.copy()
    if "종목명" not in out.columns or "일자" not in out.columns:
        return pd.DataFrame()
    out["종목명"] = out["종목명"].astype(str).str.strip()
    raw_dates = out["일자"].astype(str).str.replace("-", "", regex=False).str.replace(".0", "", regex=False).str.strip()
    out["일자_dt"] = pd.to_datetime(raw_dates, format="%Y%m%d", errors="coerce")
    if out["일자_dt"].notna().sum() == 0:
        out["일자_dt"] = pd.to_datetime(out["일자"], errors="coerce")
    out = out.dropna(subset=["일자_dt"])
    out = out[out["종목명"] != ""]
    out["일자"] = out["일자_dt"].dt.strftime("%Y%m%d")
    for col in ["종가", "외인", "연기금", "투신", "사모", "거래량", "거래대금(억)"]:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").fillna(0.0)
    return out


def merge_history_snapshot(new_history, history_file="history.csv"):
    """
    KIS 일봉 응답은 최근 구간만 내려오므로 history.csv를 덮어쓰면 백테스트 시작점이 계속 흔들립니다.
    기존 누적분과 새 수집분을 종목명+일자 기준으로 병합해 과거 구간을 보존합니다.
    """
    new_norm = _normalize_history_frame(new_history)
    if new_norm.empty:
        if new_history is not None and not new_history.empty:
            raise RuntimeError("history_new_snapshot_invalid")
        return pd.DataFrame()

    frames = []
    if csv_exists(history_file):
        try:
            previous = read_table_prefer_db(history_file)
            old_norm = _normalize_history_frame(previous)
        except Exception:
            raise RuntimeError("history_existing_snapshot_unreadable") from None
        # A read failure can be returned as an empty frame by the CSV adapter.
        # Never turn a failed or partial restore into a replacement snapshot.
        if old_norm.empty or len(old_norm) != len(previous):
            raise RuntimeError("history_existing_snapshot_invalid")
        frames.append(old_norm)
    frames.append(new_norm)

    if history_file == REGULAR_HISTORY and len(frames) == 2:
        # Existing confirmed rows retain their audit timestamp and evidence.
        # A differing price needs a separate correction review.
        keys = ["종목명", "일자"]
        fields = ["price_open", "price_high", "price_low", "price_close",
                  "price_volume", "price_trade_value"]
        previous = frames[0].set_index(keys)
        incoming = new_norm.set_index(keys)
        overlap = previous.index.intersection(incoming.index)
        if not previous.index.is_unique or not incoming.index.is_unique:
            raise RuntimeError("regular_history_duplicate_bar")
        if not previous.loc[overlap, fields].eq(incoming.loc[overlap, fields]).to_numpy().all():
            raise RuntimeError("regular_history_revision_requires_review")
        frames[1] = incoming.loc[~incoming.index.isin(overlap)].reset_index()
    merged = pd.concat(frames, ignore_index=True, sort=False)
    merged = merged.dropna(subset=["종목명", "일자_dt"])
    merged = merged.sort_values(["종목명", "일자_dt"])
    merged = merged.drop_duplicates(subset=["종목명", "일자"], keep="last")

    preferred_cols = ["종목명", "일자", "종가", "외인", "연기금", "투신", "사모", "거래량", "거래대금(억)"]
    other_cols = [c for c in merged.columns if c not in preferred_cols + ["일자_dt"]]
    merged = merged[preferred_cols + other_cols]
    return merged.sort_values(["일자", "종목명"], ascending=[False, True]).reset_index(drop=True)


def _risk_state_from_mdd(mdd):
    return "High" if mdd <= -8 else ("Medium" if mdd <= -4 else "Low")


def _load_history_prices():
    hist = _load_history_for_replay()
    if hist.empty:
        return pd.DataFrame(columns=["종목명", "일자_dt", "종가"])
    if hist.empty or not {"종목명", "일자", "종가"}.issubset(hist.columns):
        return pd.DataFrame(columns=["종목명", "일자_dt", "종가"])
    out = hist[["종목명", "일자", "종가"]].copy()
    raw_dates = out["일자"].astype(str).str.replace("-", "", regex=False).str.strip()
    out["일자_dt"] = pd.to_datetime(raw_dates, format="%Y%m%d", errors="coerce")
    if out["일자_dt"].notna().sum() == 0:
        out["일자_dt"] = pd.to_datetime(out["일자"], errors="coerce")
    out["종가"] = pd.to_numeric(out["종가"], errors="coerce")
    out["종목명"] = out["종목명"].astype(str).str.strip()
    out = out.dropna(subset=["일자_dt", "종가"])
    out = out[out["종목명"] != ""]
    return out.sort_values(["종목명", "일자_dt"]).drop_duplicates(["종목명", "일자_dt"], keep="last")


def _load_history_for_replay():
    if not csv_exists(REGULAR_HISTORY):
        return pd.DataFrame()
    hist = read_table_prefer_db(REGULAR_HISTORY)
    if "price_finality" not in hist or not hist["price_finality"].eq(CONFIRMED).all():
        return pd.DataFrame()
    required = {"종목명", "일자", "종가", "외인", "연기금", "투신", "사모"}
    if hist.empty or not required.issubset(hist.columns):
        return pd.DataFrame()
    hist = hist.copy()
    raw_dates = hist["일자"].astype(str).str.replace("-", "", regex=False).str.strip()
    hist["일자_dt"] = pd.to_datetime(raw_dates, format="%Y%m%d", errors="coerce")
    if hist["일자_dt"].notna().sum() == 0:
        hist["일자_dt"] = pd.to_datetime(hist["일자"], errors="coerce")
    for col in ["종가", "외인", "연기금", "투신", "사모", "거래량", "거래대금(억)"]:
        if col not in hist.columns:
            hist[col] = 0.0
        hist[col] = pd.to_numeric(hist[col], errors="coerce").fillna(0.0)
    hist["종목명"] = hist["종목명"].astype(str).str.strip()
    hist = hist.dropna(subset=["일자_dt", "종목명", "종가"])
    hist = hist[(hist["종목명"] != "") & (hist["종가"] > 0)]
    return hist.sort_values(["종목명", "일자_dt"]).drop_duplicates(["종목명", "일자_dt"], keep="last")


def build_replay_score_trend(top_n=3, min_lookback=10):
    """
    과거 각 날짜에 현재 가격/수급/추세 로직을 다시 적용합니다.
    뉴스/정성점수는 미래 정보 혼입 위험이 있어 제외하고, history.csv에 누적된 숫자 데이터만 사용합니다.
    이미 저장된 과거 replay 날짜는 고정하고, 새로 생긴 날짜만 추가합니다.
    과거를 매일 다시 계산하면 오늘의 data.csv 메타/테마 변화가 과거 매수후보까지 바꿔 백테스트가 흔들립니다.
    """
    hist = _load_history_for_replay()
    if hist.empty or not csv_exists("data.csv"):
        return pd.DataFrame()

    replay_cols = [
        "종목명", "종목코드", "AI수급점수", "매수후보", "진입유형", "스윙우선순위",
        "기관동행점수", "수급품질점수", "주도주점수", "수급흡수율", "수급지속일수", "종목체급", "전략슬리브",
        "거래대금활력", "20일평균거래대금(억)", "진입코멘트", "매도점검", "테마",
        "체급별수급점수", "핵심수급주체", "핵심수급상태", "체급별수급사유",
        "외인5일강도(%)", "외인10일강도(%)", "투신5일강도(%)", "사모5일강도(%)", "외인5일매수일수", "연기금5일매수일수",
        "시장대비5일(%p)", "시장대비20일(%p)", "V5주도성점수", "V5주도성사유",
        "V5진입상태", "V5진입확인", "V5진입품질", "V5진입사유",
        "V5공시점수", "V5공시보정", "V5공시위험", "V5공시차단", "V5공시사유",
        "V5종합점수", "V5추천상태", "V5추천사유",
        "정배열", "추세품질점수", "MA5", "MA10", "MA20", "순위", "날짜"
    ]
    existing = pd.DataFrame(columns=replay_cols)
    force_rebuild = os.environ.get("FORCE_REPLAY_REBUILD", "").strip().lower() in {"1", "true", "yes"}
    if csv_exists("replay_score_trend.csv"):
        try:
            existing = read_table_prefer_db("replay_score_trend.csv", on_bad_lines="skip")
            if (not existing.empty and ("price_finality" not in existing
                    or not existing["price_finality"].eq(CONFIRMED).all())):
                return pd.DataFrame()
            if existing.empty or "날짜" not in existing.columns:
                existing = pd.DataFrame(columns=replay_cols)
        except Exception as e:
            print(f"[WARN] 기존 replay_score_trend.csv 로드 실패, 새로 생성합니다: {e}")
            existing = pd.DataFrame(columns=replay_cols)

    if force_rebuild:
        existing = pd.DataFrame(columns=replay_cols)
    meta = read_table_prefer_db("data.csv")
    if meta.empty or "종목명" not in meta.columns:
        return existing
    meta = meta.drop_duplicates("종목명", keep="last").set_index("종목명")
    dates = sorted(hist["일자_dt"].dt.normalize().unique())
    if not existing.empty:
        existing_dates = set(pd.to_datetime(existing["날짜"], errors="coerce").dropna().dt.strftime("%Y-%m-%d"))
        dates = [d for d in dates if pd.to_datetime(d).strftime("%Y-%m-%d") not in existing_dates]
    rows = []

    for cur_date in dates:
        day_rows = []
        for name, grp in hist.groupby("종목명"):
            g = grp[grp["일자_dt"].dt.normalize() <= cur_date].sort_values("일자_dt")
            if len(g) < int(min_lookback):
                continue
            recent = g.tail(20)
            recent_desc = recent.sort_values("일자_dt", ascending=False)
            closes_desc = recent_desc["종가"].tolist()
            trend_quality = calculate_trend_quality(closes_desc)
            current_price = float(recent_desc.iloc[0]["종가"])
            ma20 = float(trend_quality.get("ma20", current_price) or current_price)
            gap_20 = (current_price / ma20 * 100.0) if ma20 else 100.0
            rsi_val = calculate_rsi(list(recent["종가"].tail(15)))

            meta_row = meta.loc[name] if name in meta.index else pd.Series(dtype=object)
            marcap = pd.to_numeric(meta_row.get("시가총액", 0.0), errors="coerce")
            marcap = 0.0 if pd.isna(marcap) else float(marcap)
            marcap_won = marcap * 100_000_000
            sums = {
                col: float(pd.to_numeric(recent[col], errors="coerce").fillna(0.0).sum())
                for col in ["외인", "연기금", "투신", "사모"]
            }
            f_str, p_str, t_str, pef_str = [
                (sums[col] * 1_000_000 / marcap_won * 100.0) if marcap_won else 0.0
                for col in ["외인", "연기금", "투신", "사모"]
            ]

            latest5 = recent.tail(5)
            trade_value_5d = float(pd.to_numeric(latest5["거래대금(억)"], errors="coerce").fillna(0.0).sum())
            trade_value_20d = float(pd.to_numeric(recent["거래대금(억)"], errors="coerce").fillna(0.0).sum())
            avg_value_5d = trade_value_5d / min(5, len(latest5)) if len(latest5) else 0.0
            avg_value_20d = trade_value_20d / min(20, len(recent)) if len(recent) else 0.0
            if avg_value_20d <= 0:
                avg_value_20d = pd.to_numeric(meta_row.get("20일평균거래대금(억)", 0.0), errors="coerce")
                avg_value_20d = 0.0 if pd.isna(avg_value_20d) else float(avg_value_20d)
            if avg_value_5d <= 0:
                avg_value_5d = avg_value_20d
            turnover_rate = (trade_value_5d / marcap * 100.0) if marcap > 0 and trade_value_5d > 0 else 0.0
            volumes = pd.to_numeric(recent_desc["거래량"], errors="coerce").fillna(0.0).tolist()
            if len(volumes) > 1 and sum(volumes[1:6]) > 0:
                vol_surge = volumes[0] / (sum(volumes[1:6]) / len(volumes[1:6])) * 100.0
            else:
                vol_surge = 100.0

            def _streak(col):
                cnt = 0
                for val in pd.to_numeric(recent_desc[col], errors="coerce").fillna(0.0).tolist():
                    if val > 0:
                        cnt += 1
                    else:
                        break
                return cnt

            is_ma20_rising = bool(trend_quality["score"] >= 55 and trend_quality["ma5"] >= trend_quality["ma20"])
            quant_score = calculate_dynamic_score(
                f_str, p_str, t_str, pef_str, vol_surge, rsi_val, gap_20,
                _streak("외인"), _streak("연기금"), turnover_rate, is_ma20_rising,
                pd.to_numeric(meta_row.get("PER", 0.0), errors="coerce") if not meta_row.empty else 0.0,
                pd.to_numeric(meta_row.get("ROE", 0.0), errors="coerce") if not meta_row.empty else 0.0,
                current_vix=20.0,
                dip_buying_ratio=0.0,
            )
            day_rows.append({
                "종목명": name,
                "종목코드": str(meta_row.get("종목코드", "") or "").zfill(6) if not meta_row.empty else "",
                "소속": meta_row.get("소속", "") if not meta_row.empty else "",
                "섹터": meta_row.get("섹터", "분류안됨") if not meta_row.empty else "분류안됨",
                "테마": meta_row.get("테마", "") if not meta_row.empty else "",
                "AI수급점수": float(quant_score),
                "현재가": current_price,
                "등락률": 0.0,
                "외인강도(%)": f_str,
                "연기금강도(%)": p_str,
                "투신강도(%)": t_str,
                "사모강도(%)": pef_str,
                "외인연속": _streak("외인"),
                "연기금연속": _streak("연기금"),
                "이격도(%)": round(gap_20, 1),
                "손바뀜(%)": round(turnover_rate, 1),
                "RSI": round(rsi_val, 1),
                "거래급증(%)": round(vol_surge, 1),
                "5일평균거래대금(억)": round(avg_value_5d, 1),
                "20일평균거래대금(억)": round(avg_value_20d, 1),
                "추세상승": is_ma20_rising,
                "정배열": bool(trend_quality["aligned"]),
                "추세품질점수": trend_quality["score"],
                "MA5": trend_quality["ma5"],
                "MA10": trend_quality["ma10"],
                "MA20": trend_quality["ma20"],
                "시가총액": marcap,
                "PER": meta_row.get("PER", 0.0) if not meta_row.empty else 0.0,
                "ROE": meta_row.get("ROE", 0.0) if not meta_row.empty else 0.0,
                "뉴스부정키워드수": 0,
            })

        if not day_rows:
            continue
        day_df = pd.DataFrame(day_rows)
        max_buy_candidates = resolve_max_buy_candidates(20.0)
        day_df = apply_swing_strategy_overlay(
            day_df,
            current_vix=20.0,
            max_buy_candidates=max_buy_candidates,
            as_of_date=cur_date,
        )
        day_df = day_df.sort_values(["스윙우선순위", "AI수급점수"], ascending=[False, False]).reset_index(drop=True)
        day_df["순위"] = range(1, len(day_df) + 1)
        day_df["날짜"] = pd.to_datetime(cur_date).strftime("%Y-%m-%d")
        rows.append(day_df.head(max(20, int(top_n) * 8)))

    replay_new = pd.concat(rows, ignore_index=True) if rows else pd.DataFrame(columns=replay_cols)
    frames = []
    if not existing.empty:
        frames.append(existing)
    if not replay_new.empty:
        frames.append(replay_new)
    replay = pd.concat(frames, ignore_index=True, sort=False) if frames else pd.DataFrame(columns=replay_cols)
    if replay.empty:
        return replay
    for col in replay_cols:
        if col not in replay.columns:
            replay[col] = None
    replay = replay[replay_cols]
    replay["날짜_dt"] = pd.to_datetime(replay["날짜"], errors="coerce")
    replay["순위"] = pd.to_numeric(replay["순위"], errors="coerce").fillna(9999)
    replay = replay.dropna(subset=["날짜_dt", "종목명"])
    replay = replay.sort_values(["날짜_dt", "순위", "종목명"])
    replay = replay.drop_duplicates(["날짜", "종목명"], keep="first")
    replay = replay.drop(columns=["날짜_dt"])
    replay["price_finality"] = CONFIRMED
    write_table_dual(replay, "replay_score_trend.csv", index=False, encoding="utf-8-sig")
    return replay


def build_swing_backtest_files(top_n=3, horizons=SWING_HORIZONS, primary_horizon=PRIMARY_SWING_HORIZON):
    """
    종가 진입 후 D+5/D+10 종가 청산 기준의 신호 성과 파일을 생성합니다.
    GitHub Actions의 일일 실행에서도 기존 history/score_trend만으로 재현되도록 설계합니다.
    """
    actual_score = load_score_trend_safe() if csv_exists("score_trend.csv") else pd.DataFrame()
    if not actual_score.empty and ("price_finality" not in actual_score
            or not actual_score["price_finality"].eq(CONFIRMED).all()):
        print("[backtest] archived score history kept pending regular-session review")
        return pd.DataFrame(), pd.DataFrame()
    if not actual_score.empty:
        observed_day = pd.to_datetime(actual_score.get("price_observed_at"), utc=True, errors="coerce")
        # This legacy simulator enters at the signal date's close. A finalized
        # historical export available on a later day cannot justify that fill.
        if (observed_day is None or observed_day.isna().any()
                or (observed_day.dt.tz_convert("Asia/Seoul").dt.strftime("%Y-%m-%d")
                    > actual_score["날짜"].astype(str)).any()):
            print("[backtest] legacy entry predates reviewed price availability")
            return pd.DataFrame(), pd.DataFrame()
    prices = _load_history_prices()
    if prices.empty:
        return pd.DataFrame(), pd.DataFrame()
    if prices.groupby("종목명")["일자_dt"].nunique().min() != prices["일자_dt"].nunique():
        print("[backtest] confirmed price window incomplete")
        return pd.DataFrame(), pd.DataFrame()
    replay_score = build_replay_score_trend(top_n=top_n)
    score, backtest_start_date = build_backtest_candidate_scores(actual_score, replay_score, top_n=top_n)
    if score.empty or prices.empty:
        return pd.DataFrame(), pd.DataFrame()

    price_by_stock = {
        name: grp.sort_values("일자_dt").reset_index(drop=True)
        for name, grp in prices.groupby("종목명")
    }
    replay_hist = _load_history_for_replay()
    replay_hist_by_stock = {
        name: grp.sort_values("일자_dt").reset_index(drop=True)
        for name, grp in replay_hist.groupby("종목명")
    } if not replay_hist.empty else {}

    def _hold_extension_state(name, cur_date, fallback_prices):
        hist_grp = replay_hist_by_stock.get(name)
        if hist_grp is not None and not hist_grp.empty:
            recent = hist_grp[hist_grp["일자_dt"].dt.normalize() <= cur_date].tail(20)
            if recent.empty:
                recent = hist_grp.tail(20)
            closes = pd.to_numeric(recent["종가"], errors="coerce").dropna().tolist()
            smart5 = (
                pd.to_numeric(recent.tail(5)["연기금"], errors="coerce").fillna(0.0)
                + pd.to_numeric(recent.tail(5)["투신"], errors="coerce").fillna(0.0)
                + pd.to_numeric(recent.tail(5)["사모"], errors="coerce").fillna(0.0)
                + pd.to_numeric(recent.tail(5)["외인"], errors="coerce").fillna(0.0) * 0.5
            ).sum()
        else:
            recent_prices = fallback_prices[fallback_prices["일자_dt"].dt.normalize() <= cur_date].tail(20)
            closes = pd.to_numeric(recent_prices["종가"], errors="coerce").dropna().tolist()
            smart5 = 0.0
        if not closes:
            return {"trend_intact": False, "support_intact": False, "supply_intact": False}
        current = float(closes[-1])
        ma5 = sum(closes[-5:]) / min(5, len(closes))
        ma10 = sum(closes[-10:]) / min(10, len(closes))
        ma20 = sum(closes[-20:]) / min(20, len(closes))
        trend_intact = current >= ma10 and ma5 >= ma10 and ma10 >= ma20
        support_intact = current >= ma20 * 0.985
        supply_intact = smart5 >= 0
        return {
            "trend_intact": bool(trend_intact),
            "support_intact": bool(support_intact),
            "supply_intact": bool(supply_intact),
        }

    rows = []
    for _, sig in score.sort_values(["날짜_dt", "순위"]).iterrows():
        name = str(sig["종목명"]).strip()
        price_df = price_by_stock.get(name)
        if price_df is None or price_df.empty:
            continue
        entry_date = pd.to_datetime(sig["날짜_dt"]).normalize()
        exact_entry = price_df[price_df["일자_dt"].dt.normalize() == entry_date]
        if exact_entry.empty:
            continue
        entry_idx = int(exact_entry.index[-1])
        entry_price = float(exact_entry.iloc[-1]["종가"])
        if entry_price <= 0:
            continue

        entry_type_val = sig.get("진입유형", "랭킹Top3")
        entry_type_val = "랭킹Top3" if pd.isna(entry_type_val) or not str(entry_type_val).strip() else str(entry_type_val)
        swing_priority_val = pd.to_numeric(sig.get("스윙우선순위", 0.0), errors="coerce")
        swing_priority_val = 0.0 if pd.isna(swing_priority_val) else float(swing_priority_val)
        comment_val = sig.get("진입코멘트", "")
        comment_val = "" if pd.isna(comment_val) else str(comment_val)

        future_sig = score[
            (score["종목명"].astype(str) == name)
            & (score["날짜_dt"] > entry_date)
            & (score["날짜_dt"] <= entry_date + pd.Timedelta(days=25))
        ].sort_values("날짜_dt")

        def _resolve_exit(max_horizon):
            fallback_idx = min(entry_idx + int(max_horizon), len(price_df) - 1)
            fallback_status = "closed" if entry_idx + int(max_horizon) < len(price_df) else "open"
            fallback_reason = f"D+{int(max_horizon)}"
            for step in range(1, int(max_horizon) + 1):
                cur_idx = entry_idx + step
                if cur_idx >= len(price_df):
                    break
                cur_row = price_df.iloc[cur_idx]
                cur_date = pd.to_datetime(cur_row["일자_dt"]).normalize()
                cur_price = float(cur_row["종가"])
                cur_ret = ((cur_price - entry_price) / entry_price) * 100.0 if entry_price > 0 else 0.0
                sig_rows = future_sig[future_sig["날짜_dt"].dt.normalize() <= cur_date]
                latest_sig = sig_rows.iloc[-1] if not sig_rows.empty else None
                sell_text = str(latest_sig.get("매도점검", "")) if latest_sig is not None else ""
                candidate_state = str(latest_sig.get("매수후보", "")) if latest_sig is not None else ""
                latest_swing = pd.to_numeric(latest_sig.get("스윙우선순위", swing_priority_val), errors="coerce") if latest_sig is not None else swing_priority_val
                latest_swing = swing_priority_val if pd.isna(latest_swing) else float(latest_swing)
                hold_state = _hold_extension_state(name, cur_date, price_df)
                trend_intact = hold_state["trend_intact"]
                support_intact = hold_state["support_intact"]
                supply_intact = hold_state["supply_intact"]
                if step >= 3 and cur_ret <= STOP_LOSS_RETURN:
                    return cur_idx, "closed", "손절"
                if step >= 5 and cur_ret >= HARD_TARGET_RETURN:
                    return cur_idx, "closed", "목표수익+"
                if step >= 5 and cur_ret >= SOFT_TARGET_RETURN and not (trend_intact and support_intact and supply_intact):
                    return cur_idx, "closed", "목표수익"
                if step >= 5 and not support_intact:
                    return cur_idx, "closed", "지지이탈"
                if step >= 5 and not supply_intact and latest_swing <= swing_priority_val:
                    return cur_idx, "closed", "수급훼손"
                if step >= 5 and ("축소" in sell_text or "주의" in sell_text or "청산" in sell_text or "이탈" in sell_text):
                    return cur_idx, "closed", "매도점검"
                if step >= 5 and candidate_state == "제외":
                    return cur_idx, "closed", "후보제외"
                if step >= 5 and latest_swing <= max(35.0, swing_priority_val - 10.0):
                    return cur_idx, "closed", "스윙약화"
            return fallback_idx, fallback_status, fallback_reason

        signal_exit_idx, signal_status, signal_reason = _resolve_exit(SIGNAL_MAX_HOLD_DAYS)

        for horizon in horizons:
            exit_idx = entry_idx + int(horizon)
            status = "closed" if exit_idx < len(price_df) else "open"
            exit_row = price_df.iloc[exit_idx] if status == "closed" else price_df.iloc[-1]
            exit_price = float(exit_row["종가"])
            ret = ((exit_price - entry_price) / entry_price) * 100.0 if entry_price > 0 else 0.0
            rows.append({
                "거래ID": f"{entry_date.strftime('%Y%m%d')}_{name}_D{int(horizon)}",
                "진입일": entry_date.strftime("%Y-%m-%d"),
                "종목명": name,
                "종목코드": str(sig.get("종목코드", "") or "").zfill(6),
                "진입순위": int(sig["순위"]),
                "AI수급점수": round(float(sig.get("AI수급점수", 0.0) or 0.0), 2),
                "진입유형": entry_type_val,
                "스윙우선순위": round(swing_priority_val, 2),
                "추천소스": str(sig.get("추천소스", "") or ""),
                "진입코멘트": comment_val,
                "보유일수": int(horizon),
                "청산방식": f"D+{int(horizon)}",
                "청산사유": f"D+{int(horizon)}",
                "진입가": round(entry_price, 2),
                "청산일": pd.to_datetime(exit_row["일자_dt"]).strftime("%Y-%m-%d"),
                "청산가": round(exit_price, 2),
                "수익률": round(ret, 4),
                "상태": status,
            })

        signal_exit_row = price_df.iloc[signal_exit_idx]
        signal_exit_price = float(signal_exit_row["종가"])
        signal_ret = ((signal_exit_price - entry_price) / entry_price) * 100.0 if entry_price > 0 else 0.0
        signal_hold_days = max(1, int(signal_exit_idx - entry_idx))
        rows.append({
            "거래ID": f"{entry_date.strftime('%Y%m%d')}_{name}_SIGNAL",
            "진입일": entry_date.strftime("%Y-%m-%d"),
            "종목명": name,
            "종목코드": str(sig.get("종목코드", "") or "").zfill(6),
            "진입순위": int(sig["순위"]),
            "AI수급점수": round(float(sig.get("AI수급점수", 0.0) or 0.0), 2),
            "진입유형": entry_type_val,
            "스윙우선순위": round(swing_priority_val, 2),
            "추천소스": str(sig.get("추천소스", "") or ""),
            "진입코멘트": comment_val,
            "보유일수": signal_hold_days,
            "청산방식": "시그널",
            "청산사유": signal_reason,
            "진입가": round(entry_price, 2),
            "청산일": pd.to_datetime(signal_exit_row["일자_dt"]).strftime("%Y-%m-%d"),
            "청산가": round(signal_exit_price, 2),
            "수익률": round(signal_ret, 4),
            "상태": signal_status,
        })

    trades = pd.DataFrame(rows)
    if trades.empty:
        return pd.DataFrame(), pd.DataFrame()

    trades = trades.sort_values(["진입일", "청산방식", "보유일수", "진입순위", "종목명"])
    write_table_dual(trades, "swing_trades.csv", index=False, encoding="utf-8-sig")

    signal = trades[(trades["청산방식"].astype(str) == "시그널")].copy()
    if signal.empty:
        signal = trades[(trades["보유일수"] == int(primary_horizon))].copy()
    signal["진입일_dt"] = pd.to_datetime(signal["진입일"], errors="coerce")
    signal["청산일_dt"] = pd.to_datetime(signal["청산일"], errors="coerce")
    signal["진입가"] = pd.to_numeric(signal["진입가"], errors="coerce")
    signal["스윙우선순위"] = pd.to_numeric(signal["스윙우선순위"], errors="coerce").fillna(0.0)
    signal["진입순위"] = pd.to_numeric(signal["진입순위"], errors="coerce").fillna(999)
    signal = signal.dropna(subset=["진입일_dt", "진입가"]).sort_values(
        ["진입일_dt", "진입순위", "스윙우선순위"],
        ascending=[True, True, False],
    )
    if signal.empty:
        perf = pd.DataFrame(columns=["날짜", "일간수익률", "누적수익률", "최대낙폭(%)", "리스크상태", "종료거래수", "승률(%)"])
        write_table_dual(perf, "swing_performance.csv", index=False, encoding="utf-8-sig")
        return trades, perf

    all_dates = sorted(prices["일자_dt"].dt.normalize().unique())
    first_signal_date = signal["진입일_dt"].min().normalize()
    first_sim_date = backtest_start_date if backtest_start_date is not None else first_signal_date
    sim_dates = [pd.to_datetime(d).normalize() for d in all_dates if pd.to_datetime(d).normalize() >= first_sim_date]
    initial_cash = DEFAULT_INITIAL_CASH
    max_positions = DEFAULT_MAX_POSITIONS
    cash = initial_cash
    positions = []
    perf_rows = []
    closed_pnls = {}
    prev_equity = initial_cash

    def _mark_positions_value(cur_date):
        total = 0.0
        for pos in positions:
            px = price_by_stock.get(pos["종목명"])
            if px is not None and not px[px["일자_dt"].dt.normalize() <= cur_date].empty:
                mark_price = float(px[px["일자_dt"].dt.normalize() <= cur_date].iloc[-1]["종가"])
            else:
                mark_price = float(pos["진입가"])
            total += mark_price * pos["수량"]
        return total

    for cur_date in sim_dates:
        realized = []
        switched_today = False
        remaining = []
        for pos in positions:
            exit_date = pd.to_datetime(pos["청산일_dt"]).normalize() if pd.notna(pos.get("청산일_dt")) else None
            if exit_date is not None and exit_date <= cur_date and str(pos.get("상태", "")).lower() == "closed":
                px = price_by_stock.get(pos["종목명"])
                exit_price = float(px[px["일자_dt"].dt.normalize() <= cur_date].iloc[-1]["종가"]) if px is not None and not px[px["일자_dt"].dt.normalize() <= cur_date].empty else float(pos["진입가"])
                exit_value = exit_price * pos["수량"]
                pnl = exit_value - pos["매수금액"]
                cash += exit_value
                realized.append(pnl)
            else:
                remaining.append(pos)
        positions = remaining
        if realized:
            closed_pnls[cur_date.strftime("%Y-%m-%d")] = realized

        todays = signal[signal["진입일_dt"].dt.normalize() == cur_date].copy()
        held_names = {p["종목명"] for p in positions}
        for _, sig in todays.iterrows():
            name = str(sig.get("종목명", "")).strip()
            entry_price = float(sig.get("진입가", 0.0) or 0.0)
            if not name or name in held_names or entry_price <= 0:
                continue
            new_score = float(pd.to_numeric(sig.get("스윙우선순위", 0.0), errors="coerce") or 0.0)
            new_sleeve = str(sig.get("진입유형", ""))
            if len(positions) >= max_positions:
                if switched_today:
                    break
                weakest_idx = None
                weakest_score = 0.0
                weakest_ret = 0.0
                for pos_idx, pos in enumerate(positions):
                    px = price_by_stock.get(pos["종목명"])
                    if px is not None and not px[px["일자_dt"].dt.normalize() <= cur_date].empty:
                        mark_price = float(px[px["일자_dt"].dt.normalize() <= cur_date].iloc[-1]["종가"])
                    else:
                        mark_price = float(pos["진입가"])
                    pos_ret = ((mark_price - float(pos["진입가"])) / float(pos["진입가"]) * 100.0) if float(pos["진입가"]) > 0 else 0.0
                    pos_score = float(pos.get("스윙우선순위", 0.0) or 0.0)
                    if weakest_idx is None or (pos_ret, pos_score) < (weakest_ret, weakest_score):
                        weakest_idx = pos_idx
                        weakest_score = pos_score
                        weakest_ret = pos_ret
                new_is_strong = new_score >= 65.0 or ("주도" in new_sleeve and new_score >= 58.0)
                old_is_weak = weakest_ret <= -3.5 and new_score >= weakest_score + 12.0
                protect_winner = weakest_ret >= 0.0
                if weakest_idx is None or not (new_is_strong and old_is_weak) or protect_winner:
                    continue
                old_pos = positions.pop(weakest_idx)
                px = price_by_stock.get(old_pos["종목명"])
                if px is not None and not px[px["일자_dt"].dt.normalize() <= cur_date].empty:
                    exit_price = float(px[px["일자_dt"].dt.normalize() <= cur_date].iloc[-1]["종가"])
                else:
                    exit_price = float(old_pos["진입가"])
                exit_value = exit_price * old_pos["수량"]
                pnl = exit_value - old_pos["매수금액"]
                cash += exit_value
                realized.append(pnl)
                held_names.discard(old_pos["종목명"])
                closed_pnls[cur_date.strftime("%Y-%m-%d")] = closed_pnls.get(cur_date.strftime("%Y-%m-%d"), []) + [pnl]
                switched_today = True
            current_equity_for_buy = cash + _mark_positions_value(cur_date)
            dynamic_slot_cash = current_equity_for_buy / max(1, max_positions)
            budget = min(dynamic_slot_cash, cash)
            qty = int(budget // entry_price)
            if qty <= 0:
                continue
            buy_amount = qty * entry_price
            cash -= buy_amount
            held_names.add(name)
            positions.append({
                "종목명": name,
                "진입가": entry_price,
                "수량": qty,
                "매수금액": buy_amount,
                "청산일_dt": sig.get("청산일_dt"),
                "상태": sig.get("상태", ""),
                "스윙우선순위": new_score,
                "진입유형": new_sleeve,
            })

        invested_value = _mark_positions_value(cur_date)
        equity_value = cash + invested_value
        day_key = cur_date.strftime("%Y-%m-%d")
        day_pnls = closed_pnls.get(day_key, [])
        perf_rows.append({
            "날짜": day_key,
            "일간수익률": round(((equity_value - prev_equity) / prev_equity * 100.0), 6) if prev_equity else 0.0,
            "누적수익률": round(((equity_value - initial_cash) / initial_cash * 100.0), 6),
            "평가금액": round(equity_value, 0),
            "현금": round(cash, 0),
            "투자금액": round(invested_value, 0),
            "보유종목수": len(positions),
            "종료거래수": len(day_pnls),
            "승률(%)": round((sum(1 for x in day_pnls if x > 0) / len(day_pnls) * 100.0), 2) if day_pnls else 0.0,
        })
        prev_equity = equity_value

    perf = pd.DataFrame(perf_rows)
    equity = 1.0 + (pd.to_numeric(perf["누적수익률"], errors="coerce").fillna(0.0) / 100.0)
    drawdown = ((equity / equity.cummax()) - 1.0) * 100.0
    perf["최대낙폭(%)"] = drawdown.round(2)
    perf["리스크상태"] = perf["최대낙폭(%)"].apply(_risk_state_from_mdd)
    write_table_dual(perf, "swing_performance.csv", index=False, encoding="utf-8-sig")
    return trades, perf


def _bytes_to_mb(n_bytes):
    return float(n_bytes) / (1024.0 * 1024.0)


def emit_weekly_storage_report():
    """
    주간 1회 저장소 용량 로그를 출력하고 data/storage_report.csv에 누적합니다.
    """
    report_csv = "storage_report.csv"
    report_path = resolve_csv_path(report_csv)
    today = datetime.now().strftime("%Y-%m-%d")

    try:
        existing = read_table_prefer_db(report_csv, on_bad_lines="skip")
    except Exception:
        existing = pd.DataFrame()

    should_log = True
    if not existing.empty and "날짜" in existing.columns:
        try:
            last_date = pd.to_datetime(existing["날짜"], errors="coerce").dropna().max()
            if pd.notna(last_date):
                should_log = (datetime.now() - last_date.to_pydatetime()).days >= 7
        except Exception:
            should_log = True

    db_size = os.path.getsize("quantbot.db") if os.path.exists("quantbot.db") else 0
    data_dir = Path("data")
    csv_files = list(data_dir.glob("*.csv")) if data_dir.exists() else []
    csv_size = sum(p.stat().st_size for p in csv_files if p.is_file())
    total_size = db_size + csv_size

    # 콘솔에는 매 실행 출력(운영 가시성)
    print(
        f"[STORAGE] DB={_bytes_to_mb(db_size):.2f}MB | "
        f"CSV={_bytes_to_mb(csv_size):.2f}MB ({len(csv_files)} files) | "
        f"TOTAL={_bytes_to_mb(total_size):.2f}MB"
    )

    if not should_log:
        return

    row = pd.DataFrame([{
        "날짜": today,
        "db_mb": round(_bytes_to_mb(db_size), 3),
        "csv_mb": round(_bytes_to_mb(csv_size), 3),
        "csv_files": int(len(csv_files)),
        "total_mb": round(_bytes_to_mb(total_size), 3),
    }])

    if existing.empty:
        out = row
    else:
        out = pd.concat([existing, row], ignore_index=True)
        out = out.drop_duplicates(subset=["날짜"], keep="last")
    write_table_dual(out, report_csv, index=False, encoding="utf-8-sig")
    print(f"[STORAGE] Weekly report updated -> {report_path}")

def resolve_dart_api_key():
    """
    DART Open API 키 로딩 (resolve_gemini_api_key와 동일 우선순위):
    1) OS 환경변수 DART_API_KEY
    2) .streamlit/secrets.toml
    3) secrets.toml
    """
    env_key = os.environ.get("DART_API_KEY")
    if env_key:
        return str(env_key).strip()

    candidate_files = [
        Path(".streamlit/secrets.toml"),
        Path("secrets.toml"),
    ]
    for p in candidate_files:
        try:
            if p.exists():
                with p.open("rb") as f:
                    parsed = tomllib.load(f)
                key = parsed.get("DART_API_KEY")
                if key:
                    return str(key).strip()
        except Exception:
            continue
    return None

_THEME_MAP_CACHE = None

def load_theme_map():
    """
    theme_map.csv를 로드해 {종목코드/종목명 -> 테마} 매핑을 구성합니다.
    파일 형식 예: 종목코드,종목명,테마
    """
    global _THEME_MAP_CACHE
    if _THEME_MAP_CACHE is not None:
        return _THEME_MAP_CACHE
    path = Path(resolve_csv_path("theme_map.csv"))
    code_map, name_map = {}, {}
    if not path.exists():
        _THEME_MAP_CACHE = (code_map, name_map)
        return _THEME_MAP_CACHE
    try:
        df = pd.read_csv(path, dtype=str)
        cols = {str(c).strip(): c for c in df.columns}
        code_col = cols.get("종목코드")
        name_col = cols.get("종목명")
        theme_col = cols.get("테마")
        if theme_col is None:
            _THEME_MAP_CACHE = (code_map, name_map)
            return _THEME_MAP_CACHE
        for _, row in df.iterrows():
            theme = str(row.get(theme_col, "") or "").strip()
            if not theme:
                continue
            if code_col:
                code = str(row.get(code_col, "") or "").strip().zfill(6)
                if len(code) == 6 and code.isdigit():
                    code_map[code] = theme
            if name_col:
                name = str(row.get(name_col, "") or "").strip()
                if name:
                    name_map[name] = theme
    except Exception as e:
        print(f"[WARN] theme_map.csv 로드 실패: {e}")
    _THEME_MAP_CACHE = (code_map, name_map)
    return _THEME_MAP_CACHE

def resolve_theme_label(stock_code, stock_name, sector_name):
    """수동 테마 사전 우선, 없으면 기존 섹터를 테마로 사용."""
    code_map, name_map = load_theme_map()
    code = str(stock_code or "").strip().zfill(6)
    name = str(stock_name or "").strip()
    if code in code_map:
        return code_map[code]
    if name in name_map:
        return name_map[name]
    return sector_name or "분류안됨"

def infer_theme_candidate(stock_name, sector_name):
    """종목명/섹터 기반 경량 테마 추론."""
    name = str(stock_name or "").lower()
    sector = str(sector_name or "").lower()
    name_rules = [
        (["로보티즈", "레인보우로보틱스", "두산로보틱스", "뉴로메카"], "휴머노이드;로봇", "종목명 키워드(휴머노이드 로봇)", 0.96),
        (["로보", "robot"], "로봇;자동화", "종목명 키워드(로보/robot)", 0.92),
        (["태양", "solar", "에너지솔루션"], "태양광;신재생", "종목명 키워드(태양/solar)", 0.9),
        (["전선", "전기"], "전력망;전선", "종목명 키워드(전선/전기)", 0.88),
        (["이노텍", "모듈"], "IT부품;카메라모듈", "종목명 키워드(이노텍/모듈)", 0.85),
        (["반도체", "세미", "hpsp", "isc"], "반도체;반도체장비", "종목명 키워드(반도체/세미)", 0.86),
        (["바이오", "제약"], "바이오;제약", "종목명 키워드(바이오/제약)", 0.84),
    ]
    for keys, theme, reason, conf in name_rules:
        if any(k in name for k in keys):
            return theme, reason, conf

    sector_rules = [
        ("반도체", "반도체;반도체장비", "섹터 기반(반도체)", 0.78),
        ("전기", "2차전지;전력", "섹터 기반(전기)", 0.72),
        ("전자장비", "PCB;전자부품", "섹터 기반(전자장비)", 0.7),
        ("기계", "기계;자동화", "섹터 기반(기계)", 0.68),
        ("화학", "화학소재;2차전지소재", "섹터 기반(화학)", 0.66),
        ("에너지", "신재생;에너지", "섹터 기반(에너지)", 0.72),
        ("건설", "건설;플랜트", "섹터 기반(건설)", 0.7),
        ("조선", "조선;방산", "섹터 기반(조선)", 0.72),
        ("제약", "바이오;제약", "섹터 기반(제약)", 0.72),
    ]
    for key, theme, reason, conf in sector_rules:
        if key in sector:
            return theme, reason, conf
    return str(sector_name or "분류안됨"), "섹터 fallback", 0.5

def generate_theme_suggestions(df_final, today_date, top_n=40):
    """
    상위 후보(top_n)에 대해 theme_suggestions.csv를 생성/갱신합니다.
    - 수동 theme_map에 없는 종목만 pending 추천으로 기록
    - 기존 pending은 최신 값으로 갱신
    """
    if df_final.empty:
        return
    code_map, name_map = load_theme_map()
    top_df = df_final.sort_values("AI수급점수", ascending=False).head(top_n).copy()
    rows = []
    for _, row in top_df.iterrows():
        code = str(row.get("종목코드", "") or "").strip().zfill(6)
        name = str(row.get("종목명", "") or "").strip()
        sector = str(row.get("섹터", "") or "").strip()
        if not name:
            continue
        # 수동 확정값이 있는 종목은 추천 큐에서 제외
        if (code and code in code_map) or (name in name_map):
            continue
        theme, reason, conf = infer_theme_candidate(name, sector)
        rows.append({
            "날짜": str(today_date),
            "종목코드": code,
            "종목명": name,
            "현재섹터": sector,
            "추천테마": theme,
            "신뢰도": round(float(conf), 3),
            "근거": reason,
            "승인상태": "pending",
        })

    if not rows:
        return

    path = Path(resolve_csv_path("theme_suggestions.csv"))
    new_df = pd.DataFrame(rows)
    if path.exists():
        old_df = safe_read_csv_with_conflict_guard(path, dtype=str)
        if old_df.empty:
            out_df = new_df
        else:
            for col in ["날짜", "종목코드", "종목명", "현재섹터", "추천테마", "신뢰도", "근거", "승인상태"]:
                if col not in old_df.columns:
                    old_df[col] = ""
            # pending/rejected만 최신 추천으로 갱신하고 approved 이력은 유지
            old_keep = old_df[old_df["승인상태"].astype(str) == "approved"].copy()
            merged = pd.concat([old_keep, new_df], ignore_index=True)
            merged = merged.drop_duplicates(subset=["종목코드"], keep="last")
            out_df = merged
    else:
        out_df = new_df
    write_table_dual(out_df, str(path), index=False, encoding="utf-8-sig")

_DART_STOCK_TO_CORP = None

def load_dart_stock_to_corp_map():
    """dart_map.csv가 있으면 {stock_code(6자리): corp_code} 로드 (전역 캐시)."""
    global _DART_STOCK_TO_CORP
    if _DART_STOCK_TO_CORP is not None:
        return _DART_STOCK_TO_CORP
    path = Path(resolve_csv_path("dart_map.csv"))
    if not path.exists():
        _DART_STOCK_TO_CORP = {}
        return _DART_STOCK_TO_CORP
    try:
        df = read_table_prefer_db(str(path), dtype=str)
        m = {}
        for _, row in df.iterrows():
            sc = str(row.get("stock_code", "") or "").strip()
            cc = str(row.get("corp_code", "") or "").strip()
            if len(sc) == 6 and sc.isdigit() and cc:
                m[sc] = cc
        _DART_STOCK_TO_CORP = m
    except Exception:
        _DART_STOCK_TO_CORP = {}
    return _DART_STOCK_TO_CORP

def safe_float(text):
    try: return float(text.replace(',', '').replace('%', '').strip())
    except: return 0.0

def enrich_trend_quality_from_history(df_final):
    """history.csv의 최근 종가로 정배열/추세품질을 재계산해 캐시 모드에서도 같은 필터를 적용."""
    if df_final.empty or "종목명" not in df_final.columns:
        return df_final
    hist = _load_history_prices()
    if hist.empty:
        return df_final

    trend_map = {}
    for name, grp in hist.groupby("종목명"):
        closes = grp.sort_values("일자_dt", ascending=False)["종가"].tolist()[:20]
        if not closes:
            continue
        trend_map[str(name)] = calculate_trend_quality(closes)

    if not trend_map:
        return df_final

    out = df_final.copy()
    names = out["종목명"].astype(str).str.strip()
    aligned = names.map(lambda x: trend_map.get(x, {}).get("aligned", pd.NA))
    quality = names.map(lambda x: trend_map.get(x, {}).get("score", pd.NA))
    ma5 = names.map(lambda x: trend_map.get(x, {}).get("ma5", pd.NA))
    ma10 = names.map(lambda x: trend_map.get(x, {}).get("ma10", pd.NA))
    ma20 = names.map(lambda x: trend_map.get(x, {}).get("ma20", pd.NA))

    out["정배열"] = aligned.fillna(out["정배열"] if "정배열" in out.columns else False).astype(bool)
    out["추세품질점수"] = pd.to_numeric(
        quality.fillna(out["추세품질점수"] if "추세품질점수" in out.columns else 50.0),
        errors="coerce",
    ).fillna(50.0).round(2)
    out["MA5"] = pd.to_numeric(ma5.fillna(out["MA5"] if "MA5" in out.columns else 0.0), errors="coerce").fillna(0.0)
    out["MA10"] = pd.to_numeric(ma10.fillna(out["MA10"] if "MA10" in out.columns else 0.0), errors="coerce").fillna(0.0)
    out["MA20"] = pd.to_numeric(ma20.fillna(out["MA20"] if "MA20" in out.columns else 0.0), errors="coerce").fillna(0.0)
    out["추세상승"] = (out["추세품질점수"] >= 55) & (out["MA5"] >= out["MA20"])
    return out

def apply_enhanced_qual_for_top_candidates(df_final, current_vix, top_n=40):
    """
    전 종목 기본점수 이후 상위 후보(top_n)만 공시/리포트를 심화 반영.
    운영 안정성을 위해 상위권만 추가 크롤링합니다.
    """
    if df_final.empty:
        return df_final

    df_out = df_final.copy()
    if "AI수급점수" not in df_out.columns:
        return df_out

    # 기존 AI/스윙 점수의 공시 반영 방식은 유지하고, 강화된 공시 판정은
    # 차세대 V5에서만 사용한다. 수집하지 않은 종목은 중립으로 둔다.
    df_out["V5공시점수"] = 50.0
    df_out["V5공시보정"] = 0.0
    df_out["V5공시위험"] = "중립"
    df_out["V5공시차단"] = False
    df_out["V5공시사유"] = "최근 중요 공시 신호 없음"

    top_idx = df_out.sort_values("AI수급점수", ascending=False).head(top_n).index
    for idx in top_idx:
        row = df_out.loc[idx]
        name = row.get("종목명", "")
        code = row.get("종목코드", "")
        disclosures = get_recent_disclosures(code, name, max_items=6)
        reports = get_recent_analyst_reports(name, max_items=2)
        event_qual = score_disclosures_and_reports(disclosures[:3], reports)
        v5_disclosure = score_v5_disclosures(disclosures, return_details=True)

        base_qual = float(row.get("정성점수", 50))
        blended_qual = (base_qual * 0.7) + (event_qual * 0.3)
        final_score, qual_adj, score_mode = blend_quant_qual_score(float(row.get("Quant점수", row.get("AI수급점수", 0))), blended_qual, current_vix)

        df_out.at[idx, "정성점수"] = round(blended_qual, 2)
        df_out.at[idx, "정성보정치"] = qual_adj
        df_out.at[idx, "점수모드"] = score_mode
        df_out.at[idx, "AI수급점수"] = final_score
        df_out.at[idx, "V5공시점수"] = v5_disclosure["score"]
        df_out.at[idx, "V5공시보정"] = v5_disclosure["adjustment"]
        df_out.at[idx, "V5공시위험"] = v5_disclosure["risk_level"]
        df_out.at[idx, "V5공시차단"] = bool(v5_disclosure["blocked"])
        df_out.at[idx, "V5공시사유"] = v5_disclosure["reason"]

    return df_out.sort_values("AI수급점수", ascending=False)

def apply_theme_crowding_penalty(df_final, top_n=40, crowd_ratio=0.3):
    """
    상위권(top_n)에서 특정 테마가 과도하게 몰릴 때 완만한 감점으로 군집 편향 완화.
    - crowd_ratio(기본 30%) 초과분만 감점
    - 종목당 최대 -3점 제한
    """
    if df_final.empty or "AI수급점수" not in df_final.columns:
        return df_final
    df_out = df_final.copy()
    top_slice = df_out.sort_values("AI수급점수", ascending=False).head(top_n).copy()
    if top_slice.empty:
        return df_out

    theme_col = "테마" if "테마" in top_slice.columns else ("섹터" if "섹터" in top_slice.columns else None)
    if not theme_col:
        return df_out

    themes = top_slice[theme_col].fillna("").astype(str).str.split(";").str[0].str.strip()
    counts = themes.value_counts()
    if counts.empty:
        return df_out

    total = max(1, len(top_slice))
    for idx, row in top_slice.iterrows():
        key = str(row.get(theme_col, "") or "").split(";")[0].strip()
        if not key:
            continue
        ratio = float(counts.get(key, 0)) / total
        if ratio <= crowd_ratio:
            continue
        overload = ratio - crowd_ratio
        penalty = min(3.0, overload * 10.0)
        new_score = float(df_out.at[idx, "AI수급점수"]) - penalty
        df_out.at[idx, "AI수급점수"] = max(0.0, round(new_score, 2))
    return df_out.sort_values("AI수급점수", ascending=False)

def apply_score_stability(df_final, today_date, max_daily_delta=8.0, smooth_alpha=0.7):
    """
    1) 점수 변동성 관리:
    - 전일 점수와 EMA 블렌딩(smooth_alpha)
    - 일일 점수 변화 상한(max_daily_delta) 적용
    """
    if df_final.empty or "AI수급점수" not in df_final.columns or "종목명" not in df_final.columns:
        return df_final
    if not csv_exists("score_trend.csv"):
        return df_final
    try:
        df_tr = load_score_trend_safe()
    except Exception:
        return df_final
    if df_tr.empty or not {"날짜", "price_finality"} <= set(df_tr):
        return df_final
    df_tr = df_tr[df_tr["price_finality"].eq(CONFIRMED)]

    dates = sorted((day for day in df_tr["날짜"].astype(str).unique() if day < str(today_date)), reverse=True)
    prev_date = None
    for d in dates:
        if str(d) != str(today_date):
            prev_date = str(d)
            break
    if not prev_date:
        return df_final
    prev_df = df_tr[df_tr["날짜"].astype(str) == prev_date][["종목명", "AI수급점수"]].copy()
    prev_df["AI수급점수"] = pd.to_numeric(prev_df["AI수급점수"], errors="coerce")
    prev_map = dict(zip(prev_df["종목명"].astype(str), prev_df["AI수급점수"]))

    out = df_final.copy()
    smoothed = []
    deltas = []
    for _, row in out.iterrows():
        name = str(row.get("종목명", ""))
        cur = float(pd.to_numeric(row.get("AI수급점수"), errors="coerce") or 0.0)
        prev = prev_map.get(name, None)
        if prev is None or pd.isna(prev):
            new_score = cur
            delta = 0.0
        else:
            ema_score = (smooth_alpha * cur) + ((1.0 - smooth_alpha) * float(prev))
            low = float(prev) - max_daily_delta
            high = float(prev) + max_daily_delta
            new_score = max(low, min(high, ema_score))
            delta = new_score - float(prev)
        smoothed.append(round(float(new_score), 2))
        deltas.append(round(float(delta), 2))
    out["AI수급점수"] = smoothed
    out["점수변화(안정화)"] = deltas
    return out.sort_values("AI수급점수", ascending=False)

def add_signal_confidence(df_final, current_vix=20.0):
    """
    2) 신호 신뢰도 계층화:
    Quant/정성/점수모드/뉴스톤 정보를 합쳐 0~100 신뢰도 산출 및 등급 부여.
    """
    if df_final.empty:
        return df_final
    out = df_final.copy()
    conf_scores = []
    if current_vix >= 28:
        high_cut, mid_cut = 72.0, 52.0
        regime_penalty = 2.0
        regime_label = "RiskOff"
    elif current_vix >= 22:
        high_cut, mid_cut = 74.0, 54.0
        regime_penalty = 1.0
        regime_label = "Neutral"
    else:
        high_cut, mid_cut = 76.0, 56.0
        regime_penalty = 0.0
        regime_label = "RiskOn"

    for _, row in out.iterrows():
        q = float(pd.to_numeric(row.get("Quant점수"), errors="coerce") or 0.0)
        qual = float(pd.to_numeric(row.get("정성점수"), errors="coerce") or 50.0)
        ai = float(pd.to_numeric(row.get("AI수급점수"), errors="coerce") or 0.0)
        tone_neg = float(pd.to_numeric(row.get("뉴스부정키워드수"), errors="coerce") or 0.0)
        mode = str(row.get("점수모드", ""))

        score = 0.45 * q + 0.35 * ai + 0.2 * qual
        if "하락장" in mode:
            score -= 3.0
        score -= regime_penalty
        score -= min(8.0, tone_neg * 1.5)
        score = max(0.0, min(100.0, score))
        conf_scores.append(round(score, 2))
    score_s = pd.Series(conf_scores, dtype=float)
    # 당일 횡단면 기반 임계치(등급 분별력 확보) + 레짐별 가산
    q_high = float(score_s.quantile(0.88)) if len(score_s) else high_cut
    q_mid = float(score_s.quantile(0.62)) if len(score_s) else mid_cut
    if regime_label == "RiskOff":
        high_bias, mid_bias = 1.2, 0.8
    elif regime_label == "Neutral":
        high_bias, mid_bias = 0.6, 0.4
    else:
        high_bias, mid_bias = 0.0, 0.0
    eff_high = q_high + high_bias
    eff_mid = q_mid + mid_bias
    if eff_mid >= eff_high:
        eff_mid = eff_high - 4.0
    conf_labels = []
    for s in score_s:
        if s >= eff_high:
            conf_labels.append("High")
        elif s >= eff_mid:
            conf_labels.append("Medium")
        else:
            conf_labels.append("Low")
    out["신호신뢰도"] = score_s.round(2)
    out["신호등급"] = conf_labels
    out["신호레짐"] = regime_label
    return out

def apply_theme_contribution_guard(df_final, today_date, current_vix=20.0, top_n=40):
    """
    4) 테마/뉴스 품질 모니터링 자동화:
    - 상위권 뉴스테마가점 분포를 기록(theme_quality_trend.csv)
    - 과도 기여 시 자동 완화(가점 과열 구간만 부분 감점)
    """
    if df_final.empty or "뉴스테마가점" not in df_final.columns:
        return df_final, {}

    out = df_final.copy()
    out["뉴스테마가점"] = pd.to_numeric(out["뉴스테마가점"], errors="coerce").fillna(0.0)
    top_slice = out.sort_values("AI수급점수", ascending=False).head(top_n).copy()
    if top_slice.empty:
        return out, {}

    avg_bonus = float(top_slice["뉴스테마가점"].mean())
    p90_bonus = float(top_slice["뉴스테마가점"].quantile(0.9))
    median_bonus = float(top_slice["뉴스테마가점"].median())
    max_bonus = float(top_slice["뉴스테마가점"].max())

    dominant_theme = "-"
    dominant_ratio = 0.0
    if "테마" in top_slice.columns:
        tc = top_slice["테마"].fillna("기타").astype(str).value_counts(normalize=True)
        if len(tc) > 0:
            dominant_theme = str(tc.index[0])
            dominant_ratio = float(tc.iloc[0])

    # VIX가 높을수록 테마 과열 허용치를 낮춰 더 빨리 완화
    if current_vix >= 28:
        avg_thr, p90_thr = 2.4, 4.2
    elif current_vix >= 22:
        avg_thr, p90_thr = 2.7, 4.4
    else:
        avg_thr, p90_thr = 3.0, 4.6

    over_avg = max(0.0, avg_bonus - avg_thr)
    over_p90 = max(0.0, p90_bonus - p90_thr)
    guard_strength = min(2.2, (over_avg * 0.9) + (over_p90 * 0.7))

    affected = 0
    if guard_strength > 0:
        hot_mask = out["뉴스테마가점"] >= max(median_bonus, 0.8)
        if hot_mask.any():
            scale = ((out.loc[hot_mask, "뉴스테마가점"] - median_bonus).clip(lower=0) / max(0.5, max_bonus - median_bonus)).clip(0, 1)
            penalty = (guard_strength * scale).round(2)
            out.loc[hot_mask, "AI수급점수"] = (pd.to_numeric(out.loc[hot_mask, "AI수급점수"], errors="coerce").fillna(0.0) - penalty).clip(lower=0.0)
            out.loc[hot_mask, "테마가점완화"] = penalty
            affected = int(hot_mask.sum())
    if "테마가점완화" not in out.columns:
        out["테마가점완화"] = 0.0
    out["AI수급점수"] = pd.to_numeric(out["AI수급점수"], errors="coerce").fillna(0.0).round(2)

    metric = {
        "날짜": str(today_date),
        "상위N": int(top_n),
        "평균테마가점": round(avg_bonus, 3),
        "P90테마가점": round(p90_bonus, 3),
        "지배테마": dominant_theme,
        "지배테마비중": round(dominant_ratio, 3),
        "완화강도": round(float(guard_strength), 3),
        "완화종목수": int(affected),
        "VIX": round(float(current_vix), 2),
    }
    trend_path = "theme_quality_trend.csv"
    try:
        if os.path.exists(trend_path):
            tr = read_table_prefer_db(trend_path, on_bad_lines="skip")
        else:
            tr = pd.DataFrame(columns=list(metric.keys()))
        if not tr.empty and "날짜" in tr.columns:
            tr = tr[tr["날짜"].astype(str) != str(today_date)]
        tr_concat = pd.concat([tr, pd.DataFrame([metric])], ignore_index=True)
        write_table_dual(tr_concat, trend_path, index=False, encoding="utf-8-sig")
    except Exception as e:
        print(f"[WARN] theme_quality_trend.csv 저장 실패: {e}")

    return out.sort_values("AI수급점수", ascending=False), metric

def apply_pullback_trade_rules(df_final, current_vix=20.0):
    """
    눌림목 매매용 미세 조정(과최적화 방지 목적의 소폭 가감):
    1) 정상 눌림 진입 우대
    2) 추세 유지 + 유동성 확인 시 우대
    3) 과열 추격 구간 감점
    4) 약세 붕괴 구간 감점
    """
    if df_final.empty or "AI수급점수" not in df_final.columns:
        return df_final
    out = df_final.copy()
    ai = pd.to_numeric(out.get("AI수급점수"), errors="coerce").fillna(0.0)
    gap = pd.to_numeric(out.get("이격도(%)"), errors="coerce").fillna(100.0)
    rsi = pd.to_numeric(out.get("RSI"), errors="coerce").fillna(50.0)
    turn = pd.to_numeric(out.get("손바뀜(%)"), errors="coerce").fillna(0.0)
    trend_up = out.get("추세상승", True).astype(bool) if "추세상승" in out.columns else pd.Series([True] * len(out), index=out.index)

    # 레짐별 가중치: 변동성 높은 장에서 추격 패널티를 조금 더 강화
    if current_vix >= 28:
        pos_mult, neg_mult = 0.8, 1.25
    elif current_vix >= 22:
        pos_mult, neg_mult = 0.9, 1.1
    else:
        pos_mult, neg_mult = 1.0, 1.0

    good_pullback = (gap.between(98, 106)) & (rsi.between(48, 68))
    trend_liquidity_ok = trend_up & (turn.between(4, 18))
    overheated = (gap > 112) | (rsi > 84)
    breakdown = (gap < 95) | (rsi < 40) | (turn < 1.2)

    pullback_bonus = ((good_pullback.astype(float) * 1.1) + (trend_liquidity_ok.astype(float) * 0.6)) * pos_mult
    pullback_penalty = ((overheated.astype(float) * 1.0) + (breakdown.astype(float) * 1.4)) * neg_mult
    adj = (pullback_bonus - pullback_penalty).clip(-2.6, 1.8).round(2)

    out["눌림목가감"] = adj
    out["AI수급점수"] = (ai + adj).clip(lower=0.0, upper=100.0).round(2)
    signal_series = pd.Series("대기", index=out.index, dtype="object")
    signal_series.loc[good_pullback & trend_liquidity_ok] = "관심"
    signal_series.loc[breakdown] = "회피"
    out["눌림목신호"] = signal_series
    return out.sort_values("AI수급점수", ascending=False)


def apply_swing_strategy_overlay(df_final, current_vix=20.0, max_buy_candidates=2, as_of_date=None):
    """
    사용자의 1~2주 스윙 성향에 맞춰 연기금 중심 수급, 눌림목/돌파 진입유형,
    후보 수 제한, 보유 점검 신호를 한 번 더 입힙니다.
    """
    if df_final.empty:
        return df_final
    out = df_final.copy()

    def _num(col, default=0.0):
        if col in out.columns:
            return pd.to_numeric(out[col], errors="coerce").fillna(default)
        return pd.Series([default] * len(out), index=out.index, dtype=float)

    pension = _num("연기금강도(%)")
    trust = _num("투신강도(%)")
    pef = _num("사모강도(%)")
    foreign = _num("외인강도(%)")
    pension_streak = _num("연기금연속")
    ai = _num("AI수급점수")
    gap = _num("이격도(%)", 100.0)
    rsi = _num("RSI", 50.0)
    turn = _num("손바뀜(%)")
    vol = _num("거래급증(%)")
    neg_news = _num("뉴스부정키워드수")
    trend_up = out["추세상승"].astype(bool) if "추세상승" in out.columns else pd.Series([True] * len(out), index=out.index)
    trend_quality = _num("추세품질점수", 50.0)
    aligned_trend = out["정배열"].astype(bool) if "정배열" in out.columns else pd.Series([True] * len(out), index=out.index)
    ma10 = _num("MA10", 0.0)
    ma20 = _num("MA20", 0.0)
    marcap = _num("시가총액")
    avg_value_5d = _num("5일평균거래대금(억)")
    avg_value_20d = _num("20일평균거래대금(억)")
    fallback_avg_value = (marcap * turn / 100.0 / 5.0).where((marcap > 0) & (turn > 0), 0.0)
    avg_value_5d = avg_value_5d.where(avg_value_5d > 0, fallback_avg_value)
    avg_value_20d = avg_value_20d.where(avg_value_20d > 0, avg_value_5d)
    value_vitality = (avg_value_5d / avg_value_20d.replace(0, pd.NA)).replace([np.inf, -np.inf], pd.NA).fillna(0.0)
    out["5일평균거래대금(억)"] = avg_value_5d.round(1)
    out["20일평균거래대금(억)"] = avg_value_20d.round(1)
    out["거래대금활력"] = value_vitality.round(2)
    out["종목체급"] = np.select(
        [(marcap >= 100000) | (avg_value_20d >= 1000), (marcap >= 10000) | (avg_value_20d >= 200)],
        ["대형", "중형"],
        default="소형",
    )

    out["연기금5일강도(%)"] = 0.0
    out["연기금10일강도(%)"] = 0.0
    out["기관10일동행강도(%)"] = 0.0
    out["수급흡수율"] = 0.0
    out["수급지속일수"] = 0
    try:
        hist = _load_history_prices()
        if not hist.empty:
            raw_hist = _load_history_for_replay()
            if not raw_hist.empty and {"종목명", "일자", "연기금", "투신", "사모", "외인"}.issubset(raw_hist.columns):
                raw_hist = raw_hist.copy()
                raw_hist["일자_dt"] = pd.to_datetime(raw_hist["일자"].astype(str).str.replace("-", "", regex=False), format="%Y%m%d", errors="coerce")
                if as_of_date is not None:
                    cutoff_dt = pd.to_datetime(as_of_date, errors="coerce")
                    if pd.notna(cutoff_dt):
                        raw_hist = raw_hist[raw_hist["일자_dt"].dt.normalize() <= cutoff_dt.normalize()]
                raw_hist = raw_hist.dropna(subset=["일자_dt"]).sort_values(["종목명", "일자_dt"])
                marcap_map = dict(zip(out["종목명"].astype(str), _num("시가총액").replace(0, pd.NA)))
                avg_value_map = dict(zip(out["종목명"].astype(str), avg_value_20d.replace(0, pd.NA)))
                p5_map, p10_map, inst10_map, absorb_map, days_map = {}, {}, {}, {}, {}
                f5_map, f10_map, t5_map, pef5_map = {}, {}, {}, {}
                foreign_days_map, pension_days_map = {}, {}
                ret5_map, ret20_map, drawdown20_map, breakout20_map = {}, {}, {}, {}
                for name, grp in raw_hist.groupby("종목명"):
                    g = grp.tail(21).copy()
                    closes = pd.to_numeric(g["종가"], errors="coerce").dropna()
                    if not closes.empty:
                        current_close = float(closes.iloc[-1])
                        if len(closes) >= 6 and float(closes.iloc[-6]) > 0:
                            ret5_map[str(name)] = (current_close / float(closes.iloc[-6]) - 1.0) * 100.0
                        if len(closes) >= 21 and float(closes.iloc[-21]) > 0:
                            ret20_map[str(name)] = (current_close / float(closes.iloc[-21]) - 1.0) * 100.0
                        recent20 = closes.tail(20)
                        high20 = float(recent20.max()) if not recent20.empty else current_close
                        drawdown20_map[str(name)] = (current_close / high20 - 1.0) * 100.0 if high20 > 0 else 0.0
                        prior20 = closes.iloc[:-1].tail(20)
                        prior_high = float(prior20.max()) if not prior20.empty else current_close
                        breakout20_map[str(name)] = (current_close / prior_high - 1.0) * 100.0 if prior_high > 0 else 0.0

                    denom = marcap_map.get(str(name), None)
                    if denom is None or pd.isna(denom) or float(denom) <= 0:
                        continue
                    flow10 = grp.tail(10)
                    g5 = flow10.tail(5).copy()
                    p5 = pd.to_numeric(g5["연기금"], errors="coerce").fillna(0.0).sum()
                    p10 = pd.to_numeric(flow10["연기금"], errors="coerce").fillna(0.0).sum()
                    f5 = pd.to_numeric(g5["외인"], errors="coerce").fillna(0.0).sum()
                    f10 = pd.to_numeric(flow10["외인"], errors="coerce").fillna(0.0).sum()
                    t5 = pd.to_numeric(g5["투신"], errors="coerce").fillna(0.0).sum()
                    pef5 = pd.to_numeric(g5["사모"], errors="coerce").fillna(0.0).sum()
                    inst10 = (
                        pd.to_numeric(flow10["연기금"], errors="coerce").fillna(0.0).sum()
                        + pd.to_numeric(flow10["투신"], errors="coerce").fillna(0.0).sum()
                        + pd.to_numeric(flow10["사모"], errors="coerce").fillna(0.0).sum()
                    )
                    smart5 = (
                        pd.to_numeric(g5["연기금"], errors="coerce").fillna(0.0)
                        + pd.to_numeric(g5["투신"], errors="coerce").fillna(0.0)
                        + pd.to_numeric(g5["사모"], errors="coerce").fillna(0.0)
                        + pd.to_numeric(g5["외인"], errors="coerce").fillna(0.0) * 0.5
                    )
                    avg_value = avg_value_map.get(str(name), None)
                    if avg_value is not None and not pd.isna(avg_value) and float(avg_value) > 0:
                        absorb_map[str(name)] = round(float(smart5.sum()) / (float(avg_value) * 100.0), 4)
                    days_map[str(name)] = int((smart5 > 0).sum())
                    p5_map[str(name)] = round(float(p5) / float(denom), 4)
                    p10_map[str(name)] = round(float(p10) / float(denom), 4)
                    f5_map[str(name)] = round(float(f5) / float(denom), 4)
                    f10_map[str(name)] = round(float(f10) / float(denom), 4)
                    t5_map[str(name)] = round(float(t5) / float(denom), 4)
                    pef5_map[str(name)] = round(float(pef5) / float(denom), 4)
                    foreign_days_map[str(name)] = int((pd.to_numeric(g5["외인"], errors="coerce").fillna(0.0) > 0).sum())
                    pension_days_map[str(name)] = int((pd.to_numeric(g5["연기금"], errors="coerce").fillna(0.0) > 0).sum())
                    inst10_map[str(name)] = round(float(inst10) / float(denom), 4)
                names = out["종목명"].astype(str)
                out["연기금5일강도(%)"] = names.map(p5_map).fillna(0.0)
                out["연기금10일강도(%)"] = names.map(p10_map).fillna(0.0)
                out["외인5일강도(%)"] = names.map(f5_map).fillna(0.0)
                out["외인10일강도(%)"] = names.map(f10_map).fillna(0.0)
                out["투신5일강도(%)"] = names.map(t5_map).fillna(0.0)
                out["사모5일강도(%)"] = names.map(pef5_map).fillna(0.0)
                out["외인5일매수일수"] = names.map(foreign_days_map).fillna(0).astype(int)
                out["연기금5일매수일수"] = names.map(pension_days_map).fillna(0).astype(int)
                out["기관10일동행강도(%)"] = names.map(inst10_map).fillna(0.0)
                out["수급흡수율"] = names.map(absorb_map).fillna(0.0)
                out["수급지속일수"] = names.map(days_map).fillna(0).astype(int)
                out["5일수익률"] = names.map(ret5_map)
                out["20일수익률"] = names.map(ret20_map)
                out["20일고점낙폭"] = names.map(drawdown20_map)
                out["20일전고점돌파율"] = names.map(breakout20_map)
    except Exception as e:
        print(f"[WARN] 최근 기관 수급 지표 계산 실패: {e}")

    p5 = pd.to_numeric(out["연기금5일강도(%)"], errors="coerce").fillna(0.0)
    p10 = pd.to_numeric(out["연기금10일강도(%)"], errors="coerce").fillna(0.0)
    inst10 = pd.to_numeric(out["기관10일동행강도(%)"], errors="coerce").fillna(0.0)
    absorb = pd.to_numeric(out["수급흡수율"], errors="coerce").fillna(0.0)
    persist_days = pd.to_numeric(out["수급지속일수"], errors="coerce").fillna(0.0)
    positive_absorb = absorb.where(absorb > 0)
    positive_absorb_rank = positive_absorb.rank(pct=True).fillna(0.0)
    absorption_score = (absorb.clip(lower=0.0, upper=0.5) / 0.5) * 25.0
    persistence_score = persist_days.clip(lower=0, upper=5) * 4.0
    absolute_rank_score = positive_absorb_rank * 12.0
    vitality_score = pd.Series(0.0, index=out.index)
    vitality_score.loc[value_vitality >= 1.25] = 8.0
    vitality_score.loc[(value_vitality >= 0.9) & (value_vitality < 1.25)] = 4.0
    vitality_score.loc[value_vitality < 0.65] = -10.0
    liquidity_penalty = pd.Series(0.0, index=out.index)
    liquidity_penalty.loc[avg_value_20d < 100] = -24.0
    liquidity_penalty.loc[(avg_value_20d >= 100) & (avg_value_20d < 200)] = -8.0
    out["수급품질점수"] = (
        absorption_score + persistence_score + absolute_rank_score + vitality_score + liquidity_penalty
    ).clip(0, 70).round(2)
    cap_rank_score = marcap.rank(pct=True).fillna(0.0) * 15.0
    liquidity_rank_score = avg_value_20d.rank(pct=True).fillna(0.0) * 20.0
    trend_leader_score = (trend_quality.clip(0, 100) / 100.0) * 25.0
    aligned_score = aligned_trend.astype(float) * 10.0
    price_position_score = pd.Series(0.0, index=out.index)
    price_position_score.loc[gap.between(98, 108)] = 12.0
    price_position_score.loc[gap.between(108, 114)] = 7.0
    price_position_score.loc[gap.between(95, 98)] = 5.0
    rsi_score = pd.Series(0.0, index=out.index)
    rsi_score.loc[rsi.between(48, 72)] = 10.0
    rsi_score.loc[rsi.between(72, 82)] = 5.0
    flow_support_score = (out["수급품질점수"] / 70.0 * 10.0).clip(0, 10)
    leader_penalty = pd.Series(0.0, index=out.index)
    leader_penalty.loc[avg_value_20d < 300] += 18.0
    leader_penalty.loc[trend_quality < 55] += 12.0
    leader_penalty.loc[gap > 118] += 10.0
    leader_penalty.loc[rsi > 84] += 8.0
    out["주도주점수"] = (
        cap_rank_score
        + liquidity_rank_score
        + trend_leader_score
        + aligned_score
        + price_position_score
        + rsi_score
        + flow_support_score
        - leader_penalty
    ).clip(0, 100).round(2)

    out["기관동행점수"] = (
        (pension.clip(lower=0) * 4.0)
        + (p5.clip(lower=0) * 6.0)
        + (p10.clip(lower=0) * 4.0)
        + (trust.clip(lower=0) * 1.7)
        + (pef.clip(lower=0) * 1.7)
        + (foreign.clip(lower=0) * 0.5)
        + (pension_streak.clip(lower=0) * 1.5)
        + (inst10.clip(lower=0) * 2.0)
        + (out["수급품질점수"] * 0.22)
    ).clip(0, 35).round(2)

    # v5는 기존 추천을 바꾸지 않고 체급별 핵심 수급과 시장 대비 주도성을 병렬 산출합니다.
    for col in ["5일수익률", "20일수익률", "20일고점낙폭", "20일전고점돌파율"]:
        if col not in out.columns:
            out[col] = 0.0
        out[col] = pd.to_numeric(out[col], errors="coerce").fillna(0.0)
    foreign_v5 = _num("외인5일강도(%)") + _num("외인10일강도(%)") * 0.5
    pension_v5 = p5 + p10 * 0.5
    trust_private = _num("투신5일강도(%)") + _num("사모5일강도(%)")
    foreign_positive = foreign_v5 > 0
    pension_positive = pension_v5 > 0
    trust_private_positive = trust_private > 0
    foreign_rank = foreign_v5.where(foreign_positive).rank(pct=True).fillna(0.0)
    pension_rank = pension_v5.where(pension_positive).rank(pct=True).fillna(0.0)
    trust_private_rank = trust_private.where(trust_private_positive).rank(pct=True).fillna(0.0)
    foreign_persistence = (_num("외인5일매수일수") / 5.0).clip(0.0, 1.0)
    pension_persistence = (_num("연기금5일매수일수") / 5.0).clip(0.0, 1.0)
    persistence_ratio = pd.Series(
        np.where(out["종목체급"].astype(str).eq("대형"), foreign_persistence, pension_persistence),
        index=out.index,
        dtype=float,
    )
    liquidity_ok_v5 = (avg_value_20d >= 100.0) & (value_vitality >= 0.65)

    flow_results = []
    for idx in out.index:
        flow_results.append(calculate_size_aware_flow_score(
            out.at[idx, "종목체급"],
            foreign_rank.at[idx],
            pension_rank.at[idx],
            trust_private_rank.at[idx],
            persistence_ratio.at[idx],
            foreign_positive=bool(foreign_positive.at[idx]),
            pension_positive=bool(pension_positive.at[idx]),
            trust_private_positive=bool(trust_private_positive.at[idx]),
            liquidity_ok=bool(liquidity_ok_v5.at[idx]),
            return_details=True,
        ))
    out["체급별수급점수"] = [item["score"] for item in flow_results]
    out["핵심수급주체"] = [item["core_actor"] for item in flow_results]
    out["핵심수급상태"] = ["유지" if item["core_flow_positive"] else "미확인" for item in flow_results]
    out["체급별수급사유"] = [item["reason"] for item in flow_results]

    market_return_5d = float(out["5일수익률"].median()) if not out.empty else 0.0
    market_return_20d = float(out["20일수익률"].median()) if not out.empty else 0.0
    out["시장대비5일(%p)"] = (out["5일수익률"] - market_return_5d).round(2)
    out["시장대비20일(%p)"] = (out["20일수익률"] - market_return_20d).round(2)
    trading_value_rank = avg_value_20d.rank(pct=True).fillna(0.0)
    leadership_results = []
    for idx in out.index:
        leadership_results.append(calculate_market_leadership_score(
            out.at[idx, "시장대비5일(%p)"],
            out.at[idx, "시장대비20일(%p)"],
            trading_value_rank.at[idx],
            trend_quality.at[idx],
            out.at[idx, "20일고점낙폭"],
            return_details=True,
        ))
    out["V5주도성점수"] = [item["score"] for item in leadership_results]
    out["V5주도성사유"] = [item["reason"] for item in leadership_results]

    entry_results = []
    for idx in out.index:
        entry_results.append(evaluate_v5_entry_setup(
            out.at[idx, "20일수익률"],
            gap.at[idx] - 100.0,
            out.at[idx, "20일고점낙폭"],
            out.at[idx, "20일전고점돌파율"],
            value_vitality.at[idx],
            rsi.at[idx],
            bool(trend_up.at[idx]),
            out.at[idx, "체급별수급점수"],
            return_details=True,
        ))
    out["V5진입상태"] = [item["setup"] for item in entry_results]
    out["V5진입확인"] = [item["passed"] for item in entry_results]
    out["V5진입품질"] = [item["quality_score"] for item in entry_results]
    out["V5진입사유"] = [item["reason"] for item in entry_results]
    qualitative = _num("정성점수", 50.0)
    qualitative_adjustment = ((qualitative - 50.0) * 0.1).clip(-5.0, 5.0)
    disclosure_adjustment = _num("V5공시보정", 0.0).clip(-10.0, 6.0)
    out["V5종합점수"] = (
        out["체급별수급점수"] * 0.45
        + out["V5주도성점수"] * 0.35
        + out["V5진입품질"] * 0.15
        + qualitative_adjustment
        + disclosure_adjustment
    ).clip(0.0, 100.0).round(2)

    risk_label = "RiskOff" if current_vix >= 28 else ("Neutral" if current_vix >= 22 else "RiskOn")
    out["시장위험레버"] = risk_label

    trend_ok = trend_up & aligned_trend & (trend_quality >= 55)
    severe_downtrend = (
        (trend_quality < 45)
        | (gap < 97)
        | ((ma10 < ma20) & (trend_quality < 60))
        | ((~trend_up) & (trend_quality < 60))
    )

    liquidity_ok = (avg_value_20d >= 100) & (value_vitality >= 0.65)
    large_liquid_leader = (
        (out["종목체급"] == "대형")
        & (avg_value_20d >= 500)
        & (trend_quality >= 60)
        & (out["주도주점수"] >= 58)
    )
    leader_pullback = (
        large_liquid_leader
        & trend_ok
        & liquidity_ok
        & gap.between(97, 108)
        & rsi.between(45, 72)
    )
    leader_breakout = (
        large_liquid_leader
        & trend_ok
        & liquidity_ok
        & gap.between(102, 114)
        & rsi.between(50, 82)
        & (value_vitality >= 0.8)
    )
    pullback = (
        gap.between(97, 106)
        & rsi.between(45, 68)
        & trend_ok
        & liquidity_ok
        & ((pension > 0) | (p5 > 0) | (p10 > 0) | ((out["수급품질점수"] >= 25) & large_liquid_leader))
        & turn.between(2.5, 18)
    )
    breakout = (
        gap.between(103, 112)
        & rsi.between(55, 82)
        & trend_ok
        & liquidity_ok
        & (vol >= 115)
        & ((turn >= 4) | large_liquid_leader)
        & ((pension > 0) | ((trust > 0) & (pef > 0)) | ((out["수급품질점수"] >= 28) & large_liquid_leader))
    )
    overheated = (gap > 112) | (rsi > 84) | (turn > 24)
    breakdown = severe_downtrend | (gap < 95) | (rsi < 40) | ((pension < 0) & (trust < 0) & (pef < 0))

    entry_type = pd.Series("관찰", index=out.index, dtype="object")
    entry_type.loc[pullback] = "눌림목"
    entry_type.loc[breakout & ~pullback] = "돌파"
    entry_type.loc[leader_pullback] = "주도눌림"
    entry_type.loc[leader_breakout & ~leader_pullback] = "주도돌파"
    entry_type.loc[overheated] = "과열주의"
    entry_type.loc[breakdown] = "회피"
    if risk_label == "RiskOff":
        entry_type.loc[entry_type.isin(["돌파", "주도돌파"])] = "관찰"
    elif risk_label == "Neutral":
        entry_type.loc[breakout & (out["기관동행점수"] < 8) & ~leader_breakout] = "관찰"
    out["진입유형"] = entry_type
    out["전략슬리브"] = np.select(
        [out["진입유형"].isin(["주도눌림", "주도돌파"]), out["진입유형"].isin(["눌림목", "돌파"])],
        ["주도대형", "수급스윙"],
        default="관찰",
    )

    entry_bonus = pd.Series(0.0, index=out.index)
    entry_bonus.loc[out["진입유형"] == "눌림목"] = 7.0
    entry_bonus.loc[out["진입유형"] == "돌파"] = 5.0
    entry_bonus.loc[out["진입유형"] == "주도눌림"] = 7.5
    entry_bonus.loc[out["진입유형"] == "주도돌파"] = 6.0
    entry_bonus.loc[out["진입유형"] == "과열주의"] = -7.0
    entry_bonus.loc[out["진입유형"] == "회피"] = -18.0
    trend_penalty = pd.Series(0.0, index=out.index)
    trend_penalty.loc[~aligned_trend] -= 18.0
    trend_penalty.loc[trend_quality < 55] -= 6.0
    trend_penalty.loc[trend_quality < 45] -= 8.0
    trend_bonus = ((trend_quality - 55.0) / 9.0).clip(lower=0.0, upper=5.0)
    liquidity_swing_penalty = pd.Series(0.0, index=out.index)
    liquidity_swing_penalty.loc[avg_value_20d < 100] = 10.0
    liquidity_swing_penalty.loc[(avg_value_20d >= 100) & (avg_value_20d < 200)] = 4.0
    risk_penalty = 0.0 if risk_label == "RiskOn" else (2.5 if risk_label == "Neutral" else 7.0)
    out["스윙우선순위"] = (
        ai * 0.58
        + out["기관동행점수"] * 0.85
        + out["주도주점수"] * 0.16
        + entry_bonus
        + trend_bonus
        + trend_penalty
        - liquidity_swing_penalty
        - neg_news.clip(lower=0) * 1.2
        - risk_penalty
    ).clip(0, 100).round(2)

    comments = []
    sell_checks = []
    for _, row in out.iterrows():
        et = str(row.get("진입유형", "관찰"))
        parts = []
        if float(row.get("연기금10일강도(%)", 0.0)) > 0:
            parts.append("연기금 10일 순매수")
        if float(row.get("수급품질점수", 0.0)) >= 30:
            parts.append("거래대금 대비 수급 양호")
        if float(row.get("주도주점수", 0.0)) >= 60:
            parts.append("대형 주도주 조건")
        if float(row.get("기관동행점수", 0.0)) >= 8:
            parts.append("기관 동행")
        if et == "눌림목":
            parts.append("20일선 부근 눌림")
        elif et == "돌파":
            parts.append("거래량 동반 돌파")
        elif et == "주도눌림":
            parts.append("대형 주도주 눌림")
        elif et == "주도돌파":
            parts.append("대형 주도주 돌파")
        elif et == "과열주의":
            parts.append("이격/RSI 과열")
        elif et == "회피":
            parts.append("역배열/추세 훼손")
        elif not bool(row.get("정배열", True)) or float(row.get("추세품질점수", 50.0)) < 55:
            parts.append("정배열 확인 전")
        comments.append(" · ".join(parts) if parts else "추가 확인 필요")

        if et == "회피":
            sell_checks.append("매도/제외")
        elif float(row.get("연기금5일강도(%)", 0.0)) < 0 and float(row.get("연기금10일강도(%)", 0.0)) < 0:
            sell_checks.append("수급훼손")
        elif not bool(row.get("정배열", True)) or float(row.get("추세품질점수", 50.0)) < 45:
            sell_checks.append("추세훼손")
        elif float(row.get("이격도(%)", 100.0)) < 97:
            sell_checks.append("추세점검")
        elif et == "과열주의":
            sell_checks.append("익절/추격주의")
        else:
            sell_checks.append("보유/관찰")
    out["진입코멘트"] = comments
    out["매도점검"] = sell_checks

    out["V5추천상태"] = "관찰"
    v5_risk = out["매도점검"].astype(str).str.contains("매도|제외|훼손|축소|주의|청산|이탈", regex=True, na=False)
    if "V5공시차단" in out.columns:
        v5_disclosure_blocked = out["V5공시차단"].fillna(False).astype(bool)
    else:
        v5_disclosure_blocked = pd.Series(False, index=out.index, dtype=bool)
    v5_eligible = (
        out["V5진입확인"].astype(bool)
        & (out["체급별수급점수"] >= 55.0)
        & (out["V5주도성점수"] >= 55.0)
        & liquidity_ok_v5
        & ~v5_risk
        & ~v5_disclosure_blocked
        & (risk_label != "RiskOff")
    )
    out.loc[v5_risk | (~liquidity_ok_v5) | v5_disclosure_blocked, "V5추천상태"] = "제외"
    out.loc[v5_eligible, "V5추천상태"] = "통과"
    out["V5추천사유"] = out.apply(
        lambda row: (
            f"{row.get('핵심수급주체', '-')} 수급 {row.get('체급별수급점수', 0):.1f} · "
            f"주도성 {row.get('V5주도성점수', 0):.1f} · {row.get('V5진입상태', '관찰')} · "
            f"공시 {row.get('V5공시위험', '중립')}"
        ),
        axis=1,
    )
    if v5_eligible.any():
        v5_pool = out[v5_eligible].sort_values("V5종합점수", ascending=False)
        selected_v5 = []
        selected_themes = set()
        for idx, row in v5_pool.iterrows():
            theme = str(row.get("테마", row.get("섹터", "")) or "").split(";")[0].strip()
            if theme and theme in selected_themes:
                continue
            selected_v5.append(idx)
            if theme:
                selected_themes.add(theme)
            if len(selected_v5) >= int(max_buy_candidates):
                break
        out.loc[v5_eligible, "V5추천상태"] = "통과대기"
        if selected_v5:
            out.loc[selected_v5, "V5추천상태"] = "추천"

    out["매수후보"] = "관찰"
    eligible = out[out["진입유형"].isin(["눌림목", "돌파", "주도눌림", "주도돌파"]) & (out["스윙우선순위"] >= 42)].copy()
    eligible = eligible.sort_values("스윙우선순위", ascending=False)
    picked = []
    used_themes = set()
    def _try_pick(frame, limit=1):
        nonlocal picked, used_themes
        for idx, row in frame.iterrows():
            if idx in picked:
                continue
            theme = str(row.get("테마", row.get("섹터", "")) or "").split(";")[0].strip()
            if theme and theme in used_themes:
                continue
            picked.append(idx)
            if theme:
                used_themes.add(theme)
            if len(picked) >= int(max_buy_candidates) or len(picked) >= int(limit):
                break

    if int(max_buy_candidates) >= 2:
        leader_pool = eligible[eligible["진입유형"].isin(["주도눌림", "주도돌파"])].sort_values(
            ["주도주점수", "스윙우선순위"], ascending=[False, False]
        )
        supply_pool = eligible[~eligible["진입유형"].isin(["주도눌림", "주도돌파"])].sort_values(
            ["스윙우선순위", "수급품질점수"], ascending=[False, False]
        )
        _try_pick(leader_pool, limit=1)
        if len(picked) < int(max_buy_candidates):
            _try_pick(supply_pool, limit=int(max_buy_candidates))
    for idx, row in eligible.iterrows():
        if len(picked) >= int(max_buy_candidates):
            break
        if idx in picked:
            continue
        theme = str(row.get("테마", row.get("섹터", "")) or "").split(";")[0].strip()
        if theme and theme in used_themes:
            continue
        picked.append(idx)
        if theme:
            used_themes.add(theme)
        if len(picked) >= int(max_buy_candidates):
            break
    if picked:
        out.loc[picked, "매수후보"] = "신규후보"
    out.loc[out["진입유형"] == "회피", "매수후보"] = "제외"
    order_map = {"신규후보": 0, "관찰": 1, "제외": 2}
    out["_swing_candidate_order"] = out["매수후보"].map(order_map).fillna(1)
    out = out.sort_values(["_swing_candidate_order", "스윙우선순위", "AI수급점수"], ascending=[True, False, False])
    return out.drop(columns=["_swing_candidate_order"], errors="ignore")


def resolve_max_buy_candidates(current_vix=20.0):
    try:
        vix = float(current_vix)
    except Exception:
        vix = 20.0
    if vix >= 28:
        return 1
    if vix <= 20:
        return 3
    return 2


def write_daily_swing_candidates(df_final, today_date):
    cols = [
        "날짜", "종목명", "종목코드", "테마", "매수후보", "진입유형", "스윙우선순위",
        "전략슬리브", "기관동행점수", "수급품질점수", "주도주점수", "수급흡수율", "종목체급", "20일평균거래대금(억)",
        "연기금5일강도(%)", "연기금10일강도(%)", "진입코멘트", "매도점검",
        "현재가", "AI수급점수", "신호등급",
    ]
    if df_final.empty:
        return
    out = df_final[df_final.get("매수후보", "관찰").isin(["신규후보", "관찰"])].head(12).copy()
    out["날짜"] = str(today_date)
    for c in cols:
        if c not in out.columns:
            out[c] = None
    write_table_dual(out[cols], "daily_candidates.csv", index=False, encoding="utf-8-sig")


def _load_cached_target_stock_list():
    """외부 종목 목록 수집 장애 시 마지막 정상 universe를 복구한다."""
    if not csv_exists("data.csv"):
        return pd.DataFrame(columns=TARGET_STOCK_COLUMNS)

    try:
        cached = read_table_prefer_db("data.csv")
    except Exception as e:
        print(f"[WARN] 캐시 종목 목록 로드 실패: {e}")
        return pd.DataFrame(columns=TARGET_STOCK_COLUMNS)

    if cached is None or cached.empty:
        return pd.DataFrame(columns=TARGET_STOCK_COLUMNS)

    cached = cached.copy()
    for col in TARGET_STOCK_COLUMNS:
        if col not in cached.columns:
            cached[col] = 0 if col in {'현재가', '등락률', '시가총액', 'PER', 'ROE'} else ''
    cached['종목코드'] = cached['종목코드'].astype(str).str.replace(r'\.0$', '', regex=True).str.zfill(6)
    cached['시가총액'] = pd.to_numeric(cached['시가총액'], errors='coerce').fillna(0)
    cached = cached[cached['시가총액'] > 0]
    cached = cached.drop_duplicates(subset=['종목코드'], keep='first')
    return cached[TARGET_STOCK_COLUMNS].sort_values('시가총액', ascending=False).reset_index(drop=True)


def get_target_stock_list(checked_at=None, trade_date=None):
    cached = _load_cached_target_stock_list()
    target, source_result = fetch_kis_master_universe(
        requests.get,
        cached=cached,
        min_market_cap=8_000,
    )
    primary_ok = bool(source_result.get("ok")) and not target.empty
    if primary_ok:
        print(f"[INFO] {source_result.get('message')}")
    elif not cached.empty:
        target = cached
        print(
            "::error title=Stock universe fallback::"
            f"KIS 공식 종목 마스터 수집 실패. 캐시 종목군 {len(cached):,}개를 사용합니다. "
            f"원인: {source_result.get('message', '-')}"
        )
    else:
        raise RuntimeError(
            "KIS 공식 종목 마스터 수집과 캐시 복구가 모두 실패했습니다. "
            f"원인: {source_result.get('message', '-')}"
        )

    health = {
        "상태": "ok" if primary_ok else "fallback_once",
        "소스": source_result.get("source", "KIS_MASTER") if primary_ok else "CACHE",
        "fallback사용": not primary_ok,
        "연속실패거래일": 0 if primary_ok else 1,
        "종목수": len(target),
        "메시지": source_result.get("message", ""),
    }
    if checked_at is not None and trade_date is not None:
        health = record_source_health(
            checked_at=checked_at,
            trade_date=trade_date,
            source=health["소스"],
            primary_ok=primary_ok,
            stock_count=len(target),
            message=health["메시지"],
        )
        if health["상태"] == "fallback_blocked":
            print(
                "::error title=Stock universe source blocked::"
                f"공식 종목 마스터 수집이 {health['연속실패거래일']}거래일 연속 실패했습니다."
            )
    target.attrs["source_health"] = health
    return target

def _request_html(url, headers, timeout=4, retries=2):
    for attempt in range(retries + 1):
        try:
            return requests.get(url, headers=headers, timeout=timeout)
        except Exception as e:
            if attempt == retries:
                print(f"⚠️ 요청 실패: {url} ({e})")
                return None

def load_score_trend_safe():
    """머지 충돌/깨진 score_trend.csv를 방어적으로 로드."""
    base_cols = ['종목명', '종목코드', 'AI수급점수', '순위', '날짜']
    optional_cols = [
        '매수후보', '진입유형', '스윙우선순위', '기관동행점수', '수급품질점수', '주도주점수', '수급흡수율',
        '수급지속일수', '종목체급', '전략슬리브', '거래대금활력', '20일평균거래대금(억)',
        '진입코멘트', '매도점검', '테마', '정배열', '추세품질점수', 'MA5', 'MA10', 'MA20', 'AI순위'
    ]
    if not csv_exists("score_trend.csv"):
        return pd.DataFrame(columns=base_cols)
    try:
        df = read_table_prefer_db("score_trend.csv", dtype={"종목코드": str})
    except Exception:
        raise RuntimeError("score_trend_existing_snapshot_unreadable") from None
    if df is None or df.empty:
        raise RuntimeError("score_trend_existing_snapshot_invalid")
    df = df.copy()

    df.columns = [str(c).replace('\ufeff', '').strip() for c in df.columns]
    bad_cols = [c for c in df.columns if any(x in str(c) for x in ["<<<<<<<", "=======", ">>>>>>>"])]
    if bad_cols or df.columns.duplicated().any() or not {'날짜', '종목명', '종목코드'}.issubset(df.columns):
        raise RuntimeError("score_trend_existing_snapshot_invalid")
    original_rows = len(df)

    marker_pat = r"^(?:<<<<<<<|=======|>>>>>>>)"
    if '날짜' in df.columns:
        df = df[~df['날짜'].astype(str).str.contains(marker_pat, regex=True, na=False)]
    if '종목명' in df.columns:
        df = df[~df['종목명'].astype(str).str.contains(marker_pat, regex=True, na=False)]

    if len(df) != original_rows:
        raise RuntimeError("score_trend_existing_snapshot_invalid")
    for c in base_cols + optional_cols:
        if c not in df.columns:
            df[c] = None
    # Preserve archived V5 fields and future metadata; never recalculate old scores.
    return df

def _score_news_candidate(candidate):
    return _score_news_candidate_base(candidate, include_relevance=False)

def _build_macro_topic_lines(candidates, top_n=5):
    """최근 기사 후보에서 반복 이슈 TopN을 가볍게 추출."""
    if not candidates:
        return []
    now = datetime.now()
    topic_stats = {}
    for item in candidates:
        # 태그가 없는 기사를 '일반'으로 몰아넣으면 일반이 항상 1위를 차지해 정보가 희석됨.
        # 반복 이슈는 의미 태그가 잡힌 기사만 집계한다.
        tags = [t for t in (item.get("tags") or []) if t and t != "일반"]
        if not tags:
            continue
        source = item.get("source", "일반")
        dt = item.get("dt")
        if dt is not None:
            elapsed_days = max(0.0, (now - dt).total_seconds() / 86400.0)
            recency = 1.0 / (1.0 + elapsed_days)
        else:
            recency = 0.4
        for tag in tags:
            stat = topic_stats.setdefault(tag, {"count": 0, "sources": set(), "recency_sum": 0.0})
            stat["count"] += 1
            stat["sources"].add(source)
            stat["recency_sum"] += recency

    ranked = []
    for tag, st in topic_stats.items():
        avg_recency = st["recency_sum"] / max(1, st["count"])
        score = (st["count"] * 1.0) + (len(st["sources"]) * 0.7) + (avg_recency * 2.0)
        ranked.append((score, tag, st["count"], len(st["sources"]), avg_recency))
    ranked.sort(reverse=True)

    lines = []
    for _, tag, cnt, src_cnt, avg_recency in ranked[:top_n]:
        lines.append(f"- 반복이슈: {tag} | 빈도 {cnt}건 | 출처 {src_cnt}곳 | 최신성 {avg_recency*100:.0f}")
    return lines

def _parse_short_yy_mm_dd(text):
    """네이버 리서치 날짜(예: 26.04.14)를 datetime으로 변환."""
    txt = _normalize_text(text).replace(".", "-")
    m = re.match(r"^(\d{2})-(\d{2})-(\d{2})$", txt)
    if not m:
        return None
    yy, mm, dd = int(m.group(1)), int(m.group(2)), int(m.group(3))
    yyyy = 2000 + yy if yy < 70 else 1900 + yy
    try:
        return datetime(yyyy, mm, dd)
    except Exception:
        return None

def _normalize_stock_code_6(stock_code):
    s = str(stock_code or "").strip()
    if s.isdigit() and len(s) <= 6:
        return s.zfill(6)
    return s if len(s) == 6 else ""

def _fetch_dart_list_json_pages(corp_code, api_key, bgn_de, end_de, pblntf_ty=None):
    """DART list.json 전체 페이지 수집. 실패 시 None."""
    url = "https://opendart.fss.or.kr/api/list.json"
    merged = []
    page_no = 1
    while True:
        params = {
            "crtfc_key": api_key,
            "corp_code": corp_code,
            "bgn_de": bgn_de,
            "end_de": end_de,
            "page_no": str(page_no),
            "page_count": "100",
        }
        if pblntf_ty:
            params["pblntf_ty"] = pblntf_ty
        try:
            r = requests.get(url, params=params, timeout=15)
            data = r.json()
        except Exception:
            return None
        status = str(data.get("status", ""))
        # DART: 013 = 조회된 데이터 없음(요청은 유효). 이 경우 빈 list로 처리.
        if status == "013":
            return merged
        if status != "000":
            return None
        batch = data.get("list") or []
        merged.extend(batch)
        try:
            total_page = int(data.get("total_page") or 1)
        except Exception:
            total_page = 1
        if page_no >= total_page:
            break
        page_no += 1
    return merged

def _parse_rss_soup(xml_text):
    """환경에 xml parser(lxml)가 없어도 RSS를 파싱할 수 있도록 폴백."""
    try:
        return BeautifulSoup(xml_text, "xml")
    except FeatureNotFound:
        return BeautifulSoup(xml_text, "html.parser")

def _get_recent_disclosures_naver(stock_code, stock_name, max_items=3):
    """네이버 금융 공시 페이지에서 최근 공시 (기존 로직)."""
    headers = {'User-Agent': 'Mozilla/5.0'}
    url = f"https://finance.naver.com/item/news_notice.naver?code={stock_code}"
    res = _request_html(url, headers=headers, timeout=4, retries=1)
    if res is None:
        return []
    try:
        res.encoding = res.apparent_encoding or "utf-8"
        soup = BeautifulSoup(res.text, "html.parser")
        rows = soup.select("table tr")
        cutoff_dt = datetime.now() - timedelta(days=10)
        items = []

        for tr in rows:
            a_tag = tr.select_one("a[href*='news_notice_read']")
            if not a_tag:
                continue
            tds = tr.select("td")
            date_text = _normalize_text(tds[-1].text if tds else "")
            try:
                dt = datetime.strptime(date_text, "%Y.%m.%d")
            except Exception:
                dt = None
            if dt is not None and dt < cutoff_dt:
                continue
            title = _normalize_text(a_tag.text)
            if title:
                items.append(f"{stock_name} 공시: {title} ({date_text})")
            if len(items) >= max_items:
                break
        return items
    except Exception as e:
        print(f"⚠️ 공시 수집 실패 [{stock_name}]: {e}")
        return []

def get_recent_disclosures(stock_code, stock_name, max_items=3):
    """DART Open API 우선, 실패 시 네이버 금융 공시 크롤링 Fallback."""
    sc6 = _normalize_stock_code_6(stock_code)
    dart_key = resolve_dart_api_key()
    dart_map = load_dart_stock_to_corp_map()
    corp_code = dart_map.get(sc6) if sc6 and dart_map else None

    if dart_key and corp_code:
        today = datetime.now().date()
        end_de = today.strftime("%Y%m%d")
        bgn_de = (today - timedelta(days=14)).strftime("%Y%m%d")
        # 유형 필터를 생략해 주요사항·발행·지분·거래소·정기공시를 한 번에 받는다.
        # 기존 A/I 두 번 호출보다 호출량은 줄고, 희석·계약해지 같은 중요 공시 누락도 막는다.
        combined = _fetch_dart_list_json_pages(corp_code, dart_key, bgn_de, end_de)
        if combined is not None and combined:
            by_rcept = {}
            for it in combined:
                rno = it.get("rcept_no") or ""
                rdt = str(it.get("rcept_dt") or "")
                nm = str(it.get("report_nm") or "").strip()
                if not nm:
                    continue
                key = rno if rno else f"{rdt}|{nm}"
                prev = by_rcept.get(key)
                if prev is None or (rdt > (prev.get("rcept_dt") or "")):
                    by_rcept[key] = {"report_nm": nm, "rcept_dt": rdt}
            sorted_items = sorted(
                by_rcept.values(),
                key=lambda x: str(x.get("rcept_dt") or ""),
                reverse=True,
            )
            out = []
            for it in sorted_items[:max_items]:
                rdt = str(it.get("rcept_dt") or "")
                nm = it.get("report_nm") or ""
                out.append(f"- [공시] {nm} ({rdt})")
            if out:
                return out

    return _get_recent_disclosures_naver(stock_code, stock_name, max_items=max_items)

def get_recent_analyst_reports(stock_name, max_items=3):
    """네이버 증권 리서치에서 종목 키워드 리포트를 조회합니다."""
    headers = {'User-Agent': 'Mozilla/5.0'}
    url = f"https://finance.naver.com/research/company_list.naver?keyword={requests.utils.quote(stock_name)}"
    res = _request_html(url, headers=headers, timeout=4, retries=1)
    if res is None:
        return []
    try:
        res.encoding = res.apparent_encoding or "utf-8"
        soup = BeautifulSoup(res.text, "html.parser")
        cutoff_dt = datetime.now() - timedelta(days=14)
        items = []
        seen = set()

        for tr in soup.select("table tr"):
            report_tag = tr.select_one("a[href*='/research/company_read.naver']")
            stock_tag = tr.select_one("a[href*='/item/main.naver?code=']")
            if not report_tag:
                continue
            report_title = _normalize_text(report_tag.text)
            report_stock = _normalize_text(stock_tag.text if stock_tag else "")
            if stock_name not in report_stock:
                continue
            tds = tr.select("td")
            date_text = _normalize_text(tds[-2].text if len(tds) >= 2 else "")
            dt = _parse_short_yy_mm_dd(date_text)
            if dt is not None and dt < cutoff_dt:
                continue
            key = f"{report_stock}|{report_title}"
            if key in seen:
                continue
            seen.add(key)
            items.append(f"{report_stock} 리포트: {report_title} ({date_text})")
            if len(items) >= max_items:
                break
        return items
    except Exception as e:
        print(f"⚠️ 리포트 수집 실패 [{stock_name}]: {e}")
        return []

def build_top3_event_context(df_final):
    """Top3 종목의 공시/리포트를 모아 프롬프트 컨텍스트를 구성합니다."""
    if df_final.empty:
        return "데이터 없음"
    top3 = df_final.head(3)[["종목명", "종목코드"]].to_dict("records")
    lines = []
    for row in top3:
        name, code = row["종목명"], row["종목코드"]
        disclosures = get_recent_disclosures(code, name, max_items=3)
        reports = get_recent_analyst_reports(name, max_items=2)
        if not disclosures and not reports:
            lines.append(f"- {name}: 최근 공시/리포트 데이터 없음")
            continue
        for d in disclosures:
            lines.append(f"- {d}")
        for r in reports:
            lines.append(f"- {r}")
    return "\n".join(lines) if lines else "최근 공시/리포트 데이터 없음"

def get_live_macro_and_news():
    tickers = {"KOSPI": "^KS11", "KOSDAQ": "^KQ11", "S&P500": "^GSPC", "NASDAQ": "^IXIC", "환율": "KRW=X", "WTI유": "CL=F", "미 국채(10y)": "^TNX", "VIX": "^VIX"}
    macro_str = ""
    for name, ticker in tickers.items():
        try:
            hist = yf.Ticker(ticker).history(period="2d")
            if len(hist) >= 2:
                curr, prev = hist['Close'].iloc[-1], hist['Close'].iloc[-2]
                if pd.isna(curr) or pd.isna(prev) or float(prev) == 0.0:
                    continue
                change_pct = ((curr - prev) / prev) * 100
                macro_str += f"- {name}: {curr:.2f} ({change_pct:+.2f}%)\n"
        except Exception as e:
            print(f"[WARN] 매크로 지표 수집 실패({name}/{ticker}): {e}")
    
    # 🔥 [기능 업데이트] 네이버 시황 뉴스 제목 + 요약 본문 동시 스크래핑
    news_str = ""
    try:
        headers = {'User-Agent': 'Mozilla/5.0'}
        cutoff_dt = datetime.now() - timedelta(hours=72)
        candidates = []
        signatures = []

        def add_candidate(title, desc="", news_dt=None, source="일반"):
            title = _normalize_text(title)
            desc = _normalize_text(desc)
            if not title:
                return
            signature = _title_signature(title)
            if _is_similar_title(signature, signatures):
                return
            signatures.append(signature)
            tags = _event_tags(f"{title} {desc}")
            candidates.append({
                "title": title,
                "desc": desc,
                "dt": news_dt,
                "source": source,
                "tags": tags
            })

        res = _request_html("https://finance.naver.com/news/mainnews.naver", headers=headers, timeout=4, retries=1)
        if res is not None:
            soup = BeautifulSoup(res.text, 'html.parser')
            subjects = soup.select('.articleSubject a')
            summaries = soup.select('.articleSummary')

            for i in range(min(20, len(subjects))):
                title = _normalize_text(subjects[i].text)
                desc = _normalize_text(summaries[i].text if i < len(summaries) else "")
                add_candidate(title=title, desc=desc, source=_extract_source(title, "네이버금융"))
                if len(candidates) >= 12:
                    break

        # 네이버 금융 검색 fallback (최신성 필터)
        if not candidates:
            fin_res = _request_html("https://finance.naver.com/news/news_search.naver?q=%EC%BD%94%EC%8A%A4%ED%94%BC", headers=headers, timeout=4, retries=1)
            if fin_res is not None:
                soup_fin = BeautifulSoup(fin_res.text, "html.parser")
                for tr in soup_fin.select("table.type5 tr"):
                    t_tag = tr.select_one(".articleSubject a")
                    d_tag = tr.select_one(".wdate")
                    if not t_tag:
                        continue
                    title = _normalize_text(t_tag.get("title") or t_tag.text)
                    dt_text = _normalize_text(d_tag.text if d_tag else "")
                    try:
                        news_dt = datetime.strptime(dt_text, "%Y-%m-%d %H:%M")
                    except Exception:
                        news_dt = None
                    if news_dt is not None and news_dt < cutoff_dt:
                        continue
                    add_candidate(title=title, news_dt=news_dt, source="네이버금융")
                    if len(candidates) >= 12:
                        break

        # 무료 RSS 확장 수집(반복 이슈 계산용)
        if len(candidates) < 40:
            rss_url = "https://news.google.com/rss/search?q=%EC%A6%9D%EC%8B%9C%20OR%20%EC%BD%94%EC%8A%A4%ED%94%BC%20OR%20%EA%B8%88%EB%A6%AC&hl=ko&gl=KR&ceid=KR:ko"
            rss_res = _request_html(rss_url, headers=headers, timeout=5, retries=1)
            if rss_res is not None:
                soup_rss = _parse_rss_soup(rss_res.text)
                for item in soup_rss.select("item")[:40]:
                    title = _normalize_text(item.title.text if item.title else "")
                    pub_date = _normalize_text(item.pubDate.text if item.pubDate else "")
                    try:
                        dt = parsedate_to_datetime(pub_date).replace(tzinfo=None)
                    except Exception:
                        dt = None
                    if dt is not None and dt < cutoff_dt:
                        continue
                    add_candidate(title=title, news_dt=dt, source="GoogleNewsRSS")
                    if len(candidates) >= 40:
                        break

        topic_lines = _build_macro_topic_lines(candidates, top_n=5)
        repeated_topics_text = " ".join(topic_lines)
        final_news = sorted(candidates, key=_score_news_candidate, reverse=True)[:5]
        news_lines = []
        if topic_lines:
            news_lines.append("[반복 핵심 이슈 Top5]")
            news_lines.extend(topic_lines)
            news_lines.append("[최신 뉴스 Top5]")
        for item in final_news:
            tag_text = ",".join(item["tags"][:2]) if item["tags"] else "일반"
            if item["desc"]:
                news_lines.append(f"- 제목: {item['title']} / 내용: {item['desc']} / 출처: {item['source']} / 태그: {tag_text}")
            else:
                news_lines.append(f"- 제목: {item['title']} / 출처: {item['source']} / 태그: {tag_text}")

        # GitHub Actions 로그에서 수집 품질을 바로 확인할 수 있도록 요약 출력
        source_stats = {}
        for item in final_news:
            source_stats[item["source"]] = source_stats.get(item["source"], 0) + 1
        print(f"[INFO] 뉴스 수집 품질: raw={len(candidates)} final={len(final_news)} sources={source_stats}")
        # 반감기 점수(0~100): 최근 기사일수록 높은 점수
        recency_scores = []
        now_dt = datetime.now()
        for item in final_news:
            dt = item.get("dt")
            if dt is None:
                recency_scores.append(40.0)
                continue
            elapsed_days = max(0.0, (now_dt - dt).total_seconds() / 86400.0)
            # half-life = 1일 기준
            decay = 1.0 / (1.0 + elapsed_days)
            recency_scores.append(decay * 100.0)
        macro_recency_score = round(sum(recency_scores) / len(recency_scores), 2) if recency_scores else 50.0

        news_str = "\n".join(news_lines) if news_lines else "- 뉴스 수집 실패"
    except Exception as e:
        print(f"[WARN] 시황 뉴스 수집 실패: {e}")
        news_str = "- 뉴스 수집 실패"
        macro_recency_score = 50.0
        repeated_topics_text = ""
    
    return macro_str, news_str, macro_recency_score, repeated_topics_text


def run_super_parse(months=SUPER_PARSE_DEFAULT_MONTHS, years=None, max_stocks=None):
    months = int(years) * 12 if years else int(months or SUPER_PARSE_DEFAULT_MONTHS)
    months = max(SUPER_PARSE_DEFAULT_MONTHS, min(months, SUPER_PARSE_MAX_YEARS * 12))
    print(f"🧱 [super-parse] 최근 {months}개월 가격/수급 누적 수집을 시작합니다.")

    KST = timezone(timedelta(hours=9))
    now_kst = datetime.now(KST)
    is_eod_updated = (now_kst.hour > 15) or (now_kst.hour == 15 and now_kst.minute >= 40)
    ref_date = now_kst.date() if is_eod_updated else (now_kst - timedelta(days=1)).date()
    while ref_date.weekday() >= 5:
        ref_date = ref_date - timedelta(days=1)
    input_date = ref_date.strftime("%Y%m%d")
    try:
        reference = load_scraper_reference(now_kst)
    except (OSError, ValueError):
        print("[price] provisional: reviewed KRX input was rejected")
        return
    if reference is None:
        print("[price] provisional: reviewed KRX input is unavailable")
        return
    _, price_evidence, official_bars = reference

    migrate_csv_to_sqlite_once([
        ("data", "data.csv"),
        ("score_trend", "score_trend.csv"),
        ("replay_score_trend", "replay_score_trend.csv"),
        ("swing_trades", "swing_trades.csv"),
        ("swing_performance", "swing_performance.csv"),
    ])

    token = get_kis_access_token()
    kis_app_key, kis_app_secret = resolve_kis_credentials()
    if not token or not kis_app_key or not kis_app_secret:
        print("❌ KIS 인증 정보가 유효하지 않아 super-parse를 중단합니다.")
        return

    df_target = get_target_stock_list()
    if df_target.empty:
        print("❌ 수집 대상 종목이 없어 super-parse를 중단합니다.")
        return
    if max_stocks:
        df_target = df_target.head(int(max_stocks))
        print(f"🧪 테스트 제한: 상위 {len(df_target)}개 종목만 수집합니다.")

    cutoff = (now_kst - timedelta(days=months * 31)).date()
    print(f"   - 기준일: {input_date} / 컷오프: {cutoff.strftime('%Y%m%d')}")
    max_pages = max(1, min(28, int((months * 22 + 29) // 30) + 2))
    print(f"   - 종목당 최대 {max_pages}회 backfill 호출")
    headers = {
        "authorization": f"Bearer {token}",
        "appkey": kis_app_key,
        "appsecret": kis_app_secret,
        "tr_id": "FHPTJ04160001",
        "custtype": "P",
    }
    url_kis = f"{URL_BASE}/uapi/domestic-stock/v1/quotations/investor-trade-by-stock-daily"

    history_rows = []
    empty_response_count = 0
    failed_response_count = 0
    total_page_dates = 0
    for idx, row in enumerate(df_target.itertuples(), start=1):
        code = getattr(row, "종목코드")
        name = getattr(row, "종목명")
        try:
            rows, empty_pages, failed_pages, page_dates = _collect_kis_history_backfill(
                name, code, url_kis, headers, input_date, cutoff, max_pages,
                official_bars=official_bars, price_evidence=price_evidence,
            )
            history_rows.extend(rows)
            empty_response_count += empty_pages
            failed_response_count += failed_pages
            total_page_dates += page_dates
            if idx % 25 == 0:
                print(f"   - {idx}/{len(df_target)} 종목 수집 중... 누적 원천일자 {total_page_dates:,}개")
            time.sleep(0.05)
        except Exception as e:
            print(f"[WARN] super-parse 수집 실패({name}/{code}): {e}")

    if not history_rows:
        print(f"[INFO] 빈 응답 종목 수: {empty_response_count}, 실패 응답 종목 수: {failed_response_count}")
        print("❌ super-parse로 추가 수집된 데이터가 없습니다.")
        return

    merged_history = merge_history_snapshot(pd.DataFrame(history_rows), REGULAR_HISTORY)
    write_table_dual(merged_history, REGULAR_HISTORY, index=False, encoding="utf-8-sig")
    trades, perf = build_swing_backtest_files()
    print(
        f"✅ super-parse 완료: history {len(merged_history):,}행, "
        f"trades {len(trades):,}행, performance {len(perf):,}행"
    )

def run_scraper(manual_full_parse=False):
    print("🚀 수집기 봇 가동 시작 (V40.4 기관 수급 눌림목 최적화 & 백테스트 방어)...")
    KST = timezone(timedelta(hours=9))
    now_kst = datetime.now(KST)
    try:
        reference = load_scraper_reference(now_kst)
    except (OSError, ValueError):
        print("[price] provisional: reviewed KRX input was rejected")
        return
    if reference is None:
        print("[price] provisional: reviewed KRX input is unavailable")
        return
    reference_sha, price_evidence, official_bars = reference

    is_eod_updated = (now_kst.hour > 15) or (now_kst.hour == 15 and now_kst.minute >= 40)
    ref_date = now_kst.date() if is_eod_updated else (now_kst - timedelta(days=1)).date()
    # 주말에는 직전 영업일(금요일) 기준으로 캐시/수집 일자를 맞춤
    while ref_date.weekday() >= 5:
        ref_date = ref_date - timedelta(days=1)
    target_kis_date = ref_date.strftime("%Y%m%d")
    # 성과/트렌드 기록일은 실제 거래 기준일(ref_date)로 고정해 주말 실행 시 날짜 왜곡을 방지
    today_date = ref_date.strftime("%Y-%m-%d")
    target_source_health = {}
    if not any(day == today_date for _, day in official_bars):
        print(f"[price] provisional: no KRX regular-session evidence for {today_date}")
        return

    migrate_csv_to_sqlite_once([
        ("data", "data.csv"),
        ("score_trend", "score_trend.csv"),
        ("performance_trend", "performance_trend.csv"),
        ("theme_suggestions", "theme_suggestions.csv"),
        ("theme_quality_trend", "theme_quality_trend.csv"),
        ("dart_map", "dart_map.csv"),
        ("theme_map", "theme_map.csv"),
    ])

    try:
        vix_hist = yf.Ticker("^VIX").history(period="1d")
        current_vix = float(vix_hist['Close'].iloc[-1])
    except:
        current_vix = 15.0 
    
    regime = "공포/하락장 (안전제일 눌림목 & 펀더멘털 방어)" if current_vix >= 25 else "평온/강세장 (핫섹터 폭발적 모멘텀)"
    print(f"🌍 실시간 VIX 지수: {current_vix:.2f} ➔ [{regime}] 가동")
    macro_str_for_scoring, news_str_for_scoring, macro_recency_score, repeated_topics_text = get_live_macro_and_news()

    already_fetched_kis = False
    cached = read_table_prefer_db("data.csv") if csv_exists("data.csv") else pd.DataFrame()
    if not cached.empty and {"price_date", "price_finality", "price_input_sha256"} <= set(cached):
        already_fetched_kis = (cached["price_date"].eq(today_date).all()
                               and cached["price_finality"].eq(CONFIRMED).all()
                               and cached["price_input_sha256"].eq(reference_sha).all())

    force_full_parse = False
    if csv_exists("data.csv"):
        df_check = read_table_prefer_db("data.csv")
        if '추세상승' not in df_check.columns:
            force_full_parse = True
            print("⚠️ 기존 데이터에 [추세상승] 정보가 없습니다. 새로운 로직 적용을 위해 1회 한투 API를 강제 호출합니다.")
    if manual_full_parse:
        force_full_parse = True
        print("🛠️ 수동 강제 옵션(--full-parse)으로 풀 파싱 모드를 실행합니다.")

    history_lookback_days = FULL_PARSE_LOOKBACK_DAYS if force_full_parse else MIN_SIGNAL_SESSIONS

    is_test_mode = False # 🔥 테스트 모드 여부를 감지하는 플래그 설정

    # ==========================================
    # 1. 슈퍼 캐시 모드 (테스트 모드)
    # ==========================================
    if already_fetched_kis and csv_exists("data.csv") and not force_full_parse:
        is_test_mode = True # KIS API를 스킵하는 테스트 워크플로우임을 확정
        print(f"⚡ [슈퍼 캐시 모드] 기준일({target_kis_date}) 수급 데이터 존재 확인. KIS API를 스킵합니다.")
        
        df_target = get_target_stock_list(checked_at=now_kst, trade_date=today_date)
        target_source_health = df_target.attrs.get("source_health", {})
        df_final = cached

        updated_rows = []
        for idx, row in df_final.iterrows():
            row_dict = row.to_dict()
            # KIS 종목 마스터의 기준가는 실시간 현재가가 아니다.
            # 같은 거래일 재실행에서는 이미 저장된 최신 KIS 종가를 유지한다.
            live_info = pd.DataFrame()
            
            old_price = row_dict.get('현재가', 1)
            old_gap = row_dict.get('이격도(%)', 100)
            new_gap = old_gap
            
            if not live_info.empty:
                new_price = live_info.iloc[0]['현재가']
                new_gap = old_gap * (new_price / old_price) if old_price > 0 else old_gap
                
                row_dict['현재가'] = new_price
                row_dict['등락률'] = live_info.iloc[0]['등락률']
                row_dict['시가총액'] = live_info.iloc[0]['시가총액']
                row_dict['PER'] = live_info.iloc[0]['PER']
                row_dict['ROE'] = live_info.iloc[0]['ROE']
                row_dict['이격도(%)'] = new_gap

            is_ma20_rising_flag = row_dict.get('추세상승', True)
            dip_buying_ratio = float(row_dict.get('음봉매집률', 0.0))

            quant_score = calculate_dynamic_score(
                f_str=row_dict.get('외인강도(%)', 0), p_str=row_dict.get('연기금강도(%)', 0),
                t_str=row_dict.get('투신강도(%)', 0), pef_str=row_dict.get('사모강도(%)', 0),
                vol_surge=row_dict.get('거래급증(%)', 0), rsi_val=row_dict.get('RSI', 50),
                gap_20=new_gap, foreign_streak=row_dict.get('외인연속', 0),
                pension_streak=row_dict.get('연기금연속', 0), 
                turnover_rate=row_dict.get('손바뀜(%)', 0), 
                is_ma20_rising=is_ma20_rising_flag, 
                per_val=row_dict.get('PER', 0), roe_val=row_dict.get('ROE', 0), 
                current_vix=current_vix,
                dip_buying_ratio=dip_buying_ratio
            )
            theme_name = resolve_theme_label(row_dict.get('종목코드', ''), row_dict.get('종목명', ''), row_dict.get('섹터', '분류안됨'))
            qual_score, qual_details = calculate_qualitative_score(
                sector_name=theme_name,
                per_val=row_dict.get('PER', 0),
                roe_val=row_dict.get('ROE', 0),
                foreign_streak=row_dict.get('외인연속', 0),
                pension_streak=row_dict.get('연기금연속', 0),
                macro_news_text=news_str_for_scoring,
                macro_recency_score=macro_recency_score,
                repeated_topics_text=repeated_topics_text,
                return_details=True
            )
            final_score, qual_adj, score_mode = blend_quant_qual_score(quant_score, qual_score, current_vix)
            row_dict['Quant점수'] = int(round(quant_score))
            row_dict['정성점수'] = round(qual_score, 2)
            row_dict['정성보정치'] = qual_adj
            row_dict['점수모드'] = score_mode
            row_dict['AI수급점수'] = final_score
            row_dict['테마'] = theme_name
            row_dict['뉴스테마가점'] = qual_details.get("theme_boost_applied", 0.0)
            row_dict['뉴스톤계수'] = qual_details.get("theme_tone_mult", 0.0)
            row_dict['뉴스부정키워드수'] = qual_details.get("negative_hits", 0)
            updated_rows.append(row_dict)

        df_final = pd.DataFrame(updated_rows).sort_values('AI수급점수', ascending=False)
        
        eval_msg = "⚡ (슈퍼 캐시 모드로 재산출된 랭킹입니다.)\n\n"
            
    # ==========================================
    # 2. 풀 파싱 모드 (정규 수집)
    # ==========================================
    else:
        print("📥 [풀 파싱 모드] 새로운 수급 데이터 및 추세 정보를 KIS API로부터 수집합니다.")
        df_target = get_target_stock_list(checked_at=now_kst, trade_date=today_date)
        target_source_health = df_target.attrs.get("source_health", {})
        token = get_kis_access_token()
        kis_app_key, kis_app_secret = resolve_kis_credentials()
        if not token or not kis_app_key or not kis_app_secret:
            print("❌ KIS 인증 정보가 유효하지 않아 풀 파싱을 중단합니다.")
            return
        headers = {"authorization": f"Bearer {token}", "appkey": kis_app_key, "appsecret": kis_app_secret, "tr_id": "FHPTJ04160001", "custtype": "P"}
        url_kis = f"{URL_BASE}/uapi/domestic-stock/v1/quotations/investor-trade-by-stock-daily"

        data_list, history_list = [], []
        signal_dates = sorted({day for _, day in official_bars if day <= today_date})[-MIN_SIGNAL_SESSIONS:]

        for i, row in enumerate(df_target.itertuples()):
            code, name, prpr, marcap = row.종목코드, row.종목명, row.현재가, row.시가총액
            reference_price = prpr
            daily_return = row.등락률
            sector_name = "분류안됨"
            try:
                res_nv = requests.get(f"https://finance.naver.com/item/main.naver?code={code}", headers={'User-Agent': 'Mozilla/5.0'}, timeout=5)
                sector_tag = BeautifulSoup(res_nv.text, 'html.parser').select_one('div.trade_compare h4.h_sub a')
                if sector_tag: sector_name = sector_tag.text.strip()
            except Exception as e:
                print(f"[WARN] 섹터 수집 실패({name}/{code}): {e}")
            theme_name = resolve_theme_label(code, name, sector_name)

            params = {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code, "FID_INPUT_DATE_1": target_kis_date, "FID_ORG_ADJ_PRC": "", "FID_ETC_CLS_CODE": ""}
            
            try:
                res = requests.get(url_kis, headers=headers, params=params, timeout=5)
                f_amt_sum, p_amt_sum, t_amt_sum, pef_amt_sum = 0, 0, 0, 0
                foreign_streak, pension_streak, f_buying, p_buying = 0, 0, True, True  
                closes, volumes, trade_values, vol_tr_sum_5d = [], [], [], 0 

                now_observed = datetime.now(KST).isoformat()
                payload = res.json()
                bound = bind_regular_days(code, payload.get('output2', []), official_bars,
                                          today_date, history_lookback_days) if (
                                              res.status_code == 200 and payload.get('rt_cd') == "0") else []
                if (len(bound) < MIN_SIGNAL_SESSIONS
                        or [day for _, day, _ in bound[:MIN_SIGNAL_SESSIONS]] != signal_dates[::-1]):
                    continue
                daily_list = [daily for daily, _, _ in bound]
                for idx, (daily, day, bar) in enumerate(bound):
                    history_list.append(history_row_from_kis_daily(
                        name, code, daily, day, bar, price_evidence, now_observed))
                    if idx < 20:
                        close_prc, vol = float(bar['close']), float(bar['volume'])
                        trade_value = vol * close_prc
                        closes.append(close_prc)
                        volumes.append(vol)
                        trade_values.append(trade_value)
                        f_amt_sum += safe_api_float(daily.get('frgn_ntby_qty')) * close_prc
                        p_amt_sum += safe_api_float(daily.get('fund_ntby_qty')) * close_prc
                        t_amt_sum += safe_api_float(daily.get('ivtr_ntby_qty')) * close_prc
                        pef_amt_sum += safe_api_float(daily.get('pe_fund_ntby_vol')) * close_prc
                        if idx < 5:
                            vol_tr_sum_5d += trade_value

                if closes and closes[0] > 0:
                    prpr = closes[0]
                    if reference_price > 0 and marcap > 0:
                        marcap = marcap * (prpr / reference_price)
                if len(closes) >= 2 and closes[1] > 0:
                    daily_return = ((closes[0] / closes[1]) - 1.0) * 100.0

                for daily in daily_list:
                    f_qty, p_qty = safe_api_float(daily.get('frgn_ntby_qty')), safe_api_float(daily.get('fund_ntby_qty'))
                    if f_buying:
                        if f_qty > 0: foreign_streak += 1
                        else: f_buying = False
                    if p_buying:
                        if p_qty > 0: pension_streak += 1
                        else: p_buying = False
                    if not f_buying and not p_buying: break

                ma20 = sum(closes) / len(closes) if closes else prpr
                gap_20, marcap_won = (prpr / ma20) * 100 if ma20 else 100, marcap * 100_000_000 
                f_str, p_str, t_str, pef_str = [(amt / marcap_won) * 100 if marcap_won else 0 for amt in (f_amt_sum, p_amt_sum, t_amt_sum, pef_amt_sum)]
                turnover_rate = (vol_tr_sum_5d / marcap_won) * 100 if marcap_won else 0 
                avg_value_5d = (sum(trade_values[:5]) / min(5, len(trade_values)) / 100_000_000) if trade_values else 0
                avg_value_20d = (sum(trade_values[:20]) / min(20, len(trade_values)) / 100_000_000) if trade_values else 0
                today_value = (trade_values[0] / 100_000_000) if trade_values else 0
                value_vitality = (avg_value_5d / avg_value_20d) if avg_value_20d > 0 else 0
                
                rsi_val = calculate_rsi(closes[::-1])
                trend_quality = calculate_trend_quality(closes)
                if len(volumes) > 1:
                    past_vols = volumes[1:6]
                    avg_vol = sum(past_vols) / len(past_vols) if past_vols else 0
                    vol_surge = (volumes[0] / avg_vol * 100) if avg_vol > 0 else 0
                else:
                    vol_surge = 0

                is_ma20_rising = bool(trend_quality["score"] >= 55 and trend_quality["ma5"] >= trend_quality["ma20"])

                # V41.1 눌림목 핵심 지표 계산(음봉 매집률)
                dip_buying_ratio = 0.0
                if len(closes) >= 20:
                    total_pt = 0.0
                    dip_pt = 0.0
                    for i in range(0, min(19, len(closes) - 1)):
                        close_today = closes[i]
                        close_prev = closes[i + 1]
                        p_amt_i = safe_api_float(daily_list[i].get('fund_ntby_qty')) * close_today
                        t_amt_i = safe_api_float(daily_list[i].get('ivtr_ntby_qty')) * close_today
                        pt_amt_i = p_amt_i + t_amt_i
                        total_pt += pt_amt_i
                        if close_today < close_prev:
                            dip_pt += pt_amt_i
                    if total_pt > 0:
                        dip_buying_ratio = max(0.0, min(1.0, dip_pt / total_pt))

                quant_score = calculate_dynamic_score(
                    f_str, p_str, t_str, pef_str, vol_surge, rsi_val, gap_20,
                    foreign_streak, pension_streak, turnover_rate, is_ma20_rising,
                    row.PER, row.ROE, current_vix,
                    dip_buying_ratio=dip_buying_ratio
                )
                qual_score, qual_details = calculate_qualitative_score(
                    sector_name=theme_name,
                    per_val=row.PER,
                    roe_val=row.ROE,
                    foreign_streak=foreign_streak,
                    pension_streak=pension_streak,
                    macro_news_text=news_str_for_scoring,
                    macro_recency_score=macro_recency_score,
                    repeated_topics_text=repeated_topics_text,
                    return_details=True
                )
                final_score, qual_adj, score_mode = blend_quant_qual_score(quant_score, qual_score, current_vix)

                data_list.append({
                    '종목명': name, '종목코드': code, '소속': row.소속, '섹터': sector_name, '테마': theme_name, 'AI수급점수': final_score,
                    'Quant점수': int(round(quant_score)), '정성점수': round(qual_score, 2), '정성보정치': qual_adj, '점수모드': score_mode,
                    '현재가': prpr, '등락률': daily_return, '외인강도(%)': f_str, '연기금강도(%)': p_str, '투신강도(%)': t_str, '사모강도(%)': pef_str,
                    '외인연속': foreign_streak, '연기금연속': pension_streak, '이격도(%)': round(gap_20, 1), '손바뀜(%)': round(turnover_rate, 1),
                    'RSI': round(rsi_val, 1), '거래급증(%)': round(vol_surge, 1),
                    '거래대금(억)': round(today_value, 1),
                    '5일평균거래대금(억)': round(avg_value_5d, 1),
                    '20일평균거래대금(억)': round(avg_value_20d, 1),
                    '거래대금활력': round(value_vitality, 2),
                    '추세상승': is_ma20_rising,
                    '정배열': bool(trend_quality["aligned"]),
                    '추세품질점수': trend_quality["score"],
                    'MA5': trend_quality["ma5"],
                    'MA10': trend_quality["ma10"],
                    'MA20': trend_quality["ma20"],
                    '음봉매집률': round(dip_buying_ratio, 4),
                    '시가총액': marcap, 'PER': row.PER, 'ROE': row.ROE,
                    '뉴스테마가점': qual_details.get("theme_boost_applied", 0.0),
                    '뉴스톤계수': qual_details.get("theme_tone_mult", 0.0),
                    '뉴스부정키워드수': qual_details.get("negative_hits", 0),
                    'price_input_sha256': reference_sha,
                    **price_columns(today_date, price_evidence, bound[0][2]),
                })
            except Exception as e:
                print(f"[WARN] 종목 처리 실패({name}/{code}): {e}")
            time.sleep(0.2) 

        if not data_list or len(data_list) != len(df_target):
            print(f"[price] provisional: {len(data_list)}/{len(df_target)} stocks have a complete regular-session window")
            return

        df_final = pd.DataFrame(data_list).sort_values('AI수급점수', ascending=False)
        
        df_history = pd.DataFrame(history_list)
        if not df_history.empty:
            df_history_merged = merge_history_snapshot(df_history, REGULAR_HISTORY)
            write_table_dual(df_history_merged, REGULAR_HISTORY, index=False, encoding='utf-8-sig')
            print(f"📚 정규장 확정 일봉: 신규 입력 {len(df_history):,}행 → 누적 {len(df_history_merged):,}행")
        else:
            # 빈 수집 결과로 기존 history.csv를 덮어써서 파일이 깨지는 상황 방지
            print("⚠️ history_list가 비어 있어 history.csv 갱신을 건너뜁니다. (기존 파일 유지)")

        eval_msg = ""
    
    # 상위 후보군 정성 심화(공시/리포트) 재보정
    df_final = apply_enhanced_qual_for_top_candidates(df_final, current_vix=current_vix, top_n=40)
    # 상위권 특정 테마 쏠림 완화
    df_final = apply_theme_crowding_penalty(df_final, top_n=40, crowd_ratio=0.3)
    # 테마 가점 품질 모니터링 + 과열 자동 완화
    df_final, theme_quality_metric = apply_theme_contribution_guard(
        df_final, today_date=today_date, current_vix=current_vix, top_n=40
    )
    # 캐시 모드에서도 최근 종가 기준 정배열/추세품질을 다시 입혀 하락 추세 종목을 눌러줍니다.
    df_final = enrich_trend_quality_from_history(df_final)
    # 눌림목 전용 미세 룰(과열 추격 억제 + 정상 눌림 우대)
    df_final = apply_pullback_trade_rules(df_final, current_vix=current_vix)
    # 일별 점수 변동성 완화(스윙 관점 안정화)
    df_final = apply_score_stability(df_final, today_date=today_date, max_daily_delta=8.0, smooth_alpha=0.7)
    # 신호 신뢰도 계층화(VIX 레짐별 임계치)
    df_final = add_signal_confidence(df_final, current_vix=current_vix)
    max_buy_candidates = resolve_max_buy_candidates(current_vix)
    # 사용자 스윙 전략 오버레이: 연기금 중심 수급, 진입유형, 후보 수 제한, 매도 점검
    df_final = apply_swing_strategy_overlay(df_final, current_vix=current_vix, max_buy_candidates=max_buy_candidates)
    generate_theme_suggestions(df_final, today_date=today_date, top_n=40)
    write_daily_swing_candidates(df_final, today_date)
    write_table_dual(df_final, "data.csv", index=False, encoding='utf-8-sig')

    trend_cols = [
        '종목명', '종목코드', 'AI수급점수', '매수후보', '진입유형', '스윙우선순위',
        '기관동행점수', '수급품질점수', '주도주점수', '수급흡수율', '수급지속일수', '종목체급', '전략슬리브',
        '체급별수급점수', '핵심수급주체', '핵심수급상태', '체급별수급사유',
        '외인5일강도(%)', '외인10일강도(%)', '투신5일강도(%)', '사모5일강도(%)', '외인5일매수일수', '연기금5일매수일수',
        '시장대비5일(%p)', '시장대비20일(%p)', 'V5주도성점수', 'V5주도성사유',
        'V5진입상태', 'V5진입확인', 'V5진입품질', 'V5진입사유',
        'V5공시점수', 'V5공시보정', 'V5공시위험', 'V5공시차단', 'V5공시사유',
        'V5종합점수', 'V5추천상태', 'V5추천사유',
        '거래대금활력', '20일평균거래대금(억)', '진입코멘트', '매도점검', '테마', '정배열', '추세품질점수',
        'MA5', 'MA10', 'MA20'
    ]
    trend_cols.extend(col for col in df_final.columns if col.startswith("price_"))
    for c in trend_cols:
        if c not in df_final.columns:
            df_final[c] = None
    df_trend_new = df_final[trend_cols].copy()
    df_trend_new["AI순위"] = pd.to_numeric(df_trend_new["AI수급점수"], errors="coerce").rank(method="min", ascending=False).astype(int)
    df_trend_new = df_trend_new.sort_values(["스윙우선순위", "AI수급점수"], ascending=[False, False]).reset_index(drop=True)
    df_trend_new['순위'] = range(1, len(df_trend_new) + 1)
    df_trend_new['날짜'] = today_date

    trend_file = "score_trend.csv"
    if csv_exists(trend_file):
        df_trend_old = load_score_trend_safe()
        df_trend_old = df_trend_old[df_trend_old['날짜'] != today_date]
        trend_concat = pd.concat([df_trend_old, df_trend_new], ignore_index=True)
        write_table_dual(trend_concat, trend_file, index=False, encoding='utf-8-sig')
    else:
        write_table_dual(df_trend_new, trend_file, index=False, encoding='utf-8-sig')

    try:
        build_swing_backtest_files(top_n=3, horizons=SWING_HORIZONS, primary_horizon=PRIMARY_SWING_HORIZON)
    except Exception as e:
        print(f"[WARN] 스윙 백테스트 파일 생성 실패: {e}")

    # ==========================================
    # 레거시 Top3 정산 로직
    # ==========================================
    regular_portfolio = "portfolio_krx_regular.csv"
    portfolio_file = resolve_csv_path(regular_portfolio)
    perf_file = "performance_krx_regular.csv"
    top3_names = df_final.head(3)['종목명'].tolist() 
    tq = theme_quality_metric if isinstance(theme_quality_metric, dict) else {}
    theme_quality_text = (
        f"- 평균테마가점: {float(tq.get('평균테마가점', 0.0)):.2f}\n"
        f"- P90테마가점: {float(tq.get('P90테마가점', 0.0)):.2f}\n"
        f"- 지배테마/비중: {tq.get('지배테마', '-')} / {float(tq.get('지배테마비중', 0.0))*100:.1f}%\n"
        f"- 완화강도/완화종목수: {float(tq.get('완화강도', 0.0)):.2f} / {int(tq.get('완화종목수', 0))}"
    )

    if os.path.exists(portfolio_file):
        try:
            df_port = safe_read_csv_with_conflict_guard(portfolio_file)
            if (df_port.empty or not {"종목명", "매수가", "price_finality"}.issubset(df_port.columns)
                    or not df_port["price_finality"].eq(CONFIRMED).all()
                    or not df_port["종목명"].isin(df_final["종목명"]).all()):
                raise ValueError("portfolio.csv 형식 오류 또는 비어 있음")
            
            returns, eval_details = [], []
            for _, row in df_port.iterrows():
                p_stock = row['종목명']
                p_buy = row['매수가']
                today_row = df_final[df_final['종목명'] == p_stock]
                p_sell = today_row.iloc[0]['현재가'] if not today_row.empty else p_buy
                ret = ((p_sell - p_buy) / p_buy) * 100
                returns.append(ret)
                mark = "🔴" if ret > 0 else "🔵" if ret < 0 else "⚫"
                eval_details.append(f"- {p_stock}: {ret:+.2f}% {mark}")
            
            daily_ret = sum(returns) / len(returns) if returns else 0
            
            # 🔥 [방어 로직] KIS API를 스킵하는 테스트 모드일 때는 포트폴리오 수익률을 절대 갱신하지 않음
            if not is_test_mode:
                cum_ret = daily_ret
                if csv_exists(perf_file):
                    df_perf = read_table_prefer_db(perf_file)
                    if not df_perf.empty:
                        df_perf = df_perf[df_perf['날짜'] != today_date] 
                        cum_ret = df_perf['누적수익률'].iloc[-1] + daily_ret if len(df_perf) > 0 else daily_ret
                    else: df_perf = pd.DataFrame(columns=['날짜', '일간수익률', '누적수익률'])
                else: df_perf = pd.DataFrame(columns=['날짜', '일간수익률', '누적수익률'])

                perf_concat = pd.concat(
                    [df_perf, pd.DataFrame([{'날짜': today_date, '일간수익률': daily_ret, '누적수익률': cum_ret}])],
                    ignore_index=True
                )
                # 누적수익률은 기존 값 신뢰 대신 일간수익률로 항상 재계산해
                # 중간 데이터 꼬임(누적 리셋) 시에도 자동 복구되도록 한다.
                perf_concat['일간수익률'] = pd.to_numeric(perf_concat['일간수익률'], errors='coerce').fillna(0.0)
                perf_concat['날짜_dt'] = pd.to_datetime(perf_concat['날짜'], errors='coerce')
                perf_concat = perf_concat.dropna(subset=['날짜_dt']).sort_values('날짜_dt')
                perf_concat = perf_concat.drop_duplicates(subset=['날짜'], keep='last')
                perf_concat['누적수익률'] = perf_concat['일간수익률'].cumsum().round(6)
                perf_concat = perf_concat.drop(columns=['날짜_dt'], errors='ignore')
                equity = 1.0 + (perf_concat['누적수익률'] / 100.0)
                rolling_peak = equity.cummax().replace(0, 1e-9)
                drawdown = ((equity / rolling_peak) - 1.0) * 100.0
                perf_concat['최대낙폭(%)'] = drawdown.round(2)
                perf_concat['리스크상태'] = perf_concat['최대낙폭(%)'].apply(
                    lambda x: "High" if x <= -8 else ("Medium" if x <= -4 else "Low")
                )
                write_table_dual(perf_concat, perf_file, index=False, encoding='utf-8-sig')

            if is_eod_updated:
                eval_msg += "📝 *[전일 추천 Top 3 최종 성적표]*\n" + "\n".join(eval_details) + f"\n➡️ *오늘 포트폴리오 최종 수익률: {daily_ret:+.2f}%*\n\n"
                
                if not is_test_mode:
                    top3_df = df_final.head(3)[['종목명', '현재가']].rename(columns={'현재가': '매수가'})
                    top3_df = top3_df.assign(날짜=today_date, price_finality=CONFIRMED)
                    write_table_dual(top3_df, regular_portfolio, index=False, encoding='utf-8-sig')
            else:
                eval_msg += "📝 *[현재 포트폴리오 장중 수익률]*\n" + "\n".join(eval_details) + f"\n➡️ *실시간 수익률: {daily_ret:+.2f}%*\n\n"
        except Exception as e:
            print(f"[WARN] 백테스트 정산 실패: {e}")
    else:
        if is_eod_updated and not is_test_mode:
            top3_df = df_final.head(3)[['종목명', '현재가']].rename(columns={'현재가': '매수가'})
            top3_df = top3_df.assign(날짜=today_date, price_finality=CONFIRMED)
            write_table_dual(top3_df, regular_portfolio, index=False, encoding='utf-8-sig')

    # ==========================================
    # 텔레그램 발송 및 AI 리포트
    # ==========================================
    gemini_api_key = resolve_gemini_api_key()
    if gemini_api_key:
        try:
            client = genai.Client(api_key=gemini_api_key)
            top3_str = ", ".join(top3_names)
            MY_STREAMLIT_URL = "https://ge82mjcdoxngn3p6udv5sy.streamlit.app"
            top_N_names = df_final.head(20)['종목명'].tolist()
            if csv_exists(REGULAR_HISTORY):
                try:
                    df_history = _load_history_for_replay()
                    required_cols = {"일자", "종목명", "외인", "연기금"}
                    if not df_history.empty and required_cols.issubset(df_history.columns):
                        latest_date = df_history['일자'].max()
                        df_today = df_history[(df_history['일자'] == latest_date) & (df_history['종목명'].isin(top_N_names))]
                        df_merged = pd.merge(df_final.head(20)[['종목명', '섹터', 'AI수급점수', '손바뀜(%)', 'RSI', '거래급증(%)']], df_today[['종목명', '외인', '연기금']], on='종목명', how='left')
                        df_merged.rename(columns={'외인': '당일_외인순매수(백만)', '연기금': '당일_연기금순매수(백만)'}, inplace=True)
                    else:
                        df_merged = df_final.head(20)[['종목명', '섹터', 'AI수급점수', '손바뀜(%)', 'RSI', '거래급증(%)']]
                except Exception:
                    df_merged = df_final.head(20)[['종목명', '섹터', 'AI수급점수', '손바뀜(%)', 'RSI', '거래급증(%)']]
            else:
                df_merged = df_final.head(20)[['종목명', '섹터', 'AI수급점수', '손바뀜(%)', 'RSI', '거래급증(%)']]
            
            macro_str, news_str = macro_str_for_scoring, news_str_for_scoring
            top3_event_context = build_top3_event_context(df_final)
            print("📌 Top3 공시/리포트 컨텍스트 수집 완료")
            session_label = "장 마감" if is_eod_updated else "장중"
            
            prompt = f"""
            너는 AlphaPulse 수석 퀀트 애널리스트야. 오늘은 {now_kst.strftime("%Y년 %m월 %d일")}이야.
            현재 세션은 {session_label}이고, VIX 지수는 {current_vix:.2f}로 {regime} 모드야.
            
            [1. 매크로 지표]
            {macro_str}
            
            [2. 네이버 금융 주요 뉴스 (제목 및 내용 요약)]
            {news_str}

            [2-1. 반복 핵심 이슈 Top5]
            {repeated_topics_text if repeated_topics_text else "반복 이슈 데이터 없음"}
            
            [3. 최상위 20개 종목 수급 및 모멘텀 동향]
            {df_merged.to_string(index=False)}

            [4. Top 3 최근 공시/증권사 리포트]
            {top3_event_context}

            [5. 테마 가점 품질 모니터링]
            {theme_quality_text}

            다음 순서로 전문가 수준의 리포트를 작성해 줘.
            1. 글로벌 매크로 요약
            2. 섹터 및 수급 동향
            3. Top 3 관심종목 및 근거
            4. 공시/리포트 체크포인트
            5. 테마 과열 여부와 완화 상태
            [주의] 제공 텍스트 외의 외부 검색 없이 작성.
            """
            
            response = client.models.generate_content(
                model='gemma-4-31b-it',
                contents=prompt
            )
            
            with open("report.md", "w", encoding="utf-8") as f:
                f.write(f"## 🌐 AlphaPulse 데일리 퀀트 리포트 ({now_kst.strftime('%Y-%m-%d %H:%M')})\n\n{response.text}")

            send_telegram_message(build_telegram_action_message(
                df_final, now_kst, current_vix, regime, is_eod_updated,
                source_health=target_source_health,
            ))
        except Exception as e:
            print(f"⚠️ AI 리포트 생성 실패: {e}")
            fallback_report = f"""## 🌐 AlphaPulse 데일리 퀀트 리포트 ({now_kst.strftime('%Y-%m-%d %H:%M')})

AI 리포트 생성에 실패하여 자동 요약본으로 대체합니다.

### Top 3
- {top3_names[0] if len(top3_names) > 0 else '-'}
- {top3_names[1] if len(top3_names) > 1 else '-'}
- {top3_names[2] if len(top3_names) > 2 else '-'}

### VIX / Regime
- VIX: {current_vix:.2f}
- Mode: {regime}

### Macro
{macro_str_for_scoring if macro_str_for_scoring else '- 데이터 없음'}

### News
{news_str_for_scoring if news_str_for_scoring else '- 데이터 없음'}

### Repeated Topics
{repeated_topics_text if repeated_topics_text else '- 데이터 없음'}

### Theme Quality Monitor
{theme_quality_text}
"""
            with open("report.md", "w", encoding="utf-8") as f:
                f.write(fallback_report)
            send_telegram_message(build_telegram_action_message(
                df_final, now_kst, current_vix, regime, is_eod_updated,
                source_health=target_source_health,
            ))
    else:
        # API 키가 없더라도 report.md는 매 실행 최신화
        fallback_report = f"""## 🌐 AlphaPulse 데일리 퀀트 리포트 ({now_kst.strftime('%Y-%m-%d %H:%M')})

Gemini API 키가 없어 자동 요약본으로 생성했습니다.

### Top 3
- {top3_names[0] if len(top3_names) > 0 else '-'}
- {top3_names[1] if len(top3_names) > 1 else '-'}
- {top3_names[2] if len(top3_names) > 2 else '-'}

### VIX / Regime
- VIX: {current_vix:.2f}
- Mode: {regime}

### Macro
{macro_str_for_scoring if macro_str_for_scoring else '- 데이터 없음'}

### News
{news_str_for_scoring if news_str_for_scoring else '- 데이터 없음'}

### Repeated Topics
{repeated_topics_text if repeated_topics_text else '- 데이터 없음'}

### Theme Quality Monitor
{theme_quality_text}
"""
        with open("report.md", "w", encoding="utf-8") as f:
            f.write(fallback_report)
        send_telegram_message(build_telegram_action_message(
            df_final, now_kst, current_vix, regime, is_eod_updated,
            source_health=target_source_health,
        ))

    # 주간 1회 용량 리포트 누적 + 매 실행 콘솔 요약
    emit_weekly_storage_report()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AlphaPulse scraper runner")
    parser.add_argument("--full-parse", action="store_true", help="슈퍼 캐시를 무시하고 KIS 풀 파싱을 강제 실행")
    parser.add_argument("--super-parse", action="store_true", help="과거 가격/수급 데이터를 누적 수집하고 replay 백테스트를 재생성")
    parser.add_argument("--months", type=int, default=SUPER_PARSE_DEFAULT_MONTHS, help="super-parse 수집 기간(개월), 기본 6개월")
    parser.add_argument("--years", type=int, choices=[1, 2], help="super-parse 수집 기간(년), 최대 2년")
    parser.add_argument("--max-stocks", type=int, help="super-parse 테스트용 최대 수집 종목 수")
    args = parser.parse_args()
    if args.super_parse:
        run_super_parse(months=args.months, years=args.years, max_stocks=args.max_stocks)
    else:
        run_scraper(manual_full_parse=args.full_parse)
