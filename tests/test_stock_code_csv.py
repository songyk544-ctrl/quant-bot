"""Exercise the real same-day cache and CSV writes without scraper startup."""

import ast
import os
import re
from contextlib import chdir, redirect_stdout
import csv
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

import pandas as pd

from db_utils import csv_exists, migrate_csv_to_sqlite_once, read_table, write_table
from services.regular_prices import (
    CONFIRMED, PROVISIONAL, MIN_SIGNAL_SESSIONS, PROVISIONAL_HISTORY, REGULAR_DATA, REGULAR_HISTORY, REGULAR_SCORES,
    bind_provisional_days, price_columns,
)
from services.scoring_service import calculate_rsi, calculate_trend_quality


class FrozenDateTime(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 11, 30, 17, tzinfo=timezone.utc).astimezone(tz)


def cached_scraper(overrides=None):
    scraper = Path(__file__).resolve().parents[1] / "scraper.py"
    tree = ast.parse(scraper.read_text(encoding="utf-8"))
    helpers = {
        "_table_name_for", "read_table_prefer_db", "write_table_dual",
        "write_daily_swing_candidates", "load_score_trend_safe",
        "_normalize_history_frame", "merge_history_snapshot",
    }
    functions = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in helpers]
    client = ast.parse((scraper.parent/'services/kis_client.py').read_text(encoding='utf-8'))
    functions.extend(node for node in client.body if isinstance(node, ast.FunctionDef)
                     and node.name in {'history_row_from_kis_daily', 'safe_api_float'})
    run = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "run_scraper")
    # Retain the real cache guard and all stock CSV writes. Stop before backtest/notifications.
    stop = next(i for i, node in enumerate(run.body) if isinstance(node, ast.If)
                and any(isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
                        and call.func.id == "build_swing_backtest_files" for call in ast.walk(node)))
    run.body = run.body[:stop]
    get_token = Mock(side_effect=AssertionError("KIS must not be called"))
    namespace = {
        "__package__": "services",
        "pd": pd, "Path": Path, "datetime": FrozenDateTime, "timedelta": timedelta, "timezone": timezone,
        "read_table": read_table, "write_table": write_table, "csv_exists": csv_exists,
        "migrate_csv_to_sqlite_once": migrate_csv_to_sqlite_once,
        "yf": SimpleNamespace(Ticker=lambda _: SimpleNamespace(
            history=lambda **_: pd.DataFrame({"Close": [20.0]}))),
        "get_live_macro_and_news": lambda: ("", "", 0, ""),
        "get_target_stock_list": lambda **_: pd.DataFrame(),
        "get_kis_access_token": get_token,
        "CONFIRMED": CONFIRMED, "PROVISIONAL": PROVISIONAL, "MIN_SIGNAL_SESSIONS": MIN_SIGNAL_SESSIONS,
        "PROVISIONAL_HISTORY": PROVISIONAL_HISTORY, "REGULAR_DATA": REGULAR_DATA, "REGULAR_SCORES": REGULAR_SCORES,
        "os": os, "re": re,
        "REGULAR_HISTORY": REGULAR_HISTORY, "FULL_PARSE_LOOKBACK_DAYS": 120,
        "load_scraper_reference": lambda _: None,
        "calculate_dynamic_score": lambda *args, **kwargs: 40,
        "resolve_theme_label": lambda code, name, sector: sector,
        "calculate_qualitative_score": lambda **_: (60, {}),
        "blend_quant_qual_score": lambda *args: (44, 4, "mock"),
        "apply_theme_contribution_guard": lambda frame, **_: (frame, {}),
        "resolve_max_buy_candidates": lambda _: 3,
        "generate_theme_suggestions": lambda *args, **kwargs: None,
    }
    for name in (
        "apply_enhanced_qual_for_top_candidates", "apply_theme_crowding_penalty",
        "enrich_trend_quality_from_history", "apply_pullback_trade_rules",
        "apply_score_stability", "add_signal_confidence", "apply_swing_strategy_overlay",
    ):
        namespace[name] = lambda frame, *args, **_: frame
    namespace.update(overrides or {})
    exec(compile(ast.Module(body=[*functions, run], type_ignores=[]), str(scraper), "exec"), namespace)
    return namespace["run_scraper"], get_token


def csv_rows(path):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


class StockCodeCsvTest(unittest.TestCase):
    def test_same_trade_date_cache_preserves_codes_across_multiple_writes(self):
        run, get_token = cached_scraper()
        for codes in (("005930", "000660"), ("005930", "00680K")):
            with self.subTest(codes=codes), TemporaryDirectory() as tmp, chdir(tmp), redirect_stdout(StringIO()):
                data = Path("data")
                data.mkdir()
                snap = data / "data.csv"
                snap.write_text(
                    "종목명,종목코드,추세상승,매수후보,스윙우선순위,V5종합점수,price_date,price_finality,rank_scope,universe_count\n"
                    f"Stock A,{codes[0]},True,관찰,55,72.5,2026-11-30,provisional,complete,2\n"
                    f"Stock B,{codes[1]},True,관찰,50,40.0,2026-11-30,provisional,complete,2\n",
                    encoding="utf-8",
                )
                (data / "history.csv").write_text("종목명,일자\nStock A,20261130\n", encoding="utf-8")
                for _ in range(3):
                    run()
                    for name in ("data.csv", "daily_candidates.csv", "score_trend.csv"):
                        rows = csv_rows(data / name)
                        self.assertEqual({row["종목명"]: row["종목코드"] for row in rows},
                                         {"Stock A": codes[0], "Stock B": codes[1]})
                        self.assertEqual(len(rows), 2)
                    self.assertEqual(csv_rows(snap)[0]["V5종합점수"], "72.5")
        get_token.assert_not_called()

    def test_missing_confirmed_reference_preserves_cached_inputs_and_outputs(self):
        run, get_token = cached_scraper()
        with TemporaryDirectory() as tmp, chdir(tmp), redirect_stdout(StringIO()) as output:
            data = Path("data")
            data.mkdir()
            snapshot = data / "data.csv"
            snapshot.write_bytes(b"old snapshot")
            run(confirmed=True)
            self.assertIn("regular_price_reference_required", output.getvalue())
            self.assertEqual(snapshot.read_bytes(), b"old snapshot")
            self.assertEqual(list(data.iterdir()), [snapshot])
        get_token.assert_not_called()

    def test_provisional_collection_writes_only_provisional_output_without_a_reference(self):
        latest = pd.Timestamp('2026-11-30')
        daily = [{'stck_bsop_date': day.strftime('%Y%m%d'), 'stck_clpr': '100', 'acml_vol': '10'}
                 for day in reversed(pd.bdate_range(end=latest, periods=26))]
        target = pd.DataFrame([{'종목코드': '005930', '종목명': 'Stock', '현재가': 100, '시가총액': 8000,
                                '등락률': 0, '소속': 'KOSPI', 'PER': 10, 'ROE': 5}])
        finance_requests = Mock(return_value=SimpleNamespace(status_code=200, text='',
                                                             json=lambda: {'rt_cd': '0', 'output2': daily}))
        reference = Mock(side_effect=AssertionError('provisional collection must not open the reference'))
        run, _ = cached_scraper({
            'get_target_stock_list': lambda **_: target, 'get_kis_access_token': lambda: 'fixture',
            'resolve_kis_credentials': lambda: ('fixture', 'fixture'), 'URL_BASE': 'https://fixture.invalid',
            'requests': SimpleNamespace(get=finance_requests), 'time': SimpleNamespace(sleep=lambda _: None),
            'bind_provisional_days': bind_provisional_days, 'price_columns': price_columns,
            'calculate_rsi': calculate_rsi, 'calculate_trend_quality': calculate_trend_quality,
            'apply_swing_strategy_overlay': lambda frame, **_: frame.assign(매수후보='관찰', 스윙우선순위=40),
            'load_scraper_reference': reference,
        })
        with TemporaryDirectory() as tmp, chdir(tmp), redirect_stdout(StringIO()) as output:
            data = Path('data')
            data.mkdir()
            pending = data / 'quant_confirmed.json'
            pending.write_bytes(b'previous confirmed')
            run()
            self.assertEqual(pending.read_bytes(), b'previous confirmed')
            self.assertTrue((data / PROVISIONAL_HISTORY).exists(), output.getvalue())
            self.assertEqual(csv_rows(data / PROVISIONAL_HISTORY)[0]['price_finality'], PROVISIONAL)
            self.assertEqual(csv_rows(data / 'score_trend.csv')[0]['rank_scope'], 'complete')
            self.assertEqual(csv_rows(data / 'data.csv')[0]['종목코드'], '005930')
            self.assertFalse((data / REGULAR_HISTORY).exists())
        reference.assert_not_called()
        self.assertEqual(sum('investor-trade' in call.args[0] for call in finance_requests.call_args_list), 1)

    def test_csv_type_options_keep_stock_codes_as_strings(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "data.csv"
            path.write_text("종목코드,점수\n005930,7\n000660,8\n", encoding="utf-8")
            scores_as_number = {"점수": float}
            number_frame = read_table("data", str(path), {"dtype": scores_as_number})
            string_frame = read_table("data", str(path), {"dtype": str})
            self.assertEqual(number_frame["종목코드"].tolist(), ["005930", "000660"])
            self.assertEqual(number_frame["점수"].dtype.kind, "f")
            self.assertEqual(string_frame["점수"].tolist(), ["7", "8"])
            self.assertEqual(scores_as_number, {"점수": float})

    def test_writer_does_not_guess_missing_zeroes_in_legacy_codes(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "data.csv"
            frame = pd.DataFrame({"종목코드": ["005930", "5930", None], "점수": [1, 2, 3]})
            write_table("data", frame, str(path), {"index": False})
            self.assertEqual([row["종목코드"] for row in csv_rows(path)], ["005930", "5930", ""])
            self.assertIsNone(frame["종목코드"].iloc[-1])
