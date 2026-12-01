from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from services.regular_prices import (CALENDAR_SOURCE, SOURCE, bind_provisional_days, bind_regular_days,
                                     load_calendar, read_regular_prices, signal_window)


class RegularPricesTests(unittest.TestCase):
    def test_official_window_distinguishes_a_holiday_from_a_shared_missing_session(self):
        now = datetime(2026, 11, 12, tzinfo=timezone.utc)
        first = date(2026, 9, 28)
        dates = [first + timedelta(days=i) for i in range(45)]
        holiday = date(2026, 10, 9)
        sessions = [d.isoformat() for d in dates if d.weekday() < 5 and d != holiday]
        calendar = {'start': first.isoformat(), 'end': dates[-1].isoformat(), 'sessions': sessions,
                    'verified': True, 'source': CALENDAR_SOURCE, 'observed_at': now.isoformat()}
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / 'calendar.json'
            raw = json.dumps(calendar).encode()
            path.write_bytes(raw)
            with patch.dict('os.environ', {'ALPHAPULSE_KRX_CALENDAR_FILE': str(path),
                                           'ALPHAPULSE_KRX_CALENDAR_SHA256': sha256(raw).hexdigest()}):
                window = signal_window(load_calendar(now), sessions[-1])
        self.assertEqual(window, sessions[-26:])
        self.assertNotIn(holiday.isoformat(), window)
        missing = window[8]
        observed = [d for d in sessions if d != missing][-26:]
        prices = {('005930', d): {'close': 103, 'volume': 10} for d in observed}
        daily = [{'stck_bsop_date': d.replace('-', ''), 'stck_clpr': '100', 'acml_vol': '10'}
                 for d in reversed(observed)]
        provisional = bind_provisional_days(daily, sessions[-1], 26)
        confirmed = bind_regular_days('005930', daily, prices, sessions[-1], 26)
        self.assertEqual(provisional[0][2]['close'], 100)
        self.assertEqual(confirmed[0][2]['close'], 103)
        self.assertEqual(len(confirmed), 26)
        self.assertNotEqual([day for _, day, _ in confirmed], window[::-1])

    def test_only_pinned_official_history_can_supply_a_kis_flow_window(self):
        now = datetime(2026, 11, 11, tzinfo=timezone.utc)
        payload = {'schema_version': 1, 'source': SOURCE, 'venue': 'KRX', 'session': 'regular',
                   'adjustment': 'unadjusted', 'observed_at': now.isoformat(),
                   'finality_evidence': 'fixture:close', 'retention_evidence': 'fixture:terms',
                   'source_sha256': 'b'*64, 'bars': [{
                       'code': '005930', 'day': '2026-11-10', 'open': 100, 'high': 110,
                       'low': 95, 'close': 105, 'volume': 1000, 'trade_value': 100000,
                   }]}
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / 'reference.json'
            raw = json.dumps(payload).encode()
            path.write_bytes(raw)
            with self.assertRaisesRegex(ValueError, 'digest_mismatch'):
                read_regular_prices(path, 'a'*64, now)
            _, bars = read_regular_prices(path, sha256(raw).hexdigest(), now)
            window = [{'stck_bsop_date': '20261110', 'stck_clpr': '98'},
                      {'stck_bsop_date': '20261109', 'stck_clpr': '98'}]
            bound = bind_regular_days('005930', window, bars, '2026-11-10', 26)
            self.assertEqual([bar['close'] for _, _, bar in bound], [105])
            self.assertEqual(bind_regular_days('005930', window, bars, '2026-11-09', 26), [])
            payload['bars'][0]['day'] = '2026-11-11'
            raw = json.dumps(payload).encode()
            path.write_bytes(raw)
            with self.assertRaisesRegex(ValueError, 'historical_date_required'):
                read_regular_prices(path, sha256(raw).hexdigest(), now)
