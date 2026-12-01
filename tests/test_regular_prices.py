from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from services.regular_prices import SOURCE, bind_regular_days, read_regular_prices


class RegularPricesTests(unittest.TestCase):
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
