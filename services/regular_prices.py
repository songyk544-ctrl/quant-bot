"""Read a pinned, reviewed KRX regular-session price export without network access."""

from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import re


KST = timezone(timedelta(hours=9))
FIELDS = ('open', 'high', 'low', 'close', 'volume', 'trade_value')
SOURCE = 'krx-marketplace-historical'
EVIDENCE_FIELDS = ('source', 'venue', 'session', 'adjustment', 'observed_at',
                   'finality_evidence', 'retention_evidence', 'source_sha256')


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('regular_prices_duplicate_key')
        result[key] = value
    return result


def read_regular_prices(path, expected_sha, now):
    """The evidence describes the reviewed original export. Its digest pins the input bytes."""
    with path.open('rb') as handle:
        raw = handle.read(16 * 1024 * 1024 + 1)
    if len(raw) > 16 * 1024 * 1024 or sha256(raw).hexdigest() != expected_sha:
        raise ValueError('regular_prices_digest_mismatch')
    payload = json.loads(raw, object_pairs_hook=_unique_object)
    if (not isinstance(payload, dict) or set(payload) != {'schema_version', 'bars', *EVIDENCE_FIELDS}
            or type(payload['schema_version']) is not int or payload['schema_version'] != 1):
        raise ValueError('regular_prices_schema_invalid')
    evidence = {key: payload[key] for key in EVIDENCE_FIELDS}
    if (evidence['source'] != SOURCE or evidence['venue'] != 'KRX'
            or evidence['session'] != 'regular' or evidence['adjustment'] != 'unadjusted'
            or any(not isinstance(value, str) or not value.strip() or len(value) > 200
                   for value in evidence.values())
            or not re.fullmatch('[a-f0-9]{64}', evidence['source_sha256'])):
        raise ValueError('regular_prices_review_required')
    observed = datetime.fromisoformat(evidence['observed_at'])
    if observed.utcoffset() is None or now.utcoffset() is None or observed > now:
        raise ValueError('regular_prices_observation_invalid')

    bars = {}
    items = payload['bars']
    if not isinstance(items, list) or not items:
        raise ValueError('regular_prices_bars_required')
    for row in items:
        if (not isinstance(row, dict) or set(row) != {'code', 'day', *FIELDS}
                or not isinstance(row['code'], str) or not re.fullmatch('[0-9A-Z]{6}', row['code'])
                or not isinstance(row['day'], str)):
            raise ValueError('regular_prices_bar_identity_invalid')
        day = date.fromisoformat(row['day'])
        if day.isoformat() != row['day'] or day >= observed.astimezone(KST).date():
            raise ValueError('regular_prices_historical_date_required')
        identity = row['code'], row['day']
        if identity in bars or any(type(row[key]) is not int or not 0 <= row[key] < 10**24 for key in FIELDS):
            raise ValueError('regular_prices_bar_invalid')
        if not 0 < row['low'] <= min(row['open'], row['close']) <= max(row['open'], row['close']) <= row['high']:
            raise ValueError('regular_prices_ohlc_invalid')
        bars[identity] = {key: row[key] for key in FIELDS}
    return evidence, bars


REGULAR_HISTORY = 'history_krx_regular.csv'
MIN_SIGNAL_SESSIONS = 26
CONFIRMED = 'confirmed'


def load_scraper_reference(now):
    """This receipt stays outside the public scheduled CSV publisher."""
    import os
    from pathlib import Path

    reference = os.environ.get('ALPHAPULSE_KRX_REGULAR_PRICE_FILE')
    digest = os.environ.get('ALPHAPULSE_KRX_REGULAR_PRICE_SHA256')
    if not reference and not digest:
        return None
    if not reference or not digest:
        raise ValueError('regular_prices_file_and_digest_required')
    if os.environ.get('GITHUB_ACTIONS') == 'true' or any(
            (directory / '.git').exists() for directory in (Path.cwd(), *Path.cwd().parents)):
        raise ValueError('regular_prices_private_workdir_required')
    evidence, bars = read_regular_prices(Path(reference), digest, now)
    return digest, evidence, bars


def bind_regular_days(code, daily_rows, bars, target, limit):
    """Use KIS dates/flows, stopping at the first missing reviewed daily price."""
    bound = []
    previous = None
    for daily in daily_rows[:limit]:
        raw_day = daily.get('stck_bsop_date')
        if not isinstance(raw_day, str) or not re.fullmatch('[0-9]{8}', raw_day):
            break
        day = f'{raw_day[:4]}-{raw_day[4:6]}-{raw_day[6:]}'
        if (not bound and day != target) or (previous is not None and day >= previous):
            break
        bar = bars.get((code, day))
        if bar is None:
            break
        bound.append((daily, day, bar))
        previous = day
    return bound


def price_columns(day, evidence, bar=None):
    columns = {'price_finality': CONFIRMED, 'price_date': day,
               **{f'price_{key}': value for key, value in evidence.items()}}
    if bar is not None:
        columns.update({f'price_{key}': value for key, value in bar.items()})
    return columns
