"""Read the collected bars (for Claude skills and notebooks).

    from load import load
    bars, meta = load('kr', '/home/claude/price-data-data')   # folder = a clone of the `data` branch
    close = bars.pivot(index='date', columns='sym', values='close')

Get the folder in a Claude session (after attaching the repo):
    git clone -q --depth 1 --branch data https://github.com/kjn1015-cyber/price-data /home/claude/price-data-data

Command line check:  python load.py kr|us DATA_DIR
"""
import datetime as dt
import json
import os
import sys

import pandas as pd

KST = dt.timezone(dt.timedelta(hours=9))


def load(market, data_dir, max_age_days=4):
    """Return (bars DataFrame, meta dict). meta['warnings'] lists anything a caller should report."""
    d = os.path.join(data_dir, market)
    meta = json.load(open(os.path.join(d, 'meta.json'), encoding='utf-8'))
    bars = pd.read_parquet(os.path.join(d, 'bars.parquet'))
    warn = []
    fetched = dt.datetime.strptime(meta['fetched_at_kst'], '%Y-%m-%d %H:%M').replace(tzinfo=KST)
    age = (dt.datetime.now(KST) - fetched).days
    if age > max_age_days:
        warn.append(f'{market} data is {age} days old (fetched {meta["fetched_at_kst"]} KST)')
    if meta.get('failed') or meta.get('stale_kept_from_previous_run'):
        warn.append(f'{market}: {len(meta.get("stale_kept_from_previous_run", []))} symbols kept from the previous run')
    meta['warnings'] = warn
    return bars, meta


if __name__ == '__main__':
    b, m = load(sys.argv[1], sys.argv[2])
    print(m['asof'], m['fetched_at_kst'], b['sym'].nunique(), 'symbols', len(b), 'rows')
    for w in m['warnings']:
        print('WARN', w)
