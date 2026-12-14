"""Collect daily bars into the data folder.

Usage:
    python scripts/collect.py kr  DATA_DIR    # Korea: Yahoo bars for KOSPI/KOSDAQ universe + sector ETFs + indices
    python scripts/collect.py us  DATA_DIR    # US: Yahoo bars for S&P 500 + ETFs/macro symbols
    python scripts/collect.py krx DATA_DIR    # Korea: official KRX daily files (needs KRX_API_KEY; skipped without it)

Output (DATA_DIR/<market>/):
    bars.parquet   long table: sym, date, open, high, low, close, adjclose, volume
                   (Yahoo: close is split-adjusted, adjclose is split+dividend adjusted; full range re-fetched every run)
    universe.csv   symbols collected this run with names / market / sector
    meta.json      asof (last complete bar date of the benchmark), fetched_at, counts, failed symbols
DATA_DIR/krx/YYYY/YYYYMMDD.csv   official KRX daily trade info (all stocks + ETFs), one file per trading day, kept forever.

Symbols that fail this run keep their rows from the previous run (stale rows are listed in meta.json).
"""
import datetime as dt
import io
import json
import os
import random
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KST = dt.timezone(dt.timedelta(hours=9))
UA = {'User-Agent': 'Mozilla/5.0'}          # long browser UAs get 429 from Yahoo
RANGE = os.environ.get('RANGE', '3y')
NW = int(os.environ.get('NW', '3'))          # parallel requests; Yahoo returns 429 when this is high
MIN_KR_MCAP = 2.0e11                         # 2,000억 (boards use 3,000억; the rest is buffer)


# ---------------------------------------------------------------- helpers
def get(url, headers=None, timeout=30):
    req = urllib.request.Request(url, headers=headers or UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def read_list(path):
    """One symbol per line; '#' starts a comment; 'SYM  name' is allowed."""
    out = []
    for line in open(path, encoding='utf-8'):
        line = line.split('#', 1)[0].strip()
        if line:
            parts = line.split(None, 1)
            out.append((parts[0], parts[1].strip() if len(parts) > 1 else ''))
    return out


def chart(sym):
    """Yahoo v8 chart daily bars -> (status, DataFrame | None, meta)."""
    q = urllib.parse.quote(sym)
    for attempt in range(8):
        host = 'query1' if attempt % 2 == 0 else 'query2'
        url = f'https://{host}.finance.yahoo.com/v8/finance/chart/{q}?range={RANGE}&interval=1d&events=div%2Csplit'
        try:
            j = json.loads(get(url, timeout=25))
            res = (j.get('chart') or {}).get('result')
            if not res:
                return 'empty', None, {}
            r = res[0]
            ts = r.get('timestamp') or []
            if not ts:
                return 'empty', None, r.get('meta', {})
            qd = r['indicators']['quote'][0]
            adj = (r['indicators'].get('adjclose') or [{}])[0].get('adjclose') or qd['close']
            tz = dt.timezone(dt.timedelta(seconds=r['meta'].get('gmtoffset', 0)))
            df = pd.DataFrame({
                'date': [dt.datetime.fromtimestamp(t, tz).date() for t in ts],
                'open': qd['open'], 'high': qd['high'], 'low': qd['low'], 'close': qd['close'],
                'adjclose': adj, 'volume': qd['volume'],
            })
            df = df.dropna(subset=['close'])
            df = df[df['close'] > 0].drop_duplicates('date', keep='last')
            df.insert(0, 'sym', sym)
            return 'ok', df, r['meta']
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return 'empty', None, {}
            time.sleep(min(60, 3 * (attempt + 1)) + random.random() * 2)
        except Exception:
            time.sleep(2 * (attempt + 1) + random.random())
    return 'fail', None, {}


def fetch_all(syms):
    t0 = time.time()
    frames, status = [], {}

    def one(s):
        time.sleep(random.random() * 0.3)
        return s, chart(s)

    with ThreadPoolExecutor(NW) as ex:
        for i, (s, (st, df, _)) in enumerate(ex.map(one, syms), 1):
            status[s] = st
            if df is not None:
                frames.append(df)
            if i % 200 == 0:
                print(f'  {i}/{len(syms)} done, {time.time() - t0:.0f}s', flush=True)
    # one slow retry pass for failures (usually 429s)
    fails = [s for s, st in status.items() if st == 'fail']
    if fails:
        print(f'  retrying {len(fails)} failures after 60s', flush=True)
        time.sleep(60)
        for s in fails:
            st, df, _ = chart(s)
            status[s] = st
            if df is not None:
                frames.append(df)
            time.sleep(0.5)
    return frames, status


def save(market, data_dir, uni, frames, status, bench, extra_meta=None):
    out = os.path.join(data_dir, market)
    os.makedirs(out, exist_ok=True)
    path = os.path.join(out, 'bars.parquet')
    new = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    stale = []
    if os.path.exists(path):
        old = pd.read_parquet(path)
        missing = [s for s, st in status.items() if st != 'ok' and s in set(old['sym'])]
        if missing:
            new = pd.concat([new, old[old['sym'].isin(missing)]], ignore_index=True)
            stale = sorted(missing)
    if new.empty:
        sys.exit(f'{market}: no data fetched')
    new['date'] = pd.to_datetime(new['date'])
    for c in ('open', 'high', 'low', 'close', 'adjclose'):
        new[c] = new[c].astype('float64')
    new['volume'] = new['volume'].fillna(0).astype('int64')
    new = new.sort_values(['sym', 'date']).reset_index(drop=True)
    new.to_parquet(path, index=False, compression='zstd')
    uni.to_csv(os.path.join(out, 'universe.csv'), index=False, encoding='utf-8-sig')

    bdates = new.loc[new['sym'] == bench, 'date']
    asof = bdates.max().date().isoformat() if len(bdates) else None
    meta = {
        'market': market,
        'asof': asof,
        'fetched_at_kst': dt.datetime.now(KST).strftime('%Y-%m-%d %H:%M'),
        'range': RANGE,
        'symbols': len(status),
        'ok': sum(st == 'ok' for st in status.values()),
        'empty': sorted(s for s, st in status.items() if st == 'empty'),
        'failed': sorted(s for s, st in status.items() if st == 'fail'),
        'stale_kept_from_previous_run': stale,
        'rows': int(len(new)),
    }
    meta.update(extra_meta or {})
    json.dump(meta, open(os.path.join(out, 'meta.json'), 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print(json.dumps({k: (v if not isinstance(v, list) else len(v)) for k, v in meta.items()}, ensure_ascii=False))
    return meta


# ---------------------------------------------------------------- Korea (Yahoo)
def kr_listing():
    """KRX listing (code, name, market, marcap) from FinanceData's daily cache on GitHub."""
    base = 'https://raw.githubusercontent.com/FinanceData/fdr_krx_data_cache/master/data/listing/krx/'
    today = dt.datetime.now(KST).date()
    for back in range(0, 10):
        d = today - dt.timedelta(days=back)
        try:
            df = pd.read_csv(io.BytesIO(get(base + d.isoformat() + '.csv')), dtype={'Code': str}, encoding='utf-8-sig')
        except Exception:
            continue
        if len(df) >= 2000 and {'Code', 'Name', 'Market', 'Marcap'} <= set(df.columns):
            print('KRX listing date', d, 'rows', len(df))
            return df, d.isoformat()
    sys.exit('KRX listing file not found in the last 10 days')


def wait_kr_close():
    """Yahoo shows the pre-auction price as 'close' until ~15:40 KST. Wait until KODEX 200's last trade is >= 15:30 today."""
    now = dt.datetime.now(KST)
    if now.weekday() >= 5 or now.hour >= 20 or now.hour < 15:
        return
    target = now.replace(hour=15, minute=30, second=0, microsecond=0).timestamp()
    for _ in range(12):
        st, _, meta = chart('069500.KS')
        if st == 'ok' and meta.get('regularMarketTime', 0) >= target:
            return
        print('waiting for the KRX close to settle on Yahoo...', flush=True)
        time.sleep(300)


def run_kr(data_dir):
    wait_kr_close()
    lst, ldate = kr_listing()
    lst = lst[lst['Market'].isin(['KOSPI', 'KOSDAQ', 'KOSDAQ GLOBAL']) & (lst['Marcap'] >= MIN_KR_MCAP)].copy()
    lst['sym'] = lst['Code'] + lst['Market'].map(lambda m: '.KS' if m == 'KOSPI' else '.KQ')
    lst['kind'] = lst['Code'].str[-1].map(lambda c: '보통주' if c == '0' else '우선주')
    uni = lst[['sym', 'Code', 'Name', 'Market', 'Marcap', 'kind']].rename(
        columns={'Code': 'code', 'Name': 'name', 'Market': 'market', 'Marcap': 'marcap'})
    ext = pd.DataFrame([{'sym': s, 'code': s.split('.')[0], 'name': n, 'market': 'EXTRA', 'marcap': None, 'kind': 'ETF·지수·기타'}
                        for s, n in read_list(os.path.join(ROOT, 'universe', 'kr_extra.txt'))])
    uni = pd.concat([ext, uni], ignore_index=True).drop_duplicates('sym')
    print('KR symbols', len(uni))
    frames, status = fetch_all(list(uni['sym']))
    return save('kr', data_dir, uni, frames, status, '069500.KS', {'listing_date': ldate, 'min_marcap': MIN_KR_MCAP})


# ---------------------------------------------------------------- US (Yahoo)
def run_us(data_dir):
    path = os.path.join(ROOT, 'universe', 'us_sp500.csv')
    try:
        sp = pd.read_csv(io.BytesIO(get('https://raw.githubusercontent.com/datasets/s-and-p-500-companies/main/data/constituents.csv')))
        if len(sp) >= 490:
            sp = sp.rename(columns={'Symbol': 'ticker', 'Security': 'name', 'GICS Sector': 'sector', 'GICS Sub-Industry': 'industry'})
            sp[['ticker', 'name', 'sector', 'industry']].to_csv(path, index=False)
    except Exception as e:
        print('S&P 500 list refresh failed, using committed copy:', e)
    sp = pd.read_csv(path)
    sp['sym'] = sp['ticker'].str.replace('.', '-', regex=False)   # BRK.B -> BRK-B on Yahoo
    sp['group'] = 'S&P500'
    ext = pd.DataFrame([{'sym': s, 'ticker': s, 'name': n, 'group': 'EXTRA'} for s, n in read_list(os.path.join(ROOT, 'universe', 'us_extra.txt'))])
    uni = pd.concat([ext, sp], ignore_index=True).drop_duplicates('sym')
    print('US symbols', len(uni))
    frames, status = fetch_all(list(uni['sym']))
    return save('us', data_dir, uni, frames, status, 'SPY')


# ---------------------------------------------------------------- Korea (official KRX Open API)
KRX_SERVICES = {   # file prefix -> endpoint (each needs its own approval on openapi.krx.co.kr)
    'stk': 'https://data-dbg.krx.co.kr/svc/apis/sto/stk_bydd_trd',   # 유가증권 일별매매정보
    'ksq': 'https://data-dbg.krx.co.kr/svc/apis/sto/ksq_bydd_trd',   # 코스닥 일별매매정보
    'etf': 'https://data-dbg.krx.co.kr/svc/apis/etp/etf_bydd_trd',   # ETF 일별매매정보
}


def run_krx(data_dir):
    key = os.environ.get('KRX_API_KEY', '').strip()
    if not key:
        print('KRX_API_KEY not set - skipping official KRX collection')
        return
    days = int(os.environ.get('KRX_DAYS', '10'))
    today = dt.datetime.now(KST).date()
    calls, saved, notes = 0, [], []
    for back in range(0, days + 1):
        d = today - dt.timedelta(days=back)
        if d.weekday() >= 5:
            continue
        ymd = d.strftime('%Y%m%d')
        out = os.path.join(data_dir, 'krx', ymd[:4], ymd + '.csv')
        if os.path.exists(out):
            continue
        parts = []
        for name, url in KRX_SERVICES.items():
            calls += 1
            try:
                j = json.loads(get(f'{url}?basDd={ymd}', headers={'AUTH_KEY': key, **UA}))
                rows = j.get('OutBlock_1') or []
            except urllib.error.HTTPError as e:
                notes.append(f'{ymd} {name}: HTTP {e.code}')   # 401/403: key or this service not approved yet
                rows = []
            except Exception as e:
                notes.append(f'{ymd} {name}: {type(e).__name__}')
                rows = []
            if rows:
                df = pd.DataFrame(rows)
                df.insert(0, 'svc', name)
                parts.append(df)
            time.sleep(0.3)
        if parts and any(p['svc'].iloc[0] in ('stk', 'ksq') for p in parts):
            os.makedirs(os.path.dirname(out), exist_ok=True)
            pd.concat(parts, ignore_index=True).to_csv(out, index=False, encoding='utf-8-sig')
            saved.append(ymd)
    print(f'KRX calls {calls}, saved {saved}')
    for n in notes[:20]:
        print('  note:', n)
    meta_path = os.path.join(data_dir, 'krx', 'meta.json')
    os.makedirs(os.path.dirname(meta_path), exist_ok=True)
    files = sorted(f[:-4] for _, _, fs in os.walk(os.path.join(data_dir, 'krx')) for f in fs if f.endswith('.csv'))
    json.dump({'last_run_kst': dt.datetime.now(KST).strftime('%Y-%m-%d %H:%M'), 'calls': calls, 'saved': saved,
               'notes': notes[:50], 'latest': files[-1] if files else None, 'days_stored': len(files)},
              open(meta_path, 'w', encoding='utf-8'), ensure_ascii=False, indent=1)


if __name__ == '__main__':
    if len(sys.argv) != 3 or sys.argv[1] not in ('kr', 'us', 'krx'):
        sys.exit(__doc__)
    {'kr': run_kr, 'us': run_us, 'krx': run_krx}[sys.argv[1]](sys.argv[2])
