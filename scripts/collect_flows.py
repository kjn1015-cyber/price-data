"""Collect investor-flow data ("who is buying") for Korea and the US.

Korea  KRX 정보데이터시스템 (data.krx.co.kr). Statistics screens need no login since 2026-12-25.
       - 전종목 시세 [12001]            close, market cap, traded value for every listed stock on one day
       - 투자자별 순매수상위종목 [12010]   net buying of one investor type for every stock on one day
       - 투자자별 거래실적 [12008]        market-wide net buying by investor type, daily
       - 업종분류 현황 [12025]           KRX industry of each stock
US     - CFTC Traders in Financial Futures (weekly positioning in index futures)
       - FINRA equity short interest (twice a month)
       - ETF shares outstanding (creations / redemptions = money in and out)

Usage:
    python scripts/collect_flows.py probe                    # print the shape of every source's answer; writes nothing
    python scripts/collect_flows.py backfill OUT_DIR Y1 Y2   # KRX daily stock panel, one file per year -> OUT_DIR/panel_YYYY.parquet
    python scripts/collect_flows.py backfill_types OUT_DIR Y1 Y2   # add the other investor types to those files (one call per stock)
    python scripts/collect_flows.py flowkr DATA_DIR          # rolling KRX panel + market totals + industries -> DATA_DIR/flows/kr/
    python scripts/collect_flows.py flowus DATA_DIR          # COT, short interest, ETF shares -> DATA_DIR/flows/us/

Be gentle with KRX: one call at a time, about one a second (NW, KRX_PAUSE). It stops by itself when KRX keeps refusing.
"""
import datetime as dt
import io
import json
import os
import random
import sys
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KST = dt.timezone(dt.timedelta(hours=9))
NW = int(os.environ.get('NW', '1'))                      # KRX blocks an address that asks too fast: one call at a time,
PAUSE = float(os.environ.get('KRX_PAUSE', '0.7'))        # about one a second. (5 a second got error pages after ~20 minutes.)

# ---------------------------------------------------------------- KRX
KRX_URL = 'https://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd'
KRX_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
    'Referer': 'https://data.krx.co.kr/contents/MDC/MDI/mdiLoader/index.cmd?menuId=MDC0201020303',
    'Origin': 'https://data.krx.co.kr',
    'X-Requested-With': 'XMLHttpRequest',
    'Accept': 'application/json, text/javascript, */*; q=0.01',
    'Accept-Language': 'ko-KR,ko;q=0.9,en;q=0.8',
}
# investor type codes of [12010]
INV = {'fore': '9000', 'pens': '6000', 'trust': '3000', 'pef': '3100', 'fin': '1000', 'inst': '7050', 'indi': '8000'}
# TRDVAL1..11 of [12008]/[12009] with detailView=1
INV_COLS = ['fin', 'insur', 'trust', 'pef', 'bank', 'otherfin', 'pens', 'corp', 'indi', 'fore', 'otherfore']
MARKETS = ('KOSPI', 'KOSDAQ', 'KOSDAQ GLOBAL')

_tls = threading.local()
_stat = {'calls': 0, 'retries': 0, 'bad_run': 0}
_lock = threading.Lock()


class KrxRefusing(RuntimeError):
    """KRX keeps answering with its error page: stop instead of asking again."""


def krx_session(fresh=False):
    s = getattr(_tls, 's', None)
    if s is None or fresh:
        s = requests.Session()
        s.headers.update(KRX_HEADERS)
        try:  # cookies first, like a browser
            s.get('https://data.krx.co.kr/contents/MDC/MDI/mdiLoader/index.cmd?menuId=MDC0201020303', timeout=30)
        except Exception:
            pass
        _tls.s = s
    return s


def krx(bld, **params):
    """One KRX statistics call -> parsed JSON. Raises after 6 tries."""
    data = {'bld': bld, 'locale': 'ko_KR', 'csvxls_isNo': 'false', **params}
    last = None
    for attempt in range(3):
        if _stat['bad_run'] >= 12:
            raise KrxRefusing(f'KRX refused 12 calls in a row (last: {last}); stopped')
        try:
            r = krx_session(fresh=attempt >= 1).post(KRX_URL, data=data, timeout=90)
            txt = r.text
            if r.status_code == 200 and txt.lstrip().startswith('{'):
                with _lock:
                    _stat['calls'] += 1
                    _stat['bad_run'] = 0
                time.sleep(PAUSE + random.random() * 0.4)
                return json.loads(txt)
            last = f'HTTP {r.status_code} {" ".join(txt[:400].split())[:120]!r}'
            if r.status_code == 400:                      # a refused request (e.g. INVALIDPERIOD2) will not change on retry
                break
        except Exception as e:  # noqa
            last = f'{type(e).__name__}: {e}'
        with _lock:
            _stat['retries'] += 1
            _stat['bad_run'] += 1
        time.sleep(20.0 * (attempt + 1) + random.random() * 5)
    raise RuntimeError(f'KRX {bld} {params}: {last}')


def num(x):
    if x is None:
        return float('nan')
    x = str(x).replace(',', '').strip()
    if x in ('', '-'):
        return float('nan')
    try:
        return float(x)
    except ValueError:
        return float('nan')


def rows_of(j):
    """KRX answers use different keys for the row list (OutBlock_1, output, block1)."""
    for k in ('OutBlock_1', 'output', 'block1'):
        if isinstance(j.get(k), list):
            return j[k]
    for v in j.values():
        if isinstance(v, list):
            return v
    return []


def krx_prices(ymd):
    """[12001] every listed stock on one day. None on a non-trading day."""
    rows = rows_of(krx('dbms/MDC/STAT/standard/MDCSTAT01501', mktId='ALL', trdDd=ymd, share='1', money='1'))
    if not rows:
        return None
    df = pd.DataFrame({
        'code': [r.get('ISU_SRT_CD') for r in rows],
        'isin': [r.get('ISU_CD') for r in rows],
        'name': [r.get('ISU_ABBRV') for r in rows],
        'market': [r.get('MKT_NM') for r in rows],
        'sect': [r.get('SECT_TP_NM') for r in rows],
        'open': [num(r.get('TDD_OPNPRC')) for r in rows],
        'high': [num(r.get('TDD_HGPRC')) for r in rows],
        'low': [num(r.get('TDD_LWPRC')) for r in rows],
        'close': [num(r.get('TDD_CLSPRC')) for r in rows],
        'fluc_rt': [num(r.get('FLUC_RT')) for r in rows],
        'volume': [num(r.get('ACC_TRDVOL')) for r in rows],
        'value': [num(r.get('ACC_TRDVAL')) for r in rows],
        'mcap': [num(r.get('MKTCAP')) for r in rows],
        'shares': [num(r.get('LIST_SHRS')) for r in rows],
    })
    if not (df['volume'].fillna(0).sum() > 0):
        return None                                   # holiday: KRX lists the stocks with no trades
    df = df[df['market'].isin(MARKETS) & df['close'].notna()].copy()
    return df


def krx_netbuy(ymd, inv):
    """[12010] net buying (KRW) of one investor type for every stock on one day -> {code: won}."""
    rows = rows_of(krx('dbms/MDC/STAT/standard/MDCSTAT02401', mktId='ALL', invstTpCd=INV[inv],
                       strtDd=ymd, endDd=ymd, share='1', money='1'))
    return {r.get('ISU_SRT_CD'): num(r.get('NETBID_TRDVAL')) for r in rows}


def krx_day(ymd, inv_keys):
    df = krx_prices(ymd)
    if df is None:
        return None
    for k in inv_keys:
        f = krx_netbuy(ymd, k)
        df['net_' + k] = df['code'].map(f).fillna(0.0)
    df.insert(0, 'date', pd.Timestamp(ymd))
    return df


def weekdays(d1, d2):
    d, out = d1, []
    while d <= d2:
        if d.weekday() < 5:
            out.append(d.strftime('%Y%m%d'))
        d += dt.timedelta(days=1)
    return out


def krx_days(ymds, inv_keys, label=''):
    t0, out, fails = time.time(), [], []

    stop = {'why': None}

    def one(ymd):
        if stop['why']:
            return ymd, RuntimeError('skipped: ' + stop['why'])
        try:
            return ymd, krx_day(ymd, inv_keys)
        except KrxRefusing as e:
            stop['why'] = str(e)[:160]
            return ymd, e
        except Exception as e:  # noqa
            return ymd, e

    with ThreadPoolExecutor(NW) as ex:
        for i, (ymd, res) in enumerate(ex.map(one, ymds), 1):
            if isinstance(res, Exception):
                fails.append((ymd, str(res)[:200]))
            elif res is not None:
                out.append(res)
            if i % 25 == 0 or i == len(ymds):
                print(f'  {label}{i}/{len(ymds)} weekdays, {len(out)} trading days, calls {_stat["calls"]}, '
                      f'retries {_stat["retries"]}, fails {len(fails)}, {time.time() - t0:.0f}s', flush=True)
    return out, fails


def tidy(df, inv_keys):
    df['date'] = pd.to_datetime(df['date'])
    for c in ('open', 'high', 'low', 'close'):
        df[c] = df[c].fillna(0).round().astype('int64')
    for c in ('volume', 'value', 'mcap', 'shares'):
        df[c] = df[c].fillna(0).round().astype('int64')
    for k in inv_keys:
        df['net_' + k] = df['net_' + k].fillna(0).round().astype('int64')
    df['fluc_rt'] = df['fluc_rt'].astype('float32')
    return df.sort_values(['code', 'date']).reset_index(drop=True)


def run_backfill(out_dir, y1, y2):
    """One parquet per year. Stocks whose market cap never reached MIN_MCAP in that year are dropped to keep files small."""
    os.makedirs(out_dir, exist_ok=True)
    min_mcap = float(os.environ.get('MIN_MCAP', '1e11'))          # 1,000억
    inv_keys = os.environ.get('INV_KEYS', 'fore,pens,trust,pef,fin,inst').split(',')
    today = dt.datetime.now(KST).date()
    for y in range(int(y1), int(y2) + 1):
        d1 = dt.date(y, 1, 1)
        d2 = min(dt.date(y, 12, 31), today - dt.timedelta(days=1) if dt.datetime.now(KST).hour < 21 else today)
        path = os.path.join(out_dir, f'panel_{y}.parquet')
        if os.path.exists(path) and y != today.year:           # the year is there: only add investor types it lacks
            old = pd.read_parquet(path)
            missing = [k for k in inv_keys if 'net_' + k not in old.columns]
            if not missing:
                print(f'{y}: nothing to add'); continue
            add_days = sorted(old['date'].dt.strftime('%Y%m%d').unique())
            got, fails = {}, []
            t0 = time.time()
            for i, ymd in enumerate(add_days, 1):
                try:
                    got[ymd] = {k: krx_netbuy(ymd, k) for k in missing}
                except KrxRefusing as e:
                    sys.exit(f'{y}: {e}')
                except Exception as e:  # noqa
                    fails.append((ymd, str(e)[:200]))
                if i % 25 == 0 or i == len(add_days):
                    print(f'  {y} add {missing} {i}/{len(add_days)} days, calls {_stat["calls"]}, retries {_stat["retries"]}, fails {len(fails)}, {time.time() - t0:.0f}s', flush=True)
            if fails:
                sys.exit(f'{y}: {len(fails)} days failed while adding {missing}: {fails[:3]}')
            key = old['date'].dt.strftime('%Y%m%d')
            for k in missing:
                old['net_' + k] = [int(round(got[d][k].get(c, 0.0) or 0.0)) for d, c in zip(key, old['code'])]
            old.to_parquet(path, index=False, compression='zstd')
            m = json.load(open(os.path.join(out_dir, f'meta_{y}.json'), encoding='utf-8'))
            m['inv'] = [c[4:] for c in old.columns if c.startswith('net_')]
            json.dump(m, open(os.path.join(out_dir, f'meta_{y}.json'), 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
            print(f'{y}: added {missing}', flush=True)
            continue
        frames, fails = krx_days(weekdays(d1, d2), inv_keys, label=f'{y} ')
        if fails and not any('refused 12 calls' in f[1] or f[1].startswith('skipped') for f in fails):   # one slow retry pass
            print(f'  retrying {len(fails)} failed days', flush=True)
            time.sleep(60)
            more, fails = krx_days([f[0] for f in fails], inv_keys, label=f'{y} retry ')
            frames += more
        if fails:                                              # an incomplete year is not written
            sys.exit(f'{y}: {len(fails)} days failed, year not saved: {fails[:3]}')
        if not frames:
            print(f'{y}: no data'); continue
        df = pd.concat(frames, ignore_index=True)
        n_all = df['code'].nunique()
        keep = df.groupby('code')['mcap'].max()
        keep = set(keep[keep >= min_mcap].index)
        df = tidy(df[df['code'].isin(keep)].copy(), inv_keys)
        df.to_parquet(os.path.join(out_dir, f'panel_{y}.parquet'), index=False, compression='zstd')
        meta = {'year': y, 'days': int(df['date'].nunique()), 'first': str(df['date'].min().date()), 'last': str(df['date'].max().date()),
                'stocks_all': int(n_all), 'stocks_kept': len(keep), 'rows': int(len(df)), 'min_mcap': min_mcap, 'inv': inv_keys,
                'failed_days': fails, 'calls': _stat['calls'], 'retries': _stat['retries'],
                'made_kst': dt.datetime.now(KST).strftime('%Y-%m-%d %H:%M')}
        json.dump(meta, open(os.path.join(out_dir, f'meta_{y}.json'), 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
        print(json.dumps(meta, ensure_ascii=False), flush=True)


def krx_stock_flows(isin, d1, d2):
    """[12009] daily net buying (KRW) by investor type for one stock. KRX takes at most 2 years a call."""
    try:
        j = krx('dbms/MDC/STAT/standard/MDCSTAT02303', inqTpCd='2', trdVolVal='2', askBid='3', isuCd=isin, isuCd2=isin,
                strtDd=d1, endDd=d2, detailView='1', money='1')
    except RuntimeError as e:
        a, b = pd.Timestamp(d1), pd.Timestamp(d2)
        if 'INVALIDPERIOD' not in str(e) or (b - a).days < 60:
            raise
        mid = a + (b - a) / 2                                   # the range was too long for KRX: ask for each half
        out = krx_stock_flows(isin, d1, mid.strftime('%Y%m%d'))
        out.update(krx_stock_flows(isin, (mid + pd.Timedelta(days=1)).strftime('%Y%m%d'), d2))
        return out
    out = {}
    for r in rows_of(j):
        out[str(r.get('TRD_DD')).replace('/', '')] = [num(r.get(f'TRDVAL{i}')) for i in range(1, 12)]
    return out


def run_backfill_types(out_dir, y1, y2):
    """Add the other investor types to year files that only hold foreign net buying. One call per stock covers every type
    for up to two years, so this is cheaper than one call per day and type. Only stocks whose market cap reached
    MIN_MCAP_TYPES (3,000억) in the window are fetched; the rest keep empty cells."""
    min_mcap = float(os.environ.get('MIN_MCAP_TYPES', '3e11'))
    years = [y for y in range(int(y1), int(y2) + 1) if os.path.exists(os.path.join(out_dir, f'panel_{y}.parquet'))]
    if not years:
        print('no year files'); return
    metas = {y: json.load(open(os.path.join(out_dir, f'meta_{y}.json'), encoding='utf-8')) for y in years}
    if all('types' in m for m in metas.values()):
        print(f'{years}: types already added'); return
    dfs = {y: pd.read_parquet(os.path.join(out_dir, f'panel_{y}.parquet')) for y in years}
    allp = pd.concat(dfs.values(), ignore_index=True)
    if 'isin' not in allp.columns:
        sys.exit('year files have no isin column')
    mx = allp.groupby('code')['mcap'].max()
    codes = set(mx[mx >= min_mcap].index)
    sub = allp[allp['code'].isin(codes) & allp['isin'].notna()]
    pairs = sub.groupby(['code', 'isin'])['date'].agg(['min', 'max']).reset_index()
    print(f'{years}: {len(codes)} stocks, {len(pairs)} calls', flush=True)
    got, fails, t0 = {}, [], time.time()
    for i, r in enumerate(pairs.itertuples(index=False), 1):
        try:
            for ymd, vals in krx_stock_flows(r.isin, r.min.strftime('%Y%m%d'), r.max.strftime('%Y%m%d')).items():
                got[(r.code, ymd)] = vals
        except KrxRefusing as e:
            sys.exit(f'{years}: {e}')
        except Exception as e:  # noqa
            fails.append((r.code, str(e)[:160]))
        if i % 50 == 0 or i == len(pairs):
            print(f'  {years} {i}/{len(pairs)} stocks, calls {_stat["calls"]}, retries {_stat["retries"]}, fails {len(fails)}, {time.time() - t0:.0f}s', flush=True)
    if len(fails) > max(5, len(pairs) // 50):
        sys.exit(f'{years}: {len(fails)} stocks failed, nothing saved: {fails[:3]}')
    ix = {k: i for i, k in enumerate(INV_COLS)}
    for y, df in dfs.items():
        key = list(zip(df['code'], df['date'].dt.strftime('%Y%m%d')))
        rows = [got.get(k) for k in key]
        have = sum(v is not None for v in rows)
        nan11 = [float('nan')] * 11
        arr = pd.DataFrame([v if v is not None else nan11 for v in rows], columns=INV_COLS, index=df.index)
        in_codes = df['code'].isin(codes)
        arr.loc[in_codes] = arr.loc[in_codes].fillna(0.0)          # a fetched stock with no row that day did not trade
        chk = (arr.loc[in_codes, 'fore'] - df.loc[in_codes, 'net_fore']).abs()
        for k in ('pens', 'trust', 'pef', 'fin', 'indi'):
            df['net_' + k] = arr[k]
        df['net_inst'] = arr[['fin', 'insur', 'trust', 'pef', 'bank', 'otherfin', 'pens']].sum(axis=1, min_count=7)
        df.to_parquet(os.path.join(out_dir, f'panel_{y}.parquet'), index=False, compression='zstd')
        m = metas[y]
        m['types'] = {'source': 'per-stock [12009]', 'min_mcap': min_mcap, 'stocks': int(in_codes.groupby(df['code']).any().sum()),
                      'rows_matched': int(have), 'rows_in_universe': int(in_codes.sum()), 'failed_stocks': [f[0] for f in fails],
                      'fore_check_max_abs_diff': float(chk.max()) if len(chk) else None, 'fore_check_rows_differ': int((chk > 1).sum())}
        m['inv'] = sorted(c[4:] for c in df.columns if c.startswith('net_'))
        json.dump(m, open(os.path.join(out_dir, f'meta_{y}.json'), 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
        print(json.dumps({'year': y, **m['types']}, ensure_ascii=False), flush=True)


def year_pieces(d1, d2, days=360):
    """KRX refuses long ranges (HTTP 400 INVALIDPERIOD2 above 2 years): split into pieces of <= `days` days."""
    a, b, out = pd.Timestamp(d1), pd.Timestamp(d2), []
    while a <= b:
        e = min(a + pd.Timedelta(days=days), b)
        out.append((a.strftime('%Y%m%d'), e.strftime('%Y%m%d')))
        a = e + pd.Timedelta(days=1)
    return out


def krx_market_flows(d1, d2):
    """[12008] market-wide net buying by investor type, daily, KOSPI and KOSDAQ (KRW)."""
    out = []
    for mkt, mid in (('KOSPI', 'STK'), ('KOSDAQ', 'KSQ')):
        for a, b in year_pieces(d1, d2):
            j = krx('dbms/MDC/STAT/standard/MDCSTAT02203', inqTpCd='2', trdVolVal='2', askBid='3', mktId=mid,
                    strtDd=a, endDd=b, detailView='1', money='1')
            for r in rows_of(j):
                row = {'date': pd.Timestamp(str(r.get('TRD_DD')).replace('/', '-')), 'market': mkt}
                for i, k in enumerate(INV_COLS, 1):
                    row['net_' + k] = num(r.get(f'TRDVAL{i}'))
                out.append(row)
    if not out:
        return pd.DataFrame()
    return pd.DataFrame(out).drop_duplicates(['market', 'date']).sort_values(['market', 'date']).reset_index(drop=True)


def krx_index(d1, d2):
    """KOSPI / KOSDAQ index closes (benchmark and trading calendar)."""
    out = []
    for name, a0, b0 in (('KOSPI', '1', '001'), ('KOSDAQ', '2', '001')):
        for a, b in year_pieces(d1, d2):
            j = krx('dbms/MDC/STAT/standard/MDCSTAT00301', indIdx=a0, indIdx2=b0, strtDd=a, endDd=b, share='2', money='3')
            for r in rows_of(j):
                out.append({'date': pd.Timestamp(str(r.get('TRD_DD')).replace('/', '-')), 'index': name,
                            'close': num(r.get('CLSPRC_IDX')), 'value': num(r.get('ACC_TRDVAL')), 'mcap': num(r.get('MKTCAP'))})
    if not out:
        return pd.DataFrame()
    return pd.DataFrame(out).drop_duplicates(['index', 'date']).sort_values(['index', 'date']).reset_index(drop=True)


def krx_sector_baskets(ymd):
    """Constituents of the sector ETFs listed in universe/kr_extra.txt ([13108] PDF): one basket per sector."""
    wanted = {}
    section = ''
    for line in open(os.path.join(ROOT, 'universe', 'kr_extra.txt'), encoding='utf-8'):
        if line.startswith('#'):
            section = line
            continue
        parts = line.split(None, 1)
        if len(parts) == 2 and '섹터 ETF' in section and parts[0][:6].isdigit():
            wanted[parts[0][:6]] = parts[1].strip()
    etfs = rows_of(krx('dbms/MDC/STAT/standard/MDCSTAT04301', trdDd=ymd, share='1', money='1'))
    isin = {r.get('ISU_SRT_CD'): r.get('ISU_CD') for r in etfs}
    out = []
    for code, label in wanted.items():
        if code not in isin:
            continue
        for r in rows_of(krx('dbms/MDC/STAT/standard/MDCSTAT05001', trdDd=ymd, isuCd=isin[code])):
            c = str(r.get('COMPST_ISU_CD') or '')
            out.append({'etf': code, 'etf_name': label, 'code': c[:6] if len(c) == 6 else c[3:9] if len(c) == 12 else c,
                        'name': r.get('COMPST_ISU_NM'), 'weight': num(r.get('COMPST_RTO')), 'amount': num(r.get('VALU_AMT'))})
    return pd.DataFrame(out)


def krx_industry(ymd):
    """[12025] KRX industry of each stock."""
    out = []
    for mid in ('STK', 'KSQ'):
        for r in rows_of(krx('dbms/MDC/STAT/standard/MDCSTAT03901', mktId=mid, trdDd=ymd, money='1')):
            out.append({'code': r.get('ISU_SRT_CD'), 'name': r.get('ISU_ABBRV'), 'market': r.get('MKT_TP_NM'),
                        'industry': r.get('IDX_IND_NM'), 'mcap': num(r.get('MKTCAP'))})
    return pd.DataFrame(out)


def run_flowkr(data_dir):
    """Rolling panel for the dashboard. First run seeds KEEP_DAYS trading days; later runs add missing days and re-fetch the last 3
    (KRX revises the investor figures in the evening)."""
    out = os.path.join(data_dir, 'flows', 'kr')
    os.makedirs(out, exist_ok=True)
    keep_days = int(os.environ.get('KEEP_DAYS', '280'))
    min_mcap = float(os.environ.get('MIN_MCAP_DAILY', '1e11'))
    inv_keys = ['fore', 'pens', 'trust', 'pef', 'fin', 'inst', 'indi']
    path = os.path.join(out, 'panel.parquet')
    now = dt.datetime.now(KST)
    today = now.date()
    last_ok = today if now.hour >= 18 else today - dt.timedelta(days=1)   # investor figures are final after ~18:00
    old = pd.read_parquet(path) if os.path.exists(path) else pd.DataFrame()
    have = set(old['date'].dt.strftime('%Y%m%d')) if len(old) else set()
    mpath = os.path.join(out, 'meta.json')
    closed = set(json.load(open(mpath, encoding='utf-8')).get('closed_days', [])) if os.path.exists(mpath) else set()
    span = weekdays(last_ok - dt.timedelta(days=int(keep_days * 1.6)), last_ok)
    refetch = set(span[-3:])
    first_have = min(have) if have else ''
    # missing days after the first day we hold (older ones have rolled off), minus known holidays; the last 3 days always
    need = [d for d in span if d in refetch or (d not in have and d not in closed and d > first_have)]
    print(f'flowkr: have {len(have)} days, fetching {len(need)} weekdays up to {last_ok}', flush=True)
    frames, fails = krx_days(need, inv_keys, label='kr ')
    notes = [f'{d}: {m}' for d, m in fails]
    got_days = {f['date'].iloc[0].strftime('%Y%m%d') for f in frames}
    closed |= {d for d in need if d not in got_days and d not in {f[0] for f in fails} and d not in refetch}   # weekdays with no trading
    closed = {d for d in closed if d >= span[0]}
    new = tidy(pd.concat(frames, ignore_index=True), inv_keys) if frames else pd.DataFrame()
    if len(new):
        got = set(new['date'].dt.strftime('%Y%m%d'))
        old = old[~old['date'].dt.strftime('%Y%m%d').isin(got)] if len(old) else old
        df = pd.concat([old, new], ignore_index=True)
    else:
        df = old
    if df.empty:
        sys.exit('flowkr: no data')
    days = sorted(df['date'].unique())[-keep_days:]
    df = df[df['date'].isin(days)]
    latest = df[df['date'] == days[-1]]
    keep = set(latest.loc[latest['mcap'] >= min_mcap, 'code'])
    df = df[df['code'].isin(keep)].sort_values(['code', 'date']).reset_index(drop=True)
    df.to_parquet(path, index=False, compression='zstd')

    d1, d2 = pd.Timestamp(days[0]).strftime('%Y%m%d'), pd.Timestamp(days[-1]).strftime('%Y%m%d')
    for name, fn in (('market', lambda: krx_market_flows(d1, d2)), ('index', lambda: krx_index(d1, d2)),
                     ('industry', lambda: krx_industry(d2)), ('sector_etf', lambda: krx_sector_baskets(d2))):
        try:
            x = fn()
            if len(x):
                if name in ('industry', 'sector_etf'):
                    x.to_csv(os.path.join(out, name + '.csv'), index=False, encoding='utf-8-sig')
                else:
                    x.to_parquet(os.path.join(out, name + '.parquet'), index=False, compression='zstd')
            else:
                notes.append(f'{name}: empty')
        except Exception as e:  # noqa
            notes.append(f'{name}: {str(e)[:200]}')
    meta = {'asof': str(pd.Timestamp(days[-1]).date()), 'first': str(pd.Timestamp(days[0]).date()), 'days': len(days),
            'stocks': int(df['code'].nunique()), 'rows': int(len(df)), 'min_mcap': min_mcap, 'inv': inv_keys,
            'fetched_at_kst': now.strftime('%Y-%m-%d %H:%M'), 'calls': _stat['calls'], 'retries': _stat['retries'], 'notes': notes[:50],
            'closed_days': sorted(closed),
            'units': 'net_* = net buying in KRW (buy minus sell); mcap in KRW; fore=외국인 pens=연기금 등 trust=투신 pef=사모 '
                     'fin=금융투자 inst=기관합계 indi=개인'}
    json.dump(meta, open(os.path.join(out, 'meta.json'), 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print(json.dumps(meta, ensure_ascii=False), flush=True)


# ---------------------------------------------------------------- US
UA = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'}


def http_get(url, headers=None, timeout=60, tries=4):
    last = None
    for a in range(tries):
        try:
            r = requests.get(url, headers={**UA, **(headers or {})}, timeout=timeout)
            if r.status_code == 200:
                return r
            last = f'HTTP {r.status_code}'
            if r.status_code in (403, 404):
                break
        except Exception as e:  # noqa
            last = f'{type(e).__name__}: {e}'
        time.sleep(2 * (a + 1))
    raise RuntimeError(f'{url}: {last}')


SPDR = ['SPY', 'DIA', 'XLB', 'XLC', 'XLE', 'XLF', 'XLI', 'XLK', 'XLP', 'XLRE', 'XLU', 'XLV', 'XLY',       # market + 11 sectors
        'XBI', 'XAR', 'XME', 'KRE', 'XHB', 'XRT', 'XOP', 'XSD', 'XSW', 'KBE', 'KIE', 'XPH', 'XTN']        # SPDR industry funds
COT_CODES = {'13874+': 'S&P 500', '20974+': 'NASDAQ-100', '239742': 'Russell 2000', '12460+': 'DJIA', '1170E1': 'VIX'}
COT_COLS = {'Open_Interest_All': 'oi',
            'Dealer_Positions_Long_All': 'dealer_long', 'Dealer_Positions_Short_All': 'dealer_short',
            'Asset_Mgr_Positions_Long_All': 'am_long', 'Asset_Mgr_Positions_Short_All': 'am_short',
            'Lev_Money_Positions_Long_All': 'lev_long', 'Lev_Money_Positions_Short_All': 'lev_short',
            'Other_Rept_Positions_Long_All': 'other_long', 'Other_Rept_Positions_Short_All': 'other_short',
            'NonRept_Positions_Long_All': 'small_long', 'NonRept_Positions_Short_All': 'small_short'}


def us_cot(years=5):
    """CFTC Traders in Financial Futures (futures only), weekly, index futures."""
    y0 = dt.datetime.now(KST).year
    frames = []
    for y in range(y0 - years + 1, y0 + 1):
        r = http_get(f'https://www.cftc.gov/files/dea/history/fut_fin_txt_{y}.zip')
        z = zipfile.ZipFile(io.BytesIO(r.content))
        df = pd.read_csv(z.open(z.namelist()[0]), low_memory=False)
        df['code'] = df['CFTC_Contract_Market_Code'].astype(str).str.strip()
        df = df[df['code'].isin(COT_CODES)]
        x = pd.DataFrame({'date': pd.to_datetime(df['Report_Date_as_YYYY-MM-DD']), 'code': df['code'],
                          'market': df['code'].map(COT_CODES), 'name': df['Market_and_Exchange_Names'].astype(str).str.strip()})
        for c, k in COT_COLS.items():
            x[k] = pd.to_numeric(df[c], errors='coerce')
        frames.append(x)
    out = pd.concat(frames, ignore_index=True).drop_duplicates(['code', 'date']).sort_values(['market', 'date']).reset_index(drop=True)
    return out


def us_universe():
    """S&P 500 + the extra symbols that are stocks or ETFs."""
    sp = pd.read_csv(os.path.join(ROOT, 'universe', 'us_sp500.csv'))
    rows = [{'symbol': t, 'name': n, 'group': 'S&P500', 'sector': s} for t, n, s in zip(sp['ticker'], sp['name'], sp['sector'])]
    for line in open(os.path.join(ROOT, 'universe', 'us_extra.txt'), encoding='utf-8'):
        line = line.split('#', 1)[0].strip()
        if not line:
            continue
        parts = line.split(None, 1)
        if any(ch in parts[0] for ch in '^='):
            continue
        if parts[0].endswith('.NYB'):
            continue
        rows.append({'symbol': parts[0], 'name': parts[1].strip() if len(parts) > 1 else '', 'group': 'EXTRA', 'sector': ''})
    return pd.DataFrame(rows).drop_duplicates('symbol')


def _norm(sym):
    return ''.join(ch for ch in str(sym).upper() if ch.isalnum())


def finra_candidates(months=8):
    """Settlement dates are mid-month (15th or the business day before) and the last business day of the month."""
    today = dt.datetime.now(KST).date()
    out = []
    y, m = today.year, today.month
    for _ in range(months):
        last = (dt.date(y + (m == 12), (m % 12) + 1, 1) - dt.timedelta(days=1))
        out.append([last - dt.timedelta(days=k) for k in range(0, 5)])
        out.append([dt.date(y, m, 15) - dt.timedelta(days=k) for k in range(0, 5)])
        m -= 1
        if m == 0:
            y, m = y - 1, 12
    return [[d for d in c if d <= today and d.weekday() < 5] for c in out]


def us_short_interest(path, uni):
    """FINRA equity short interest files (all US-listed and OTC). Keeps the universe's symbols, newest 14 settlement dates."""
    old = pd.read_parquet(path) if os.path.exists(path) else pd.DataFrame()
    have = set(old['settle'].dt.strftime('%Y%m%d')) if len(old) else set()
    want = {_norm(s): s for s in uni['symbol']}
    frames, notes = [], []
    for cands in finra_candidates():
        for d in cands:
            ymd = d.strftime('%Y%m%d')
            if ymd in have:
                break
            try:
                r = http_get(f'https://cdn.finra.org/equity/otcmarket/biweekly/shrt{ymd}.csv', tries=1)
            except Exception:
                continue
            df = pd.read_csv(io.StringIO(r.text), sep='|', dtype=str)
            df['key'] = df['symbolCode'].map(_norm)
            df = df[df['key'].isin(want)]
            x = pd.DataFrame({'settle': pd.to_datetime(df['settlementDate']), 'symbol': df['key'].map(want),
                              'market_class': df['marketClassCode'],
                              'short': pd.to_numeric(df['currentShortPositionQuantity'], errors='coerce'),
                              'prev_short': pd.to_numeric(df['previousShortPositionQuantity'], errors='coerce'),
                              'adv': pd.to_numeric(df['averageDailyVolumeQuantity'], errors='coerce'),
                              'days_to_cover': pd.to_numeric(df['daysToCoverQuantity'], errors='coerce')})
            frames.append(x)
            notes.append(f'{ymd}: {len(x)} symbols')
            break
    df = pd.concat([old] + frames, ignore_index=True) if frames else old
    if len(df):
        df = df.sort_values(['symbol', 'settle', 'short']).drop_duplicates(['symbol', 'settle'], keep='last')
        keep = sorted(df['settle'].unique())[-14:]
        df = df[df['settle'].isin(keep)].reset_index(drop=True)
    return df, notes


def yahoo_shares(symbols):
    """Shares outstanding and market cap (Yahoo v7 quote, needs a crumb)."""
    s = requests.Session()
    s.headers.update(UA)
    try:
        s.get('https://fc.yahoo.com', timeout=20)
    except Exception:
        pass
    crumb = s.get('https://query2.finance.yahoo.com/v1/test/getcrumb', timeout=20).text
    out = []
    ys = [x.replace('.', '-') for x in symbols]
    for i in range(0, len(ys), 50):
        r = s.get('https://query2.finance.yahoo.com/v7/finance/quote', params={'symbols': ','.join(ys[i:i + 50]), 'crumb': crumb}, timeout=30)
        for q in ((r.json().get('quoteResponse') or {}).get('result') or []):
            out.append({'symbol': q.get('symbol', '').replace('-', '.'), 'shares_out': q.get('sharesOutstanding'), 'mcap': q.get('marketCap'),
                        'price': q.get('regularMarketPrice'), 'type': q.get('quoteType')})
        time.sleep(0.5)
    return pd.DataFrame(out)


def ssga_navhist(ticker, rows=520):
    """State Street's NAV history file: date, NAV, shares outstanding, total net assets."""
    r = http_get('https://www.ssga.com/us/en/intermediary/etfs/library-content/products/fund-data/etfs/us/'
                 f'navhist-us-en-{ticker.lower()}.xlsx')
    x = pd.read_excel(io.BytesIO(r.content), header=None)
    h = x.index[x[0].astype(str).str.strip() == 'Date'][0]
    d = x.iloc[h + 1:, :4].copy()
    d.columns = ['date', 'nav', 'shares', 'aum']
    d['date'] = pd.to_datetime(d['date'], format='%d-%b-%Y', errors='coerce')
    d = d.dropna(subset=['date'])
    for c in ('nav', 'shares', 'aum'):
        d[c] = pd.to_numeric(d[c], errors='coerce')
    d = d.dropna(subset=['nav', 'shares']).sort_values('date').tail(rows)
    d['flow'] = d['shares'].diff() * d['nav']            # creations minus redemptions, in dollars
    d.insert(0, 'ticker', ticker)
    return d.reset_index(drop=True)


def run_flowus(data_dir):
    out = os.path.join(data_dir, 'flows', 'us')
    os.makedirs(out, exist_ok=True)
    notes, asof = [], {}
    uni = us_universe()

    try:
        cot = us_cot()
        cot.to_parquet(os.path.join(out, 'cot.parquet'), index=False, compression='zstd')
        asof['cot'] = str(cot['date'].max().date())
        print('cot rows', len(cot), 'last', asof['cot'], flush=True)
    except Exception as e:  # noqa
        notes.append(f'cot: {str(e)[:200]}')

    try:
        path = os.path.join(out, 'short_interest.parquet')
        si, n = us_short_interest(path, uni)
        notes += [f'short interest {x}' for x in n]
        if len(si):
            si.to_parquet(path, index=False, compression='zstd')
            asof['short_interest'] = str(si['settle'].max().date())
            print('short interest rows', len(si), 'dates', si['settle'].nunique(), 'last', asof['short_interest'], flush=True)
        else:
            notes.append('short interest: no file found')
    except Exception as e:  # noqa
        notes.append(f'short interest: {str(e)[:200]}')

    try:
        sh = yahoo_shares(list(uni['symbol']))
        if len(sh) >= 400:
            sh.merge(uni, on='symbol', how='left').to_csv(os.path.join(out, 'shares.csv'), index=False)
            asof['shares'] = dt.datetime.now(KST).strftime('%Y-%m-%d')
            print('shares rows', len(sh), flush=True)
        else:
            notes.append(f'shares: only {len(sh)} rows, kept the previous file')
    except Exception as e:  # noqa
        notes.append(f'shares: {str(e)[:200]}')

    frames = []
    for t in SPDR:
        try:
            frames.append(ssga_navhist(t))
        except Exception as e:  # noqa
            notes.append(f'etf {t}: {str(e)[:120]}')
        time.sleep(0.3)
    if frames:
        etf = pd.concat(frames, ignore_index=True)
        etf.to_parquet(os.path.join(out, 'etf_shares.parquet'), index=False, compression='zstd')
        asof['etf'] = str(etf['date'].max().date())
        print('etf rows', len(etf), 'funds', etf['ticker'].nunique(), 'last', asof['etf'], flush=True)

    meta = {'asof': asof, 'fetched_at_kst': dt.datetime.now(KST).strftime('%Y-%m-%d %H:%M'), 'notes': notes[:60],
            'etf_funds': SPDR, 'cot_markets': COT_CODES,
            'units': 'cot: contracts; short_interest: shares; etf flow: USD (change in shares outstanding x NAV)'}
    json.dump(meta, open(os.path.join(out, 'meta.json'), 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print(json.dumps(meta, ensure_ascii=False), flush=True)
    if not asof:
        sys.exit('flowus: every source failed')



def show(label, fn):
    try:
        print(f'[ok] {label}: {fn()}', flush=True)
    except Exception as e:  # noqa
        print(f'[FAIL] {label}: {str(e)[:300]}', flush=True)


def run_probe():
    now = dt.datetime.now(KST)
    d = now.date() - dt.timedelta(days=1)
    while d.weekday() >= 5:
        d -= dt.timedelta(days=1)
    ymd = d.strftime('%Y%m%d')
    print('probe day', ymd, 'now', now.strftime('%Y-%m-%d %H:%M KST'))

    def p_prices():
        j = krx('dbms/MDC/STAT/standard/MDCSTAT01501', mktId='ALL', trdDd=ymd, share='1', money='1')
        rows = rows_of(j)
        return f'keys {list(j.keys())} rows {len(rows)} first {json.dumps(rows[0], ensure_ascii=False) if rows else None}'

    def p_net():
        j = krx('dbms/MDC/STAT/standard/MDCSTAT02401', mktId='ALL', invstTpCd='9000', strtDd=ymd, endDd=ymd, share='1', money='1')
        rows = rows_of(j)
        return f'keys {list(j.keys())} rows {len(rows)} first {json.dumps(rows[0], ensure_ascii=False) if rows else None}'

    def p_old():
        df = krx_day('20150105', ['fore', 'pens'])
        return f'2015-01-05 rows {len(df)} markets {df["market"].value_counts().to_dict()} nonzero fore {(df["net_fore"] != 0).sum()} pens {(df["net_pens"] != 0).sum()}'

    def p_holiday():
        return f'2026-12-25 (holiday) -> {krx_prices("20261225")}'

    def p_mkt():
        x = krx_market_flows((d - dt.timedelta(days=10)).strftime('%Y%m%d'), ymd)
        return f'rows {len(x)} cols {list(x.columns)} last {x.tail(1).to_dict("records")}'

    def p_mkt_long():
        x = krx_market_flows('20240101', ymd)
        return f'3y range in pieces: rows {len(x)} first {x["date"].min()} last {x["date"].max()}'

    def p_baskets():
        x = krx_sector_baskets(ymd)
        return (f'rows {len(x)} etfs {x["etf"].nunique()} stocks {x["code"].nunique()} sample {x.head(3).to_dict("records")} '
                f'weight sum by etf (first 5) {x.groupby("etf_name")["weight"].sum().head(5).round(1).to_dict()}')

    def p_etf_raw():
        etfs = rows_of(krx('dbms/MDC/STAT/standard/MDCSTAT04301', trdDd=ymd, share='1', money='1'))
        one = [r for r in etfs if r.get('ISU_SRT_CD') == '091160']
        pdf = krx('dbms/MDC/STAT/standard/MDCSTAT05001', trdDd=ymd, isuCd=one[0]['ISU_CD']) if one else {}
        rows = rows_of(pdf)
        return f'etf rows {len(etfs)} first {json.dumps(one[0], ensure_ascii=False) if one else None} | pdf keys {list(pdf.keys())} rows {len(rows)} first {json.dumps(rows[0], ensure_ascii=False) if rows else None}'

    def p_idx():
        x = krx_index('20150101', '20151231')
        y = krx_index('20240101', ymd)
        return f'2015 rows {len(x)}; 2024~ rows {len(y)} first {y["date"].min()} last {y["date"].max()} tail {y.tail(1).to_dict("records")}'

    def p_ind():
        x = krx_industry(ymd)
        return f'rows {len(x)} industries {x["industry"].nunique()} sample {x.head(2).to_dict("records")} names {sorted(x["industry"].dropna().unique())[:60]}'


    for label, fn in (('KRX 12001 prices', p_prices), ('KRX 12010 net buy (foreign)', p_net), ('KRX 2015 day', p_old),
                      ('KRX holiday', p_holiday), ('KRX 12008 market flows', p_mkt), ('KRX 12008 long range', p_mkt_long),
                      ('KRX index', p_idx), ('KRX 12025 industry', p_ind), ('KRX ETF + PDF raw', p_etf_raw),
                      ('KRX sector baskets', p_baskets)):
        show(label, fn)
    print('KRX calls', _stat)

    # ---- US sources
    def p_cot():
        r = http_get(f'https://www.cftc.gov/files/dea/history/fut_fin_txt_{now.year}.zip')
        z = zipfile.ZipFile(io.BytesIO(r.content))
        name = z.namelist()[0]
        df = pd.read_csv(z.open(name), low_memory=False)
        m = df[df['Market_and_Exchange_Names'].str.contains('S&P 500|NASDAQ|RUSSELL|VIX|DJIA', case=False, na=False)]
        return (f'{len(r.content)} bytes, file {name}, rows {len(df)}, cols {len(df.columns)}, last date {df["Report_Date_as_YYYY-MM-DD"].max()}, '
                f'markets {sorted(m["Market_and_Exchange_Names"].unique())}, codes {sorted(m["CFTC_Contract_Market_Code"].astype(str).unique())}, '
                f'cols sample {[c for c in df.columns if "Asset_Mgr" in c or "Lev_Money" in c][:8]}')

    def p_cot_wk():
        r = http_get('https://www.cftc.gov/dea/newcot/FinFutWk.txt')
        return f'{len(r.content)} bytes, first line {r.text.splitlines()[0][:200]}'

    def p_finra_file():
        out = []
        for ymd2 in ('20261215', '20261130', '20261113', '20261030'):
            for pat in ('https://cdn.finra.org/equity/otcmarket/biweekly/shrt{}.csv', 'https://cdn.finra.org/equity/regsho/biweekly/shrt{}.csv'):
                try:
                    r = http_get(pat.format(ymd2), tries=1)
                    out.append(f'{pat.format(ymd2)} -> {len(r.content)} bytes; head {r.text[:300]!r}')
                    return ' | '.join(out)
                except Exception as e:  # noqa
                    out.append(f'{ymd2}:{str(e)[-12:]}')
        return ' | '.join(out)

    def p_finra_api():
        r = requests.post('https://api.finra.org/data/group/otcMarket/name/consolidatedShortInterest',
                          headers={**UA, 'Accept': 'application/json', 'Content-Type': 'application/json'},
                          data=json.dumps({'limit': 3, 'compareFilters': [{'compareType': 'equal', 'fieldName': 'symbolCode', 'fieldValue': 'AAPL'}],
                                           'sortFields': ['-settlementDate']}), timeout=60)
        return f'HTTP {r.status_code} {r.text[:600]!r}'

    def p_ssga():
        r = http_get('https://www.ssga.com/us/en/intermediary/etfs/library-content/products/fund-data/etfs/us/navhist-us-en-xlk.xlsx')
        x = pd.read_excel(io.BytesIO(r.content), header=None)
        return f'{len(r.content)} bytes, shape {x.shape}, head {x.head(6).values.tolist()}, tail {x.tail(3).values.tolist()}'

    def p_ishares():
        r = http_get('https://www.ishares.com/us/products/239705/ishares-phlx-semiconductor-etf/1467271812596.ajax?fileType=csv&fileName=SOXX_holdings&dataType=fund')
        return f'{len(r.content)} bytes, head {r.text[:500]!r}'

    def p_yahoo():
        s = requests.Session(); s.headers.update(UA)
        try:
            s.get('https://fc.yahoo.com', timeout=20)
        except Exception:
            pass
        crumb = s.get('https://query2.finance.yahoo.com/v1/test/getcrumb', timeout=20).text
        r = s.get('https://query2.finance.yahoo.com/v7/finance/quote', params={'symbols': 'XLK,SMH,SOXX,AAPL', 'crumb': crumb}, timeout=30)
        j = r.json()
        res = (j.get('quoteResponse') or {}).get('result') or []
        keep = ('symbol', 'sharesOutstanding', 'netAssets', 'marketCap', 'sharesShort', 'shortPercentFloat', 'shortRatio', 'regularMarketPrice')
        return f'HTTP {r.status_code} crumb {len(crumb)} chars; ' + json.dumps([{k: q.get(k) for k in keep} for q in res])

    def p_yahoo_qs():
        s = requests.Session(); s.headers.update(UA)
        try:
            s.get('https://fc.yahoo.com', timeout=20)
        except Exception:
            pass
        crumb = s.get('https://query2.finance.yahoo.com/v1/test/getcrumb', timeout=20).text
        r = s.get('https://query2.finance.yahoo.com/v10/finance/quoteSummary/AAPL',
                  params={'modules': 'defaultKeyStatistics,majorHoldersBreakdown,netSharePurchaseActivity', 'crumb': crumb}, timeout=30)
        j = r.json()
        res = ((j.get('quoteSummary') or {}).get('result') or [{}])[0]
        ks = res.get('defaultKeyStatistics', {})
        pick = {k: (ks.get(k) or {}).get('raw') if isinstance(ks.get(k), dict) else ks.get(k)
                for k in ('sharesShort', 'sharesShortPriorMonth', 'shortRatio', 'shortPercentOfFloat', 'dateShortInterest', 'floatShares', 'heldPercentInstitutions')}
        return f'HTTP {r.status_code} {json.dumps(pick)} holders {json.dumps(res.get("majorHoldersBreakdown", {}))[:300]}'

    for label, fn in (('CFTC TFF yearly zip', p_cot), ('CFTC TFF weekly txt', p_cot_wk), ('FINRA short interest file', p_finra_file),
                      ('FINRA API', p_finra_api), ('SSGA nav history', p_ssga), ('iShares fund csv', p_ishares),
                      ('Yahoo v7 quote', p_yahoo), ('Yahoo quoteSummary', p_yahoo_qs)):
        show(label, fn)


if __name__ == '__main__':
    a = sys.argv[1:]
    if a[:1] == ['probe']:
        run_probe()
    elif a[:1] == ['backfill'] and len(a) == 4:
        run_backfill(a[1], a[2], a[3])
    elif a[:1] == ['backfill_types'] and len(a) == 4:
        run_backfill_types(a[1], a[2], a[3])
    elif a[:1] == ['flowkr'] and len(a) == 2:
        run_flowkr(a[1])
    elif a[:1] == ['flowus'] and len(a) == 2:
        run_flowus(a[1])
    else:
        sys.exit(__doc__)
