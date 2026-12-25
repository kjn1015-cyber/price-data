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
    python scripts/collect_flows.py flowkr DATA_DIR          # rolling KRX panel + market totals + industries -> DATA_DIR/flows/kr/
    python scripts/collect_flows.py flowus DATA_DIR          # COT, short interest, ETF shares -> DATA_DIR/flows/us/

Be gentle with KRX: NW parallel days (default 3), a short pause between calls, back-off on errors.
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
NW = int(os.environ.get('NW', '3'))
PAUSE = float(os.environ.get('KRX_PAUSE', '0.15'))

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
_stat = {'calls': 0, 'retries': 0}
_lock = threading.Lock()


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
    for attempt in range(6):
        try:
            r = krx_session(fresh=attempt >= 2).post(KRX_URL, data=data, timeout=90)
            txt = r.text
            if r.status_code == 200 and txt.lstrip().startswith('{'):
                with _lock:
                    _stat['calls'] += 1
                time.sleep(PAUSE + random.random() * PAUSE)
                return json.loads(txt)
            last = f'HTTP {r.status_code} {txt[:160]!r}'
        except Exception as e:  # noqa
            last = f'{type(e).__name__}: {e}'
        with _lock:
            _stat['retries'] += 1
        time.sleep(2.0 * (attempt + 1) + random.random() * 2)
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

    def one(ymd):
        try:
            return ymd, krx_day(ymd, inv_keys)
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
        frames, fails = krx_days(weekdays(d1, d2), inv_keys, label=f'{y} ')
        if fails:                                              # one slow retry pass
            print(f'  retrying {len(fails)} failed days', flush=True)
            time.sleep(30)
            more, fails = krx_days([f[0] for f in fails], inv_keys, label=f'{y} retry ')
            frames += more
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
        if fails:
            sys.exit(f'{y}: {len(fails)} days failed twice: {fails[:5]}')


def krx_market_flows(d1, d2):
    """[12008] market-wide net buying by investor type, daily, KOSPI and KOSDAQ (KRW)."""
    out = []
    for mkt, mid in (('KOSPI', 'STK'), ('KOSDAQ', 'KSQ')):
        j = krx('dbms/MDC/STAT/standard/MDCSTAT02203', inqTpCd='2', trdVolVal='2', askBid='3', mktId=mid,
                strtDd=d1, endDd=d2, detailView='1', money='1')
        for r in rows_of(j):
            row = {'date': pd.Timestamp(str(r.get('TRD_DD')).replace('/', '-')), 'market': mkt}
            for i, k in enumerate(INV_COLS, 1):
                row['net_' + k] = num(r.get(f'TRDVAL{i}'))
            out.append(row)
    return pd.DataFrame(out).sort_values(['market', 'date']).reset_index(drop=True) if out else pd.DataFrame()


def krx_index(d1, d2):
    """KOSPI / KOSDAQ index closes (benchmark and trading calendar)."""
    out = []
    for name, a, b in (('KOSPI', '1', '001'), ('KOSDAQ', '2', '001')):
        j = krx('dbms/MDC/STAT/standard/MDCSTAT00301', indIdx=a, indIdx2=b, strtDd=d1, endDd=d2, share='2', money='3')
        for r in rows_of(j):
            out.append({'date': pd.Timestamp(str(r.get('TRD_DD')).replace('/', '-')), 'index': name,
                        'close': num(r.get('CLSPRC_IDX')), 'value': num(r.get('ACC_TRDVAL')), 'mcap': num(r.get('MKTCAP'))})
    return pd.DataFrame(out).sort_values(['index', 'date']).reset_index(drop=True) if out else pd.DataFrame()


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
    span = weekdays(last_ok - dt.timedelta(days=int(keep_days * 1.6)), last_ok)
    refetch = set(span[-3:])
    need = [d for d in span if d not in have or d in refetch]
    print(f'flowkr: have {len(have)} days, fetching {len(need)} weekdays up to {last_ok}', flush=True)
    frames, fails = krx_days(need, inv_keys, label='kr ')
    notes = [f'{d}: {m}' for d, m in fails]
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
                     ('industry', lambda: krx_industry(d2))):
        try:
            x = fn()
            if len(x):
                if name == 'industry':
                    x.to_csv(os.path.join(out, 'industry.csv'), index=False, encoding='utf-8-sig')
                else:
                    x.to_parquet(os.path.join(out, name + '.parquet'), index=False, compression='zstd')
            else:
                notes.append(f'{name}: empty')
        except Exception as e:  # noqa
            notes.append(f'{name}: {str(e)[:200]}')
    meta = {'asof': str(pd.Timestamp(days[-1]).date()), 'first': str(pd.Timestamp(days[0]).date()), 'days': len(days),
            'stocks': int(df['code'].nunique()), 'rows': int(len(df)), 'min_mcap': min_mcap, 'inv': inv_keys,
            'fetched_at_kst': now.strftime('%Y-%m-%d %H:%M'), 'calls': _stat['calls'], 'retries': _stat['retries'], 'notes': notes[:50],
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
        return f'3y range rows {len(x)} first {x["date"].min()} last {x["date"].max()}'

    def p_idx():
        x = krx_index('20150101', '20151231')
        y = krx_index('20240101', ymd)
        return f'2015 rows {len(x)}; 2024~ rows {len(y)} first {y["date"].min()} last {y["date"].max()} tail {y.tail(1).to_dict("records")}'

    def p_ind():
        x = krx_industry(ymd)
        return f'rows {len(x)} industries {x["industry"].nunique()} sample {x.head(2).to_dict("records")} names {sorted(x["industry"].dropna().unique())[:60]}'

    def p_stock_long():
        j = krx('dbms/MDC/STAT/standard/MDCSTAT02303', inqTpCd='2', trdVolVal='2', askBid='3', isuCd='KR7005930003', isuCd2='KR7005930003',
                strtDd='20150101', endDd=ymd, detailView='1', money='1')
        rows = rows_of(j)
        return f'per-stock daily, 12y range: rows {len(rows)} first {rows[-1].get("TRD_DD") if rows else None} last {rows[0].get("TRD_DD") if rows else None}'

    for label, fn in (('KRX 12001 prices', p_prices), ('KRX 12010 net buy (foreign)', p_net), ('KRX 2015 day', p_old),
                      ('KRX holiday', p_holiday), ('KRX 12008 market flows', p_mkt), ('KRX 12008 long range', p_mkt_long),
                      ('KRX index', p_idx), ('KRX 12025 industry', p_ind), ('KRX 12009 per-stock long range', p_stock_long)):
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
    elif a[:1] == ['flowkr'] and len(a) == 2:
        run_flowkr(a[1])
    else:
        sys.exit(__doc__)
