"""Turn the collected flow data into the small tables the 수급 dashboard reads.

    python scripts/flows_dashboard.py DATA_DIR        # reads DATA_DIR/flows/{kr,us}, writes DATA_DIR/flows/dash/*.csv + summary.json

Korea (amounts in 억 원, strengths in % of market cap)
    kr_market.csv         date, market(전체/코스피/코스닥), net buying by investor type per day, index close
    kr_summary.csv        mkt(all/kospi/kosdaq), key, investor, d1/d5/d20/d60 (억 원), d5_jo/d20_jo/d60_jo (조 원)
    kr_sector.csv         one row per sector basket (constituents of the sector ETFs): net buying / basket market cap
    kr_stocks.csv         one row per stock with market cap >= 3,000억: flow strength by investor and window, 60-day high flag
US
    us_cot.csv            weekly net positions in index futures by trader group (contracts, % of open interest)
    us_cot_latest.csv     latest week per market: net, 1- and 4-week change, 3-year percentile
    us_etf.csv            SPDR funds: flows over 1/5/20/60 days (USD millions, % of assets), 20-day price change
    us_etf_daily.csv      daily flows for the last 130 days
    us_short.csv          S&P 500 stocks: short interest as % of shares outstanding, change from the previous settlement date
    us_short_sector.csv   median short interest by sector

A missing input only drops its own tables; summary.json lists what was written and each table's as-of date.
"""
import datetime as dt
import json
import os
import sys

import numpy as np
import pandas as pd

KST = dt.timezone(dt.timedelta(hours=9))
EOK = 1e8
KR_MIN_MCAP = 3e11
INV7 = ['fore', 'pens', 'trust', 'pef', 'fin', 'inst', 'indi']
INV_KO = {'fore': '외국인', 'pens': '연기금', 'trust': '투신', 'pef': '사모', 'fin': '금융투자', 'insur': '보험', 'bank': '은행',
          'otherfin': '기타금융', 'corp': '기타법인', 'indi': '개인', 'otherfore': '기타외국인', 'instx': '기관(금융투자 제외)'}
ETF_KO = {'SPY': 'S&P 500', 'DIA': '다우', 'XLB': '소재', 'XLC': '커뮤니케이션', 'XLE': '에너지', 'XLF': '금융', 'XLI': '산업재', 'XLK': '기술',
          'XLP': '필수소비재', 'XLRE': '부동산', 'XLU': '유틸리티', 'XLV': '헬스케어', 'XLY': '경기소비재', 'XBI': '바이오(동일가중)',
          'XAR': '방산·항공', 'XME': '금속·광산', 'KRE': '지역은행', 'XHB': '주택건설', 'XRT': '소매', 'XOP': '석유·가스 탐사', 'XSD': '반도체(동일가중)',
          'XSW': '소프트웨어', 'KBE': '은행', 'KIE': '보험', 'XPH': '제약', 'XTN': '운송'}
ETF_GROUP = {**{t: '시장' for t in ('SPY', 'DIA')},
             **{t: '섹터' for t in ('XLB', 'XLC', 'XLE', 'XLF', 'XLI', 'XLK', 'XLP', 'XLRE', 'XLU', 'XLV', 'XLY')}}
SECTOR_KO = {'Information Technology': '기술', 'Health Care': '헬스케어', 'Financials': '금융', 'Consumer Discretionary': '경기소비재',
             'Communication Services': '커뮤니케이션', 'Industrials': '산업재', 'Consumer Staples': '필수소비재', 'Energy': '에너지',
             'Utilities': '유틸리티', 'Real Estate': '부동산', 'Materials': '소재'}


def pct_rank(s, v):
    s = pd.Series(s).dropna()
    return float((s <= v).mean() * 100) if len(s) else np.nan


# ---------------------------------------------------------------- Korea
def build_kr(src, out, summary):
    panel = pd.read_parquet(os.path.join(src, 'panel.parquet')).sort_values(['code', 'date'])
    days = np.sort(panel['date'].unique())
    last = days[-1]
    summary['kr_asof'] = str(pd.Timestamp(last).date())
    panel['net_instx'] = panel['net_inst'] - panel['net_fin']

    # --- market totals
    mpath = os.path.join(src, 'market.parquet')
    if os.path.exists(mpath):
        m = pd.read_parquet(mpath)
        cols = [c for c in m.columns if c.startswith('net_')]
        tot = m.groupby('date')[cols].sum().reset_index().assign(market='전체')
        m = pd.concat([m.replace({'market': {'KOSPI': '코스피', 'KOSDAQ': '코스닥'}}), tot], ignore_index=True)
        m['net_etcinst'] = m['net_insur'] + m['net_bank'] + m['net_otherfin']
        keep = ['fore', 'pens', 'trust', 'pef', 'fin', 'etcinst', 'corp', 'indi']
        o = m[['date', 'market']].copy()
        for k in keep:
            o[k] = (m['net_' + k] / EOK).round(0)
        ipath = os.path.join(src, 'index.parquet')
        if os.path.exists(ipath):
            ix = pd.read_parquet(ipath).replace({'index': {'KOSPI': '코스피', 'KOSDAQ': '코스닥'}})
            o = o.merge(ix.rename(columns={'index': 'market', 'close': 'index_close'})[['date', 'market', 'index_close']], on=['date', 'market'], how='left')
            kospi = ix[ix['index'] == '코스피'].set_index('date')['close']
            o.loc[o['market'] == '전체', 'index_close'] = o.loc[o['market'] == '전체', 'date'].map(kospi).to_numpy()
        o = o.sort_values(['market', 'date'])
        o['date'] = o['date'].dt.strftime('%Y-%m-%d')
        o.to_csv(os.path.join(out, 'kr_market.csv'), index=False)
        rows = []
        mkt_id = {'전체': 'all', '코스피': 'kospi', '코스닥': 'kosdaq'}
        for mk, g in o.groupby('market'):
            for k in keep:
                s = g[k]
                row = {'mkt': mkt_id[mk], 'key': k, 'market': mk, 'investor': INV_KO.get(k, '기타기관'), 'd1': int(s.iloc[-1])}
                for w in (5, 20, 60):
                    row[f'd{w}'] = int(s.tail(w).sum())
                    row[f'd{w}_jo'] = round(s.tail(w).sum() / 1e4, 2)
                rows.append(row)
        pd.DataFrame(rows).to_csv(os.path.join(out, 'kr_summary.csv'), index=False)
        summary['tables'] += ['kr_market', 'kr_summary']

    # --- per stock
    rows = []
    cs_cols = ['fore', 'pens', 'trust', 'pef', 'instx', 'indi']
    for code, g in panel.groupby('code', sort=False):
        if g['date'].iloc[-1] != last or g['mcap'].iloc[-1] < KR_MIN_MCAP or len(g) < 61:
            continue
        c = g['close'].to_numpy('float64'); fl = g['fluc_rt'].to_numpy('float64'); n = len(g)
        raw = np.ones(n); raw[1:] = c[1:] / np.where(c[:-1] > 0, c[:-1], np.nan)
        exp = 1 + fl / 100
        r = np.where(np.abs(raw - exp) > 0.006, exp, raw); r[0] = 1; r = np.where(np.isfinite(r) & (r > 0), r, 1)
        adj = np.cumprod(r)
        mcap = g['mcap'].iloc[-1]
        row = {'code': code, 'name': g['name'].iloc[-1], 'market': '코스피' if g['market'].iloc[-1] == 'KOSPI' else '코스닥',
               'mcap': round(mcap / EOK), 'close': int(c[-1]), 'ret1': round((r[-1] - 1) * 100, 2),
               'ret5': round((adj[-1] / adj[-6] - 1) * 100, 2), 'ret20': round((adj[-1] / adj[-21] - 1) * 100, 2),
               'ret60': round((adj[-1] / adj[-61] - 1) * 100, 2),
               'high60': int(adj[-1] > adj[-61:-1].max() and g['volume'].iloc[-1] > 0),
               'high60_5d': int(any(adj[-1 - k] > adj[-61 - k:-1 - k].max() for k in range(0, 5) if n >= 62 + k)),
               'value20': round(g['value'].tail(20).mean() / EOK, 1)}
        for k in cs_cols:
            x = g['net_' + k].to_numpy('float64')
            for w in (5, 20, 60):
                row[f'{k}{w}'] = round(x[-w:].sum() / mcap * 100, 2)
        row['mcap_jo'] = round(mcap / 1e12, 2)
        row['high60_mark'] = '●' if row['high60_5d'] else ''
        f = g['net_fore'].to_numpy('float64')
        streak = 0
        for v in f[::-1]:
            if v > 0 and streak >= 0:
                streak += 1
            elif v < 0 and streak <= 0:
                streak -= 1
            else:
                break
        row['fore_streak'] = streak
        rows.append(row)
    st = pd.DataFrame(rows)

    # --- sector baskets (sector ETF constituents)
    spath = os.path.join(src, 'sector_etf.csv')
    sector_of = {}
    if os.path.exists(spath):
        b = pd.read_csv(spath, dtype={'etf': str, 'code': str})
        b = b[b['code'].str.len() == 6]
        prim = b.sort_values('weight', ascending=False).drop_duplicates('code')
        sector_of = dict(zip(prim['code'], prim['etf_name']))
        lastp = panel[panel['date'] == last].set_index('code')
        srows = []
        for (etf, name), g in b.groupby(['etf', 'etf_name']):
            codes = [c for c in g['code'] if c in lastp.index]
            if not codes:
                continue
            sub = panel[panel['code'].isin(codes)]
            mc = lastp.loc[codes, 'mcap'].sum()
            byday = sub.groupby('date')[['net_fore', 'net_pens', 'net_trust', 'net_pef', 'net_instx', 'net_indi', 'mcap']].sum()
            row = {'etf': etf, 'sector': name, 'n': len(codes), 'mcap': round(mc / 1e12, 1)}
            for k in ('fore', 'pens', 'trust', 'pef', 'instx', 'indi'):
                for w in (5, 20, 60):
                    row[f'{k}{w}'] = round(byday['net_' + k].tail(w).sum() / mc * 100, 2)
                row[f'{k}20_eok'] = round(byday['net_' + k].tail(20).sum() / EOK)
            mm = byday['mcap']
            row['ret20'] = round((mm.iloc[-1] / mm.iloc[-21] - 1) * 100, 2) if len(mm) > 21 else np.nan
            row['ret5'] = round((mm.iloc[-1] / mm.iloc[-6] - 1) * 100, 2) if len(mm) > 6 else np.nan
            if len(st):
                hs = st[st['code'].isin(codes)]
                row['n_high60'] = int(hs['high60_5d'].sum())
            srows.append(row)
        pd.DataFrame(srows).sort_values('fore20', ascending=False).to_csv(os.path.join(out, 'kr_sector.csv'), index=False)
        summary['tables'].append('kr_sector')
    ind = {}
    ipath = os.path.join(src, 'industry.csv')
    if os.path.exists(ipath):
        x = pd.read_csv(ipath, dtype={'code': str})
        ind = dict(zip(x['code'], x['industry']))
    if len(st):
        st['sector'] = [sector_of.get(c) or ind.get(c) or '' for c in st['code']]
        st['in_basket'] = [int(c in sector_of) for c in st['code']]
        st = st.sort_values('fore20', ascending=False)
        st.to_csv(os.path.join(out, 'kr_stocks.csv'), index=False)
        summary['tables'].append('kr_stocks')
        summary['kr_stocks'] = int(len(st))
        summary['kr_high60'] = int(st['high60'].sum())


# ---------------------------------------------------------------- US
def build_us(src, data_dir, out, summary):
    bars = None
    bpath = os.path.join(data_dir, 'us', 'bars.parquet')
    if os.path.exists(bpath):
        bars = pd.read_parquet(bpath, columns=['sym', 'date', 'adjclose']).sort_values(['sym', 'date'])
    ret20 = {}
    if bars is not None:
        for sym, s in bars.groupby('sym')['adjclose']:
            v = s.to_numpy()
            if len(v) > 21 and v[-21] > 0:
                ret20[sym.replace('-', '.')] = round((v[-1] / v[-21] - 1) * 100, 2)

    # --- COT
    p = os.path.join(src, 'cot.parquet')
    if os.path.exists(p):
        c = pd.read_parquet(p).sort_values(['market', 'date'])
        for a in ('dealer', 'am', 'lev', 'other', 'small'):
            c[a + '_net'] = c[a + '_long'] - c[a + '_short']
            c[a + '_net_pct'] = (c[a + '_net'] / c['oi'] * 100).round(2)
        cutoff = c['date'].max() - pd.Timedelta(days=365 * 3 + 7)
        o = c[c['date'] >= cutoff][['date', 'market', 'oi', 'am_net', 'lev_net', 'dealer_net', 'other_net', 'small_net',
                                    'am_net_pct', 'lev_net_pct', 'dealer_net_pct']].copy()
        o['date'] = o['date'].dt.strftime('%Y-%m-%d')
        o.to_csv(os.path.join(out, 'us_cot.csv'), index=False)
        rows = []
        for mk, g in c[c['date'] >= cutoff].groupby('market'):
            g = g.sort_values('date')
            row = {'id': {'S&P 500': 'sp500', 'NASDAQ-100': 'ndx', 'Russell 2000': 'rut', 'DJIA': 'djia', 'VIX': 'vix'}.get(mk, mk),
                   'market': mk, 'date': g['date'].iloc[-1].strftime('%Y-%m-%d'), 'oi': int(g['oi'].iloc[-1])}
            for a in ('am', 'lev'):
                s = g[a + '_net']; sp = g[a + '_net_pct']
                row.update({a + '_net': int(s.iloc[-1]), a + '_net_pct': round(float(sp.iloc[-1]), 1),
                            a + '_chg1w': int(s.iloc[-1] - s.iloc[-2]) if len(s) > 1 else np.nan,
                            a + '_chg4w': int(s.iloc[-1] - s.iloc[-5]) if len(s) > 4 else np.nan,
                            a + '_pctile': round(pct_rank(sp, sp.iloc[-1]))})
            rows.append(row)
        order = {'S&P 500': 0, 'NASDAQ-100': 1, 'Russell 2000': 2, 'DJIA': 3, 'VIX': 4}
        pd.DataFrame(rows).sort_values('market', key=lambda s: s.map(order)).to_csv(os.path.join(out, 'us_cot_latest.csv'), index=False)
        summary['tables'] += ['us_cot', 'us_cot_latest']
        summary['cot_asof'] = str(c['date'].max().date())

    # --- ETF flows
    p = os.path.join(src, 'etf_shares.parquet')
    if os.path.exists(p):
        e = pd.read_parquet(p).sort_values(['ticker', 'date'])
        rows = []
        for t, g in e.groupby('ticker'):
            f = g['flow'].fillna(0) / 1e6
            aum = g['aum'].iloc[-1]
            row = {'ticker': t, 'name': ETF_KO.get(t, t), 'group': ETF_GROUP.get(t, '산업'), 'date': g['date'].iloc[-1].strftime('%Y-%m-%d'),
                   'aum': round(aum / 1e9, 2)}
            for w in (1, 5, 20, 60):
                row[f'flow{w}'] = round(f.tail(w).sum(), 1)
                base = g['aum'].iloc[-w - 1] if len(g) > w else np.nan
                row[f'flow{w}_pct'] = round(f.tail(w).sum() * 1e6 / base * 100, 2) if base and base > 0 else np.nan
            row['ret20'] = ret20.get(t, np.nan)
            rows.append(row)
        pd.DataFrame(rows).sort_values('flow20_pct', ascending=False).to_csv(os.path.join(out, 'us_etf.csv'), index=False)
        d = e.groupby('ticker').tail(130)[['date', 'ticker', 'flow', 'aum']].copy()
        d['flow'] = (d['flow'] / 1e6).round(1); d['aum'] = (d['aum'] / 1e9).round(3)
        d['date'] = d['date'].dt.strftime('%Y-%m-%d')
        d.to_csv(os.path.join(out, 'us_etf_daily.csv'), index=False)
        summary['tables'] += ['us_etf', 'us_etf_daily']
        summary['etf_asof'] = str(e['date'].max().date())

    # --- short interest
    p = os.path.join(src, 'short_interest.parquet')
    sp = os.path.join(src, 'shares.csv')
    if os.path.exists(p) and os.path.exists(sp):
        si = pd.read_parquet(p).sort_values(['symbol', 'settle'])
        sh = pd.read_csv(sp)
        sh = sh[sh['group'] == 'S&P500'].set_index('symbol')
        dates = np.sort(si['settle'].unique())
        rows = []
        for sym, g in si.groupby('symbol'):
            if sym not in sh.index or g['settle'].iloc[-1] != dates[-1]:
                continue
            so = sh.loc[sym, 'shares_out']
            if not (isinstance(so, (int, float, np.integer, np.floating)) and so > 0):
                continue
            cur = g['short'].iloc[-1]
            prev = g['short'].iloc[-2] if len(g) > 1 else g['prev_short'].iloc[-1]
            first = g['short'].iloc[0]
            rows.append({'symbol': sym, 'name': sh.loc[sym, 'name'], 'sector': SECTOR_KO.get(sh.loc[sym, 'sector'], sh.loc[sym, 'sector']),
                         'settle': pd.Timestamp(dates[-1]).strftime('%Y-%m-%d'),
                         'short_pct': round(cur / so * 100, 2), 'prev_pct': round(prev / so * 100, 2),
                         'chg_pp': round((cur - prev) / so * 100, 2),
                         'chg_pct': round((cur / prev - 1) * 100, 1) if prev and prev > 0 else np.nan,
                         'chg_span_pp': round((cur - first) / so * 100, 2), 'span_from': g['settle'].iloc[0].strftime('%Y-%m-%d'),
                         'days_to_cover': round(float(g['days_to_cover'].iloc[-1]), 1) if pd.notna(g['days_to_cover'].iloc[-1]) else np.nan,
                         'short_m': round(cur / 1e6, 2), 'mcap_b': round(sh.loc[sym, 'mcap'] / 1e9, 1) if pd.notna(sh.loc[sym, 'mcap']) else np.nan,
                         'ret20': ret20.get(sym, np.nan)})
        s = pd.DataFrame(rows)
        if len(s):
            s.sort_values('short_pct', ascending=False).to_csv(os.path.join(out, 'us_short.csv'), index=False)
            sec = s.groupby('sector').agg(n=('symbol', 'size'), short_pct_median=('short_pct', 'median'), chg_pp_median=('chg_pp', 'median'),
                                          rising=('chg_pp', lambda x: int((x > 0).sum()))).round(2).reset_index()
            sec.sort_values('short_pct_median', ascending=False).to_csv(os.path.join(out, 'us_short_sector.csv'), index=False)
            summary['tables'] += ['us_short', 'us_short_sector']
            summary['short_asof'] = pd.Timestamp(dates[-1]).strftime('%Y-%m-%d')
            summary['short_prev'] = pd.Timestamp(dates[-2]).strftime('%Y-%m-%d') if len(dates) > 1 else None


def main(data_dir):
    out = os.path.join(data_dir, 'flows', 'dash')
    os.makedirs(out, exist_ok=True)
    summary = {'made_kst': dt.datetime.now(KST).strftime('%Y-%m-%d %H:%M'), 'tables': [], 'notes': []}
    for name, fn in (('kr', lambda: build_kr(os.path.join(data_dir, 'flows', 'kr'), out, summary)),
                     ('us', lambda: build_us(os.path.join(data_dir, 'flows', 'us'), data_dir, out, summary))):
        try:
            fn()
        except Exception as e:  # noqa
            summary['notes'].append(f'{name}: {type(e).__name__}: {str(e)[:300]}')
    asof = [{'key': k, 'date': summary.get(f)} for k, f in (('kr', 'kr_asof'), ('cot', 'cot_asof'), ('etf', 'etf_asof'),
                                                              ('short', 'short_asof'), ('short_prev', 'short_prev')) if summary.get(f)]
    asof.append({'key': 'made', 'date': summary['made_kst']})
    pd.DataFrame(asof).to_csv(os.path.join(out, 'asof.csv'), index=False)
    json.dump(summary, open(os.path.join(out, 'summary.json'), 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False))
    if not summary['tables']:
        sys.exit('flows_dashboard: nothing written')


if __name__ == '__main__':
    main(sys.argv[1])
