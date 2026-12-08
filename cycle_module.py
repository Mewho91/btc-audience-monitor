"""BTC bear-cycle research module for Crypto Cycle Monitor 4.5.

Free data: Explore21 CC BY 4.0, CoinGecko public API, Alternative.me F&G,
mempool.space. YouTube collection is never blocked by market data errors.
No external Python packages needed.
"""
from __future__ import annotations

import csv
import io
import json
import math
import sqlite3
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen
from cycle_extra import collect_extra, enrich_cycle_data

EXPLORE_URL = 'https://charts.explore21.com/data/'
EXPLORE_ATTRIBUTION = 'Explore21 Charts · CC BY 4.0 · https://charts.explore21.com'
COINGECKO_URL = ('https://api.coingecko.com/api/v3/coins/bitcoin?localization=false&tickers=false'
                 '&market_data=true&community_data=false&developer_data=false&sparkline=false')
FEAR_URL = 'https://api.alternative.me/fng/?limit=0&format=json'
BLOCK_URL = 'https://mempool.space/api/blocks/tip/height'
NEXT_HALVING_BLOCK = 1050000
# An initial manually selected reference; change this constant only when the user
# explicitly confirms a different cycle bottom. Not an independently verified cycle bottom.
USER_BOTTOM = {'date': '2026-12-05', 'price_usd': 40891.83, 'status': 'punkt odniesienia — wstępny'}


def fetch_text(url: str, timeout: int = 25) -> str:
    req = Request(url, headers={'User-Agent': 'CryptoCycleMonitor/4.4 (+https://github.com)',
                                'Accept': 'application/json,text/csv,text/plain'})
    with urlopen(req, timeout=timeout) as response:
        return response.read(8_000_000).decode('utf-8-sig')


def schema(conn: sqlite3.Connection) -> None:
    conn.executescript('''
    CREATE TABLE IF NOT EXISTS cycle_metrics (
      metric TEXT NOT NULL, day TEXT NOT NULL, value REAL NOT NULL, source TEXT NOT NULL,
      PRIMARY KEY (metric,day)
    );
    CREATE INDEX IF NOT EXISTS idx_cycle_metrics_day ON cycle_metrics(day);
    CREATE TABLE IF NOT EXISTS cycle_ath (
      singleton INTEGER PRIMARY KEY CHECK(singleton=1),
      ath_price_usd REAL NOT NULL,
      ath_day TEXT NOT NULL,
      source TEXT NOT NULL,
      fetched_at_utc TEXT NOT NULL
    );
    ''')


def finite_number(value):
    try:
        x = float(value)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def parse_explore_csv(content: str, column: str) -> list[tuple[str,float, float | None]]:
    rows = []
    reader = csv.DictReader(io.StringIO(content))
    names = reader.fieldnames or []
    if not {'date', column, 'btc_close_usd'}.issubset(names):
        raise ValueError(f'Niepoprawne kolumny Explore21 {column}: {names}')
    for r in reader:
        try:
            day = date.fromisoformat(r['date']).isoformat()
        except (ValueError,TypeError):
            continue
        v = finite_number(r[column]); p=finite_number(r.get('btc_close_usd'))
        if v is not None:
            rows.append((day, v, p))
    if len(rows) < 3:
        raise ValueError('Explore21 zwrócił mniej niż 3 poprawne wiersze.')
    return rows


def import_explore(conn: sqlite3.Connection) -> int:
    """Two independent CSVs. No deletion, overwrite only same metric/date."""
    count=0
    for metric, file_slug, col in [('mvrv_ratio','bitcoin-mvrv-ratio','mvrv_ratio'),
                                    ('mvrv_z','bitcoin-mvrv-z-score','mvrv_z_score')]:
        try:
            values = parse_explore_csv(fetch_text(EXPLORE_URL+file_slug+'.csv'), col)
            with conn:
                for day,val,price in values:
                    conn.execute('''INSERT INTO cycle_metrics(metric,day,value,source) VALUES (?,?,?,?)
                     ON CONFLICT(metric,day) DO UPDATE SET value=excluded.value,source=excluded.source''',
                     (metric,day,val,'Explore21'))
                    if metric == 'mvrv_ratio':
                        if price is not None and price > 0:
                            conn.execute('''INSERT INTO cycle_metrics(metric,day,value,source) VALUES (?,?,?,?)
                              ON CONFLICT(metric,day) DO UPDATE SET value=excluded.value,source=excluded.source''',
                              ('btc_close',day,price,'Explore21'))
                        if val>0:
                            nupl=1-1/val
                            conn.execute('''INSERT INTO cycle_metrics(metric,day,value,source) VALUES (?,?,?,?)
                              ON CONFLICT(metric,day) DO UPDATE SET value=excluded.value,source=excluded.source''',
                              ('nupl',day,nupl,'Explore21 · z MVRV Ratio'))
            count += len(values)
            print(f'[BTC] {metric}: {len(values)} dni z Explore21')
        except Exception as exc:
            print(f'[UWAGA][BTC] Nie zaktualizowano {metric}: {exc}',file=sys.stderr)
    return count


def import_ath(conn: sqlite3.Connection) -> bool:
    try:
        obj=json.loads(fetch_text(COINGECKO_URL))
        m=obj['market_data']; ath=finite_number(m['ath']['usd']); raw_date=m['ath_date']['usd']
        day=datetime.fromisoformat(raw_date.replace('Z','+00:00')).date().isoformat()
        if not ath or ath<=0: raise ValueError('Nieprawidłowa cena ATH')
        # Save the observed spot price even when the ATH itself has not changed.
        spot=finite_number(m.get('current_price',{}).get('usd'))
        if spot is not None and spot>0:
            with conn:
                conn.execute('''INSERT INTO cycle_metrics(metric,day,value,source) VALUES(?,?,?,?)
                   ON CONFLICT(metric,day) DO UPDATE SET value=excluded.value,source=excluded.source''',
                   ('btc_spot',datetime.now(timezone.utc).date().isoformat(),spot,'CoinGecko'))
        current=conn.execute('SELECT ath_price_usd,ath_day FROM cycle_ath WHERE singleton=1').fetchone()
        # Never lower absolute ATH; don't change the date without a genuinely higher maximum.
        if current and current[0]>=ath:
            return True
        with conn:
            conn.execute('''INSERT INTO cycle_ath(singleton,ath_price_usd,ath_day,source,fetched_at_utc)
                VALUES(1,?,?,?,?) ON CONFLICT(singleton) DO UPDATE SET
                ath_price_usd=excluded.ath_price_usd,ath_day=excluded.ath_day,
                source=excluded.source,fetched_at_utc=excluded.fetched_at_utc''',
                (ath,day,'CoinGecko',datetime.now(timezone.utc).isoformat()))
        print(f'[BTC] ATH: {ath:.2f} USD, {day}')
        return True
    except Exception as exc:
        print(f'[UWAGA][BTC] ATH CoinGecko: {exc}; zachowuję poprzedni rekord',file=sys.stderr)
        return False


def import_fear(conn:sqlite3.Connection) -> None:
    try:
        obj=json.loads(fetch_text(FEAR_URL)); rows=obj['data']
        with conn:
            for item in rows:
                value=finite_number(item.get('value'))
                if value is None or not 0<=value<=100:continue
                day=datetime.fromtimestamp(int(item['timestamp']),timezone.utc).date().isoformat()
                conn.execute('''INSERT INTO cycle_metrics(metric,day,value,source) VALUES(?,?,?,?)
                  ON CONFLICT(metric,day) DO UPDATE SET value=excluded.value,source=excluded.source''',
                  ('fear_greed',day,value,'Alternative.me'))
        print('[BTC] Fear & Greed: zaktualizowano')
    except Exception as exc:
        print(f'[UWAGA][BTC] Fear & Greed: {exc}',file=sys.stderr)


def import_halving(conn:sqlite3.Connection)->None:
    try:
        height=int(fetch_text(BLOCK_URL).strip())
        if height < 0:raise ValueError('Nieprawidłowa wysokość blockchaina')
        next_block=((height//210000)+1)*210000
        days=max(0,(next_block-height)*10/1440)
        with conn:
            today=datetime.now(timezone.utc).date().isoformat()
            for metric,value in [('blocks_tip',height),('blocks_to_halving',next_block-height),('days_to_halving',days)]:
                conn.execute('''INSERT INTO cycle_metrics(metric,day,value,source) VALUES(?,?,?,?)
                ON CONFLICT(metric,day) DO UPDATE SET value=excluded.value,source=excluded.source''',
                (metric,today,value,'mempool.space'))
    except Exception as exc:
        print(f'[UWAGA][BTC] Halving: {exc}',file=sys.stderr)


def collect_cycle(db_path:Path)->None:
    db_path.parent.mkdir(parents=True,exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        schema(conn)
        import_explore(conn)
        import_ath(conn)
        import_fear(conn)
        import_halving(conn)
    # Independent requests: a failure never stops the YouTube job.
    collect_extra(db_path)


def clamp(x:float)->float:return max(0,min(100,x))


def score_time(days:float)->float:
    if days<200:return 0
    if days<300:return clamp((days-200))
    if days<=400:return 100
    return clamp(100*(550-days)/150)


def score_drawdown(percentage:float)->float:
    # percent = negative % from historical ATH; no signal until 50% drawdown.
    severity=-percentage
    if severity<50:return 0
    return clamp(55 + (severity-50)*45/35)   # -50% -> 55, -85% -> 100


def score_mvrv_z(z:float)->float:
    # Breakpoints are provisional, replace after historical calibration.
    if z>=1:return 0
    if z>=0:return clamp(65*(1-z))
    return clamp(65+35*(-z)/0.5)


def score_nupl(n:float)->float:
    # 0.125 (middle 0-0.25 hope/fear band) starts to signal, below 0 strongest.
    if n>=0.125:return 0
    if n>=0:return clamp(65*(0.125-n)/0.125)
    return clamp(65+35*(-n)/0.25)


def cycle_data(db_path:Path)->dict:
    """Use stored daily closes and only the real ATH from CoinGecko."""
    out={'history':[],'ath':None,'bottom':USER_BOTTOM,'latest':None,'fear':None,'halving':None,'spot':None,'fear_history':[],
         'sources':{'onchain':'Explore21 Charts, CC BY 4.0','ath':'CoinGecko',
                    'fear':'Alternative.me','block':'mempool.space'}}
    if not db_path.exists():return out
    with sqlite3.connect(db_path) as conn:
        schema(conn)
        ath=conn.execute('SELECT ath_price_usd,ath_day,source FROM cycle_ath WHERE singleton=1').fetchone()
        if ath:out['ath']={'price':ath[0],'date':ath[1],'source':ath[2]}
        rows=conn.execute('SELECT day,metric,value FROM cycle_metrics ORDER BY day').fetchall()
    by_day={}
    for day,metric,val in rows:
        by_day.setdefault(day,{})[metric]=val
    for day,vals in sorted(by_day.items()):
        if not all(k in vals for k in ('btc_close','mvrv_z','nupl')):continue
        price=vals['btc_close'];z=vals['mvrv_z'];nupl=vals['nupl'];ath=out['ath']
        time_days=(date.fromisoformat(day)-date.fromisoformat(ath['date'])).days if ath and day>=ath['date'] else None
        down=(price/ath['price']-1)*100 if ath and day>=ath['date'] else None
        scores={'time':round(score_time(time_days),1) if time_days is not None else None,
                'drawdown':round(score_drawdown(down),1) if down is not None else None,
                'mvrv_z':round(score_mvrv_z(z),1), 'nupl':round(score_nupl(nupl),1)}
        available=[v for v in scores.values() if v is not None]
        # Composite requires all 4; no hidden reweighting when a source is absent.
        composite=round(sum(available)/4,1) if len(available)==4 else None
        out['history'].append({'date':day,'price':round(price,2),'mvrv_z':round(z,4),
             'nupl':round(nupl,4),'mvrv_ratio':round(vals.get('mvrv_ratio',0),4),
             'days_since_ath':time_days,'drawdown_pct':round(down,2) if down is not None else None,
             'scores':scores,'composite':composite})
    out['latest']=out['history'][-1] if out['history'] else None
    out['fear_history']=[{'date':d,'value':r['fear_greed']} for d,r in sorted(by_day.items()) if 'fear_greed' in r]
    for metric,target in [('fear_greed','fear'),('days_to_halving','halving'),('btc_spot','spot')]:
        choices=[(d,r[metric]) for d,r in by_day.items() if metric in r]
        if choices:
            day,val=max(choices,key=lambda x:x[0]);out[target]={'date':day,'value':round(val,2)}
    return enrich_cycle_data(out,db_path)
