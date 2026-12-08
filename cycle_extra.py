"""Crypto Cycle Monitor 4.5: supplemental bear metrics and separate ETF trend.

Uses only Python stdlib; failures preserve previous SQLite observations.
Data: BGeometrics keyless free CSV, CBBI from CoinBoss, ETF flows from TFTC CC BY 4.0.
Scores/thresholds are USER RESEARCH assumptions, NOT statistical forecasts.
"""
from __future__ import annotations

import csv
from bisect import bisect_right
import io
import json
import math
import sqlite3
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.request import Request, urlopen

BG_BASE = 'https://bitcoin-data.com/v1/'
CBBI_URL = 'https://www.coinboss.com/api/indicators/cbbi'
ETF_URL = 'https://www.tftc.io/bitcoin-etf-flows/data.json'
BG_ENDPOINTS = {
    'lth_price': 'lth-realized-price',
    'lth_sopr': 'lth-sopr',
    'vdd': 'vdd-multiple',
    'etf_balance_btc': 'etf-btc-total',
}
WEIGHTS = {'time': 14, 'drawdown': 15, 'mvrv_z': 16, 'nupl': 16,
           'rsi_monthly': 5, 'vdd': 2, 'lth_price': 14, 'lth_sopr': 13, 'cbbi': 5}
assert sum(WEIGHTS.values()) == 100


def _get(url, max_bytes=8_000_000):
    req = Request(url, headers={'User-Agent':'CryptoCycleMonitor/4.5',
                                'Accept':'application/json,text/csv,text/plain'})
    with urlopen(req, timeout=22) as r:
        raw = r.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise ValueError(f'Źródło przekroczyło {max_bytes} bajtów: {url}')
    return raw.decode('utf-8-sig')


def _num(v):
    if isinstance(v,bool):return None
    try:
        n=float(v)
        return n if math.isfinite(n) else None
    except (TypeError,ValueError):return None


def _day(raw):
    if isinstance(raw,(int,float)):
        n=float(raw)
        try:return datetime.fromtimestamp(n/(1000 if n>1e11 else 1),tz=timezone.utc).date().isoformat()
        except (ValueError, OverflowError, OSError):return None
    s=str(raw or '').strip()
    if not s:return None
    if s.isdigit():return _day(float(s))
    try:return date.fromisoformat(s[:10]).isoformat()
    except ValueError:return None


def _store(conn, metric, samples, source):
    if not samples:return 0
    rows=[]
    for d,v in samples:
        val=_num(v);dt=_day(d)
        if dt is None or val is None:continue
        if metric in ('lth_price','lth_sopr','vdd','cbbi','etf_balance_btc') and val < 0:continue
        rows.append((metric,dt,val,source))
    if not rows:return 0
    # Keep every historic date. Corrections can replace only the same metric and day.
    with conn:
        conn.executemany('''INSERT INTO cycle_metrics(metric,day,value,source) VALUES(?,?,?,?)
          ON CONFLICT(metric,day) DO UPDATE SET value=excluded.value,source=excluded.source''',rows)
    return len(rows)


def _parse_bg_csv(text, slug):
    reader=csv.DictReader(io.StringIO(text))
    names=[(s or '').strip() for s in reader.fieldnames or []]
    if not names:raise ValueError('Brak nagłówków CSV')
    normalized={n.lower().replace('-','_'):n for n in names}
    daykey=next((normalized[k] for k in ('date','day','timestamp','time','d') if k in normalized),None)
    if not daykey:raise ValueError(f'Brak daty w CSV: {names}')
    candidate=[slug.replace('-','_'),slug,'value','v','close','val','y']
    valkey=next((normalized[k] for k in candidate if k in normalized and normalized[k]!=daykey),None)
    if not valkey:
        # Avoid guessing from price and other diagnostic columns.
        options=[n for n in names if n!=daykey and n.lower().replace('-','_') not in ('btc_price','price','usd','source')]
        if len(options)==1:valkey=options[0]
    if not valkey:raise ValueError(f'Niejednoznaczne kolumny CSV: {names}')
    rows=[(d,v) for r in reader if (d:=_day(r.get(daykey))) and (v:=_num(r.get(valkey))) is not None]
    if len(rows)<1:raise ValueError('Brak poprawnych wierszy CSV')
    return rows


def _cbbi_rows(body):
    if body.get('success') is False:raise ValueError('CoinBoss success=false')
    series=body.get('series')
    if not isinstance(series,list) or not series:raise ValueError('Brak series[]')
    candidates=[]
    for s in series:
        if not isinstance(s,dict) or not isinstance(s.get('data'),list):continue
        name=str(s.get('name','')).lower()
        if len(series)>1 and not any(tag in name for tag in ('cbbi','confidence','bull run','index')):continue
        rows=[]
        for item in s['data']:
            if isinstance(item,(list,tuple)) and len(item)>=2:
                d=_day(item[0]);v=_num(item[1])
            elif isinstance(item,dict):
                d=_day(item.get('date',item.get('time',item.get('timestamp'))));v=_num(item.get('value',item.get('score')))
            else:continue
            if d and v is not None and 0<=v<=100:rows.append((d,v))
        if len(rows)>5:candidates.append((len(rows),rows))
    if not candidates:raise ValueError('Nie rozpoznano szeregu CBBI 0–100')
    return max(candidates,key=lambda x:x[0])[1]


def _etf_rows(obj):
    # TFTC provides a versioned series with one row per trading session.
    # Parse only objects containing an explicit netFlowUsd, never infer from AUM.
    collections=[]
    def walk(v,level=0):
        if level>5:return
        if isinstance(v,list):
            count=sum(isinstance(it,dict) and 'netFlowUsd' in it and ('date' in it or 'day' in it) for it in v)
            if count>=2:collections.append((count,v))
            else:
                for it in v[:5]:walk(it,level+1)
        elif isinstance(v,dict):
            for k,val in v.items():
                if isinstance(val,(list,dict)) and k not in ('perEtfUsd','funds'):walk(val,level+1)
    walk(obj)
    if not collections:raise ValueError('Nie rozpoznano tabeli dziennych ETF netFlowUsd')
    result=[]
    for row in max(collections,key=lambda x:x[0])[1]:
        d=_day(row.get('date',row.get('day')));v=_num(row.get('netFlowUsd'))
        if not d or v is None:continue
        if row.get('isHoliday') is True:continue
        result.append((d,v))
    if len(result)<2:raise ValueError('Za mało poprawnych sesji ETF')
    return result


def _monthly_rsi(closes,period=12):
    """Wilder RSI(12) of CLOSED UTC months, one data point per month-end."""
    monthly={}
    for d,p in sorted(closes):
        if _num(p) is not None and p>0: monthly[d[:7]]=(d,p)
    today=datetime.now(timezone.utc).date()
    months=[(m,d,p) for m,(d,p) in sorted(monthly.items()) if m < today.strftime('%Y-%m')]
    if len(months)<period+1:return []
    avg_gain=avg_loss=0.0
    result=[]
    for i in range(1,len(months)):
        delta=months[i][2]-months[i-1][2]
        gain=max(0.0,delta);loss=max(0.0,-delta)
        if i<=period:avg_gain+=gain;avg_loss+=loss
        if i==period:avg_gain/=period;avg_loss/=period
        elif i>period:
            avg_gain=(avg_gain*(period-1)+gain)/period
            avg_loss=(avg_loss*(period-1)+loss)/period
        if i>=period:
            if avg_loss==0:rsi=100.0 if avg_gain else 50.0
            else:rsi=100 - 100/(1+avg_gain/avg_loss)
            result.append((months[i][1],rsi))
    return result


def collect_extra(db_path:Path):
    with sqlite3.connect(db_path) as conn:
        for metric,slug in BG_ENDPOINTS.items():
            try:
                rows=_parse_bg_csv(_get(BG_BASE+slug+'/csv'),slug)
                n=_store(conn,metric,rows,'BGeometrics')
                print(f'[BTC 4.5] {metric}: {n} odczytów BGeometrics')
            except Exception as exc:
                print(f'[UWAGA][BTC 4.5] {metric}: {exc}',file=sys.stderr)
        try:
            rows=_cbbi_rows(json.loads(_get(CBBI_URL)))
            n=_store(conn,'cbbi',rows,'CBBI · CoinBoss')
            print(f'[BTC 4.5] CBBI: {n} odczytów')
        except Exception as exc:
            print(f'[UWAGA][BTC 4.5] CBBI: {exc}',file=sys.stderr)
        try:
            rows=_etf_rows(json.loads(_get(ETF_URL,15_000_000)))
            n=_store(conn,'etf_flow_usd',rows,'TFTC / SoSoValue · CC BY 4.0')
            print(f'[BTC 4.5] ETF: {n} sesji')
        except Exception as exc:
            print(f'[UWAGA][BTC 4.5] ETF flows: {exc}',file=sys.stderr)
        try:
            prices=conn.execute("SELECT day,value FROM cycle_metrics WHERE metric='btc_close' ORDER BY day").fetchall()
            rows=_monthly_rsi(prices)
            n=_store(conn,'rsi_monthly',rows,'Wilder RSI(12) · zamknięte miesiące, BTC Explore21')
            print(f'[BTC 4.5] RSI(12): {n} miesięcy')
        except Exception as exc:
            print(f'[UWAGA][BTC 4.5] RSI: {exc}',file=sys.stderr)


def _clamp(x):return max(0.0,min(100.0,float(x)))

def _score(k,v,price=None):
    if v is None:return None
    if k=='rsi_monthly':return _clamp((50-v)*100/15)   # RSI 50->0; RSI 35->100; RSI 40->66.7
    if k=='vdd':return _clamp((1.1-v)*100/0.65)        # 1.1->0; 0.45->100
    if k=='lth_price':
        if price is None or v<=0:return None
        ratio=price/v
        return _clamp((1.15-ratio)*100/0.30)           # 15% above->0; 15% below->100
    if k=='lth_sopr':return _clamp((1.06-v)*100/0.12)  # 1.06->0; 0.94->100
    if k=='cbbi':
        if v>25:return 0.0
        if v>16:return _clamp((25-v)*70/9)
        return _clamp(70+(16-v)*30/16)
    raise KeyError(k)


def _near(values,day,max_age):
    # Indexed lookup to keep multi-year history fast; never use a future observation.
    if not values:return None,None
    index=bisect_right(values,(day,float('inf')))-1
    if index<0:return None,None
    seen,value=values[index]
    lag=(date.fromisoformat(day)-date.fromisoformat(seen)).days
    return (seen,value) if 0<=lag<=max_age else (None,None)


def _etf_summary(flows,balances):
    # Chronological rows; latest 7 sessions and latest 21 sessions (~1 month).
    if not flows:return {'status':'Brak danych','last_date':None,'flows':[],'balances':[{'date':d,'value':v} for d,v in balances[-100:]]}
    sessions=flows[-21:];last7=flows[-7:]; previous7=flows[-14:-7]
    f7=sum(v for _,v in last7) if len(last7)==7 else None
    f21=sum(v for _,v in sessions) if len(sessions)==21 else None
    prev7=sum(v for _,v in previous7) if len(previous7)==7 else None
    last_day=flows[-1][0]
    holdings=[(d,v) for d,v in balances if d<=last_day]
    balance_change=None
    if len(holdings)>=8:
        last=holdings[-1];past=holdings[-8]
        if (date.fromisoformat(last_day)-date.fromisoformat(last[0])).days<=7:
            balance_change=last[1]-past[1]
    # Classification is an OBSERVED trend, not a buy/sell signal.
    if f7 is None or f21 is None:status='Zbieramy dane'
    elif f7>0 and f21>0 and (balance_change is None or balance_change>0):status='Akumulacja'
    elif f7<0 and f21<0 and (balance_change is None or balance_change<0):status='Dystrybucja'
    else:status='Mieszany / neutralny'
    return {'status':status,'last_date':last_day,'flow7_usd':f7,'flow21_usd':f21,
        'flow_prev7_usd':prev7,'balance_change_7_btc':balance_change,
        'balance_btc':holdings[-1][1] if holdings else None,
        'balance_day':holdings[-1][0] if holdings else None,
        'flows':[{'date':d,'value':round(v,2)} for d,v in flows[-400:]],
        'balances':[{'date':d,'value':round(v,2)} for d,v in balances[-400:]],
        'source':'The Commoner Bitcoin ETF Tracker / TFTC · SoSoValue / Farside · CC BY 4.0'}


def enrich_cycle_data(out:dict,db_path:Path):
    out['weights']=WEIGHTS
    out['etf']={'status':'Brak danych','last_date':None,'flows':[],'balances':[]}
    if not db_path.exists():return out
    with sqlite3.connect(db_path) as conn:
        rows=conn.execute('SELECT day,metric,value FROM cycle_metrics ORDER BY day').fetchall()
    metrics={}
    for day,k,v in rows:metrics.setdefault(k,[]).append((day,v))
    etf_flows=metrics.get('etf_flow_usd',[])
    holdings=metrics.get('etf_balance_btc',[])
    out['etf']=_etf_summary(etf_flows,holdings)
    for row in out.get('history',[]):
        d=row['date'];price=row.get('price')
        readouts={};scores=row.get('scores',{}).copy();obs={}
        for key,maxage in [('rsi_monthly',40),('vdd',7),('lth_price',7),('lth_sopr',7),('cbbi',7)]:
            seen,v=_near(metrics.get(key,[]),d,maxage)
            readouts[key]=round(v,4) if v is not None else None
            obs[key]=seen
            score=_score(key,v,price)
            scores[key]=round(score,1) if score is not None else None
        row.update(readouts)
        row['observed_at']=obs
        row['scores']=scores
        available={k:s for k,s in scores.items() if k in WEIGHTS and s is not None}
        n=len(available)
        covered=sum(WEIGHTS[k] for k in available)
        weighted=sum(WEIGHTS[k]*s for k,s in available.items())
        row['coverage']=n
        row['weight_covered']=covered
        row['composite']=round(weighted/100,1) if n==len(WEIGHTS) else None
        row['composite_partial']=round(weighted/covered,1) if covered>0 else None
        row['composite_display']=row['composite'] if row['composite'] is not None else row['composite_partial']
    out['latest']=out['history'][-1] if out.get('history') else None
    return out
