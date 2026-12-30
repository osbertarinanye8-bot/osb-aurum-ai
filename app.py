import json, os, time, threading
from http.server import BaseHTTPRequestHandler, HTTPServer
import websocket

APP_ID=os.getenv("DERIV_APP_ID","1089").strip()
SYMBOL="frxXAUUSD"
CACHE={"time":0,"data":None}
lock=threading.Lock()

def candles(granularity,count=120):
    ws=websocket.create_connection(
        f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}",timeout=20)
    ws.send(json.dumps({"ticks_history":SYMBOL,"style":"candles",
        "granularity":granularity,"count":count,"end":"latest"}))
    while True:
        d=json.loads(ws.recv())
        if "error" in d:
            ws.close(); raise Exception(d["error"].get("message","Deriv error"))
        if d.get("msg_type")=="candles":
            ws.close()
            return [{"epoch":c["epoch"],"open":float(c["open"]),
                     "high":float(c["high"]),"low":float(c["low"]),
                     "close":float(c["close"])} for c in d["candles"]]

def ema(values,period):
    k=2/(period+1); e=values[0]
    for v in values[1:]: e=v*k+e*(1-k)
    return e

def atr(cs,period=14):
    trs=[]
    for i in range(1,len(cs)):
        trs.append(max(cs[i]["high"]-cs[i]["low"],
            abs(cs[i]["high"]-cs[i-1]["close"]),
            abs(cs[i]["low"]-cs[i-1]["close"])))
    return sum(trs[-period:])/min(period,len(trs))

def swings(cs,left=3,right=3):
    highs=[]; lows=[]
    for i in range(left,len(cs)-right):
        if cs[i]["high"]==max(c["high"] for c in cs[i-left:i+right+1]):
            highs.append(cs[i]["high"])
        if cs[i]["low"]==min(c["low"] for c in cs[i-left:i+right+1]):
            lows.append(cs[i]["low"])
    return highs,lows

def analyse_tf(cs,name):
    closes=[c["close"] for c in cs]
    price=closes[-1]
    e20=ema(closes[-60:],20); e50=ema(closes[-100:],50)
    highs,lows=swings(cs)
    swing_high=highs[-1] if highs else max(c["high"] for c in cs[-30:])
    swing_low=lows[-1] if lows else min(c["low"] for c in cs[-30:])
    hh=len(highs)>=2 and highs[-1]>highs[-2]
    hl=len(lows)>=2 and lows[-1]>lows[-2]
    lh=len(highs)>=2 and highs[-1]<highs[-2]
    ll=len(lows)>=2 and lows[-1]<lows[-2]
    if price>e20>e50 and (hh or hl): bias="BULLISH"
    elif price<e20<e50 and (lh or ll): bias="BEARISH"
    elif price>e50: bias="BULLISH WEAK"
    elif price<e50: bias="BEARISH WEAK"
    else: bias="RANGING"
    rng_high=max(c["high"] for c in cs[-50:])
    rng_low=min(c["low"] for c in cs[-50:])
    mid=(rng_high+rng_low)/2
    zone="PREMIUM" if price>mid else "DISCOUNT"
    return {"name":name,"price":round(price,2),"bias":bias,
        "ema20":round(e20,2),"ema50":round(e50,2),
        "liquidity_above":round(swing_high,2),
        "liquidity_below":round(swing_low,2),
        "range_high":round(rng_high,2),"range_low":round(rng_low,2),
        "midpoint":round(mid,2),"zone":zone,
        "atr":round(atr(cs),2),
        "structure":("HH+HL" if hh and hl else "LH+LL" if lh and ll
                     else "Mixed structure")}

def sweep_check(cs):
    highs,lows=swings(cs)
    last=cs[-1]; prev=cs[-2]
    if lows and prev["low"]<lows[-1] and prev["close"]>lows[-1]:
        return "SELL-SIDE SWEEP",round(prev["low"],2)
    if highs and prev["high"]>highs[-1] and prev["close"]<highs[-1]:
        return "BUY-SIDE SWEEP",round(prev["high"],2)
    return "NO SWEEP YET",None

def build_analysis():
    daily=candles(86400,120)
    h4=candles(14400,120)
    m15=candles(900,120)
    d=analyse_tf(daily,"Daily")
    h=analyse_tf(h4,"4 Hour")
    m=analyse_tf(m15,"15 Minute")
    sweep,sweep_level=sweep_check(m15)
    price=m["price"]; a=m["atr"]
    score=0; reasons=[]
    direction="WAIT"
    bull=("BULLISH" in d["bias"])+("BULLISH" in h["bias"])
    bear=("BEARISH" in d["bias"])+("BEARISH" in h["bias"])
    if bull==2:
        direction="BUY"; score+=50
        reasons.append("Daily and 4H both bullish")
    elif bear==2:
        direction="SELL"; score+=50
        reasons.append("Daily and 4H both bearish")
    elif bull==1 or bear==1:
        score+=20; reasons.append("Higher timeframes not fully aligned")
    else:
        reasons.append("No clear higher timeframe bias")
    if direction=="BUY" and
