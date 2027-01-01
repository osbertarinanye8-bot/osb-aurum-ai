import json, time, threading, requests, websocket
from datetime import datetime, timezone, timedelta
from flask import Flask, jsonify

app = Flask(__name__)
SYMBOL = "frxXAUUSD"
cache = {"time": 0, "data": None}
lock = threading.Lock()

def candles(granularity, count=120):
    ws = websocket.create_connection(
        "wss://api.derivws.com/trading/v1/options/ws/public", timeout=15)
    ws.send(json.dumps({"ticks_history": SYMBOL, "adjust_start_time": 1,
                        "count": count, "end": "latest",
                        "granularity": granularity, "style": "candles"}))
    while True:
        d = json.loads(ws.recv())
        if "error" in d:
            ws.close(); raise Exception(d["error"].get("message", "candle error"))
        if d.get("msg_type") == "candles":
            ws.close()
            return [{"o": float(c["open"]), "h": float(c["high"]),
                     "l": float(c["low"]), "c": float(c["close"]),
                     "t": int(c["epoch"])} for c in d["candles"]]

def swings(cs, n=3):
    highs, lows = [], []
    for i in range(n, len(cs) - n):
        if cs[i]["h"] == max(x["h"] for x in cs[i-n:i+n+1]): highs.append(cs[i]["h"])
        if cs[i]["l"] == min(x["l"] for x in cs[i-n:i+n+1]): lows.append(cs[i]["l"])
    return highs, lows

def analyse_tf(cs):
    price = cs[-1]["c"]
    highs, lows = swings(cs)
    hi = max(c["h"] for c in cs[-50:]); lo = min(c["l"] for c in cs[-50:])
    mid = (hi + lo) / 2
    zone = "DISCOUNT" if price < mid else "PREMIUM"
    ema = cs[0]["c"]
    for c in cs: ema = c["c"] * 0.1 + ema * 0.9
    trend = "BULLISH" if price > ema and highs and lows and highs[-1] > highs[0] else \
            "BEARISH" if price < ema else "NEUTRAL"
    return {"price": round(price, 2), "trend": trend, "zone": zone,
            "range_high": round(hi, 2), "range_low": round(lo, 2),
            "mid": round(mid, 2),
            "liquidity_highs": [round(x, 2) for x in highs[-3:]],
            "liquidity_lows": [round(x, 2) for x in lows[-3:]]}

def news():
    try:
        r = requests.get("https://nfs.faireconomy.media/ff_calendar_thisweek.json", timeout=10)
        out = []
        keys = ["Non-Farm", "CPI", "PPI", "FOMC", "Federal Funds", "Unemployment Claims"]
        for e in r.json():
            if e.get("country") == "USD" and e.get("impact") == "High" and \
               any(k.lower() in e.get("title", "").lower() for k in keys):
                out.append({"title": e["title"], "date": e.get("date"),
                            "previous": e.get("previous") or "-",
                            "forecast": e.get("forecast") or "-",
                            "actual": e.get("actual") or "pending"})
        return out[:6]
    except Exception as e:
        return [{"title": "Calendar unavailable", "date": str(e)[:80],
                 "previous": "-", "forecast": "-", "actual": "-"}]

def build():
    daily = analyse_tf(candles(86400, 90))
    h4 = analyse_tf(candles(14400, 120))
    m15_cs = candles(900, 120)
    m15 = analyse_tf(m15_cs)
    price = m15["price"]
    highs, lows = swings(m15_cs)
    last, prev = m15_cs[-1], m15_cs[-2]
    reasons, score, direction = [], 0, None

    sweep_low = lows and last["l"] < lows[-1] and last["c"] > lows[-1]
    sweep_high = highs and last["h"] > highs[-1] and last["c"] < highs[-1]
    choch_up = highs and last["c"] > highs[-1]
    choch_down = lows and last["c"] < lows[-1]

    if sweep_low:
        direction = "BUY"; score += 25
        reasons.append("+25 Sell-side liquidity swept and reclaimed")
    if sweep_high:
        direction = "SELL"; score += 25
        reasons.append("+25 Buy-side liquidity swept and rejected")
    if direction == "BUY" and choch_up:
        score += 25; reasons.append("+25 CHoCH/BOS up confirmed")
    if direction == "SELL" and choch_down:
        score += 25; reasons.append("+25 CHoCH/BOS down confirmed")
    if direction == "BUY" and m15["zone"] == "DISCOUNT":
        score += 20; reasons.append("+20 Price in discount zone")
    if direction == "SELL" and m15["zone"] == "PREMIUM":
        score += 20; reasons.append("+20 Price in premium zone")
    if direction == "BUY" and daily["trend"] == "BULLISH":
        score += 20; reasons.append("+20 Daily bias bullish aligned")
    if direction == "SELL" and daily["trend"] == "BEARISH":
        score += 20; reasons.append("+20 Daily bias bearish aligned")
    if direction and h4["trend"] == ("BULLISH" if direction == "BUY" else "BEARISH"):
        score += 10; reasons.append("+10 4H bias aligned")

    n = news()
    today = datetime.now(timezone.utc).date().isoformat()
    news_today = [x for x in n if str(x["date"]).startswith(today)]
    if news_today:
        reasons.append("RED NEWS TODAY: bot should pause around release")
    elif direction:
        score += 0; reasons.append("+0 No high-impact USD news today")

    setup = direction if score >= 70 else None
    sl = tp1 = tp2 = None
    if setup == "BUY":
        sl = round(min(last["l"], prev["l"]) - 0.5, 2)
        risk = price - sl; tp1 = round(price + risk * 1.5, 2); tp2 = round(price + risk * 3, 2)
    if setup == "SELL":
        sl = round(max(last["h"], prev["h"]) + 0.5, 2)
        risk = sl - price; tp1 = round(price - risk * 1.5, 2); tp2 = round(price - risk * 3, 2)
    if not direction:
        reasons.append("No liquidity sweep + confirmation yet, inducement not taken")

    return {"price": price, "daily": daily, "h4": h4, "m15": m15,
            "setup": setup, "direction": direction, "confidence": min(score, 100),
            "reasons": reasons, "entry": price if setup else None,
            "sl": sl, "tp1": tp1, "tp2": tp2, "news": n,
            "news_today": bool(news_today),
            "updated": datetime.now(timezone.utc).strftime("%H:%M:%S UTC")}

@app.route("/api")
def api():
    with lock:
        if time.time() - cache["time"] > 60 or not cache["data"]:
            try:
                cache["data"] = build(); cache["time"] = time.time()
            except Exception as e:
                return jsonify(error=str(e)[:200])
        return jsonify(cache["data"])

BULL = """<svg viewBox='0 0 100 100' width='72'><path fill='#d4af37' d='M8 18 Q30 34 42 30 L50 24 L58 30 Q70 34 92 18 Q88 42 68 46 L64 72 Q60 88 50 88 Q40 88 36 72 L32 46 Q12 42 8 18Z'/><circle cx='40' cy='54' r='3' fill='#000'/><circle cx='60' cy='54' r='3' fill='#000'/><ellipse cx='50' cy='76' rx='10' ry='7' fill='#8a6d1f'/></svg>"""

HTML = """
<meta name=viewport content='width=device-width,initial-scale=1'>
<body style='background:#050505;color:#fff;font-family:Arial;padding:18px;max-width:760px;margin:auto'>
<div style='text-align:center'>__BULL__<h1 style='color:#d4af37;margin:4px'>OSB AURUM AI</h1>
<div style='color:#aaa'>Gold intelligence, honest signals</div></div>
<div id=app style='margin-top:18px'>Loading market...</div>
<script>
const col=v=>v=='BULLISH'||v=='BUY'||v=='DISCOUNT'?'#00e676':v=='BEARISH'||v=='SELL'||v=='PREMIUM'?'#ff1744':'#d4af37';
const card=(t,b)=>`<div style='background:#111;border:1px solid #333;border-radius:14px;padding:16px;margin:12px 0'><h3 style='color:#d4af37;margin:0 0 10px'>${t}</h3>${b}</div>`;
const tf=(n,x)=>card(n,`<span style='color:${col(x.trend)};font-weight:bold'>${x.trend}</span>
 | Zone <span style='color:${col(x.zone)};font-weight:bold'>${x.zone}</span><br>
Range ${x.range_low} - ${x.range_high} | Mid ${x.mid}<br>
Liquidity highs: <span style='color:#ff1744'>${x.liquidity_highs.join(', ')}</span><br>
Liquidity lows: <span style='color:#00e676'>${x.liquidity_lows.join(', ')}</span>`);
async function load(){
 let d=await(await fetch('/api')).json();
 if(d.error){app.innerHTML=card('ERROR',`<span style='color:#ff1744'>${d.error}</span>`);return}
 let head=d.setup?`<span style='color:#00e676'>SETUP READY: ${d.setup} GOLD</span>`
                 :`<span style='color:#ff1744'>NO SETUP, WAIT</span>`;
 app.innerHTML=card('XAUUSD '+d.price,`<h2>${head}</h2>
 Confidence: <b style='color:${d.confidence>=70?'#00e676':'#ff1744'}'>${d.confidence}%</b><br>
 ${d.setup?`Entry ${d.entry}<br><span style='color:#ff1744'>SL ${d.sl}</span><br>
 <span style='color:#00e676'>TP1 ${d.tp1} | TP2 ${d.tp2}</span>`:''}
 <br><br>${d.reasons.map(r=>`<div style='color:${r.startsWith('+')?'#00e676':'#ff1744'}'>${r}</div>`).join('')}
 <br><small style='color:#888'>Updated ${d.updated}</small>`)
 +tf('DAILY',d.daily)+tf('4H',d.h4)+tf('15M EXECUTION',d.m15)
 +card('HIGH IMPACT USD NEWS',d.news.length?d.news.map(n=>
   `<div style='margin:10px 0'><b style='color:#ff1744'>${n.title}</b><br>${n.date}<br>
    Previous ${n.previous} | Forecast ${n.forecast} | Actual <b>${n.actual}</b></div>`).join('')
   :"<span style='color:#00e676'>No high-impact USD news this week</span>")
 +card('CHART UPLOAD','Daily / 4H / 15m screenshot reading: next build step');
}
load();setInterval(load,60000);
</script></body>
""".replace("__BULL__", BULL)

@app.route("/")
def home(): return HTML

if __name__ == "__main__":
    import os
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
