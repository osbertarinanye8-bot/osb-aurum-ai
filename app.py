import os, json, time, base64, threading, requests, websocket
from datetime import datetime, timezone
from flask import Flask, jsonify, send_file, request

app = Flask(__name__)
SYMBOL = "frxXAUUSD"
cache = {"time": 0, "data": None}
news_cache = {"time": 0, "data": None}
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

def equal_levels(levels, tol=1.0):
    out = []
    for x in levels:
        if any(abs(x - y) <= tol and x != y for y in levels):
            if not any(abs(x - y) <= tol for y in out): out.append(round(x, 2))
    return out[-3:]

def analyse_tf(cs):
    price = cs[-1]["c"]; highs, lows = swings(cs)
    hi = max(c["h"] for c in cs[-50:]); lo = min(c["l"] for c in cs[-50:])
    mid = (hi + lo) / 2
    zone = "DISCOUNT" if price < mid else "PREMIUM"
    ema = cs[0]["c"]
    for c in cs: ema = c["c"] * 0.1 + ema * 0.9
    trend = "BULLISH" if price > ema and highs and lows and highs[-1] > highs[0] else \
            "BEARISH" if price < ema else "NEUTRAL"
    return {"price": round(price, 2), "trend": trend, "zone": zone,
            "range_high": round(hi, 2), "range_low": round(lo, 2), "mid": round(mid, 2),
            "liquidity_highs": [round(x, 2) for x in highs[-3:]],
            "liquidity_lows": [round(x, 2) for x in lows[-3:]],
            "equal_highs": equal_levels(highs), "equal_lows": equal_levels(lows)}

def num(s):
    try: return float(str(s).replace("%", "").replace("K", "").replace("M", "").strip())
    except: return None

def make_event(title, date, prev, fore, act):
    prev, fore, act = prev or "-", fore or "-", act or "pending"
    f, a = num(fore), num(act)
    inverse = "Unemployment Claims" in title
    if a is not None and f is not None and a != f:
        usd_strong = (a < f) if inverse else (a > f)
        bias = "SELL GOLD" if usd_strong else "BUY GOLD"
        why = f"Actual {act} vs forecast {fore}: USD {'strong' if usd_strong else 'weak'}"
    elif a is not None and f is not None:
        bias, why = "NO BIAS", "Actual equals forecast, wait for sweep + CHoCH"
    else:
        bias = "PENDING"
        why = "If actual higher than forecast: SELL GOLD bias. If lower: BUY GOLD bias. Wait spike sweep first."
        if inverse:
            why = "If claims higher than forecast: BUY GOLD bias. If lower: SELL GOLD bias. Wait spike sweep first."
    return {"title": title, "date": date, "previous": prev,
            "forecast": fore, "actual": act, "bias": bias, "why": why}

def news():
    if news_cache["data"] and time.time() - news_cache["time"] < 21600:
        return news_cache["data"]
    keys = ["Non-Farm", "CPI", "PPI", "FOMC", "Federal Funds",
            "Unemployment Claims", "Retail Sales"]
    headers = {"User-Agent": "Mozilla/5.0"}
    for url in ["https://nfs.faireconomy.media/ff_calendar_thisweek.json",
                "https://pipatlas.com/api/calendar"]:
        try:
            r = requests.get(url, headers=headers, timeout=10)
            if r.status_code != 200: continue
            data = r.json()
            rows = data if isinstance(data, list) else \
                data.get("events") or data.get("calendar") or data.get("data") or []
            out = []
            for e in rows:
                title = e.get("title") or e.get("name") or e.get("event") or ""
                country = e.get("country") or e.get("currency") or ""
                impact = str(e.get("impact") or "")
                if country == "USD" and impact.lower() == "high" and \
                   any(k.lower() in title.lower() for k in keys):
                    out.append(make_event(
                        title, e.get("date") or e.get("time") or "",
                        e.get("previous"), e.get("forecast"), e.get("actual")))
            if out:
                news_cache["data"] = out[:8]; news_cache["time"] = time.time()
                return news_cache["data"]
        except Exception:
            continue
    if news_cache["data"]: return news_cache["data"]
    return [{"title": "Calendar unavailable, retrying later", "date": "",
             "previous": "-", "forecast": "-", "actual": "-",
             "bias": "NO BIAS", "why": "Check ForexFactory manually before trading"}]

def fvg_ob(cs, direction):
    found = []
    for i in range(2, len(cs)):
        if direction == "BUY" and cs[i]["l"] > cs[i-2]["h"]:
            found.append(f"Bullish FVG {round(cs[i-2]['h'],2)}-{round(cs[i]['l'],2)}")
        if direction == "SELL" and cs[i]["h"] < cs[i-2]["l"]:
            found.append(f"Bearish FVG {round(cs[i]['h'],2)}-{round(cs[i-2]['l'],2)}")
    for c in reversed(cs[-15:]):
        if direction == "BUY" and c["c"] < c["o"]:
            found.append(f"Bullish OB {round(c['l'],2)}-{round(c['h'],2)}"); break
        if direction == "SELL" and c["c"] > c["o"]:
            found.append(f"Bearish OB {round(c['l'],2)}-{round(c['h'],2)}"); break
    return found[-2:]

def build():
    daily_cs = candles(86400, 90); daily = analyse_tf(daily_cs)
    h4 = analyse_tf(candles(14400, 120))
    m15_cs = candles(900, 120); m15 = analyse_tf(m15_cs); price = m15["price"]
    pdh = round(daily_cs[-2]["h"], 2); pdl = round(daily_cs[-2]["l"], 2)
    highs, lows = swings(m15_cs); last, prev = m15_cs[-1], m15_cs[-2]
    reasons, score, direction = [], 0, None
    sweep_low = lows and last["l"] < lows[-1] and last["c"] > lows[-1]
    sweep_high = highs and last["h"] > highs[-1] and last["c"] < highs[-1]
    if sweep_low:
        direction = "BUY"; score += 25; reasons.append("+25 Sell-side liquidity swept and reclaimed")
    if sweep_high:
        direction = "SELL"; score += 25; reasons.append("+25 Buy-side liquidity swept and rejected")
    if direction == "BUY" and highs and last["c"] > highs[-1]:
        score += 25; reasons.append("+25 CHoCH/BOS up confirmed")
    if direction == "SELL" and lows and last["c"] < lows[-1]:
        score += 25; reasons.append("+25 CHoCH/BOS down confirmed")
    if direction == "BUY" and m15["zone"] == "DISCOUNT":
        score += 20; reasons.append("+20 Price in discount zone")
    if direction == "SELL" and m15["zone"] == "PREMIUM":
        score += 20; reasons.append("+20 Price in premium zone")
    htf = 0
    if direction == "BUY":
        if daily["trend"] == "BULLISH": htf += 10
        if h4["trend"] == "BULLISH": htf += 10
    if direction == "SELL":
        if daily["trend"] == "BEARISH": htf += 10
        if h4["trend"] == "BEARISH": htf += 10
    if htf: score += htf; reasons.append(f"+{htf} Daily/4H bias aligned")
    zones = fvg_ob(m15_cs, direction) if direction else []
    if zones:
        score += 10; reasons.append("+10 " + " | ".join(zones))
    n = news(); today = datetime.now(timezone.utc).date().isoformat()
    news_today = [x for x in n if str(x["date"]).startswith(today)]
    if news_today:
        reasons.append("RED NEWS TODAY: pause bot 30min before to 30min after release")
    setup = direction if score >= 70 and not news_today else None
    sl = tp1 = tp2 = None
    if setup == "BUY":
        sl = round(min(last["l"], prev["l"]) - 0.5, 2); risk = price - sl
        tp1 = round(price + risk * 1.5, 2); tp2 = round(price + risk * 3, 2)
    if setup == "SELL":
        sl = round(max(last["h"], prev["h"]) + 0.5, 2); risk = sl - price
        tp1 = round(price - risk * 1.5, 2); tp2 = round(price - risk * 3, 2)
    if not direction: reasons.append("No liquidity sweep + confirmation yet, inducement not taken")
    return {"price": price, "daily": daily, "h4": h4, "m15": m15, "setup": setup,
            "direction": direction, "confidence": min(score, 100), "reasons": reasons,
            "entry": price if setup else None, "sl": sl, "tp1": tp1, "tp2": tp2,
            "pdh": pdh, "pdl": pdl, "news": n, "news_today": bool(news_today),
            "bot_pause": bool(news_today),
            "updated": datetime.now(timezone.utc).strftime("%H:%M:%S UTC")}

@app.route("/api")
def api():
    with lock:
        if time.time() - cache["time"] > 60 or not cache["data"]:
            try: cache["data"] = build(); cache["time"] = time.time()
            except Exception as e: return jsonify(error=str(e)[:200])
        return jsonify(cache["data"])

@app.route("/analyse", methods=["POST"])
def analyse():
    key = os.environ.get("GEMINI_API_KEY", "")
    if not key: return jsonify(error="GEMINI_API_KEY missing in Render Environment")
    parts = [{"text": """You are OSB AURUM AI, a strict SMC gold analyst.
Images are labelled in order before each image: Daily, 4H, 15m, 5m (some may be missing).
Read price axis carefully. Never invent a price you cannot read; write UNREADABLE.
Analyse: HTF bias, liquidity pools (equal highs/lows, PDH/PDL), inducement,
liquidity sweep, CHoCH/BOS, order block, FVG, premium/discount zone.
Score confidence ONLY by tallying: sweep 25, CHoCH/BOS 25, correct zone 20,
Daily+4H alignment 20, clean OB/FVG entry 10. Show each score line.
If total under 70 or timeframes conflict: verdict NO SETUP, WAIT.
Only if 70+: verdict SETUP READY BUY or SELL GOLD.
Output exactly these headings:
VERDICT:
CONFIDENCE: (with tally lines)
DAILY:
4H:
15M:
5M ENTRY:
ENTRY:
STOP LOSS:
TP1:
TP2:
INVALIDATION:
WHAT TO WAIT FOR:
Keep it short and clear for a phone screen."""}]
    labels = [("daily", "DAILY chart:"), ("h4", "4H chart:"),
              ("m15", "15M chart:"), ("m5", "5M chart:")]
    count = 0
    for field, label in labels:
        f = request.files.get(field)
        if f and f.filename:
            data = f.read()
            if len(data) > 8 * 1024 * 1024:
                return jsonify(error=f"{label} image too big, use screenshot under 8MB")
            parts.append({"text": label})
            parts.append({"inline_data": {"mime_type": f.mimetype or "image/jpeg",
                                           "data": base64.b64encode(data).decode()}})
            count += 1
    if count == 0: return jsonify(error="Upload at least Daily and 4H charts")
    try:
        r = requests.post(
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-flash-latest:generateContent",
            headers={"x-goog-api-key": key, "Content-Type": "application/json"},
            json={"contents": [{"parts": parts}]}, timeout=90)
        d = r.json()
        if r.status_code != 200: return jsonify(error=f"Gemini {r.status_code}: {str(d)[:220]}")
        return jsonify(result=d["candidates"][0]["content"]["parts"][0]["text"])
    except Exception as e:
        return jsonify(error=str(e)[:220])

@app.route("/bull")
def bull(): return send_file("IMG-20270101-WA0044.webp", mimetype="image/webp")

HTML = """
<meta name=viewport content='width=device-width,initial-scale=1'>
<body style='background:#050505;color:#fff;font-family:Arial;padding:18px;max-width:760px;margin:auto'>
<div style='text-align:center'>
<img src='/bull' style='width:170px;height:170px;object-fit:cover;border-radius:50%'>
<h1 style='color:#d4af37;margin:4px'>OSB AURUM AI</h1>
<div style='color:#aaa'>Gold intelligence, honest signals</div></div>
<div style='background:#111;border:1px solid #d4af37;border-radius:14px;padding:16px;margin:16px 0'>
<h3 style='color:#d4af37;margin-top:0'>CHART UPLOAD ANALYSIS</h3>
<label>Daily chart<br><input type=file id=daily accept='image/*' style='margin:8px 0'></label><br>
<label>4H chart<br><input type=file id=h4 accept='image/*' style='margin:8px 0'></label><br>
<label>15m chart<br><input type=file id=m15 accept='image/*' style='margin:8px 0'></label><br>
<label>5m chart (clean entry)<br><input type=file id=m5 accept='image/*' style='margin:8px 0'></label><br>
<button onclick='analyse()' style='background:#d4af37;color:#000;font-weight:bold;padding:14px 28px;border:0;border-radius:10px;font-size:17px;margin-top:10px'>ANALYSE CHARTS</button>
<div id=result style='white-space:pre-wrap;line-height:1.6;margin-top:16px'></div>
</div>
<div id=app>Loading market...</div>
<script>
async function analyse(){
 result.innerHTML="<span style='color:#d4af37'>Reading charts, wait...</span>";
 let fd=new FormData();
 for(let id of ['daily','h4','m15','m5']){
   let f=document.getElementById(id).files[0]; if(f) fd.append(id,f);
 }
 try{
  let d=await(await fetch('/analyse',{method:'POST',body:fd})).json();
  if(d.error){result.innerHTML=`<span style='color:#ff1744'>${d.error}</span>`;return}
  result.innerHTML=d.result
   .replace(/NO SETUP, WAIT/g,"<b style='color:#ff1744'>NO SETUP, WAIT</b>")
   .replace(/SETUP READY/g,"<b style='color:#00e676'>SETUP READY</b>");
 }catch(e){result.innerHTML=`<span style='color:#ff1744'>${e}</span>`}
}
const col=v=>['BULLISH','BUY','DISCOUNT','BUY GOLD'].includes(v)?'#00e676':
 ['BEARISH','SELL','PREMIUM','SELL GOLD'].includes(v)?'#ff1744':'#d4af37';
const card=(t,b)=>`<div style='background:#111;border:1px solid #333;border-radius:14px;padding:16px;margin:12px 0'><h3 style='color:#d4af37;margin:0 0 10px'>${t}</h3>${b}</div>`;
const tf=(n,x)=>card(n,`<span style='color:${col(x.trend)};font-weight:bold'>${x.trend}</span>
 | Zone <span style='color:${col(x.zone)};font-weight:bold'>${x.zone}</span><br>
Range ${x.range_low} - ${x.range_high} | Mid ${x.mid}<br>
Liquidity highs: <span style='color:#ff1744'>${x.liquidity_highs.join(', ')}</span><br>
Liquidity lows: <span style='color:#00e676'>${x.liquidity_lows.join(', ')}</span><br>
Equal highs: <span style='color:#ff1744'>${x.equal_highs.join(', ')||'none'}</span> |
Equal lows: <span style='color:#00e676'>${x.equal_lows.join(', ')||'none'}</span>`);
async function load(){
 let d=await(await fetch('/api')).json();
 if(d.error){app.innerHTML=card('ERROR',`<span style='color:#ff1744'>${d.error}</span>`);return}
 let head=d.setup?`<span style='color:#00e676'>SETUP READY: ${d.setup} GOLD</span>`
                 :`<span style='color:#ff1744'>NO SETUP, WAIT</span>`;
 app.innerHTML=card('XAUUSD '+d.price,`<h2>${head}</h2>
 Confidence: <b style='color:${d.confidence>=70?'#00e676':'#ff1744'}'>${d.confidence}%</b><br>
 PDH <span style='color:#ff1744'>${d.pdh}</span> | PDL <span style='color:#00e676'>${d.pdl}</span><br>
 Bot pause (news): <b style='color:${d.bot_pause?'#ff1744':'#00e676'}'>${d.bot_pause?'YES':'NO'}</b><br>
 ${d.setup?`Entry ${d.entry}<br><span style='color:#ff1744'>SL ${d.sl}</span><br>
 <span style='color:#00e676'>TP1 ${d.tp1} | TP2 ${d.tp2}</span>`:''}
 <br><br>${d.reasons.map(r=>`<div style='color:${r.startsWith('+')?'#00e676':'#ff1744'}'>${r}</div>`).join('')}
 <br><small style='color:#888'>Updated ${d.updated}</small>`)
 +tf('DAILY',d.daily)+tf('4H',d.h4)+tf('15M EXECUTION',d.m15)
 +card('HIGH IMPACT USD NEWS',d.news.length?d.news.map(n=>
   `<div style='margin:12px 0'><b style='color:#ff1744'>${n.title}</b><br>${n.date}<br>
    Previous ${n.previous} | Forecast ${n.forecast} | Actual <b>${n.actual}</b><br>
    Bias: <b style='color:${col(n.bias)}'>${n.bias}</b><br>
    <span style='color:#ccc'>${n.why}</span></div>`).join('')
   :"<span style='color:#00e676'>No high-impact USD news this week</span>");
}
load();setInterval(load,60000);
</script></body>
"""

@app.route("/")
def home(): return HTML

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
