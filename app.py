import os, json, time, base64, threading, requests, websocket, re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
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
    clusters = []
    for x in levels[-12:]:
        hit = [c for c in clusters if abs(c[0] - x) <= tol]
        if hit: hit[0].append(x)
        else: clusters.append([x])
    return [round(sum(c) / len(c), 2) for c in clusters if len(c) >= 2][-2:]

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

def nice_date(date):
    try:
        dt = datetime.fromisoformat(str(date).replace("Z", "+00:00"))
        if dt.tzinfo is None: dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone(timedelta(hours=3))).strftime("%A %d %b %Y, %I:%M %p EAT")
    except:
        return str(date)

def make_event(title, date, prev, fore, act):
    prev, fore, act = prev or "-", fore or "-", act or "pending"
    p, f, a = num(prev), num(fore), num(act)
    inverse = "Unemployment Claims" in title
    if p is not None and f is not None and f != p:
        usd_up = (f < p) if inverse else (f > p)
        prediction = "SPIKE DOWN predicted (SELL GOLD)" if usd_up else "SPIKE UP predicted (BUY GOLD)"
        pred_why = f"Forecast {fore} vs previous {prev}: market expects USD {'stronger' if usd_up else 'weaker'}"
    elif "Minutes" in title or "FOMC" in title:
        prediction = "SPIKE BOTH WAYS possible"
        pred_why = "Hawkish tone = spike down, dovish = spike up"
    else:
        prediction = "PREDICTION COMING"
        pred_why = "Forecast vs previous fills in week of release from calendar feed"
    if a is not None and f is not None and a != f:
        usd_strong = (a < f) if inverse else (a > f)
        bias = "SELL GOLD" if usd_strong else "BUY GOLD"
        why = f"Actual {act} vs forecast {fore}: USD {'strong' if usd_strong else 'weak'} surprise"
        post = f"MARKET GOING {'DOWN' if usd_strong else 'UP'}: wait spike sweep opposite liquidity, then enter {bias} on CHoCH"
    elif a is not None and f is not None:
        bias, why = "NO BIAS", "Actual equals forecast"
        post = "No surprise: ignore spike, trade normal SMC setup only"
    else:
        bias, why = "PENDING", "Waiting actual"
        post = "After release: actual higher than forecast = SELL GOLD, lower = BUY GOLD" \
               if not inverse else \
               "After release: claims higher than forecast = BUY GOLD, lower = SELL GOLD"
    return {"title": title, "date": date, "nice_date": nice_date(date),
            "previous": prev, "forecast": fore, "actual": act,
            "bias": bias, "why": why, "prediction": prediction,
            "pred_why": pred_why, "post": post}

KEYS = ["Non-Farm", "CPI", "PPI", "FOMC", "Federal Funds",
        "Unemployment Claims", "Retail Sales", "Payroll"]
BAD = ["Press Release", "H.15", "H.10"]

def wanted(title):
    return any(k.lower() in title.lower() for k in KEYS) and \
           not any(b.lower() in title.lower() for b in BAD)

SLUGS = {
    "non_farm_payrolls": "Non-Farm Employment Change (NFP)",
    "inflation": "CPI (Inflation)",
    "core_inflation": "Core CPI",
    "ppi": "PPI",
    "producer_price": "PPI",
    "policy_rate": "FOMC Federal Funds Rate",
    "unemployment_claims": "Unemployment Claims",
    "initial_claims": "Unemployment Claims",
    "retail_sales": "Retail Sales",
}

def fetch_fxmacro(cutoff):
    r = requests.get("https://api.fxmacrodata.com/v1/calendar/usd",
                     params={"timezone": "UTC", "limit": 100},
                     headers={"User-Agent": "Mozilla/5.0"}, timeout=15)
    if r.status_code != 200: return [], f"FXMacro status {r.status_code}"
    rows = r.json().get("data") or []
    out, samples = [], []
    for e in rows:
        slug = str(e.get("release") or e.get("indicator") or "")
        name = str(e.get("name") or "")
        date = str(e.get("announcement_datetime_utc") or
                   e.get("announcement_datetime") or e.get("date") or "")
        if len(samples) < 5: samples.append(f"{slug or name[:30]} {date[:16]}")
        title = None
        for k, v in SLUGS.items():
            if slug.startswith(k): title = v; break
        if not title and wanted(name): title = name
        if not title or date[:10] < cutoff: continue
        if "T" not in date: date = date[:10] + "T13:30:00+00:00"
        out.append(make_event(title, date, "-", "-", None))
    return out, f"FXMacro rows {len(rows)} matched {len(out)} e.g. {samples}"

def fetch_rss(cutoff):
    r = requests.get("https://pipatlas.com/rss/high-impact-events.xml",
                     headers={"User-Agent": "Mozilla/5.0"}, timeout=10)
    if r.status_code != 200: return [], f"RSS status {r.status_code}"
    items = list(ET.fromstring(r.content).iter("item"))
    out = []
    for item in items:
        title = (item.findtext("title") or "").strip()
        desc = (item.findtext("description") or "").strip()
        pub = (item.findtext("pubDate") or "").strip()
        clean = re.sub(r"^(USD|US)\s*[-:]\s*", "", title)
        if not wanted(clean): continue
        if any(x in clean for x in ["EUR", "GBP", "JPY", "AUD", "CAD", "CHF", "NZD"]): continue
        iso = re.search(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?([+-]\d{2}:?\d{2}|Z)?", desc + " " + title)
        try:
            if iso:
                dt = datetime.fromisoformat(iso.group(0).replace("Z", "+00:00"))
                if dt.tzinfo is None: dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = parsedate_to_datetime(pub)
            date = dt.astimezone(timezone.utc).isoformat()
        except:
            continue
        if date[:10] < cutoff: continue
        fore = re.search(r"[Ff]orecast[:\s]*([-\d\.]+[%KMB]?)", desc)
        prev = re.search(r"[Pp]revious[:\s]*([-\d\.]+[%KMB]?)", desc)
        act = re.search(r"[Aa]ctual[:\s]*([-\d\.]+[%KMB]?)", desc)
        out.append(make_event(clean, date, prev.group(1) if prev else "-",
                              fore.group(1) if fore else "-",
                              act.group(1) if act else None))
    return out, f"RSS items {len(items)} matched {len(out)}"

def fetch_calendar(url, cutoff):
    r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=10)
    name = url.split("/")[2]
    if r.status_code != 200: return [], f"{name} status {r.status_code}"
    data = r.json()
    rows = data if isinstance(data, list) else \
        data.get("events") or data.get("calendar") or data.get("data") or []
    out = []
    for e in rows:
        if not isinstance(e, dict): continue
        title = e.get("title") or e.get("name") or e.get("event") or ""
        country = e.get("country") or e.get("currency") or ""
        impact = str(e.get("impact") or "")
        date = str(e.get("date") or e.get("time") or "")
        if country == "USD" and impact.lower() in ("high", "3", "red") and \
           date[:10] >= cutoff and wanted(title):
            out.append(make_event(title, date, e.get("previous"),
                                  e.get("forecast"), e.get("actual")))
    return out, f"{name} rows {len(rows)} matched {len(out)}"

def news():
    if news_cache["data"] and time.time() - news_cache["time"] < 1800:
        return news_cache["data"]
    cutoff = (datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat()
    merged, debug = [], []
    sources = []
    for fn in [fetch_fxmacro, fetch_rss]:
        try:
            out, info = fn(cutoff); sources.append(out); debug.append(info)
        except Exception as e:
            debug.append(f"{fn.__name__} error {str(e)[:70]}")
    for url in ["https://pipatlas.com/api/calendar",
                "https://nfs.faireconomy.media/ff_calendar_thisweek.json"]:
        try:
            out, info = fetch_calendar(url, cutoff)
            sources.append(out); debug.append(info)
        except Exception as e:
            debug.append(f"{url.split('/')[2]} error {str(e)[:70]}")
    for src in sources:
        for ev in src:
            hit = None
            for m in merged:
                if m["date"][:10] == ev["date"][:10] and \
                   any(k.lower() in m["title"].lower() and k.lower() in ev["title"].lower()
                       for k in KEYS):
                    hit = m; break
            if hit:
                if hit["forecast"] == "-" and ev["forecast"] != "-":
                    hit.update(ev)
                continue
            merged.append(ev)
    merged.sort(key=lambda x: x["date"])
    merged = merged[:10]
    merged.append(make_event("DEBUG: " + " | ".join(debug), "", "-", "-", None))
    news_cache["data"] = merged; news_cache["time"] = time.time()
    return news_cache["data"]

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
    pools_up = sorted([x for x in highs + [pdh] + m15["equal_highs"] if x > price])
    pools_dn = sorted([x for x in lows + [pdl] + m15["equal_lows"] if x < price], reverse=True)
    magnet_up = round(pools_up[0], 2) if pools_up else None
    magnet_dn = round(pools_dn[0], 2) if pools_dn else None
    magnet = f"Nearest liquidity: UP {magnet_up} ({round(magnet_up-price,2)} away) | DOWN {magnet_dn} ({round(price-magnet_dn,2)} away). Price drawn to nearer pool first" \
        if magnet_up and magnet_dn else "Liquidity magnet unclear"
    bodies = [abs(c["c"] - c["o"]) for c in m15_cs[-20:]]
    avg_body = sum(bodies) / len(bodies) if bodies else 0
    spike = "NO SPIKE"
    if avg_body and abs(last["c"] - last["o"]) > avg_body * 2.5:
        spike = "SPIKE UP happening" if last["c"] > last["o"] else "SPIKE DOWN happening"
    reasons, score, direction = [], 0, None
    if lows and last["l"] < lows[-1] and last["c"] > lows[-1]:
        direction = "BUY"; score += 25; reasons.append("+25 Sell-side liquidity swept and reclaimed")
    if highs and last["h"] > highs[-1] and last["c"] < highs[-1]:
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
        htf = (10 if daily["trend"] == "BULLISH" else 0) + (10 if h4["trend"] == "BULLISH" else 0)
    if direction == "SELL":
        htf = (10 if daily["trend"] == "BEARISH" else 0) + (10 if h4["trend"] == "BEARISH" else 0)
    if htf: score += htf; reasons.append(f"+{htf} Daily/4H bias aligned")
    zones = fvg_ob(m15_cs, direction) if direction else []
    if zones: score += 10; reasons.append("+10 " + " | ".join(zones))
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
            "pdh": pdh, "pdl": pdl, "magnet": magnet, "spike": spike,
            "news": n, "news_today": bool(news_today), "bot_pause": bool(news_today),
            "updated": datetime.now(timezone.utc).strftime("%H:%M:%S UTC")}

STATS_FILE = "trades.json"
def load_trades():
    try: return json.load(open(STATS_FILE))
    except: return []
def save_trades(t): json.dump(t, open(STATS_FILE, "w"))

def update_stats(d):
    trades = load_trades(); now = datetime.now(timezone.utc)
    for t in trades:
        if t["result"] == "OPEN":
            if t["dir"] == "BUY" and d["price"] >= t["tp1"]: t["result"] = "WIN"
            elif t["dir"] == "BUY" and d["price"] <= t["sl"]: t["result"] = "LOSS"
            elif t["dir"] == "SELL" and d["price"] <= t["tp1"]: t["result"] = "WIN"
            elif t["dir"] == "SELL" and d["price"] >= t["sl"]: t["result"] = "LOSS"
            if t["result"] != "OPEN":
                t["pips"] = round(abs(t["tp1"]-t["entry"])*10,1) if t["result"]=="WIN" \
                            else -round(abs(t["entry"]-t["sl"])*10,1)
    if d["setup"] and not any(t["result"]=="OPEN" for t in trades):
        trades.append({"date": now.isoformat(), "dir": d["setup"],
            "entry": d["entry"], "sl": d["sl"], "tp1": d["tp1"],
            "result": "OPEN", "pips": 0})
    save_trades(trades)
    month = [t for t in trades if t["date"][:7] == now.strftime("%Y-%m")]
    won = [t for t in month if t["result"] == "WIN"]
    closed = [t for t in month if t["result"] != "OPEN"]
    return {"trades_month": len(month), "won": len(won),
        "lost": len(closed)-len(won),
        "win_rate": round(len(won)/len(closed)*100) if closed else 0,
        "pips_won": round(sum(t["pips"] for t in won),1),
        "net_pips": round(sum(t["pips"] for t in closed),1)}

@app.route("/api")
def api():
    with lock:
        if time.time() - cache["time"] > 60 or not cache["data"]:
            try: cache["data"] = build(); cache["time"] = time.time()
            except Exception as e: return jsonify(error=str(e)[:200])
        cache["data"]["stats"] = update_stats(cache["data"])
        return jsonify(cache["data"])

@app.route("/analyse", methods=["POST"])
def analyse():
    key = os.environ.get("GEMINI_API_KEY", "")
    if not key: return jsonify(error="GEMINI_API_KEY missing in Render Environment")
    parts = [{"text": """You are OSB AURUM AI, a strict SMC gold analyst.
Images are labelled in order before each image: Daily, 4H, 15m, 5m (some may be missing).
Read the price axis on the right carefully, zoom mentally. Give approximate
price ZONES as ranges, e.g. 4320-4335, estimated from nearest axis labels.
Never write UNREADABLE alone. If exact price is unclear, give best estimated
zone and write (approx, confirm on MT5). Always give a PLANNED entry plan
even when verdict is WAIT, so user knows where to wait.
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
PLANNED DIRECTION: BUY or SELL (best plan)
PLANNED ENTRY ZONE:
PLANNED STOP LOSS:
PLANNED TP1:
PLANNED TP2:
ENTRY NOW: (only if SETUP READY, else DO NOT ENTER YET)
INVALIDATION:
WHAT TO WAIT FOR:
Keep it short and clear for a phone screen."""}]
    count = 0
    for field, label in [("daily", "DAILY chart:"), ("h4", "4H chart:"),
                         ("m15", "15M chart:"), ("m5", "5M chart:")]:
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
    last = ""
    for model in ["gemini-flash-latest", "gemini-3.5-flash-lite", "gemini-flash-lite-latest"]:
        try:
            r = requests.post(
                f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                headers={"x-goog-api-key": key, "Content-Type": "application/json"},
                json={"contents": [{"parts": parts}]}, timeout=60)
            d = r.json()
            if r.status_code == 200:
                return jsonify(result=d["candidates"][0]["content"]["parts"][0]["text"])
            last = f"Gemini {model} {r.status_code}: {str(d)[:180]}"
            if r.status_code not in (429, 500, 503, 504):
                break
        except Exception as e:
            last = str(e)[:180]
    return jsonify(error=last + " Try again in 2 minutes")

@app.route("/bull")
def bull(): return send_file("IMG-20270101-WA0044.webp", mimetype="image/webp")

HTML = """
<meta name=viewport content='width=device-width,initial-scale=1'>
<body style='background:linear-gradient(180deg,#2a0a4a,#050505 45%);color:#fff;font-family:Arial;padding:18px;max-width:760px;margin:auto'>
<div style='text-align:center'>
<img src='/bull' style='width:170px;height:170px;object-fit:cover;border-radius:50%;border:3px solid #d4af37;box-shadow:0 0 35px #7b2ff7'>
<h1 style='color:#d4af37;margin:8px 0 4px;letter-spacing:2px'>OSB AURUM AI</h1>
<div style='color:#c9a7ff'>Real-Time AI Trading Signals • Gold intelligence, honest signals</div></div>
<div style='background:linear-gradient(145deg,#1c0738,#111);border:1px solid #d4af37;border-radius:18px;padding:16px;margin:16px 0;box-shadow:0 0 25px rgba(123,47,247,.45)'>
<h3 style='color:#d4af37;margin-top:0'>CHART UPLOAD ANALYSIS</h3>
<div style='color:#c9a7ff;margin-bottom:8px'>Tip: zoom chart so price numbers on right are big and clear</div>
<label>Daily chart<br><input type=file id=daily accept='image/*' style='margin:8px 0'></label><br>
<label>4H chart<br><input type=file id=h4 accept='image/*' style='margin:8px 0'></label><br>
<label>15m chart<br><input type=file id=m15 accept='image/*' style='margin:8px 0'></label><br>
<label>5m chart (clean entry)<br><input type=file id=m5 accept='image/*' style='margin:8px 0'></label><br>
<button onclick='analyse()' style='background:linear-gradient(90deg,#00e676,#00b248);color:#000;font-weight:bold;padding:14px 28px;border:0;border-radius:12px;font-size:17px;margin-top:10px;width:100%'>ANALYSE CHARTS</button>
<div id=result style='white-space:pre-wrap;line-height:1.6;margin-top:16px'></div>
</div>
<div id=app>Loading market...</div>
<script>
async function shrink(file){
 let img=await createImageBitmap(file);
 let scale=Math.min(1,1600/img.width);
 let c=document.createElement('canvas');
 c.width=img.width*scale; c.height=img.height*scale;
 c.getContext('2d').drawImage(img,0,0,c.width,c.height);
 return await new Promise(r=>c.toBlob(r,'image/jpeg',0.85));
}
async function analyse(){
 result.innerHTML="<span style='color:#d4af37'>Reading charts, wait...</span>";
 let fd=new FormData();
 for(let id of ['daily','h4','m15','m5']){
   let f=document.getElementById(id).files[0];
   if(f) fd.append(id,await shrink(f),'chart.jpg');
 }
 try{
  let d=await(await fetch('/analyse',{method:'POST',body:fd})).json();
  if(d.error){result.innerHTML=`<span style='color:#ff1744'>${d.error}</span>`;return}
  result.innerHTML=d.result
   .replace(/NO SETUP, WAIT/g,"<b style='color:#ff1744'>NO SETUP, WAIT</b>")
   .replace(/SETUP READY/g,"<b style='color:#00e676'>SETUP READY</b>")
   .replace(/PLANNED ENTRY ZONE:/g,"<b style='color:#d4af37'>PLANNED ENTRY ZONE:</b>")
   .replace(/DO NOT ENTER YET/g,"<b style='color:#ff1744'>DO NOT ENTER YET</b>");
 }catch(e){result.innerHTML=`<span style='color:#ff1744'>${e}</span>`}
}
const col=v=>['BULLISH','BUY','DISCOUNT','BUY GOLD'].includes(v)?'#00e676':
 ['BEARISH','SELL','PREMIUM','SELL GOLD'].includes(v)?'#ff1744':'#d4af37';
const card=(t,b)=>`<div style='background:linear-gradient(145deg,#1c0738,#111);border:1px solid #5e35b1;border-radius:18px;padding:16px;margin:12px 0;box-shadow:0 0 18px rgba(123,47,247,.35)'><h3 style='color:#d4af37;margin:0 0 10px;letter-spacing:1px'>${t}</h3>${b}</div>`;
const stat=(v,label,c)=>`<div style='background:#2a0a4a;border:1px solid ${c};border-radius:14px;padding:16px 8px'><div style='font-size:30px;color:${c}'><b>${v}</b></div><div style='color:#ddd;font-size:13px'>${label}</div></div>`;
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
 let s=d.stats;
 let head=d.setup?`<span style='color:#00e676'>SETUP READY: ${d.setup} GOLD</span>`
                 :`<span style='color:#ff1744'>NO SETUP, WAIT</span>`;
 app.innerHTML=card('THIS MONTH PERFORMANCE',`
 <div style='display:grid;grid-template-columns:1fr 1fr;gap:10px;text-align:center'>
 ${stat(s.trades_month,'Trades This Month','#d4af37')}
 ${stat(s.won,'Won Trades','#00e676')}
 ${stat(s.win_rate+'%','Win Rate','#d4af37')}
 ${stat('+'+s.pips_won,'Pips Won All Together','#00e676')}
 </div><div style='text-align:center;margin-top:10px;color:#c9a7ff'>
 Lost: <span style='color:#ff1744'>${s.lost}</span> | Net Pips: <b style='color:${s.net_pips>=0?'#00e676':'#ff1744'}'>${s.net_pips}</b></div>`)
 +card('XAUUSD '+d.price,`<h2>${head}</h2>
 Confidence: <b style='color:${d.confidence>=70?'#00e676':'#ff1744'}'>${d.confidence}%</b><br>
 PDH <span style='color:#ff1744'>${d.pdh}</span> | PDL <span style='color:#00e676'>${d.pdl}</span><br>
 <span style='color:#d4af37'>${d.magnet}</span><br>
 Spike: <b style='color:${d.spike=='NO SPIKE'?'#00e676':'#ff1744'}'>${d.spike}</b><br>
 Bot pause (news): <b style='color:${d.bot_pause?'#ff1744':'#00e676'}'>${d.bot_pause?'YES':'NO'}</b><br>
 ${d.setup?`Entry ${d.entry}<br><span style='color:#ff1744'>SL ${d.sl}</span><br>
 <span style='color:#00e676'>TP1 ${d.tp1} | TP2 ${d.tp2}</span>`:''}
 <br><br>${d.reasons.map(r=>`<div style='color:${r.startsWith('+')?'#00e676':'#ff1744'}'>${r}</div>`).join('')}
 <br><small style='color:#888'>Updated ${d.updated}</small>`)
 +tf('DAILY',d.daily)+tf('4H',d.h4)+tf('15M EXECUTION',d.m15)
 +card('NEWS DAYS: PREDICTION + AFTER SIGNAL',d.news.map(n=>
   `<div style='margin:14px 0'><b style='color:#ff1744'>${n.title}</b><br>
    <b style='color:#fff'>${n.nice_date}</b><br>
    Previous ${n.previous} | Forecast ${n.forecast} | Actual <b>${n.actual}</b><br>
    <b style='color:#d4af37'>BEFORE: ${n.prediction}</b><br>
    <span style='color:#ccc'>${n.pred_why}</span><br>
    Bias: <b style='color:${col(n.bias)}'>${n.bias}</b> <span style='color:#ccc'>${n.why}</span><br>
    <b style='color:#00e676'>AFTER: ${n.post}</b></div>`).join(''));
}
load();setInterval(load,60000);
</script></body>
"""

@app.route("/")
def home(): return HTML

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
