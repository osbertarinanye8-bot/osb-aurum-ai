import json, os, time, threading
from http.server import BaseHTTPRequestHandler, HTTPServer
import websocket

APP_ID=os.getenv("DERIV_APP_ID","1089").strip()
SYMBOL="frxXAUUSD"
CACHE={"time":0,"data":None}
lock=threading.Lock()

def candles(granularity,count=120):
    ws=websocket.create_connection(
        "wss://api.derivws.com/trading/v1/options/ws/public",timeout=20)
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
    if direction=="BUY" and "BULLISH" in m["bias"]:
        score+=20; reasons.append("15m structure bullish")
    if direction=="SELL" and "BEARISH" in m["bias"]:
        score+=20; reasons.append("15m structure bearish")
    if direction=="BUY" and sweep=="SELL-SIDE SWEEP":
        score+=20; reasons.append("Sell-side liquidity swept, buyers stepped in")
    if direction=="SELL" and sweep=="BUY-SIDE SWEEP":
        score+=20; reasons.append("Buy-side liquidity swept, sellers stepped in")
    if direction=="BUY" and h["zone"]=="DISCOUNT":
        score+=10; reasons.append("Price in 4H discount, good buy location")
    if direction=="SELL" and h["zone"]=="PREMIUM":
        score+=10; reasons.append("Price in 4H premium, good sell location")
    setup=None
    if direction in ("BUY","SELL") and score>=70:
        if direction=="BUY":
            sl=(sweep_level-a*0.3) if sweep_level else price-a*1.5
            risk=price-sl; tp1=price+risk*1.5; tp2=h["liquidity_above"]
            if tp2<=tp1: tp2=price+risk*2.5
        else:
            sl=(sweep_level+a*0.3) if sweep_level else price+a*1.5
            risk=sl-price; tp1=price-risk*1.5; tp2=h["liquidity_below"]
            if tp2>=tp1: tp2=price-risk*2.5
        setup={"direction":direction,"entry":round(price,2),
            "sl":round(sl,2),"tp1":round(tp1,2),"tp2":round(tp2,2),
            "rr":round(abs(tp2-price)/risk,2) if risk>0 else 0,
            "score":score,"reasons":reasons}
    return {"app":"Osb Aurum AI","symbol":"XAUUSD","price":price,
        "daily":d,"h4":h,"m15":m,"sweep":sweep,
        "sweep_level":sweep_level,"score":score,
        "direction":direction,"reasons":reasons,"setup":setup,
        "updated":time.strftime("%H:%M:%S")}

def get_analysis():
    with lock:
        if CACHE["data"] and time.time()-CACHE["time"]<60:
            return CACHE["data"]
    data=build_analysis()
    with lock:
        CACHE["time"]=time.time(); CACHE["data"]=data
    return data

HTML="""<!doctype html><meta name=viewport content='width=device-width,initial-scale=1'>
<meta name=theme-color content='#0a0a0a'>
<meta name=mobile-web-app-capable content='yes'>
<link rel=manifest href='/manifest.json'><link rel=icon href='/icon.svg'>
<title>Osb Aurum AI</title>
<body style='font-family:Arial;background:#0a0a0a;color:#fff;margin:0;padding:18px'>
<div style='text-align:center'>
<div style='display:inline-block;border:2px solid gold;border-radius:50%;width:74px;height:74px;line-height:74px;font-size:34px;color:gold;font-weight:bold'>Au</div>
<h1 style='color:gold;margin:8px'>Osb Aurum AI</h1>
<p style='color:#bbb;margin:0'>Gold intelligence, honest signals</p>
<h2 id=price>XAUUSD -</h2><p id=upd style='color:#888'></p></div>
<div id=setup style='background:#1a1a1a;border:1px solid gold;border-radius:16px;padding:16px;margin:14px 0'>Loading gold data...</div>
<div id=cards></div>
<div id=journal style='background:#141414;border-radius:16px;padding:16px;margin:12px 0'></div>
<button onclick='notify()' style='width:100%;font-size:19px;padding:16px;background:gold;color:#000;border:0;border-radius:14px;font-weight:bold'>Enable Notifications</button>
<p style='color:#777;text-align:center;font-size:13px'>Analysis only, not financial advice. Every setup is scored and journaled.</p>
<script>
let loaded=false,lastAlert=localStorage.aurumLastAlert||'';
async function notify(){
 if(!('Notification' in window)){alert('Notifications not supported here');return}
 let p=await Notification.requestPermission();
 if(p=='granted'){new Notification('Osb Aurum AI',{body:'Notifications on. High probability setups will alert you.'})}
 else alert('Permission: '+p)}
function showJournal(){
 let j=JSON.parse(localStorage.aurumJournal||'[]');
 journal.innerHTML='<h3 style=color:gold;margin:0>Signal Journal ('+j.length+')</h3>'+
 (j.length?j.slice(-10).reverse().map(x=>`<p>${x.when}<br><b>${x.direction} ${x.score}/100</b> Entry ${x.entry} SL ${x.sl} TP2 ${x.tp2}</p>`).join(''):'<p style=color:#bbb>No 70+ setup journaled yet. Patience.</p>')}
function alertSetup(x){
 let key=x.direction+'-'+x.entry+'-'+x.sl;
 if(key==lastAlert)return;
 lastAlert=key;localStorage.aurumLastAlert=key;
 let j=JSON.parse(localStorage.aurumJournal||'[]');
 j.push({...x,when:new Date().toLocaleString()});
 localStorage.aurumJournal=JSON.stringify(j);showJournal();
 if(navigator.vibrate)navigator.vibrate([300,150,300]);
 if('Notification' in window&&Notification.permission=='granted')
  new Notification('Aurum '+x.direction+' '+x.score+'/100',{body:'Entry '+x.entry+' SL '+x.sl+' TP2 '+x.tp2})}
function card(t){return `<div style='background:#1a1a1a;border-radius:16px;padding:16px;margin:12px 0'>
<h3 style='color:gold;margin:0'>${t.name}: ${t.bias}</h3>
<p>Structure: ${t.structure} | Zone: ${t.zone}<br>
Liquidity above: ${t.liquidity_above}<br>
Liquidity below: ${t.liquidity_below}<br>
Range: ${t.range_low} to ${t.range_high} | Midpoint: ${t.midpoint}<br>
EMA20: ${t.ema20} | EMA50: ${t.ema50} | ATR: ${t.atr}</p></div>`}
async function load(){
 try{
  let s=await(await fetch('/api')).json();
  if(s.error)throw s.error;
  loaded=true;
  price.textContent='XAUUSD '+s.price;
  upd.textContent='Updated '+s.updated+' | Sweep: '+s.sweep+' | Score: '+s.score+'/100';
  cards.innerHTML=card(s.daily)+card(s.h4)+card(s.m15);
  if(s.setup){
   let x=s.setup;alertSetup(x);
   setup.innerHTML=`<h2 style='color:${x.direction=='BUY'?'#2ecc71':'#e74c3c'};margin:0'>${x.direction} SETUP ${x.score}/100</h2>
   <p style='font-size:19px'>Entry: ${x.entry}<br>SL: ${x.sl}<br>TP1: ${x.tp1}<br>TP2: ${x.tp2}<br>Risk Reward: 1:${x.rr}</p>
   <p>${x.reasons.join('<br>')}</p>`;
  }else{
   setup.innerHTML=`<h2 style='color:gold;margin:0'>NO SETUP, WAIT</h2>
   <p>Direction watch: ${s.direction} | Score: ${s.score}/100<br>${s.reasons.join('<br>')}</p>
   <p style='color:#bbb'>Aurum only signals at 70+. Patience protects capital.</p>`;
  }
 }catch(e){
  upd.textContent='Connection weak, retrying in 15 seconds...';
  if(!loaded)setup.innerHTML='Loading gold data, retrying...';
  setTimeout(load,15000)}
}
showJournal();load();setInterval(load,60000)
</script></body>"""

MANIFEST=json.dumps({"name":"Osb Aurum AI","short_name":"Aurum AI",
    "start_url":"/","scope":"/","display":"standalone",
    "background_color":"#0a0a0a","theme_color":"#0a0a0a",
    "icons":[{"src":"/icon.svg","sizes":"any","type":"image/svg+xml","purpose":"any"}]})
ICON="<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 512 512'><rect width='512' height='512' rx='110' fill='#0a0a0a'/><circle cx='256' cy='256' r='185' fill='none' stroke='gold' stroke-width='18'/><text x='256' y='330' font-size='190' text-anchor='middle' fill='gold' font-family='Arial' font-weight='bold'>Au</text></svg>"

class H(BaseHTTPRequestHandler):
    def send_body(self,body,typ="text/html"):
        b=body.encode();self.send_response(200)
        self.send_header("Content-Type",typ)
        self.send_header("Content-Length",str(len(b)));self.end_headers()
        self.wfile.write(b)
    def do_GET(self):
        if self.path=="/api":
            try: self.send_body(json.dumps(get_analysis()),"application/json")
            except Exception as e:
                self.send_body(json.dumps({"error":str(e)}),"application/json")
        elif self.path=="/manifest.json":
            self.send_body(MANIFEST,"application/manifest+json")
        elif self.path=="/icon.svg":
            self.send_body(ICON,"image/svg+xml")
        else: self.send_body(HTML)
    def log_message(self,*a): pass

print("Osb Aurum AI V1.1 ready",flush=True)
HTTPServer(("0.0.0.0",int(os.getenv("PORT","10000"))),H).serve_forever()
