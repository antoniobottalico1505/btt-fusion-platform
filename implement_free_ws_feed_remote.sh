#!/bin/bash
set -euo pipefail
trap 'if [ "${REPORT_WEBHOOK:-}" != "" ]; then echo "FREE_WS_FEED_ERROR line=$LINENO" | curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @- "$REPORT_WEBHOOK" >/dev/null 2>&1 || true; fi' ERR
BASE=/home/ubuntu/starfund
WRAP=$BASE/bttcoin_momentum_run.sh
STAMP=$(date +%Y%m%d_%H%M%S)
cd "$BASE"
cp bttcoin.py "bttcoin.py.bak_wsfeed_$STAMP"
cp "$WRAP" "$WRAP.bak_wsfeed_$STAMP" 2>/dev/null || true
# websockets deve esistere nel Python che usa il servizio
PYWS=python3
if [ -x "$BASE/.venv/bin/python" ]; then
  PYWS="$BASE/.venv/bin/python"
fi
if ! "$PYWS" -c 'import websockets' >/dev/null 2>&1; then
  "$PYWS" -m pip install -q websockets >/dev/null 2>&1 || "$PYWS" -m pip install -q --break-system-packages websockets >/dev/null 2>&1 || true
fi
if ! python3 -c 'import websockets' >/dev/null 2>&1; then
  python3 -m pip install --user -q websockets >/dev/null 2>&1 || python3 -m pip install --user -q --break-system-packages websockets >/dev/null 2>&1 || true
fi
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/apply_ws_feed_patch.py' -o apply_ws_feed_patch.py
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/apply_canonical_pool_patch.py' -o apply_canonical_pool_patch.py
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/apply_rpc_rotation_patch.py' -o apply_rpc_rotation_patch.py
python3 apply_ws_feed_patch.py
python3 apply_canonical_pool_patch.py
python3 apply_rpc_rotation_patch.py
if [ -x "$BASE/.venv/bin/python" ]; then
  "$BASE/.venv/bin/python" -m py_compile bttcoin.py
else
  python3 -m py_compile bttcoin.py
fi
# Scelta provider websocket gratuito per feed narrow: Alchemy standard free se esiste una chiave valida, altrimenti websocket pubblico Solana.
"$PYWS" - <<'PY'
import asyncio, glob, json, os, re, stat, time
import websockets
BASE='/home/ubuntu/starfund'
EVENT_AUTH='GS4CU59F31iL7aR2Q8zVS8DRrcRnXX1yjQ66TqNVQnaR'

def parse_env(txt):
    out={}
    for raw in txt.splitlines():
        line=raw.strip()
        if not line or line.startswith('#') or '=' not in line: continue
        if line.startswith('export '): line=line[7:].lstrip()
        k,v=line.split('=',1)
        v=v.strip().strip('\r')
        if len(v)>=2 and ((v[0]==v[-1]=='"') or (v[0]==v[-1]=="'")): v=v[1:-1]
        out[k.strip()]=v
    return out

def key_candidates():
    paths=[]
    for pat in [BASE+'/alchemy.key',BASE+'/.env','/etc/systemd/system/*sniper*',BASE+'/*sniper*service*',BASE+'/backups/*sniper*']:
        paths += [p for p in glob.glob(pat) if os.path.isfile(p)]
    seen=set()
    for path in paths:
        try:
            if os.path.getsize(path)>2_000_000: continue
            txt=open(path,'r',errors='ignore').read()
        except Exception: continue
        vals=[]
        if os.path.basename(path)=='alchemy.key':
            raw=txt.strip().strip('\r')
            if re.fullmatch(r'[A-Za-z0-9_\-]{8,128}',raw): vals.append(raw)
        vals += re.findall(r'alchemy\.com/v2/([A-Za-z0-9_\-]{8,128})',txt,re.I)
        for k,v in parse_env(txt).items():
            if 'alchemy' in k.lower() or 'alchemy' in v.lower():
                m=re.search(r'/v2/([A-Za-z0-9_\-]{8,128})',v)
                if m: vals.append(m.group(1))
                elif 'alchemy' in k.lower() and re.fullmatch(r'[A-Za-z0-9_\-]{8,128}',v): vals.append(v)
        for key in vals:
            if key not in seen:
                seen.add(key); yield key

ALPH='123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
def b58enc(b):
    n=int.from_bytes(b,'big'); out=''
    while n:
        n,r=divmod(n,58); out=ALPH[r]+out
    return '1'*(len(b)-len(b.lstrip(b'\0')))+out

async def probe(ws_url, seconds=6):
    # Per il feed narrow ci interessa solo sapere se il provider accetta logsSubscribe;
    # non serve ascoltare il firehose. Usiamo una pubkey valida random e chiudiamo subito.
    err=None; ok=0
    try:
        async with websockets.connect(ws_url,ping_interval=20,ping_timeout=15,max_size=2*1024*1024,close_timeout=3) as ws:
            key=b58enc(os.urandom(32))
            await ws.send(json.dumps({'jsonrpc':'2.0','id':1,'method':'logsSubscribe','params':[{'mentions':[key]},{'commitment':'processed'}]}))
            start=time.monotonic()
            while time.monotonic()-start<seconds:
                try:
                    raw=await asyncio.wait_for(ws.recv(),timeout=max(0.5,seconds-(time.monotonic()-start)))
                except Exception as e:
                    err=type(e).__name__; break
                try: msg=json.loads(raw)
                except Exception: continue
                if msg.get('error'):
                    err=str(msg.get('error'))[:100]; break
                if msg.get('id')==1 and msg.get('result') is not None:
                    ok=1; break
    except Exception as e:
        err=type(e).__name__
    return ok,err

async def choose():
    alch_n=0; alch_err='no_key'; alch_url=''
    for key in key_candidates():
        url='wss://solana-mainnet-fra.streaming.alchemy.com/v2/'+key
        n,err=await probe(url,5)
        if n>0:
            alch_url=url; alch_n=n; alch_err=''; break
        alch_err=err or 'no_events'
    pub_url='wss://api.mainnet-beta.solana.com'
    pub_n,pub_err=await probe(pub_url,5)
    # Con feed narrow per-pool Alchemy free torna sostenibile: niente firehose broad.
    # Se una chiave free valida esiste e accetta logsSubscribe, preferiamo l'endpoint
    # dedicato Frankfurt; altrimenti fallback sul websocket pubblico Solana.
    if alch_url and alch_n:
        return alch_url,'alchemy_free_narrow',alch_n,pub_n,alch_err,pub_err
    return pub_url,'public_solana_narrow',alch_n,pub_n,alch_err,pub_err

url,provider,an,pn,ae,pe=asyncio.run(choose())
path=BASE+'/ws_feed.env'
# Anche le letture RPC del paper devono essere gratuite: se usiamo Alchemy free
# riutilizziamo la stessa chiave per HTTP RPC, altrimenti il RPC pubblico Solana.
if 'alchemy.com/v2/' in url:
    key=url.rsplit('/v2/',1)[1].strip()
    rpc_url='https://solana-mainnet.g.alchemy.com/v2/'+key+',https://solana-rpc.publicnode.com,https://api.mainnet-beta.solana.com'
else:
    rpc_url='https://solana-rpc.publicnode.com,https://api.mainnet-beta.solana.com'
with open(path,'w') as f:
    f.write('export BTTCOIN_WS_URLS=%s\n' % url)
    f.write('export BTTCOIN_RPC_URL=%s\n' % rpc_url)
os.chmod(path,0o600)
print('provider='+provider+' alchemy_events='+str(an)+' public_events='+str(pn))
if ae and ae not in ('no_key',''): print('alchemy_probe='+ae)
if pe: print('public_probe='+pe)
PY
# Configura il wrapper per usare il feed websocket gratuito, mantenendo la latenza execution simulata.
python3 - <<'PY'
p='/home/ubuntu/starfund/bttcoin_momentum_run.sh'
s=open(p).read()
lines=[]
for line in s.splitlines():
    if line.startswith('export BTTCOIN_FEED_MODE=') or line.startswith('export BTTCOIN_WS_URL') or line.startswith('export BTTCOIN_PAPER_LATENCY_MS=') or line.startswith('export BTTCOIN_MAX_POOL_RESOLVE=') or 'ws_feed.env' in line:
        continue
    lines.append(line)
s='\n'.join(lines)+'\n'
idx=s.rfind('exec ')
if idx<0: raise RuntimeError('exec non trovato nel wrapper')
block='''if [ -f /home/ubuntu/starfund/ws_feed.env ]; then . /home/ubuntu/starfund/ws_feed.env; fi
export BTTCOIN_FEED_MODE=ws
export BTTCOIN_PAPER_LATENCY_MS=400
export BTTCOIN_WS_POOL_SHARDS=5
export BTTCOIN_WS_POOLS_PER_SHARD=100
export BTTCOIN_WS_SUBSCRIBE_DELAY=0.4
export BTTCOIN_MAX_POOL_RESOLVE=0
'''
s=s[:idx]+block+s[idx:]
open(p,'w').write(s)
print('wrapper ws feed updated')
PY
sudo systemctl restart bttcoin.service
sleep 4
echo "active=$(systemctl is-active bttcoin.service 2>/dev/null || true)"
echo "feed_mode=$(grep -E '^export BTTCOIN_FEED_MODE=' "$WRAP" | tail -1 || true)"
echo "provider_file=$(if [ -f $BASE/ws_feed.env ]; then echo yes; else echo no; fi)"
sudo journalctl -u bttcoin.service -n 25 --no-pager 2>/dev/null | sed -E 's#(v2/)[A-Za-z0-9_-]{8,128}#\1<redacted>#g; s/(x-token|token|key)[^[:space:]]*/\1=<redacted>/Ig' | tail -25 || true
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  {
    echo FREE_WS_FEED_IMPLEMENTED
    echo active=$(systemctl is-active bttcoin.service 2>/dev/null || true)
    echo feed_mode=ws
    echo provider_file=$(if [ -f $BASE/ws_feed.env ]; then echo yes; else echo no; fi)
    echo rpc_free_configured=$(grep -q BTTCOIN_RPC_URL $BASE/ws_feed.env 2>/dev/null && echo yes || echo no)
    sudo journalctl -u bttcoin.service -n 12 --no-pager 2>/dev/null | sed -E 's#(v2/)[A-Za-z0-9_-]{8,128}#\1<redacted>#g; s/(x-token|token|key)[^[:space:]]*/\1=<redacted>/Ig' | tail -12 || true
  } | curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @- "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
fi
