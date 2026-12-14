#!/bin/bash
set -euo pipefail
BASE=/home/ubuntu/starfund
WRAP=$BASE/bttcoin_momentum_run.sh
TEST=$BASE/test_alchemy_geyser.py
STAMP=$(date +%Y%m%d_%H%M%S)

cat > "$TEST" <<'PY'
import asyncio, glob, os, re, sys, time
import grpc
sys.path.insert(0, '/home/ubuntu/starfund/geyser_pb')
import geyser_pb2 as gpb
import geyser_pb2_grpc as gpg

ENV_PATH = '/home/ubuntu/starfund/.env'
PUMP_AMM = 'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA'
ENDPOINTS = [
    'solana-mainnet-fra.streaming.alchemy.com:443',
    'solana-mainnet.streaming.alchemy.com:443',
]

SOURCE_PATHS = [ENV_PATH]

def source_paths():
    pats = [
        '/home/ubuntu/starfund/alchemy.key',
        ENV_PATH,
        '/etc/systemd/system/*sniper*',
        '/home/ubuntu/starfund/*sniper*service*',
        '/home/ubuntu/starfund/backups/*sniper*',
    ]
    out = []
    for pat in pats:
        for path in sorted(glob.glob(pat)):
            if os.path.isfile(path) and path not in out:
                out.append(path)
    return out

def read_sources():
    for path in source_paths():
        try:
            if os.path.getsize(path) > 2_000_000:
                continue
            txt = open(path, 'r', errors='ignore').read()
        except Exception:
            continue
        yield os.path.basename(path), txt

def parse_env_lines(txt):
    out = {}
    for raw in txt.splitlines():
        line = raw.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        if line.startswith('export '):
            line = line[7:].lstrip()
        k, v = line.split('=', 1)
        k = k.strip()
        v = v.strip().strip('\r')
        if len(v) >= 2 and ((v[0] == v[-1] == '"') or (v[0] == v[-1] == "'")):
            v = v[1:-1]
        if k:
            out[k] = v
    return out

def candidates():
    seen = set()
    sources = list(read_sources())
    for label, txt in sources:
        if label == 'alchemy.key':
            rawkey = txt.strip().strip('\r')
            if re.fullmatch(r'[A-Za-z0-9_\-]{8,128}', rawkey) and rawkey not in seen:
                seen.add(rawkey)
                yield label + ':bare', rawkey
        for m in re.finditer(r'alchemy\.com/v2/([A-Za-z0-9_\-]{8,128})', txt, re.I):
            key = m.group(1)
            if key not in seen:
                seen.add(key)
                yield label + ':url', key
        for name, val in parse_env_lines(txt).items():
            lv = val.lower()
            if 'alchemy' not in name.upper() and 'alchemy' not in lv:
                continue
            vals = []
            m = re.search(r'/v2/([A-Za-z0-9_\-]{8,128})', val)
            if m:
                vals.append(m.group(1))
            if 'alchemy' in name.upper() and re.fullmatch(r'[A-Za-z0-9_\-]{8,128}', val):
                vals.append(val)
            for key in vals:
                if key not in seen:
                    seen.add(key)
                    yield label + ':' + name, key

async def probe(key, endpoint, timeout=22):
    ch = grpc.aio.secure_channel(endpoint, grpc.ssl_channel_credentials(), options=[
        ('grpc.max_receive_message_length', 64 * 1024 * 1024),
        ('grpc.keepalive_time_ms', 10000),
        ('grpc.keepalive_timeout_ms', 5000),
    ])
    try:
        stub = gpg.GeyserStub(ch)
        reqs = asyncio.Queue()
        await reqs.put(gpb.SubscribeRequest(
            transactions={'pumpswap': gpb.SubscribeRequestFilterTransactions(
                account_include=[PUMP_AMM], vote=False, failed=False)},
            commitment=gpb.PROCESSED))
        async def gen():
            while True:
                yield await reqs.get()
        count = 0
        slots = []
        start = time.monotonic()
        async def consume():
            nonlocal count
            async for up in stub.Subscribe(gen(), metadata=[('x-token', key)]):
                kind = up.WhichOneof('update_oneof')
                if kind == 'transaction':
                    count += 1
                    slots.append(int(up.transaction.slot))
                    if count >= 3:
                        return
                elif kind == 'ping':
                    await reqs.put(gpb.SubscribeRequest(ping=gpb.SubscribeRequestPing(id=getattr(up.ping, 'id', 0))))
        try:
            await asyncio.wait_for(consume(), timeout=timeout)
        except asyncio.TimeoutError:
            pass
        elapsed = time.monotonic() - start
        return count, slots, elapsed, None
    except grpc.aio.AioRpcError as e:
        return 0, [], 0.0, f'{e.code().name}: {str(e.details())[:100]}'
    except Exception as e:
        return 0, [], 0.0, f'{type(e).__name__}: {str(e)[:100]}'
    finally:
        try:
            await ch.close()
        except Exception:
            pass

async def main():
    cands = list(candidates())
    if not cands:
        print('ALCHEMY_TEST_FAIL no_candidate_vars scanned_sources=%d' % len(source_paths()))
        return 2
    errors = []
    for name, key in cands[:5]:
        for endpoint in ENDPOINTS:
            count, slots, elapsed, err = await probe(key, endpoint)
            if count >= 3:
                spread = (max(slots) - min(slots)) if slots else -1
                print(f'ALCHEMY_TEST_OK var={name} endpoint={endpoint.split(":")[0]} tx={count} elapsed={elapsed:.1f}s slotspread={spread}')
                return 0
            errors.append(f'{name}@{endpoint.split(":")[0]} tx={count} err={err or "timeout"}')
    print('ALCHEMY_TEST_FAIL ' + ' | '.join(errors[:8]))
    return 3

raise SystemExit(asyncio.run(main()))
PY

chmod 600 "$TEST"
if ! timeout 90s /home/ubuntu/starfund/.venv/bin/python "$TEST"; then
  echo 'alchemy test failed: wrapper non modificato'
  exit 1
fi

cp -a "$WRAP" "$WRAP.bak_alchemy_$STAMP" 2>/dev/null || true
cat > "$WRAP" <<'EOF'
#!/bin/sh
# Override non-segreti per forward paper momentum. Le credenziali restano solo nei file ambiente.
export BTTCOIN_DB=/home/ubuntu/starfund/bttcoin_momentum.db
export BTTCOIN_MOMENTUM_MODE=1
export BTTCOIN_DROP_PCT=0.90
export BTTCOIN_REBOUND_PCT=0.12
export BTTCOIN_MAX_REBOUND_X=5.0
export BTTCOIN_ENTRY_VEL_WIN_S=30
export BTTCOIN_ENTRY_VEL_MIN=0.08
export BTTCOIN_EXIT_VEL_WIN_S=30
export BTTCOIN_EXIT_VEL_DROP=999
export BTTCOIN_MOMENTUM_REQUIRE_BUYERS=0
export BTTCOIN_TP_MULT=3.0
export BTTCOIN_STOP_MULT=0.92
export BTTCOIN_TRAIL_PCT=0.35
export BTTCOIN_MAX_HOLD_S=3600
export BTTCOIN_PROFIT_TIME_S=120
export BTTCOIN_PROFIT_TIME_RATIO=999
export BTTCOIN_DEAD_NO_SWAP_EXIT_S=900
export BTTCOIN_SKIP_SELLABILITY_PAPER=1
export BTTCOIN_PAPER_LATENCY_MS=30
export BTTCOIN_PREFILTER_ACCOUNTS=1
export BTTCOIN_SIZE_DYNAMIC=1
export BTTCOIN_DAILY_STOP_USD=0
export BTTCOIN_PRIORITY_MICROLAMPORTS=100000
export BTTCOIN_SKIP_TX_SIM=1
export BTTCOIN_USE_JITO=1
export BTTCOIN_TIP_SOL=0.00002
export BTTCOIN_EXIT_SELL_RATIO=1.4
export BTTCOIN_CAPITAL_USD=130
export BTTCOIN_TP_AS_TRAIL=1
export BTTCOIN_TP_TRAIL_PCT=0.05
export BTTCOIN_ENTRY_LOOP_SLEEP_S=0.03
export BTTCOIN_EXIT_LOOP_SLEEP_S=0.03

# Alchemy Yellowstone gRPC fallback/prova. La chiave viene caricata in memoria e mai stampata.
BTTCOIN_TRITON_GRPC_URL_SAVE=${BTTCOIN_GRPC_URL:-}
BTTCOIN_TRITON_GRPC_TOKEN_SAVE=${BTTCOIN_GRPC_TOKEN:-}
ALCHEMY_EXPORTS=$(/home/ubuntu/starfund/.venv/bin/python - <<'PY' 2>/dev/null
import glob, os, re, shlex
pats=[
    '/home/ubuntu/starfund/alchemy.key',
    '/home/ubuntu/starfund/.env',
    '/etc/systemd/system/*sniper*',
    '/home/ubuntu/starfund/*sniper*service*',
    '/home/ubuntu/starfund/backups/*sniper*',
]
paths=[]
for pat in pats:
    for path in sorted(glob.glob(pat)):
        if os.path.isfile(path) and path not in paths: paths.append(path)
seen=set()
def emit(key):
    if key in seen: return False
    seen.add(key)
    print('export BTTCOIN_GRPC_TOKEN='+shlex.quote(key))
    print('export BTTCOIN_GRPC_URL=solana-mainnet-fra.streaming.alchemy.com:443')
    print('export BTTCOIN_GRPC_URLS=solana-mainnet-fra.streaming.alchemy.com:443')
    print('export BTTCOIN_FEED_PROVIDER=alchemy_yellowstone_fra')
    return True
for path in paths:
    try:
        if os.path.getsize(path)>2_000_000: continue
        txt=open(path,'r',errors='ignore').read()
    except Exception:
        continue
    if os.path.basename(path)=='alchemy.key':
        rawkey=txt.strip().strip('\r')
        if re.fullmatch(r'[A-Za-z0-9_\-]{8,128}',rawkey) and emit(rawkey): raise SystemExit
    m=re.search(r'alchemy\.com/v2/([A-Za-z0-9_\-]{8,128})',txt,re.I)
    if m and emit(m.group(1)): raise SystemExit
    env={}
    for raw in txt.splitlines():
        line=raw.strip()
        if not line or line.startswith('#') or '=' not in line: continue
        if line.startswith('export '): line=line[7:].lstrip()
        k,v=line.split('=',1); k=k.strip(); v=v.strip().strip('\r')
        if len(v)>=2 and ((v[0]==v[-1]=='"') or (v[0]==v[-1]=="'")): v=v[1:-1]
        env[k]=v
    for name,val in env.items():
        lv=val.lower()
        if 'ALCHEMY' not in name.upper() and 'alchemy' not in lv: continue
        vals=[]
        m=re.search(r'/v2/([A-Za-z0-9_\-]{8,128})',val)
        if m: vals.append(m.group(1))
        if 'ALCHEMY' in name.upper() and re.fullmatch(r'[A-Za-z0-9_\-]{8,128}',val): vals.append(val)
        for key in vals:
            if emit(key): raise SystemExit
PY
)
if [ -n "$ALCHEMY_EXPORTS" ]; then
  eval "$ALCHEMY_EXPORTS"
fi

exec /home/ubuntu/starfund/.venv/bin/python -u /home/ubuntu/starfund/bttcoin.py
EOF
chmod +x "$WRAP"

sudo systemctl restart bttcoin.service
sleep 5
printf 'alchemy feed implemented\n'
printf 'active=%s\n' "$(systemctl is-active bttcoin.service 2>/dev/null || true)"
grep -E '^export BTTCOIN_(REBOUND_PCT|ENTRY_VEL_MIN|TP_MULT|STOP_MULT|TRAIL_PCT|PAPER_LATENCY_MS|TP_AS_TRAIL|TP_TRAIL_PCT|ENTRY_LOOP_SLEEP_S|EXIT_LOOP_SLEEP_S|CAPITAL_USD)' "$WRAP" | sort || true
echo '--- recent feed logs ---'
sudo journalctl -u bttcoin.service -n 35 --no-pager 2>/dev/null | sed -E 's/(x-token|token|key)[^[:space:]]*/\1=<redacted>/Ig' | tail -35 || true
