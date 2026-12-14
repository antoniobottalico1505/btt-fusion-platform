#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
TS=$(date +%Y%m%d%H%M%S)
cp bttcoin.py "bttcoin.py.bak_hybrid_$TS"
cp bttcoin_momentum_run.sh "bttcoin_momentum_run.sh.bak_hybrid_$TS" 2>/dev/null || true
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/apply_hybrid_patch.py' -o apply_hybrid_patch.py
python3 apply_hybrid_patch.py
python3 -m py_compile bttcoin.py
python3 - <<'PY'
p='/home/ubuntu/starfund/bttcoin_momentum_run.sh'
s=open(p).read()
block='''export BTTCOIN_HYBRID_MODE=1
export BTTCOIN_MOMENTUM_MODE=0
export BTTCOIN_MIN_LIQ_USD=500
export BTTCOIN_MAX_LIQ_USD=1000
export BTTCOIN_HYBRID_STAB_S=10
export BTTCOIN_HYBRID_MAX_BOTTOM_AGE_S=600
export BTTCOIN_HYBRID_MIN_RISE=0.03
export BTTCOIN_HYBRID_BREAK_LOOKBACK_S=15
export BTTCOIN_HYBRID_BREAK_BUF=1.03
export BTTCOIN_HYBRID_FLOW_WIN_S=10
export BTTCOIN_HYBRID_FLOW_MIN=2.0
export BTTCOIN_HYBRID_MIN_BUY_USD=150
export BTTCOIN_HYBRID_MIN_SWAPS=4
export BTTCOIN_HYBRID_EXIT_SHORT_MS=3000
export BTTCOIN_HYBRID_EXIT_LONG_MS=15000
export BTTCOIN_HYBRID_EXIT_PERSIST_MS=2000
export BTTCOIN_HYBRID_EXIT_GRACE_MS=3000
export BTTCOIN_HYBRID_CATASTOP=0.75
export BTTCOIN_PAPER_LATENCY_MS=120
'''
# rimuovi vecchie righe hybrid/minmax duplicate prima di inserire il blocco finale prima di exec
lines=[]
for line in s.splitlines():
    if line.startswith('export BTTCOIN_HYBRID_') or line.startswith('export BTTCOIN_MIN_LIQ_USD=') or line.startswith('export BTTCOIN_MAX_LIQ_USD=') or line.startswith('export BTTCOIN_PAPER_LATENCY_MS='):
        continue
    lines.append(line)
s='\n'.join(lines)+'\n'
idx=s.rfind('exec ')
if idx<0:
    raise RuntimeError('exec non trovato nel wrapper')
s=s[:idx]+block+s[idx:]
open(p,'w').write(s)
print('wrapper hybrid updated')
PY
sudo systemctl restart bttcoin.service
sleep 2
echo "active=$(systemctl is-active bttcoin.service 2>/dev/null || true)"
grep -E '^export BTTCOIN_(HYBRID|MOMENTUM_MODE|MIN_LIQ_USD|MAX_LIQ_USD|PAPER_LATENCY_MS|CAPITAL_USD|SIZE_DYNAMIC)=' bttcoin_momentum_run.sh | sed -E 's/(TOKEN|KEY)=.*/\1=<redacted>/' || true
sudo journalctl -u bttcoin.service -n 18 --no-pager 2>/dev/null | sed -E 's/(x-token|token|key)[^[:space:]]*/\1=<redacted>/Ig' | tail -18 || true
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  {
    echo HYBRID_IMPLEMENTED
    echo active=$(systemctl is-active bttcoin.service 2>/dev/null || true)
    grep -E '^export BTTCOIN_(HYBRID|MOMENTUM_MODE|MIN_LIQ_USD|MAX_LIQ_USD|PAPER_LATENCY_MS|CAPITAL_USD|SIZE_DYNAMIC)=' bttcoin_momentum_run.sh || true
  } | curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @- "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
fi
