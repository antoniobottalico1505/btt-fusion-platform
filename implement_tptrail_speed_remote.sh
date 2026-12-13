#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
TS=$(date +%Y%m%d%H%M%S)
cp bttcoin.py bttcoin.py.bak_tptrail_speed_$TS
python3 - <<'PYEOF'
p='/home/ubuntu/starfund/bttcoin.py'
s=open(p).read()
orig=s
# Constants: insert after profit-time configuration if absent.
if 'TP_TRAIL_PCT' not in s:
    anchor='PROFIT_TIME_RATIO = float(E("BTTCOIN_PROFIT_TIME_RATIO", "1.20"))'
    insert=anchor+'\n# Dopo che il picco raggiunge TP_MULT non vendere subito: arma un trailing stretto per lasciare correre il momentum.\nTP_TRAIL_PCT = float(E("BTTCOIN_TP_TRAIL_PCT", "0.05"))\nTP_AS_TRAIL = E("BTTCOIN_TP_AS_TRAIL", "1") == "1"\n# Loop quasi event-driven: Triton non serve se il bot controlla i segnali solo ogni 400-500ms.\nENTRY_LOOP_SLEEP_S = float(E("BTTCOIN_ENTRY_LOOP_SLEEP_S", "0.03"))\nEXIT_LOOP_SLEEP_S = float(E("BTTCOIN_EXIT_LOOP_SLEEP_S", "0.03"))'
    if anchor not in s:
        raise RuntimeError('constant anchor not found')
    s=s.replace(anchor,insert,1)
# Exit logic: replace hard TP with armed trailing.
old='''                if ret >= TP_MULT:
                    reason = "tp"
                elif ret <= STOP_MULT:
                    reason = "stop"
                elif pos.peak_px > pos.entry_px and c.last_px <= pos.peak_px * (1 - TRAIL_PCT):
                    reason = "trail"
                elif pos.sell_quote_flow > 0 and flow_ratio > EXIT_SELL_RATIO:
                    reason = "sellflow"'''
new='''                tp_armed = pos.peak_px > pos.entry_px and pos.peak_px >= pos.entry_px * TP_MULT
                if ret <= STOP_MULT:
                    reason = "stop"
                elif TP_AS_TRAIL and tp_armed and c.last_px <= pos.peak_px * (1 - TP_TRAIL_PCT):
                    reason = "tp_trail"
                elif ret >= TP_MULT and not TP_AS_TRAIL:
                    reason = "tp"
                elif (not tp_armed or not TP_AS_TRAIL) and pos.peak_px > pos.entry_px and c.last_px <= pos.peak_px * (1 - TRAIL_PCT):
                    reason = "trail"
                elif pos.sell_quote_flow > 0 and flow_ratio > EXIT_SELL_RATIO:
                    reason = "sellflow"'''
if old not in s:
    raise RuntimeError('exit block pattern not found')
s=s.replace(old,new,1)
# Loop cadence, exact unique lines.
if 'await asyncio.sleep(0.5)' not in s or 'await asyncio.sleep(0.4)' not in s:
    raise RuntimeError('loop sleep pattern not found')
s=s.replace('await asyncio.sleep(0.5)\n\n    async def entries_loop','await asyncio.sleep(EXIT_LOOP_SLEEP_S)\n\n    async def entries_loop',1)
s=s.replace('await asyncio.sleep(0.4)\n','await asyncio.sleep(ENTRY_LOOP_SLEEP_S)\n',1)
# Telegram text: reflect runner trailing.
s=s.replace('uscite: sellflow/trail/stop · TP max +%d%%\\nlatenza decisione','uscite: sellflow/trail/stop · dopo TP trailing 5%%\\nlatenza decisione',1)
if s==orig:
    raise RuntimeError('no changes made')
open(p,'w').write(s)
print('tp-trailing and fast loops implemented')
PYEOF
python3 -m py_compile bttcoin.py
python3 - <<'PYEOF'
p='/home/ubuntu/starfund/bttcoin_momentum_run.sh'
s=open(p).read()
updates={
 'BTTCOIN_TP_AS_TRAIL':'1',
 'BTTCOIN_TP_TRAIL_PCT':'0.05',
 'BTTCOIN_ENTRY_LOOP_SLEEP_S':'0.03',
 'BTTCOIN_EXIT_LOOP_SLEEP_S':'0.03',
}
import re
for k,v in updates.items():
    line=f'export {k}={v}'
    pat=re.compile(r'(?m)^export '+re.escape(k)+r'=.*$')
    if pat.search(s): s=pat.sub(line,s)
    else:
        if not s.endswith('\n'): s+='\n'
        s+=line+'\n'
open(p,'w').write(s)
print('wrapper updated')
PYEOF
sudo systemctl restart bttcoin.service
sleep 2
echo "active=$(systemctl is-active bttcoin.service)"
grep -E '^export BTTCOIN_(TP_AS_TRAIL|TP_TRAIL_PCT|ENTRY_LOOP_SLEEP_S|EXIT_LOOP_SLEEP_S|PAPER_LATENCY_MS|REBOUND_PCT|ENTRY_VEL_MIN|TP_MULT|STOP_MULT|TRAIL_PCT)=' bttcoin_momentum_run.sh
