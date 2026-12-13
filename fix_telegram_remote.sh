#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
TS=$(date +%Y%m%d%H%M%S)
cp bttcoin.py bttcoin.py.bak_telegramfix_$TS
python3 - <<'PYEOF'
p='/home/ubuntu/starfund/bttcoin.py'
s=open(p).read()
orig=s
old='uscite: sellflow subito · veldrop/trail/stop · TP max +60%%\\nlatenza decisione'
new='uscite: sellflow/trail/stop · TP max +%d%%\\nlatenza decisione'
if old in s:
    s=s.replace(old,new,1)
else:
    print('WARN entry text pattern not found')
oldargs='c.quote_res / 1e9 * 2 * sol_px,\n                         signal_latency_ms, build_ms, send_ms, confirm_ms))'
newargs='c.quote_res / 1e9 * 2 * sol_px, int((TP_MULT - 1) * 100),\n                         signal_latency_ms, build_ms, send_ms, confirm_ms))'
if oldargs in s:
    s=s.replace(oldargs,newargs,1)
else:
    print('WARN entry args pattern not found')
oldstart='momentum %s · crash %.0f%% · reb %.0f%% · entryVel +%.1f%%/%ds · exitVel -%.1f%%/%ds · TP max %.0f%% · size dinamica %s'
newstart='momentum %s · crash %.0f%% · reb %.0f%% · entryVel +%.1f%%/%ds · TP max %.0f%% · size dinamica %s · paperLat %.0fms'
if oldstart in s:
    s=s.replace(oldstart,newstart,1)
else:
    print('WARN startup text pattern not found')
oldstartargs='ENTRY_VEL_MIN * 100, int(ENTRY_VEL_WIN_S), EXIT_VEL_DROP * 100, int(EXIT_VEL_WIN_S),\n            (TP_MULT - 1) * 100, "ON" if SIZE_DYNAMIC else "OFF"))'
newstartargs='ENTRY_VEL_MIN * 100, int(ENTRY_VEL_WIN_S),\n            (TP_MULT - 1) * 100, "ON" if SIZE_DYNAMIC else "OFF", PAPER_LATENCY_MS))'
if oldstartargs in s:
    s=s.replace(oldstartargs,newstartargs,1)
else:
    print('WARN startup args pattern not found')
if s!=orig:
    open(p,'w').write(s)
    print('telegram text patched')
else:
    print('no changes made')
PYEOF
python3 -m py_compile bttcoin.py
sudo systemctl restart bttcoin.service
sleep 2
echo "active=$(systemctl is-active bttcoin.service)"
