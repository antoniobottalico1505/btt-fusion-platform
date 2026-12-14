#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/three_approaches_payload.enc' -o three_approaches_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in three_approaches_payload.enc -out three_approaches_bundle.tgz -pass "pass:$PASS"
tar -xzf three_approaches_bundle.tgz
chmod +x three_approaches
./three_approaches > three_approaches.log 2>&1
python3 - <<'PY' | tee /home/ubuntu/starfund/three_approaches_report.txt
import csv
p='/home/ubuntu/starfund/bttcoin_three_approaches.csv'
rows=list(csv.DictReader(open(p)))
print('THREE_APPROACHES_REPORT rows=%d' % len(rows))
print('mode meanings:')
print(' slow_accel: a=shortwin_ms b=entry_v_per100ms c=entry_acc')
print(' capitulation: a=stabilize_s b=buy/sell_flow_min c=min_rise_from_low')
print(' breakout: a=lookback_s b=buy/sell_flow_min c=breakout_buffer')
print(' exitmode 0 fast=1000/5000ms persist2, exitmode 1 slow=3000/15000ms persist3')
for lat in ['30','120','160']:
 print('\nLAT',lat)
 sub=[r for r in rows if str(int(float(r['latency_ms'])))==lat and int(r['n'])>=10]
 for mode in ['slow_accel','capitulation','breakout']:
  ms=[r for r in sub if r['mode']==mode]
  print('\n',mode,'configs',len(ms),'positive',sum(float(r['pnl'])>0 for r in ms),'traintestpos',sum(float(r['train_pnl'])>0 and float(r['test_pnl'])>0 for r in ms))
  for r in sorted(ms,key=lambda x:(float(x['test_pnl']),float(x['pnl'])),reverse=True)[:6]:
   print('a{a} b{b} c{c} ex{exitmode} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f} decel {dn} cat {cn}'.format(a=r['a'],b=r['b'],c=r['c'],exitmode=r['exitmode'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1']),dn=r['decel_n'],cn=r['catastrophe_n']))
print('\nBEST_OVERALL_BY_TEST')
for r in sorted(sub,key=lambda x:(float(x['test_pnl']),float(x['pnl'])),reverse=True)[:15]:
 print('{mode} lat{latency_ms} a{a} b{b} c{c} ex{exitmode} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(mode=r['mode'],latency_ms=r['latency_ms'],a=r['a'],b=r['b'],c=r['c'],exitmode=r['exitmode'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
print('\nCSV')
print(open(p).read())
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @/home/ubuntu/starfund/three_approaches_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
