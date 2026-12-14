#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/three_exitfix_payload.enc' -o three_exitfix_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in three_exitfix_payload.enc -out three_exitfix_bundle.tgz -pass "pass:$PASS"
tar -xzf three_exitfix_bundle.tgz
chmod +x three_exitfix
./three_exitfix > three_exitfix.log 2>&1
python3 - <<'PY' | tee /home/ubuntu/starfund/three_exitfix_report.txt
import csv
p='/home/ubuntu/starfund/bttcoin_three_exitfix.csv'
rows=list(csv.DictReader(open(p)))
print('THREE_EXITFIX_REPORT rows=%d' % len(rows))
print('difference: uscita su decelerazione persistente nel tempo, non solo N swap; grace period post-entry')
print('exitmode 0 fast=1000/5000ms persist1000ms grace1000ms; exitmode 1 slow=3000/15000ms persist2000ms grace3000ms')
for lat in ['30','120','160']:
 print('\nLAT',lat)
 sub=[r for r in rows if str(int(float(r['latency_ms'])))==lat and int(r['n'])>=10]
 for mode in ['slow_accel','capitulation','breakout']:
  ms=[r for r in sub if r['mode']==mode]
  print('\n',mode,'positive',sum(float(r['pnl'])>0 for r in ms),'traintestpos',sum(float(r['train_pnl'])>0 and float(r['test_pnl'])>0 for r in ms))
  for r in sorted(ms,key=lambda x:(float(x['test_pnl']),float(x['pnl'])),reverse=True)[:6]:
   print('a{a} b{b} c{c} ex{exitmode} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f} cat {cn}'.format(a=r['a'],b=r['b'],c=r['c'],exitmode=r['exitmode'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1']),cn=r['catastrophe_n']))
print('\nBEST_OVERALL_BY_TEST')
allr=[r for r in rows if int(r['n'])>=10]
for r in sorted(allr,key=lambda x:(float(x['test_pnl']),float(x['pnl'])),reverse=True)[:20]:
 print('{mode} lat{latency_ms} a{a} b{b} c{c} ex{exitmode} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(mode=r['mode'],latency_ms=r['latency_ms'],a=r['a'],b=r['b'],c=r['c'],exitmode=r['exitmode'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
print('\nPOSITIVE_BOTH')
pos=[r for r in allr if float(r['train_pnl'])>0 and float(r['test_pnl'])>0]
print('count',len(pos))
for r in sorted(pos,key=lambda x:float(x['pnl']),reverse=True)[:20]:
 print('{mode} lat{latency_ms} a{a} b{b} c{c} ex{exitmode} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(mode=r['mode'],latency_ms=r['latency_ms'],a=r['a'],b=r['b'],c=r['c'],exitmode=r['exitmode'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
print('\nCSV')
print(open(p).read())
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @/home/ubuntu/starfund/three_exitfix_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
