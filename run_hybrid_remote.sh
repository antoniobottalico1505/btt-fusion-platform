#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/hybrid_test_payload.enc' -o hybrid_test_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in hybrid_test_payload.enc -out hybrid_test_bundle.tgz -pass "pass:$PASS"
tar -xzf hybrid_test_bundle.tgz
chmod +x hybrid_test
./hybrid_test > hybrid_test.log 2>&1
python3 - <<'PY' | tee /home/ubuntu/starfund/hybrid_report.txt
import csv
p='/home/ubuntu/starfund/bttcoin_hybrid_grid.csv'
rows=list(csv.DictReader(open(p)))
print('HYBRID_REPORT rows=%d' % len(rows))
print('hybrid: stabilizzazione post-crash + breakout confermato; a=stab_s b=flow_min c=min_rise lookback non stampato in colonna propria ma embedded nella build grid')
print('exitmode 0 fast, 1 slow; latency ingresso+uscita')
for lat in ['120','160']:
 sub=[r for r in rows if str(int(float(r['latency_ms'])))==lat and int(r['n'])>=5]
 print('\nLAT',lat,'configs',len(sub),'positive',sum(float(r['pnl'])>0 for r in sub),'positive_both',sum(float(r['train_pnl'])>0 and float(r['test_pnl'])>0 for r in sub))
 for r in sorted(sub,key=lambda x:(float(x['test_pnl']),float(x['pnl'])),reverse=True)[:15]:
  print('stab{a} flow{b} rise{c} ex{exitmode} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f} cat {cn}'.format(a=r['a'],b=r['b'],c=r['c'],exitmode=r['exitmode'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1']),cn=r['catastrophe_n']))
print('\nPOSITIVE_BOTH')
pos=[r for r in rows if int(r['n'])>=5 and float(r['train_pnl'])>0 and float(r['test_pnl'])>0]
print('count',len(pos))
for r in sorted(pos,key=lambda x:float(x['pnl']),reverse=True)[:20]:
 print('lat{latency_ms} stab{a} flow{b} rise{c} ex{exitmode} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(latency_ms=r['latency_ms'],a=r['a'],b=r['b'],c=r['c'],exitmode=r['exitmode'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
print('\nCSV')
print(open(p).read())
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @/home/ubuntu/starfund/hybrid_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
