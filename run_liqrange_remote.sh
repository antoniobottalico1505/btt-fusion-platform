#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/liqrange_payload.enc' -o liqrange_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in liqrange_payload.enc -out liqrange_bundle.tgz -pass "pass:$PASS"
tar -xzf liqrange_bundle.tgz
chmod +x liqrange_test
./liqrange_test > liqrange.log 2>&1
python3 - <<'PY' | tee /home/ubuntu/starfund/liqrange_report.txt
import csv
p='/home/ubuntu/starfund/bttcoin_liqrange_grid.csv'
rows=list(csv.DictReader(open(p)))
print('LIQRANGE_REPORT rows=%d' % len(rows))
print('test: hybrid stab/breakout, liquidita minima 500 con tetto massimo, buy volume e attivita')
for lat in ['120','160']:
 sub=[r for r in rows if str(int(float(r['latency_ms'])))==lat and int(r['n'])>=10]
 print('\nLAT',lat,'configs',len(sub),'positive',sum(float(r['pnl'])>0 for r in sub),'positive_both',sum(float(r['train_pnl'])>0 and float(r['test_pnl'])>0 for r in sub),'posboth_test5',sum(float(r['train_pnl'])>0 and float(r['test_pnl'])>0 and int(r['test_n'])>=5 for r in sub),'positive_earlylate',sum(float(r['early70_pnl'])>0 and float(r['late30_pnl'])>0 for r in sub))
 print('top by test with test_n>=5')
 ss=[r for r in sub if int(r['test_n'])>=5]
 for r in sorted(ss,key=lambda x:(float(x['test_pnl']),float(x['pnl'])),reverse=True)[:12]:
  print('stab{a} maxliq{maxliq} buyusd{minbuyusd} swaps{minswaps} | n {n} tr/te {train_n}/{test_n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} early {early70_pnl:.2f} late {late30_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(a=r['a'],maxliq=r['maxliq'],minbuyusd=r['minbuyusd'],minswaps=r['minswaps'],n=r['n'],train_n=r['train_n'],test_n=r['test_n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),early70_pnl=float(r['early70_pnl']),late30_pnl=float(r['late30_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
 print('top by total')
 for r in sorted(sub,key=lambda x:float(x['pnl']),reverse=True)[:10]:
  print('stab{a} maxliq{maxliq} buyusd{minbuyusd} swaps{minswaps} | n {n} tr/te {train_n}/{test_n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} early {early70_pnl:.2f} late {late30_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(a=r['a'],maxliq=r['maxliq'],minbuyusd=r['minbuyusd'],minswaps=r['minswaps'],n=r['n'],train_n=r['train_n'],test_n=r['test_n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),early70_pnl=float(r['early70_pnl']),late30_pnl=float(r['late30_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
print('\nPOSITIVE_BOTH')
pos=[r for r in rows if int(r['n'])>=10 and int(r['test_n'])>=5 and float(r['train_pnl'])>0 and float(r['test_pnl'])>0]
print('count',len(pos))
for r in sorted(pos,key=lambda x:float(x['pnl']),reverse=True)[:20]:
 print('lat{latency_ms} stab{a} maxliq{maxliq} buyusd{minbuyusd} swaps{minswaps} | n {n} tr/te {train_n}/{test_n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} early {early70_pnl:.2f} late {late30_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(latency_ms=r['latency_ms'],a=r['a'],maxliq=r['maxliq'],minbuyusd=r['minbuyusd'],minswaps=r['minswaps'],n=r['n'],train_n=r['train_n'],test_n=r['test_n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),early70_pnl=float(r['early70_pnl']),late30_pnl=float(r['late30_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
print('\nCSV')
print(open(p).read())
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @/home/ubuntu/starfund/liqrange_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
