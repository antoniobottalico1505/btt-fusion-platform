#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/hybrid_quality_payload.enc' -o hybrid_quality_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in hybrid_quality_payload.enc -out hybrid_quality_bundle.tgz -pass "pass:$PASS"
tar -xzf hybrid_quality_bundle.tgz
chmod +x hybrid_quality
./hybrid_quality > hybrid_quality.log 2>&1
python3 - <<'PY' | tee /home/ubuntu/starfund/hybrid_quality_report.txt
import csv
p='/home/ubuntu/starfund/bttcoin_hybrid_quality.csv'
rows=list(csv.DictReader(open(p)))
print('HYBRID_QUALITY_REPORT rows=%d' % len(rows))
print('hybrid fisso: stabilita+breakout lb15 flow2 slow exit; griglia liquidiita/attivita')
print('early70/late30: split temporale per capire se il risultato dipende da una sola epoca')
for lat in ['120','160']:
 sub=[r for r in rows if str(int(float(r['latency_ms'])))==lat and int(r['n'])>=5]
 print('\nLAT',lat,'configs',len(sub),'positive',sum(float(r['pnl'])>0 for r in sub),'positive_both_mintsplit',sum(float(r['train_pnl'])>0 and float(r['test_pnl'])>0 for r in sub),'positive_earlylate',sum(float(r['early70_pnl'])>0 and float(r['late30_pnl'])>0 for r in sub))
 print('top by test_pnl')
 for r in sorted(sub,key=lambda x:(float(x['test_pnl']),float(x['pnl'])),reverse=True)[:10]:
  print('stab{a} rise{c} liq{minliq} buyusd{minbuyusd} swaps{minswaps} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} early {early70_pnl:.2f} late {late30_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(a=r['a'],c=r['c'],minliq=r['minliq'],minbuyusd=r['minbuyusd'],minswaps=r['minswaps'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),early70_pnl=float(r['early70_pnl']),late30_pnl=float(r['late30_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
 print('top by pnl')
 for r in sorted(sub,key=lambda x:float(x['pnl']),reverse=True)[:8]:
  print('stab{a} rise{c} liq{minliq} buyusd{minbuyusd} swaps{minswaps} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} early {early70_pnl:.2f} late {late30_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(a=r['a'],c=r['c'],minliq=r['minliq'],minbuyusd=r['minbuyusd'],minswaps=r['minswaps'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),early70_pnl=float(r['early70_pnl']),late30_pnl=float(r['late30_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
print('\nPOSITIVE_BOTH_MINTSPLIT')
pos=[r for r in rows if int(r['n'])>=5 and float(r['train_pnl'])>0 and float(r['test_pnl'])>0]
print('count',len(pos))
for r in sorted(pos,key=lambda x:float(x['pnl']),reverse=True)[:20]:
 print('lat{latency_ms} stab{a} rise{c} liq{minliq} buyusd{minbuyusd} swaps{minswaps} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} early {early70_pnl:.2f} late {late30_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(latency_ms=r['latency_ms'],a=r['a'],c=r['c'],minliq=r['minliq'],minbuyusd=r['minbuyusd'],minswaps=r['minswaps'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),early70_pnl=float(r['early70_pnl']),late30_pnl=float(r['late30_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
print('\nCSV')
print(open(p).read())
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @/home/ubuntu/starfund/hybrid_quality_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
