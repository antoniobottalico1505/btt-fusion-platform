#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/liqrange_highlat_payload.enc' -o liqrange_highlat_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in liqrange_highlat_payload.enc -out liqrange_highlat_bundle.tgz -pass "pass:$PASS"
tar -xzf liqrange_highlat_bundle.tgz
chmod +x liqrange_highlat
./liqrange_highlat > liqrange_highlat.log 2>&1
python3 - <<'PY' | tee /home/ubuntu/starfund/liqrange_highlat_report.txt
import csv
p='/home/ubuntu/starfund/bttcoin_liqrange_highlat.csv'
rows=list(csv.DictReader(open(p)))
print('LIQRANGE_HIGHLAT_REPORT rows=%d' % len(rows))
print('latency applicata sia in ingresso sia in uscita; focus config deploy: stab10 maxliq1000 buyusd150 swaps4')
focus=[r for r in rows if r['a']=='10' and r['maxliq']=='1000' and r['minbuyusd']=='150' and r['minswaps']=='4']
print('\nFOCUS CONFIG ACROSS LATENCY')
for r in sorted(focus,key=lambda x:float(x['latency_ms'])):
 print('lat{latency_ms}ms | n {n} pnl {pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f} train {train:.2f} test {test:.2f} cv {cvb}/{cvv} cvmed {cvm:.2f} cvp25 {cvp:.2f} early {e:.2f} late {l:.2f}'.format(latency_ms=r['latency_ms'],n=r['n'],pnl=float(r['pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1']),train=float(r['train_pnl']),test=float(r['test_pnl']),cvb=r['cv_both'],cvv=r['cv_valid'],cvm=float(r['cv_test_med']),cvp=float(r['cv_test_p25']),e=float(r['early70_pnl']),l=float(r['late30_pnl'])))
print('\nBEST PER LATENCY by cv_both/cv_test_med')
for lat in ['120','140','160','400','800','1200','2000']:
 sub=[r for r in rows if str(int(float(r['latency_ms'])))==lat and int(r['n'])>=10]
 print('\nLAT',lat)
 for r in sorted(sub,key=lambda x:(int(x['cv_both']),float(x['cv_test_med']),float(x['pnl'])),reverse=True)[:5]:
  print('stab{a} maxliq{maxliq} buyusd{minbuyusd} swaps{minswaps} | n {n} pnl {pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f} train {train_pnl:.2f} test {test_pnl:.2f} cv {cv_both}/{cv_valid} cvmed {cv_test_med:.2f} cvp25 {cv_test_p25:.2f}'.format(a=r['a'],maxliq=r['maxliq'],minbuyusd=r['minbuyusd'],minswaps=r['minswaps'],n=r['n'],pnl=float(r['pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),cv_both=r['cv_both'],cv_valid=r['cv_valid'],cv_test_med=float(r['cv_test_med']),cv_test_p25=float(r['cv_test_p25'])))
print('\nCSV')
print(open(p).read())
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @/home/ubuntu/starfund/liqrange_highlat_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
