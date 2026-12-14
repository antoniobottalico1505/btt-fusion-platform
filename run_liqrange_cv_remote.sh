#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/liqrange_cv_payload.enc' -o liqrange_cv_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in liqrange_cv_payload.enc -out liqrange_cv_bundle.tgz -pass "pass:$PASS"
tar -xzf liqrange_cv_bundle.tgz
chmod +x liqrange_cv
./liqrange_cv > liqrange_cv.log 2>&1
python3 - <<'PY' | tee /home/ubuntu/starfund/liqrange_cv_report.txt
import csv
p='/home/ubuntu/starfund/bttcoin_liqrange_cv.csv'
rows=list(csv.DictReader(open(p)))
print('LIQRANGE_CV_REPORT rows=%d' % len(rows))
print('cv: 20 split random 70/30 per mint; cv_valid quanti split hanno almeno 3 trade test; cv_both quanti positivi train+test')
for lat in ['120','160']:
 sub=[r for r in rows if str(int(float(r['latency_ms'])))==lat and int(r['n'])>=10]
 print('\nLAT',lat)
 print('top by cv_both/cv_test_med')
 for r in sorted(sub,key=lambda x:(int(x['cv_both']),float(x['cv_test_med']),float(x['pnl'])),reverse=True)[:15]:
  print('stab{a} maxliq{maxliq} buyusd{minbuyusd} swaps{minswaps} | n {n} pnl {pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f} train {train_pnl:.2f} test {test_pnl:.2f} cv {cv_both}/{cv_valid} cvmed {cv_test_med:.2f} cvp25 {cv_test_p25:.2f} early {early70_pnl:.2f} late {late30_pnl:.2f}'.format(a=r['a'],maxliq=r['maxliq'],minbuyusd=r['minbuyusd'],minswaps=r['minswaps'],n=r['n'],pnl=float(r['pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),cv_both=r['cv_both'],cv_valid=r['cv_valid'],cv_test_med=float(r['cv_test_med']),cv_test_p25=float(r['cv_test_p25']),early70_pnl=float(r['early70_pnl']),late30_pnl=float(r['late30_pnl'])))
 print('top by pnl')
 for r in sorted(sub,key=lambda x:float(x['pnl']),reverse=True)[:8]:
  print('stab{a} maxliq{maxliq} buyusd{minbuyusd} swaps{minswaps} | n {n} pnl {pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f} train {train_pnl:.2f} test {test_pnl:.2f} cv {cv_both}/{cv_valid} cvmed {cv_test_med:.2f} cvp25 {cv_test_p25:.2f}'.format(a=r['a'],maxliq=r['maxliq'],minbuyusd=r['minbuyusd'],minswaps=r['minswaps'],n=r['n'],pnl=float(r['pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),cv_both=r['cv_both'],cv_valid=r['cv_valid'],cv_test_med=float(r['cv_test_med']),cv_test_p25=float(r['cv_test_p25'])))
print('\nCSV')
print(open(p).read())
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @/home/ubuntu/starfund/liqrange_cv_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
