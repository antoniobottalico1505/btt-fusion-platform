#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_partial_timestop_payload.enc' -o latency_partial_timestop_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_partial_timestop_payload.enc -out latency_partial_timestop_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_partial_timestop_bundle.tgz
chmod +x latency_partial_timestop
./latency_partial_timestop > latency_partial_timestop.log 2>&1
python3 - <<'PY' | tee /home/ubuntu/starfund/partial_timestop_report.txt
import csv
p='/home/ubuntu/starfund/bttcoin_partial_timestop_grid.csv'
rows=list(csv.DictReader(open(p)))
print('PARTIAL_TIMESTOP_REPORT rows=%d' % len(rows))
print('baseline note: latency applicata sia in entrata sia in uscita')
for lat in ['120','160']:
 print('\nLAT',lat)
 sub=[r for r in rows if str(int(float(r['latency_ms'])))==lat]
 # rank primarily test pnl, then total pnl, require at least 20 trades
 sub2=[r for r in sub if int(r['n'])>=20]
 for r in sorted(sub2,key=lambda x:(float(x['test_pnl']),float(x['pnl'])),reverse=True)[:12]:
  print('cfg ptp={partial_tp} frac={partial_frac} ts={timestop_s} minret={timestop_minret} | pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f} n {n} reasons tp{tpn}/sf{sf}/stop{stop}/ts{tsn}'.format(
   partial_tp=r['partial_tp'],partial_frac=r['partial_frac'],timestop_s=r['timestop_s'],timestop_minret=r['timestop_minret'],
   pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1']),n=r['n'],tpn=r['tp_trail_n'],sf=r['sellflow_n'],stop=r['stop_n'],tsn=r['time_stop_n']))
 print('\nbest total')
 for r in sorted(sub2,key=lambda x:float(x['pnl']),reverse=True)[:5]:
  print('cfg ptp={partial_tp} frac={partial_frac} ts={timestop_s} minret={timestop_minret} | pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(
   partial_tp=r['partial_tp'],partial_frac=r['partial_frac'],timestop_s=r['timestop_s'],timestop_minret=r['timestop_minret'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
print('\nCSV')
print(open(p).read())
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @/home/ubuntu/starfund/partial_timestop_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
