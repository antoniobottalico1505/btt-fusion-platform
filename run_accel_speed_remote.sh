#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_accel_speed_payload.enc' -o latency_accel_speed_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_accel_speed_payload.enc -out latency_accel_speed_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_accel_speed_bundle.tgz
chmod +x latency_accel_speed
./latency_accel_speed > latency_accel_speed.log 2>&1
python3 - <<'PY' | tee /home/ubuntu/starfund/accel_speed_report.txt
import csv
p='/home/ubuntu/starfund/bttcoin_accel_speed_grid.csv'
rows=list(csv.DictReader(open(p)))
print('ACCEL_SPEED_REPORT rows=%d' % len(rows))
for lat in ['1','10','30','50','120','160']:
 sub=[r for r in rows if str(int(float(r['latency_ms'])))==lat and int(r['n'])>=10]
 print('\nLAT',lat,'configs',len(sub),'positive',sum(float(r['pnl'])>0 for r in sub),'traintestpos',sum(float(r['train_pnl'])>0 and float(r['test_pnl'])>0 for r in sub))
 for r in sorted(sub,key=lambda x:float(x['pnl']),reverse=True)[:5]:
  print('w{shortwin_ms} ev{entry_v_per100ms} ea{entry_acc} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f}'.format(shortwin_ms=r['shortwin_ms'],entry_v_per100ms=r['entry_v_per100ms'],entry_acc=r['entry_acc'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1'])))
print('\nCSV')
print(open(p).read())
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @/home/ubuntu/starfund/accel_speed_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
