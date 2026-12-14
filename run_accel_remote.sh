#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_accel_payload.enc' -o latency_accel_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_accel_payload.enc -out latency_accel_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_accel_bundle.tgz
chmod +x latency_accel
./latency_accel > latency_accel.log 2>&1
python3 - <<'PY' | tee /home/ubuntu/starfund/accel_report.txt
import csv
p='/home/ubuntu/starfund/bttcoin_accel_grid.csv'
rows=list(csv.DictReader(open(p)))
print('ACCEL_REPORT rows=%d' % len(rows))
print('modello: entrata su velocita/accelerazione in finestre ms, uscita su decelerazione/velocity flip, latency ingresso+uscita')
print('units: v e acc in punti prezzo per 100ms; catastrophic stop -25% solo assicurazione')
for lat in ['120','160']:
 print('\nLAT',lat)
 sub=[r for r in rows if str(int(float(r['latency_ms'])))==lat and int(r['n'])>=10]
 print('top by test_pnl')
 for r in sorted(sub,key=lambda x:(float(x['test_pnl']),float(x['pnl'])),reverse=True)[:10]:
  print('cfg w{shortwin_ms} ev{entry_v_per100ms} ea{entry_acc} xv{exit_v_per100ms} ba{bottom_age_s} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f} decel {dn} cat {cn}'.format(
   shortwin_ms=r['shortwin_ms'],entry_v_per100ms=r['entry_v_per100ms'],entry_acc=r['entry_acc'],exit_v_per100ms=r['exit_v_per100ms'],bottom_age_s=r['bottom_age_s'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1']),dn=r['decel_n'],cn=r['catastrophe_n']))
 print('top by total_pnl')
 for r in sorted(sub,key=lambda x:float(x['pnl']),reverse=True)[:8]:
  print('cfg w{shortwin_ms} ev{entry_v_per100ms} ea{entry_acc} xv{exit_v_per100ms} ba{bottom_age_s} | n {n} pnl {pnl:.2f} train {train_pnl:.2f} test {test_pnl:.2f} wr {wr:.1%} pf {pf:.2f} ex1 {ex1:.2f} decel {dn} cat {cn}'.format(
   shortwin_ms=r['shortwin_ms'],entry_v_per100ms=r['entry_v_per100ms'],entry_acc=r['entry_acc'],exit_v_per100ms=r['exit_v_per100ms'],bottom_age_s=r['bottom_age_s'],n=r['n'],pnl=float(r['pnl']),train_pnl=float(r['train_pnl']),test_pnl=float(r['test_pnl']),wr=float(r['winrate']),pf=float(r['pf']),ex1=float(r['pnl_ex_top1']),dn=r['decel_n'],cn=r['catastrophe_n']))
print('\nCSV')
print(open(p).read())
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary @/home/ubuntu/starfund/accel_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
