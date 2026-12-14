#!/bin/bash
set -euo pipefail
cd /home/ubuntu/starfund
PASS="$1"
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_tptrail_exact_payload.enc' -o latency_tptrail_exact_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_tptrail_exact_payload.enc -out latency_tptrail_exact_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_tptrail_exact_bundle.tgz
chmod +x latency_tptrail_exact
./latency_tptrail_exact > latency_tptrail_exact.log 2>&1
cat bttcoin_tptrail_exact_latency.csv
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  python3 - <<'PY' > /tmp/tptrail_exact_post.txt
print(open('/home/ubuntu/starfund/bttcoin_tptrail_exact_latency.csv').read())
PY
  curl -fsS -m 10 -X POST -H 'Content-Type: text/plain' --data-binary @/tmp/tptrail_exact_post.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
fi
