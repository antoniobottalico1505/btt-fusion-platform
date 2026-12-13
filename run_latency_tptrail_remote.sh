#!/bin/bash
set -euo pipefail
PASS="${1:?missing password}"
cd /home/ubuntu/starfund
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_tptrail_payload.enc' -o latency_tptrail_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_tptrail_payload.enc -out latency_tptrail_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_tptrail_bundle.tgz
chmod +x latency_tptrail
./latency_tptrail > latency_tptrail.log 2>&1
ls -lh bttcoin_tptrail_grid.csv bttcoin_tptrail_best_trades.csv
tail -3 latency_tptrail.log
