#!/bin/bash
set -euo pipefail
PASS="${1:?missing password}"
cd /home/ubuntu/starfund
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_exitdelay_payload.enc' -o latency_exitdelay_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_exitdelay_payload.enc -out latency_exitdelay_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_exitdelay_bundle.tgz
chmod +x latency_exitdelay
./latency_exitdelay > latency_exitdelay.log 2>&1
ls -lh bttcoin_exitdelay_grid.csv
tail -3 latency_exitdelay.log
