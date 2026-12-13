#!/bin/bash
set -euo pipefail
PASS="${1:?missing password}"
cd /home/ubuntu/starfund
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_focus_payload.enc' -o latency_focus_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_focus_payload.enc -out latency_focus_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_focus_bundle.tgz
chmod +x latency_focus
./latency_focus > latency_focus.log 2>&1
ls -lh bttcoin_latency_focus.csv bttcoin_latency_focus_trades.csv
tail -3 latency_focus.log
