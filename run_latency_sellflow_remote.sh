#!/bin/bash
set -euo pipefail
PASS="${1:?missing password}"
cd /home/ubuntu/starfund
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_sellflow_payload.enc' -o latency_sellflow_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_sellflow_payload.enc -out latency_sellflow_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_sellflow_bundle.tgz
chmod +x latency_sellflow
./latency_sellflow > latency_sellflow.log 2>&1
ls -lh bttcoin_latency_sellflow.csv bttcoin_latency_sellflow_trades.csv
tail -3 latency_sellflow.log
