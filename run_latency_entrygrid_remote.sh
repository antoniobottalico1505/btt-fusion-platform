#!/bin/bash
set -euo pipefail
PASS="${1:?missing password}"
cd /home/ubuntu/starfund
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_entrygrid_payload.enc' -o latency_entrygrid_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_entrygrid_payload.enc -out latency_entrygrid_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_entrygrid_bundle.tgz
chmod +x latency_entrygrid
if [ -f latency_entrygrid.pid ] && kill -0 "$(cat latency_entrygrid.pid)" 2>/dev/null; then
  kill "$(cat latency_entrygrid.pid)" 2>/dev/null || true
  sleep 1
fi
nohup ./latency_entrygrid > latency_entrygrid.log 2>&1 &
echo $! > latency_entrygrid.pid
echo "latency entrygrid started pid $(cat latency_entrygrid.pid)"
