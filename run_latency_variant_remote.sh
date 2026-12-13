#!/bin/bash
set -euo pipefail
PASS="${1:?missing password}"
cd /home/ubuntu/starfund
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_variant_payload.enc' -o latency_variant_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_variant_payload.enc -out latency_variant_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_variant_bundle.tgz
chmod +x latency_variant_sweep
if [ -f latency_variant_sweep.pid ] && kill -0 "$(cat latency_variant_sweep.pid)" 2>/dev/null; then
  kill "$(cat latency_variant_sweep.pid)" 2>/dev/null || true
  sleep 1
fi
nohup ./latency_variant_sweep > latency_variant_sweep.log 2>&1 &
echo $! > latency_variant_sweep.pid
echo "latency variant sweep started pid $(cat latency_variant_sweep.pid)"
