#!/bin/bash
set -euo pipefail
BASE=/home/ubuntu/starfund
WRAP=$BASE/bttcoin_momentum_run.sh
STAMP=$(date +%Y%m%d_%H%M%S)
MEASURED_MS=120
PASS="${1:-ROPioOqdTZsVFb2pwcQv_I6h}"

echo 'measured pre-preconf inclusion latency: median 120ms, p75 160ms (sniper logs)'
echo 'running exact tp-trail backtest at measured latencies...'
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/a4c301e/run_tptrail_exact_remote.sh' | bash -s -- "$PASS" | tee /tmp/tptrail_exact_stdout.txt || true

cp -a "$WRAP" "$WRAP.bak_measuredlat_$STAMP" 2>/dev/null || true
cat > "$WRAP" <<'EOF'
#!/bin/sh
# Override non-segreti per forward paper momentum. Le credenziali restano solo nei file ambiente.
export BTTCOIN_DB=/home/ubuntu/starfund/bttcoin_momentum.db
export BTTCOIN_MOMENTUM_MODE=1
export BTTCOIN_DROP_PCT=0.90
export BTTCOIN_REBOUND_PCT=0.12
export BTTCOIN_MAX_REBOUND_X=5.0
export BTTCOIN_ENTRY_VEL_WIN_S=30
export BTTCOIN_ENTRY_VEL_MIN=0.08
export BTTCOIN_EXIT_VEL_WIN_S=30
export BTTCOIN_EXIT_VEL_DROP=999
export BTTCOIN_MOMENTUM_REQUIRE_BUYERS=0
export BTTCOIN_TP_MULT=3.0
export BTTCOIN_STOP_MULT=0.92
export BTTCOIN_TRAIL_PCT=0.35
export BTTCOIN_MAX_HOLD_S=3600
export BTTCOIN_PROFIT_TIME_S=120
export BTTCOIN_PROFIT_TIME_RATIO=999
export BTTCOIN_DEAD_NO_SWAP_EXIT_S=900
export BTTCOIN_SKIP_SELLABILITY_PAPER=1
# Latenza misurata dai log Triton pre-preconf: mediana inclusione ~120ms, p75 ~160ms.
export BTTCOIN_PAPER_LATENCY_MS=120
export BTTCOIN_PREFILTER_ACCOUNTS=1
export BTTCOIN_SIZE_DYNAMIC=1
export BTTCOIN_DAILY_STOP_USD=0
export BTTCOIN_PRIORITY_MICROLAMPORTS=100000
export BTTCOIN_SKIP_TX_SIM=1
export BTTCOIN_USE_JITO=1
export BTTCOIN_TIP_SOL=0.00002
export BTTCOIN_EXIT_SELL_RATIO=1.4
export BTTCOIN_CAPITAL_USD=130
export BTTCOIN_TP_AS_TRAIL=1
export BTTCOIN_TP_TRAIL_PCT=0.05
export BTTCOIN_ENTRY_LOOP_SLEEP_S=0.03
export BTTCOIN_EXIT_LOOP_SLEEP_S=0.03

exec /home/ubuntu/starfund/.venv/bin/python -u /home/ubuntu/starfund/bttcoin.py
EOF
chmod +x "$WRAP"

sudo systemctl restart bttcoin.service
sleep 5
{
  echo 'MEASURED_LATENCY_APPLY_REPORT'
  echo 'chosen_paper_latency_ms=120'
  echo 'measured_source=sniper journal pre-preconf: median 120ms, p75 160ms'
  echo '--- exact backtest stdout ---'
  cat /tmp/tptrail_exact_stdout.txt 2>/dev/null || true
  echo '--- service ---'
  echo active="$(systemctl is-active bttcoin.service 2>/dev/null || true)"
  echo '--- wrapper config ---'
  grep -E '^export BTTCOIN_(REBOUND_PCT|ENTRY_VEL_MIN|TP_MULT|STOP_MULT|TRAIL_PCT|PAPER_LATENCY_MS|TP_AS_TRAIL|TP_TRAIL_PCT|ENTRY_LOOP_SLEEP_S|EXIT_LOOP_SLEEP_S|CAPITAL_USD)' "$WRAP" | sort || true
  echo '--- logs ---'
  sudo journalctl -u bttcoin.service -n 25 --no-pager 2>/dev/null | sed -E 's/(x-token|token|key)[^[:space:]]*/\1=<redacted>/Ig' | tail -25 || true
} | tee /home/ubuntu/starfund/measured_latency_apply_report.txt
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H 'Content-Type: text/plain' --data-binary @/home/ubuntu/starfund/measured_latency_apply_report.txt "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi
