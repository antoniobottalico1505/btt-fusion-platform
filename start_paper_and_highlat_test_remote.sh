#!/bin/bash
set -euo pipefail
cd /tmp
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/implement_free_ws_feed_remote.sh' -o implement_free_ws_feed_remote.sh
bash implement_free_ws_feed_remote.sh
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/run_liqrange_highlat_remote.sh' -o run_liqrange_highlat_remote.sh
bash run_liqrange_highlat_remote.sh
