#!/usr/bin/env bash
# Native (no Docker) accum dashboard — tuned for small EC2 (~1 GB RAM).
set -euo pipefail

EC2_HOST="${EC2_HOST:-35.176.229.175}"
EC2_USER="${EC2_USER:-ec2-user}"
EC2_PORT="${EC2_PORT:-6060}"
SSH_KEY="${SSH_KEY:-$HOME/Downloads/alphafx-key.pem}"
REMOTE_DIR="${REMOTE_DIR:-/home/ec2-user/alphafx-accum-dashboard}"
SERVICE_NAME="${SERVICE_NAME:-alphafx-accum-dashboard}"
ACCUM_ADMIN_KEY="${ACCUM_ADMIN_KEY:-alphafx-accum-admin}"

ROOT="$(cd "$(dirname "$0")" && pwd)"

if [[ ! -f "$SSH_KEY" ]]; then
  echo "SSH key not found: $SSH_KEY (set SSH_KEY=...)"
  exit 1
fi

chmod 400 "$SSH_KEY" 2>/dev/null || true

echo "→ Syncing accum dashboard → ${EC2_USER}@${EC2_HOST}:${REMOTE_DIR}"
rsync -avz \
  -e "ssh -i $SSH_KEY -o StrictHostKeyChecking=accept-new" \
  --exclude '.DS_Store' \
  --exclude '__pycache__' \
  --exclude 'venv' \
  --exclude 'Dockerfile' \
  --exclude 'docker-compose.yml' \
  --exclude 'deploy-*.sh' \
  --exclude 'servers.json' \
  --exclude 'auto_hedge.json' \
  --exclude 'auto_hedge_state.json' \
  --exclude 'rms.json' \
  --exclude 'rms_state.json' \
  --exclude 'pnl_sound.json' \
  --exclude 'pnl_float_history.json' \
  --exclude 'equity_history.json' \
  --exclude 'pnl_push.json' \
  --exclude 'pnl_push_state.json' \
  --exclude 'pnl_push_subscriptions.json' \
  --exclude 'vapid_keys.json' \
  --exclude 'vapid_private.pem' \
  --exclude 'pnl_push_events.json' \
  --exclude 'pnl_push_event_state.json' \
  "$ROOT/" "${EC2_USER}@${EC2_HOST}:${REMOTE_DIR}/"

echo "→ Python venv + systemd (${SERVICE_NAME}) on :${EC2_PORT}"
ssh -i "$SSH_KEY" -o StrictHostKeyChecking=accept-new "${EC2_USER}@${EC2_HOST}" \
  "EC2_PORT=${EC2_PORT} REMOTE_DIR=${REMOTE_DIR} SERVICE_NAME=${SERVICE_NAME} ACCUM_ADMIN_KEY=${ACCUM_ADMIN_KEY}" bash -s << 'REMOTE'
set -euo pipefail
cd "${REMOTE_DIR}"
if [[ ! -f servers.json ]]; then
  cp -n servers.json.example servers.json 2>/dev/null || echo '{"servers":[]}' > servers.json
fi
python3 -m venv venv
./venv/bin/pip install -q -U pip
./venv/bin/pip install -q -r requirements.txt

UNIT="/etc/systemd/system/${SERVICE_NAME}.service"
sudo tee "$UNIT" > /dev/null << EOF
[Unit]
Description=AlphaFX Accumulative Profit Dashboard (native, port ${EC2_PORT})
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=ec2-user
Group=ec2-user
WorkingDirectory=${REMOTE_DIR}
Environment=PYTHONUNBUFFERED=1
Environment=ACCUM_HOST=0.0.0.0
Environment=ACCUM_PORT=${EC2_PORT}
Environment=ACCUM_ADMIN_KEY=${ACCUM_ADMIN_KEY}
Environment=ACCUM_POLL_SEC=2.0
Environment=ACCUM_JOURNAL_REFRESH_SEC=120
Environment=ACCUM_POSITIONS_REFRESH_SEC=5
Environment=ACCUM_HTTP_TIMEOUT=10
Environment=ACCUM_PNL_FLOAT_MAX_POINTS=120000
Environment=ACCUM_PNL_FLOAT_SAVE_EVERY_SEC=60
Environment=ACCUM_PNL_FLOAT_COMPACT_AFTER_HOURS=36
Environment=ACCUM_VAPID_SUBJECT=mailto:admin@alphafx.org
ExecStart=${REMOTE_DIR}/venv/bin/python app.py
Restart=on-failure
RestartSec=5
# ~1 GB instance: cap RSS so OOM killer prefers other processes
MemoryMax=420M
MemoryHigh=360M
CPUQuota=85%

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable "${SERVICE_NAME}.service"
sudo systemctl restart "${SERVICE_NAME}.service"
sleep 2
sudo systemctl --no-pager status "${SERVICE_NAME}.service" --no-pager || true
curl -sS -o /dev/null -w "HTTP %{http_code}\n" "http://127.0.0.1:${EC2_PORT}/" || true
free -h | head -2
REMOTE

echo ""
echo "Done: http://${EC2_HOST}:${EC2_PORT}/"
echo "Admin key (Settings): ${ACCUM_ADMIN_KEY}"
echo "Open security group TCP ${EC2_PORT}. Add MT5 VPS URLs in Settings → servers.json lives on host."
echo "To copy data from old host: scp ec2-user@OLD:/var/lib/alphafx-home/servers.json ${REMOTE_DIR}/"