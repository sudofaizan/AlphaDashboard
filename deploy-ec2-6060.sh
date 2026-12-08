#!/usr/bin/env bash
# Deploy AlphaFX Accumulative Profit Dashboard to EC2 on port 6060.
set -euo pipefail

EC2_HOST="${EC2_HOST:-16.178.57.110}"
EC2_USER="${EC2_USER:-ec2-user}"
EC2_PORT="${EC2_PORT:-6060}"
SSH_KEY="${SSH_KEY:-$HOME/Downloads/alphafx.pem}"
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
  --exclude 'deploy-ec2-6060.sh' \
  --exclude 'venv' \
  --exclude 'servers.json' \
  --exclude 'auto_hedge.json' \
  --exclude 'auto_hedge_state.json' \
  --exclude 'rms.json' \
  --exclude 'rms_state.json' \
  --exclude 'pnl_sound.json' \
  --exclude 'pnl_float_history.json' \
  --exclude 'pnl_push.json' \
  --exclude 'pnl_push_state.json' \
  --exclude 'pnl_push_subscriptions.json' \
  --exclude 'vapid_keys.json' \
  --exclude 'vapid_private.pem' \
  --exclude 'pnl_push_events.json' \
  --exclude 'pnl_push_event_state.json' \
  "$ROOT/" "${EC2_USER}@${EC2_HOST}:${REMOTE_DIR}/"

echo "→ Installing Python deps + systemd (${SERVICE_NAME}) on :${EC2_PORT}"
ssh -i "$SSH_KEY" -o StrictHostKeyChecking=accept-new "${EC2_USER}@${EC2_HOST}" \
  "EC2_PORT=${EC2_PORT} REMOTE_DIR=${REMOTE_DIR} SERVICE_NAME=${SERVICE_NAME} ACCUM_ADMIN_KEY=${ACCUM_ADMIN_KEY}" bash -s << 'REMOTE'
set -euo pipefail
cd "${REMOTE_DIR}"
python3 -m venv venv
./venv/bin/pip install -q -r requirements.txt
UNIT="/etc/systemd/system/${SERVICE_NAME}.service"
sudo tee "$UNIT" > /dev/null << EOF
[Unit]
Description=AlphaFX Accumulative Profit Dashboard (port ${EC2_PORT})
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=ec2-user
Group=ec2-user
WorkingDirectory=${REMOTE_DIR}
Environment=ACCUM_PORT=${EC2_PORT}
Environment=ACCUM_ADMIN_KEY=${ACCUM_ADMIN_KEY}
Environment=ACCUM_POLL_SEC=1.0
Environment=ACCUM_VAPID_SUBJECT=mailto:admin@alphafx.org
ExecStart=${REMOTE_DIR}/venv/bin/python app.py
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable "${SERVICE_NAME}.service"
sudo systemctl restart "${SERVICE_NAME}.service"
sleep 2
sudo systemctl --no-pager status "${SERVICE_NAME}.service" || true
curl -sS -o /dev/null -w "Local HTTP %{http_code}\n" "http://127.0.0.1:${EC2_PORT}/" || true
REMOTE

echo ""
echo "Done. Open: http://${EC2_HOST}:${EC2_PORT}/"
echo "Settings admin key (default): ${ACCUM_ADMIN_KEY}  — override with ACCUM_ADMIN_KEY=... when deploying"
echo "Open AWS security group TCP ${EC2_PORT} from your IP."
echo "Each MT5 VPS must allow this EC2 IP to reach :8080 (getAccountHealth)."
