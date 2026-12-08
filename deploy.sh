#!/usr/bin/env bash
# Deploy AlphaFX accum dashboard to an EC2 instance (native Python + nginx).
#
# Usage:
#   ./deploy.sh instance <IP> <key.pem> <domain>
#
# Example:
#   ./deploy.sh instance 35.176.229.175 ~/Downloads/alphafx-key.pem home.xauusd.bar
#
# Optional env:
#   EC2_USER=ec2-user   EC2_PORT=6060   ACCUM_ADMIN_KEY=alphafx-accum-admin
#   SKIP_NGINX=1        — app + systemd only (no nginx / port 80)
set -euo pipefail

CMD="${1:-}"
EC2_HOST="${2:-}"
SSH_KEY_RAW="${3:-}"
DOMAIN="${4:-}"

EC2_USER="${EC2_USER:-ec2-user}"
EC2_PORT="${EC2_PORT:-6060}"
REMOTE_DIR="${REMOTE_DIR:-/home/${EC2_USER}/alphafx-accum-dashboard}"
SERVICE_NAME="${SERVICE_NAME:-alphafx-accum-dashboard}"
ACCUM_ADMIN_KEY="${ACCUM_ADMIN_KEY:-alphafx-accum-admin}"
SKIP_NGINX="${SKIP_NGINX:-0}"

ROOT="$(cd "$(dirname "$0")" && pwd)"

usage() {
  sed -n '3,12p' "$0" | sed 's/^# \{0,1\}//'
  exit "${1:-0}"
}

resolve_key() {
  local k="$1"
  if [[ -z "$k" ]]; then
    echo ""
    return 1
  fi
  if [[ "$k" == ~* ]]; then
    k="${k/#\~/$HOME}"
  elif [[ "$k" != /* ]]; then
    k="$(cd "$(dirname "$k")" && pwd)/$(basename "$k")"
  fi
  printf '%s' "$k"
}

deploy_instance() {
  local host="$1"
  local key="$2"
  local domain="$3"

  if [[ ! -f "$key" ]]; then
    echo "SSH key not found: $key"
    exit 1
  fi
  chmod 400 "$key" 2>/dev/null || true

  local ssh_opts=(-i "$key" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=20)
  local ssh_rsync=(ssh "${ssh_opts[@]}")

  echo "→ Target: ${EC2_USER}@${host}"
  echo "→ Domain: ${domain:-<none — direct :${EC2_PORT}>}"
  echo "→ Remote: ${REMOTE_DIR}"

  echo "→ Syncing files…"
  rsync -avz \
    -e "${ssh_rsync[*]}" \
    --exclude '.DS_Store' \
    --exclude '__pycache__' \
    --exclude 'venv' \
    --exclude 'Dockerfile' \
    --exclude 'docker-compose.yml' \
    --exclude 'deploy*.sh' \
    --exclude 'nginx-*.conf' \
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
    "$ROOT/" "${EC2_USER}@${host}:${REMOTE_DIR}/"

  echo "→ Remote install (venv, systemd, nginx)…"
  ssh "${ssh_opts[@]}" "${EC2_USER}@${host}" \
    "EC2_PORT=${EC2_PORT} REMOTE_DIR=${REMOTE_DIR} SERVICE_NAME=${SERVICE_NAME} ACCUM_ADMIN_KEY=${ACCUM_ADMIN_KEY} DOMAIN=${domain} SKIP_NGINX=${SKIP_NGINX}" \
    bash -s << 'REMOTE'
set -euo pipefail
cd "${REMOTE_DIR}"
if [[ ! -f servers.json ]]; then
  cp -n servers.json.example servers.json 2>/dev/null || echo '{"servers":[]}' > servers.json
fi

if ! command -v python3 >/dev/null; then
  echo "python3 missing — install Python 3 on the instance first."
  exit 1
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
User=$(whoami)
Group=$(id -gn)
WorkingDirectory=${REMOTE_DIR}
Environment=PYTHONUNBUFFERED=1
Environment=ACCUM_HOST=0.0.0.0
Environment=ACCUM_PORT=${EC2_PORT}
Environment=ACCUM_ADMIN_KEY=${ACCUM_ADMIN_KEY}
Environment=ACCUM_POLL_SEC=2.0
Environment=ACCUM_JOURNAL_REFRESH_SEC=120
Environment=ACCUM_HTTP_TIMEOUT=10
Environment=ACCUM_PNL_FLOAT_MAX_POINTS=120000
Environment=ACCUM_PNL_FLOAT_SAVE_EVERY_SEC=60
Environment=ACCUM_VAPID_SUBJECT=mailto:admin@alphafx.org
ExecStart=${REMOTE_DIR}/venv/bin/python app.py
Restart=on-failure
RestartSec=5
MemoryMax=420M
MemoryHigh=360M

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable "${SERVICE_NAME}.service"
sudo systemctl restart "${SERVICE_NAME}.service"
sleep 2

app_code=$(curl -sS -o /dev/null -w "%{http_code}" "http://127.0.0.1:${EC2_PORT}/" || echo "000")
echo "App HTTP on 127.0.0.1:${EC2_PORT} → ${app_code}"

if [[ "${SKIP_NGINX}" == "1" ]] || [[ -z "${DOMAIN}" ]]; then
  echo "SKIP_NGINX set or no domain — nginx not configured."
  exit 0
fi

if ! command -v nginx >/dev/null; then
  if command -v dnf >/dev/null; then
    sudo dnf install -y nginx
  elif command -v yum >/dev/null; then
    sudo yum install -y nginx
  elif command -v apt-get >/dev/null; then
    sudo apt-get update -qq
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y nginx
  else
    echo "Cannot install nginx — install manually and re-run."
    exit 1
  fi
fi

NGINX_SITE="/etc/nginx/conf.d/alphafx-accum-${DOMAIN}.conf"
sudo tee "$NGINX_SITE" > /dev/null << NGINX
map \$http_upgrade \$connection_upgrade {
    default upgrade;
    ''      close;
}

server {
    listen 80;
    listen [::]:80;
    server_name ${DOMAIN};

    client_max_body_size 16m;

    location / {
        proxy_pass http://127.0.0.1:${EC2_PORT};
        proxy_http_version 1.1;
        proxy_set_header Upgrade \$http_upgrade;
        proxy_set_header Connection \$connection_upgrade;
        proxy_set_header Host \$host;
        proxy_set_header X-Real-IP \$remote_addr;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto \$scheme;
        proxy_read_timeout 86400s;
        proxy_send_timeout 86400s;
    }
}
NGINX

if [[ -f /etc/nginx/nginx.conf ]] && grep -q 'include /etc/nginx/sites-enabled' /etc/nginx/nginx.conf 2>/dev/null; then
  sudo mkdir -p /etc/nginx/sites-available /etc/nginx/sites-enabled
  sudo cp "$NGINX_SITE" "/etc/nginx/sites-available/alphafx-accum-${DOMAIN}"
  sudo ln -sf "/etc/nginx/sites-available/alphafx-accum-${DOMAIN}" "/etc/nginx/sites-enabled/alphafx-accum-${DOMAIN}"
fi

sudo nginx -t
sudo systemctl enable nginx
sudo systemctl restart nginx

pub_code=$(curl -sS -o /dev/null -w "%{http_code}" -H "Host: ${DOMAIN}" "http://127.0.0.1/" || echo "000")
echo "Nginx proxy Host:${DOMAIN} → ${pub_code}"
REMOTE

  echo ""
  echo "════════════════════════════════════════════════════════"
  echo " Deployed accum dashboard"
  echo "════════════════════════════════════════════════════════"
  echo " App (direct):  http://${host}:${EC2_PORT}/"
  if [[ -n "$domain" && "$SKIP_NGINX" != "1" ]]; then
    echo " Site (nginx):  http://${domain}/  (point DNS A → ${host})"
    echo " Cloudflare:    enable WebSockets; SSL Flexible OK until origin TLS"
  fi
  echo " Settings key:  ${ACCUM_ADMIN_KEY}"
  echo " Add MT5 VPS:   Settings → servers (or scp servers.json to ${REMOTE_DIR})"
  echo " AWS SG:        TCP 80 public; ${EC2_PORT} optional (localhost only is fine)"
  echo "════════════════════════════════════════════════════════"
}

case "$CMD" in
  instance)
    if [[ -z "$EC2_HOST" || -z "$SSH_KEY_RAW" ]]; then
      echo "Missing arguments." >&2
      usage 1
    fi
    SSH_KEY="$(resolve_key "$SSH_KEY_RAW")"
    deploy_instance "$EC2_HOST" "$SSH_KEY" "${DOMAIN:-}"
    ;;
  -h|--help|help|"")
    usage 0
    ;;
  *)
    echo "Unknown command: $CMD" >&2
    usage 1
    ;;
esac