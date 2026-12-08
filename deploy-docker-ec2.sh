#!/usr/bin/env bash
# Build and push dexterquazi/alphafx:home from EC2 (container port 80).
set -euo pipefail

EC2_HOST="${EC2_HOST:-56.10.134.225}"
EC2_USER="${EC2_USER:-ec2-user}"
SSH_KEY="${SSH_KEY:-$HOME/Downloads/mt5.pem}"
REMOTE_DIR="${REMOTE_DIR:-/home/ec2-user/alphafx-home-docker}"
IMAGE="${IMAGE:-dexterquazi/alphafx:home}"

ROOT="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$ROOT/../.." && pwd)"
VAR_FILE="${DOCKER_VAR:-$REPO_ROOT/docker.var}"

if [[ ! -f "$SSH_KEY" ]]; then
  echo "SSH key not found: $SSH_KEY"
  exit 1
fi
if [[ ! -f "$VAR_FILE" ]]; then
  echo "Missing $VAR_FILE"
  exit 1
fi

chmod 400 "$SSH_KEY" 2>/dev/null || true

echo "→ Sync home (accum) dashboard sources to EC2"
ssh -i "$SSH_KEY" -o StrictHostKeyChecking=accept-new "${EC2_USER}@${EC2_HOST}" "mkdir -p ${REMOTE_DIR}"
rsync -avz \
  -e "ssh -i $SSH_KEY -o StrictHostKeyChecking=accept-new" \
  --exclude 'venv' \
  --exclude '__pycache__' \
  --exclude '.DS_Store' \
  --exclude 'servers.json' \
  --exclude '*.json' \
  --exclude 'vapid_private.pem' \
  "$ROOT/Dockerfile" \
  "$ROOT/.dockerignore" \
  "$ROOT/docker-entrypoint.sh" \
  "$ROOT/requirements.txt" \
  "$ROOT/app.py" \
  "${EC2_USER}@${EC2_HOST}:${REMOTE_DIR}/"
rsync -avz \
  -e "ssh -i $SSH_KEY -o StrictHostKeyChecking=accept-new" \
  "$ROOT/static/" \
  "${EC2_USER}@${EC2_HOST}:${REMOTE_DIR}/static/"

echo "→ Upload Docker Hub creds (removed after push)"
scp -i "$SSH_KEY" -o StrictHostKeyChecking=accept-new \
  "$VAR_FILE" "${EC2_USER}@${EC2_HOST}:${REMOTE_DIR}/.docker.var"
ssh -i "$SSH_KEY" -o StrictHostKeyChecking=accept-new "${EC2_USER}@${EC2_HOST}" \
  "chmod 600 ${REMOTE_DIR}/.docker.var"

ssh -i "$SSH_KEY" -o StrictHostKeyChecking=accept-new "${EC2_USER}@${EC2_HOST}" \
  "REMOTE_DIR=${REMOTE_DIR} IMAGE=${IMAGE}" bash -s << 'REMOTE'
set -euo pipefail

if ! command -v docker >/dev/null 2>&1 || ! sudo systemctl is-active docker >/dev/null 2>&1; then
  echo "Docker missing — install via deploy_web/deploy-docker-ec2.sh first"
  exit 1
fi

cd "${REMOTE_DIR}"
VAR_FILE="${REMOTE_DIR}/.docker.var"
USER_NAME="$(grep -E '^username:' "$VAR_FILE" | head -1 | sed 's/^username:[[:space:]]*//')"
PASS="$(grep -E '^pass:' "$VAR_FILE" | head -1 | sed 's/^pass:[[:space:]]*//')"

printf '%s' "$PASS" | sudo docker login -u "$USER_NAME" --password-stdin

echo "→ docker build ${IMAGE}"
sudo docker build -t "${IMAGE}" .

echo "→ docker push ${IMAGE}"
sudo docker push "${IMAGE}"

rm -f "${VAR_FILE}"

sudo docker image inspect "${IMAGE}" --format '{{.Id}} {{.Config.ExposedPorts}}'
REMOTE

echo ""
echo "Pushed ${IMAGE} (container :80). Example: docker run -d -p 6060:80 -v home-data:/data ${IMAGE}"
