#!/bin/sh
set -eu
mkdir -p /data
if [ ! -f /data/servers.json ]; then
  printf '%s\n' '{"servers":[]}' > /data/servers.json
fi
exec "$@"
