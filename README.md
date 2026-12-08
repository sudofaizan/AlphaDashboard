# AlphaFX Accumulative Profit Dashboard

Read-only Grafana-style view of **many MT5 VPS APIs** — total balance, floating P/L, closed today, positions.

- **Port:** `6060` (EC2)
- **Live updates:** Socket.IO `live_snapshot` (~1s poll of all configured servers)
- **Trading journal:** month calendar (IST) — green/red daily P/L + trade count, **accumulated across all VPS**
- **History source:** each MT5 `/getHistory?days=90` (refreshed ~90s); journal uses **OUT + OUT_BY** deal profit (matches MT5 History month profit). **Today** uses live `closed_today` only if history has not rolled up yet.
- **Config:** persisted in `servers.json` on the host (add/remove in **Settings** tab)

## Deploy to EC2

```bash
# One-shot: IP + key + domain (nginx + systemd on 6060)
bash mt5_vps_api/accum_dashboard/deploy.sh instance <IP> ~/path/to/key.pem home.xauusd.bar

bash mt5_vps_api/accum_dashboard/deploy-ec2-6060.sh
```

Optional env:

- `ACCUM_ADMIN_KEY` — required header `X-Admin-Key` to add/remove servers (default `alphafx-accum-admin`)
- `ACCUM_DEFAULT_MT5_API_KEY` — default `X-API-Key` for each MT5 VPS (default `alphafx`)

## Settings UI

1. Open **Settings**
2. Enter **Admin key** (matches `ACCUM_ADMIN_KEY` on server)
3. Add `54.254.196.170:8080` (and as many more as you need)
4. **Dashboard** tab updates live — no trading controls

## Local run

```bash
cd mt5_vps_api/accum_dashboard
python3 -m venv venv && ./venv/bin/pip install -r requirements.txt
ACCUM_PORT=6060 ./venv/bin/python app.py
```
