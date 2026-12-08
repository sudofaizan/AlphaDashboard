# Lock-screen P/L alerts (iPhone)

Safari cannot play beeps when the phone is locked. The **6060 dashboard** evaluates your **PnL sound slots** on the server (~1/s) and sends **Web Push** notifications to phones you register.

## Requirements

- **HTTPS** URL (iOS Web Push does not work on `http://IP:6060`)
- **iOS 16.4+**
- Open from **Home Screen** icon (Safari → Share → Add to Home Screen)
- Allow **Notifications** when prompted

## Quick HTTPS on EC2 (Cloudflare tunnel)

On the EC2 host (SSH):

```bash
# one-time: install cloudflared (Amazon Linux example)
curl -L https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64 -o cloudflared
chmod +x cloudflared
sudo mv cloudflared /usr/local/bin/

# run tunnel to local dashboard (keep this running — use tmux/systemd for production)
cloudflared tunnel --url http://127.0.0.1:6060
```

Copy the printed `https://….trycloudflare.com` URL. On iPhone:

1. Open that **https** link in Safari
2. **Add to Home Screen**
3. Settings tab → **Enable lock-screen alerts**
4. Configure sound slots (beep &gt; 0) and save

## Deploy code updates

From your Mac:

```bash
bash mt5_vps_api/accum_dashboard/deploy-ec2-6060.sh
```

This installs `pywebpush` on the server. VAPID keys are created automatically in `vapid_keys.json` on first push (not overwritten by deploy).

## Test

Settings → **Send test notification** (admin key required). You should see a notification on the lock screen.

## VAPID `sub` claim

Web Push requires a contact email in JWT claims, e.g. `mailto:admin@alphafx.org` (not `@local`). Override on the server with env `ACCUM_VAPID_SUBJECT`.
