FROM python:3.11-slim-bookworm

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py docker-entrypoint.sh ./
COPY static/ static/
RUN chmod +x docker-entrypoint.sh

ENV ACCUM_HOST=0.0.0.0
ENV ACCUM_PORT=80
ENV ACCUM_ADMIN_KEY=alphafx-accum-admin
ENV ACCUM_POLL_SEC=1.0
ENV ACCUM_VAPID_SUBJECT=mailto:admin@alphafx.org
ENV ACCUM_CONFIG_PATH=/data/servers.json
ENV ACCUM_AUTO_HEDGE_CONFIG_PATH=/data/auto_hedge.json
ENV ACCUM_AUTO_HEDGE_STATE_PATH=/data/auto_hedge_state.json
ENV ACCUM_RMS_CONFIG_PATH=/data/rms.json
ENV ACCUM_RMS_STATE_PATH=/data/rms_state.json
ENV ACCUM_PNL_SOUND_CONFIG_PATH=/data/pnl_sound.json
ENV ACCUM_PNL_FLOAT_HISTORY_PATH=/data/pnl_float_history.json
ENV ACCUM_EQUITY_HISTORY_PATH=/data/equity_history.json
ENV ACCUM_PNL_FLOAT_RETAIN_HOURS=0
ENV ACCUM_PNL_FLOAT_MAX_POINTS=1500000
ENV ACCUM_POSITIONS_REFRESH_SEC=3
ENV ACCUM_PNL_PUSH_CONFIG_PATH=/data/pnl_push.json
ENV ACCUM_PNL_PUSH_STATE_PATH=/data/pnl_push_state.json
ENV ACCUM_PNL_PUSH_SUBSCRIPTIONS_PATH=/data/pnl_push_subscriptions.json
ENV ACCUM_PNL_PUSH_EVENTS_CONFIG_PATH=/data/pnl_push_events.json
ENV ACCUM_PNL_PUSH_EVENT_STATE_PATH=/data/pnl_push_event_state.json
ENV ACCUM_VAPID_KEYS_PATH=/data/vapid_keys.json
ENV ACCUM_VAPID_PRIVATE_PEM_PATH=/data/vapid_private.pem
ENV PYTHONUNBUFFERED=1

VOLUME ["/data"]
EXPOSE 80

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:80/')" || exit 1

ENTRYPOINT ["/app/docker-entrypoint.sh"]
CMD ["python", "app.py"]
