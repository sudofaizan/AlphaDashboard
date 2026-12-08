#!/usr/bin/env python3
"""
AlphaFX Accumulative Profit Dashboard — aggregates many MT5 VPS APIs (read-only).

Configure MT5 server addresses once (stored in servers.json on this host).
Live totals pushed to browsers via Socket.IO (~1s refresh).
"""
from __future__ import annotations

import base64
import json
import os
import threading
import time
import uuid
from calendar import monthrange
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from flask import Flask, jsonify, request, send_from_directory
from flask_socketio import SocketIO, emit

try:
    from py_vapid import Vapid02
    from pywebpush import WebPushException, webpush

    _HAS_WEBPUSH = True
except ImportError:
    WebPushException = Exception  # type: ignore[misc, assignment]
    webpush = None  # type: ignore[assignment]
    Vapid02 = None  # type: ignore[misc, assignment]
    _HAS_WEBPUSH = False

try:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ec

    _HAS_CRYPTO = True
except ImportError:
    _HAS_CRYPTO = False

ROOT = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.environ.get("ACCUM_CONFIG_PATH", os.path.join(ROOT, "servers.json"))
AUTO_HEDGE_CONFIG_PATH = os.environ.get(
    "ACCUM_AUTO_HEDGE_CONFIG_PATH", os.path.join(ROOT, "auto_hedge.json")
)
AUTO_HEDGE_STATE_PATH = os.environ.get(
    "ACCUM_AUTO_HEDGE_STATE_PATH", os.path.join(ROOT, "auto_hedge_state.json")
)
RMS_CONFIG_PATH = os.environ.get(
    "ACCUM_RMS_CONFIG_PATH", os.path.join(ROOT, "rms.json")
)
RMS_STATE_PATH = os.environ.get(
    "ACCUM_RMS_STATE_PATH", os.path.join(ROOT, "rms_state.json")
)
PNL_SOUND_CONFIG_PATH = os.environ.get(
    "ACCUM_PNL_SOUND_CONFIG_PATH", os.path.join(ROOT, "pnl_sound.json")
)
PNL_FLOAT_HISTORY_PATH = os.environ.get(
    "ACCUM_PNL_FLOAT_HISTORY_PATH", os.path.join(ROOT, "pnl_float_history.json")
)
EQUITY_HISTORY_PATH = os.environ.get(
    "ACCUM_EQUITY_HISTORY_PATH", os.path.join(ROOT, "equity_history.json")
)
_pnl_retain_hours = os.environ.get("ACCUM_PNL_FLOAT_RETAIN_HOURS", "0")
PNL_FLOAT_RETAIN_SEC = float(_pnl_retain_hours) * 3600.0 if _pnl_retain_hours.strip() else 0.0
PNL_FLOAT_MAX_POINTS = int(os.environ.get("ACCUM_PNL_FLOAT_MAX_POINTS", "1500000"))
PNL_FLOAT_SAVE_EVERY_SEC = float(os.environ.get("ACCUM_PNL_FLOAT_SAVE_EVERY_SEC", "30"))
PNL_FLOAT_COMPACT_AFTER_HOURS = float(os.environ.get("ACCUM_PNL_FLOAT_COMPACT_AFTER_HOURS", "48"))
POSITIONS_REFRESH_SEC = float(os.environ.get("ACCUM_POSITIONS_REFRESH_SEC", "3"))
PNL_PUSH_CONFIG_PATH = os.environ.get(
    "ACCUM_PNL_PUSH_CONFIG_PATH", os.path.join(ROOT, "pnl_push.json")
)
PNL_PUSH_STATE_PATH = os.environ.get(
    "ACCUM_PNL_PUSH_STATE_PATH", os.path.join(ROOT, "pnl_push_state.json")
)
PNL_PUSH_SUBSCRIPTIONS_PATH = os.environ.get(
    "ACCUM_PNL_PUSH_SUBSCRIPTIONS_PATH", os.path.join(ROOT, "pnl_push_subscriptions.json")
)
PNL_PUSH_EVENTS_CONFIG_PATH = os.environ.get(
    "ACCUM_PNL_PUSH_EVENTS_CONFIG_PATH", os.path.join(ROOT, "pnl_push_events.json")
)
PNL_PUSH_EVENT_STATE_PATH = os.environ.get(
    "ACCUM_PNL_PUSH_EVENT_STATE_PATH", os.path.join(ROOT, "pnl_push_event_state.json")
)
VAPID_KEYS_PATH = os.environ.get("ACCUM_VAPID_KEYS_PATH", os.path.join(ROOT, "vapid_keys.json"))
VAPID_PRIVATE_PEM_PATH = os.environ.get(
    "ACCUM_VAPID_PRIVATE_PEM_PATH", os.path.join(ROOT, "vapid_private.pem")
)
VAPID_SUBJECT = os.environ.get("ACCUM_VAPID_SUBJECT", "mailto:admin@alphafx.org").strip()


def _vapid_sub_claim() -> str:
    """JWT 'sub' must pass py_vapid mailto: validation (real-looking host, not @local)."""
    raw = VAPID_SUBJECT
    if not raw:
        raw = "mailto:admin@alphafx.org"
    if not raw.lower().startswith("mailto:"):
        raw = "mailto:" + raw.lstrip()
    return raw
HOST = os.environ.get("ACCUM_HOST", "0.0.0.0")
PORT = int(os.environ.get("ACCUM_PORT", "6060"))
ADMIN_KEY = os.environ.get("ACCUM_ADMIN_KEY", "alphafx-accum-admin")
DEFAULT_MT5_API_KEY = os.environ.get("ACCUM_DEFAULT_MT5_API_KEY", "alphafx")
POLL_SEC = float(os.environ.get("ACCUM_POLL_SEC", "1.0"))
JOURNAL_REFRESH_SEC = float(os.environ.get("ACCUM_JOURNAL_REFRESH_SEC", "90"))
HISTORY_DAYS = int(os.environ.get("ACCUM_HISTORY_DAYS", "90"))
HTTP_TIMEOUT = float(os.environ.get("ACCUM_HTTP_TIMEOUT", "12"))
IST = timezone(timedelta(hours=5, minutes=30))

app = Flask(__name__, static_folder="static", static_url_path="")
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading", logger=False, engineio_logger=False)

_config_lock = threading.Lock()
_last_snapshot: dict[str, Any] = {"ok": True, "accounts": [], "totals": {}}
_journal_cache: dict[str, Any] = {"ok": True, "timezone": "IST", "days": {}}
_journal_lock = threading.Lock()
_poll_started = False
_journal_started = False
_auto_hedge_lock = threading.Lock()
_rms_lock = threading.Lock()
_pnl_history_lock = threading.Lock()
_pnl_history_last_save = 0.0
_pnl_history_memory: dict[str, Any] | None = None
_equity_history_lock = threading.Lock()
_equity_history_last_save = 0.0
_equity_history_memory: dict[str, Any] | None = None
_pnl_push_lock = threading.Lock()
_positions_cache_lock = threading.Lock()
_positions_cache: dict[str, tuple[float, list[dict[str, Any]], str | None]] = {}


@dataclass
class AutoHedgeConfig:
    enabled: bool = False
    profit_threshold_usd: float = 500.0
    loss_enabled: bool = False
    loss_threshold_usd: float = 500.0
    resume_after_minutes: int = 15
    resume_close_hedge: bool = False
    hedge_when_v13_off: bool = True
    retry_failed_sec: float = 90.0


@dataclass
class AutoRmsConfig:
    enabled: bool = False
    loss_threshold_usd: float = 50.0
    resume_after_minutes: int = 15
    drain_when_v13_off: bool = False
    retry_failed_sec: float = 90.0


def _default_pnl_sound_slots() -> list[dict[str, Any]]:
    """No default beeps — configure sound slots in Settings if needed."""
    return []


def _default_pnl_push_event_levels() -> list[dict[str, Any]]:
    return [
        {
            "id": "L1",
            "threshold_usd": -100.0,
            "title": "AlphaFX L1",
            "body": "L1 ALERT: -100$ is FLOATING",
        },
        {
            "id": "L2",
            "threshold_usd": -250.0,
            "title": "AlphaFX L2",
            "body": "L2 ALERT: -250$ is FLOATING",
        },
        {
            "id": "L3",
            "threshold_usd": -500.0,
            "title": "AlphaFX L3",
            "body": "L3 ALERT: -500 is FLOATING",
        },
        {
            "id": "L4",
            "threshold_usd": -1000.0,
            "title": "AlphaFX L4",
            "body": "L4 ALERT: -1000 IS FLOATING",
        },
        {
            "id": "L5",
            "threshold_usd": -5000.0,
            "title": "AlphaFX L5",
            "body": "L5 ALERT: -5000 is FLOATING",
        },
    ]


@dataclass
class PnlSoundConfig:
    volume: float = 0.12
    slots: list[dict[str, Any]] = field(default_factory=_default_pnl_sound_slots)


@dataclass
class PnlPushConfig:
    enabled: bool = False
    ntfy_topic: str = ""
    ntfy_base_url: str = "https://ntfy.sh"


@dataclass
class PnlPushEventsConfig:
    enabled: bool = True
    stable_max_float_usd: float = -3.0
    stable_hold_sec: float = 3.0
    stable_title: str = "AlphaFX"
    stable_body: str = "EQUITY IS STABLE NOW!!"
    rip_enabled: bool = True
    rip_balance_max_usd: float = 0.0
    levels: list[dict[str, Any]] = field(default_factory=_default_pnl_push_event_levels)


@dataclass
class ServerEntry:
    id: str
    host: str
    label: str = ""
    api_key: str = DEFAULT_MT5_API_KEY
    added_at: str = ""


def _normalize_host(raw: str) -> str:
    s = (raw or "").strip().rstrip("/")
    if not s:
        raise ValueError("host required")
    if s.startswith("http://") or s.startswith("https://"):
        return s
    return "http://" + s


def _host_display(base: str) -> str:
    return base.replace("https://", "").replace("http://", "").rstrip("/")


def _load_config() -> list[ServerEntry]:
    with _config_lock:
        if not os.path.isfile(CONFIG_PATH):
            return []
        with open(CONFIG_PATH, encoding="utf-8") as f:
            data = json.load(f)
        out: list[ServerEntry] = []
        for row in data.get("servers") or []:
            if not row.get("host"):
                continue
            out.append(
                ServerEntry(
                    id=str(row.get("id") or uuid.uuid4()),
                    host=_normalize_host(str(row["host"])),
                    label=str(row.get("label") or ""),
                    api_key=str(row.get("api_key") or DEFAULT_MT5_API_KEY),
                    added_at=str(row.get("added_at") or ""),
                )
            )
        return out


def _save_config(entries: list[ServerEntry]) -> None:
    with _config_lock:
        payload = {"servers": [asdict(e) for e in entries]}
        tmp = CONFIG_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        os.replace(tmp, CONFIG_PATH)


def _default_auto_hedge_config() -> AutoHedgeConfig:
    enabled = os.environ.get("ACCUM_AUTO_HEDGE_ENABLED", "").strip().lower() in ("1", "true", "yes")
    try:
        thr = float(os.environ.get("ACCUM_AUTO_HEDGE_THRESHOLD_USD", "500"))
    except ValueError:
        thr = 500.0
    try:
        mins = int(os.environ.get("ACCUM_AUTO_HEDGE_RESUME_MINUTES", "15"))
    except ValueError:
        mins = 15
    return AutoHedgeConfig(
        enabled=enabled,
        profit_threshold_usd=max(1.0, thr),
        resume_after_minutes=max(1, mins),
        hedge_when_v13_off=True,
    )


def _load_auto_hedge_config() -> AutoHedgeConfig:
    base = _default_auto_hedge_config()
    if not os.path.isfile(AUTO_HEDGE_CONFIG_PATH):
        return base
    try:
        with open(AUTO_HEDGE_CONFIG_PATH, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return base
        return AutoHedgeConfig(
            enabled=bool(data.get("enabled", base.enabled)),
            profit_threshold_usd=max(1.0, float(data.get("profit_threshold_usd", base.profit_threshold_usd))),
            loss_enabled=bool(data.get("loss_enabled", base.loss_enabled)),
            loss_threshold_usd=max(1.0, float(data.get("loss_threshold_usd", base.loss_threshold_usd))),
            resume_after_minutes=max(1, int(data.get("resume_after_minutes", base.resume_after_minutes))),
            resume_close_hedge=bool(data.get("resume_close_hedge", base.resume_close_hedge)),
            hedge_when_v13_off=bool(data.get("hedge_when_v13_off", base.hedge_when_v13_off)),
            retry_failed_sec=max(30.0, float(data.get("retry_failed_sec", base.retry_failed_sec))),
        )
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return base


def _save_auto_hedge_config(cfg: AutoHedgeConfig) -> None:
    payload = asdict(cfg)
    tmp = AUTO_HEDGE_CONFIG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp, AUTO_HEDGE_CONFIG_PATH)


def _optional_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    return float(val)


def _normalize_pnl_sound_slot(raw: dict[str, Any], idx: int) -> dict[str, Any]:
    sid = str(raw.get("id") or f"slot-{idx}-{uuid.uuid4().hex[:8]}")
    label = str(raw.get("label") or sid).strip() or sid
    fmin = _optional_float(raw.get("float_min"))
    fmax = _optional_float(raw.get("float_max"))
    beep = float(raw.get("beep_sec", 0))
    beep = max(0.0, min(8.0, beep))
    every = max(1.0, float(raw.get("every_sec", 5)))
    hz = max(200.0, min(3000.0, float(raw.get("hz", 880))))
    return {
        "id": sid,
        "label": label,
        "float_min": fmin,
        "float_max": fmax,
        "beep_sec": beep,
        "every_sec": every,
        "hz": hz,
    }


def _default_pnl_sound_config() -> PnlSoundConfig:
    return PnlSoundConfig()


def _load_pnl_sound_config() -> PnlSoundConfig:
    base = _default_pnl_sound_config()
    if not os.path.isfile(PNL_SOUND_CONFIG_PATH):
        return base
    try:
        with open(PNL_SOUND_CONFIG_PATH, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return base
        volume = max(0.01, min(1.0, float(data.get("volume", base.volume))))
        raw_slots = data.get("slots")
        if isinstance(raw_slots, list):
            slots = [_normalize_pnl_sound_slot(s, i) for i, s in enumerate(raw_slots) if isinstance(s, dict)]
            return PnlSoundConfig(volume=volume, slots=slots)
        return PnlSoundConfig(volume=volume, slots=_default_pnl_sound_slots())
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return base


def _save_pnl_sound_config(cfg: PnlSoundConfig) -> None:
    payload = {"volume": cfg.volume, "slots": cfg.slots}
    tmp = PNL_SOUND_CONFIG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp, PNL_SOUND_CONFIG_PATH)


def _parse_pnl_sound_payload(data: dict[str, Any], cur: PnlSoundConfig) -> PnlSoundConfig:
    volume = max(0.01, min(1.0, float(data.get("volume", cur.volume))))
    raw_slots = data.get("slots")
    if not isinstance(raw_slots, list):
        raise ValueError("slots array required")
    slots = [_normalize_pnl_sound_slot(s, i) for i, s in enumerate(raw_slots) if isinstance(s, dict)]
    return PnlSoundConfig(volume=volume, slots=slots)


def _pnl_sound_config_dict(cfg: PnlSoundConfig) -> dict[str, Any]:
    return {"volume": cfg.volume, "slots": cfg.slots}


def _sanitize_ntfy_topic(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return ""
    out = []
    for ch in s:
        if ch.isalnum() or ch in "-_":
            out.append(ch)
    return "".join(out)[:64]


def _load_pnl_push_config() -> PnlPushConfig:
    if not os.path.isfile(PNL_PUSH_CONFIG_PATH):
        return PnlPushConfig()
    try:
        with open(PNL_PUSH_CONFIG_PATH, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return PnlPushConfig()
        base = str(data.get("ntfy_base_url") or "https://ntfy.sh").strip().rstrip("/")
        if not base.startswith("https://"):
            base = "https://ntfy.sh"
        return PnlPushConfig(
            enabled=bool(data.get("enabled")),
            ntfy_topic=_sanitize_ntfy_topic(str(data.get("ntfy_topic") or "")),
            ntfy_base_url=base,
        )
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return PnlPushConfig()


def _save_pnl_push_config(cfg: PnlPushConfig) -> None:
    payload = asdict(cfg)
    tmp = PNL_PUSH_CONFIG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp, PNL_PUSH_CONFIG_PATH)


def _normalize_push_event_level(raw: dict[str, Any], idx: int) -> dict[str, Any]:
    lid = str(raw.get("id") or f"L{idx + 1}").strip() or f"L{idx + 1}"
    return {
        "id": lid,
        "threshold_usd": float(raw.get("threshold_usd", 0)),
        "title": str(raw.get("title") or f"AlphaFX {lid}").strip() or f"AlphaFX {lid}",
        "body": str(raw.get("body") or "").strip() or f"{lid} ALERT",
    }


def _load_pnl_push_events_config() -> PnlPushEventsConfig:
    base = PnlPushEventsConfig()
    if not os.path.isfile(PNL_PUSH_EVENTS_CONFIG_PATH):
        return base
    try:
        with open(PNL_PUSH_EVENTS_CONFIG_PATH, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return base
        raw_levels = data.get("levels")
        levels = base.levels
        if isinstance(raw_levels, list) and raw_levels:
            levels = [_normalize_push_event_level(s, i) for i, s in enumerate(raw_levels) if isinstance(s, dict)]
        return PnlPushEventsConfig(
            enabled=bool(data.get("enabled", base.enabled)),
            stable_max_float_usd=float(data.get("stable_max_float_usd", base.stable_max_float_usd)),
            stable_hold_sec=max(0.5, float(data.get("stable_hold_sec", base.stable_hold_sec))),
            stable_title=str(data.get("stable_title", base.stable_title)),
            stable_body=str(data.get("stable_body", base.stable_body)),
            rip_enabled=bool(data.get("rip_enabled", base.rip_enabled)),
            rip_balance_max_usd=float(data.get("rip_balance_max_usd", base.rip_balance_max_usd)),
            levels=levels or _default_pnl_push_event_levels(),
        )
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return base


def _save_pnl_push_events_config(cfg: PnlPushEventsConfig) -> None:
    payload = asdict(cfg)
    tmp = PNL_PUSH_EVENTS_CONFIG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp, PNL_PUSH_EVENTS_CONFIG_PATH)


def _pnl_push_events_config_dict(cfg: PnlPushEventsConfig) -> dict[str, Any]:
    return asdict(cfg)


def _load_pnl_push_event_state() -> dict[str, Any]:
    with _pnl_push_lock:
        if not os.path.isfile(PNL_PUSH_EVENT_STATE_PATH):
            return {
                "fired_levels": [],
                "stable_above_since": None,
                "stable_sent": False,
                "rip_fired": {},
            }
        try:
            with open(PNL_PUSH_EVENT_STATE_PATH, encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                return {"fired_levels": [], "stable_above_since": None, "stable_sent": False, "rip_fired": {}}
            fired = data.get("fired_levels")
            if not isinstance(fired, list):
                fired = []
            rip = data.get("rip_fired")
            if not isinstance(rip, dict):
                rip = {}
            return {
                "fired_levels": [str(x) for x in fired],
                "stable_above_since": data.get("stable_above_since"),
                "stable_sent": bool(data.get("stable_sent")),
                "rip_fired": {str(k): bool(v) for k, v in rip.items()},
                "last_float": data.get("last_float"),
            }
        except (OSError, json.JSONDecodeError):
            return {"fired_levels": [], "stable_above_since": None, "stable_sent": False, "rip_fired": {}}


def _save_pnl_push_event_state(state: dict[str, Any]) -> None:
    with _pnl_push_lock:
        tmp = PNL_PUSH_EVENT_STATE_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)
        os.replace(tmp, PNL_PUSH_EVENT_STATE_PATH)


def _load_pnl_push_state() -> dict[str, Any]:
    with _pnl_push_lock:
        if not os.path.isfile(PNL_PUSH_STATE_PATH):
            return {}
        try:
            with open(PNL_PUSH_STATE_PATH, encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else {}
        except (OSError, json.JSONDecodeError):
            return {}


def _save_pnl_push_state(state: dict[str, Any]) -> None:
    with _pnl_push_lock:
        tmp = PNL_PUSH_STATE_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)
        os.replace(tmp, PNL_PUSH_STATE_PATH)


def _pnl_slot_bounds(slot: dict[str, Any]) -> tuple[float | None, float | None]:
    lo = slot.get("float_min")
    hi = slot.get("float_max")
    if lo == "" or lo is None:
        lo_v = None
    else:
        lo_v = float(lo)
    if hi == "" or hi is None:
        hi_v = None
    else:
        hi_v = float(hi)
    if lo_v is not None and hi_v is not None and lo_v > hi_v:
        lo_v, hi_v = hi_v, lo_v
    return lo_v, hi_v


def _pnl_float_in_slot(x: float, slot: dict[str, Any]) -> bool:
    lo, hi = _pnl_slot_bounds(slot)
    if lo is not None and x < lo:
        return False
    if hi is not None and x >= hi:
        return False
    return True


def _pnl_tier_for_float(x: float, slots: list[dict[str, Any]]) -> dict[str, Any] | None:
    for i, slot in enumerate(slots):
        if not isinstance(slot, dict):
            continue
        if _pnl_float_in_slot(x, slot):
            return slot
    return None


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _ensure_vapid_keys() -> tuple[str, str]:
    """Return (public_key_b64url, private_key_pem) for Web Push."""
    env_pub = os.environ.get("ACCUM_VAPID_PUBLIC_KEY", "").strip()
    env_priv = os.environ.get("ACCUM_VAPID_PRIVATE_KEY", "").strip()
    if env_pub and env_priv:
        priv = _normalize_vapid_pem(env_priv)
        _write_vapid_private_pem_file(priv)
        return env_pub, priv
    if os.path.isfile(VAPID_KEYS_PATH):
        try:
            with open(VAPID_KEYS_PATH, encoding="utf-8") as f:
                data = json.load(f)
            pub = str(data.get("public_key") or "").strip()
            priv = _normalize_vapid_pem(str(data.get("private_key_pem") or ""))
            if pub and priv:
                _write_vapid_private_pem_file(priv)
                return pub, priv
        except (OSError, json.JSONDecodeError, TypeError):
            pass
    if not _HAS_CRYPTO:
        return "", ""
    private_key = ec.generate_private_key(ec.SECP256R1())
    public_key = private_key.public_key()
    pub_bytes = public_key.public_bytes(
        encoding=serialization.Encoding.X962,
        format=serialization.PublicFormat.UncompressedPoint,
    )
    priv_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")
    pub_b64 = _b64url(pub_bytes)
    payload = {"public_key": pub_b64, "private_key_pem": priv_pem}
    tmp = VAPID_KEYS_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp, VAPID_KEYS_PATH)
    _write_vapid_private_pem_file(priv_pem)
    return pub_b64, priv_pem


def _write_vapid_private_pem_file(priv_pem: str) -> None:
    pem = priv_pem.replace("\\n", "\n").strip()
    if not pem:
        return
    tmp = VAPID_PRIVATE_PEM_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(pem if pem.endswith("\n") else pem + "\n")
    os.replace(tmp, VAPID_PRIVATE_PEM_PATH)


def _normalize_vapid_pem(raw: str) -> str:
    return raw.replace("\\n", "\n").strip()


def _load_vapid_signer() -> Any | None:
    """pywebpush must get a Vapid object or PEM *file path* — not inline PEM (from_string expects raw b64)."""
    if not _HAS_WEBPUSH or not Vapid02:
        return None
    _, priv_pem = _ensure_vapid_keys()
    pem = _normalize_vapid_pem(priv_pem)
    if not pem:
        return None
    _write_vapid_private_pem_file(pem)
    if os.path.isfile(VAPID_PRIVATE_PEM_PATH):
        try:
            return Vapid02.from_file(private_key_file=VAPID_PRIVATE_PEM_PATH)
        except (OSError, ValueError, TypeError):
            pass
    try:
        return Vapid02.from_pem(pem.encode("utf-8"))
    except (ValueError, TypeError):
        return None


def _load_pnl_push_subscriptions() -> list[dict[str, Any]]:
    with _pnl_push_lock:
        if not os.path.isfile(PNL_PUSH_SUBSCRIPTIONS_PATH):
            return []
        try:
            with open(PNL_PUSH_SUBSCRIPTIONS_PATH, encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, list):
                return []
            out: list[dict[str, Any]] = []
            for row in data:
                if not isinstance(row, dict):
                    continue
                endpoint = str(row.get("endpoint") or "").strip()
                keys = row.get("keys")
                if not endpoint or not isinstance(keys, dict):
                    continue
                p256 = str(keys.get("p256dh") or "").strip()
                auth = str(keys.get("auth") or "").strip()
                if not p256 or not auth:
                    continue
                out.append(
                    {
                        "endpoint": endpoint,
                        "keys": {"p256dh": p256, "auth": auth},
                        "user_agent": str(row.get("user_agent") or "")[:200],
                        "created_at": str(row.get("created_at") or ""),
                    }
                )
            return out
        except (OSError, json.JSONDecodeError):
            return []


def _save_pnl_push_subscriptions(subs: list[dict[str, Any]]) -> None:
    with _pnl_push_lock:
        tmp = PNL_PUSH_SUBSCRIPTIONS_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(subs, f, indent=2)
        os.replace(tmp, PNL_PUSH_SUBSCRIPTIONS_PATH)


def _upsert_push_subscription(sub: dict[str, Any]) -> None:
    endpoint = str(sub.get("endpoint") or "").strip()
    if not endpoint:
        return
    keys = sub.get("keys")
    if not isinstance(keys, dict):
        return
    p256 = str(keys.get("p256dh") or "").strip()
    auth = str(keys.get("auth") or "").strip()
    if not p256 or not auth:
        return
    now = datetime.now(timezone.utc).isoformat()
    row = {
        "endpoint": endpoint,
        "keys": {"p256dh": p256, "auth": auth},
        "user_agent": str(sub.get("user_agent") or request.headers.get("User-Agent", ""))[:200],
        "created_at": now,
    }
    subs = _load_pnl_push_subscriptions()
    subs = [s for s in subs if str(s.get("endpoint") or "") != endpoint]
    subs.append(row)
    _save_pnl_push_subscriptions(subs)
    cfg = _load_pnl_push_config()
    if not cfg.enabled:
        cfg.enabled = True
        _save_pnl_push_config(cfg)


def _remove_push_subscription(endpoint: str) -> None:
    endpoint = (endpoint or "").strip()
    if not endpoint:
        return
    subs = [s for s in _load_pnl_push_subscriptions() if str(s.get("endpoint") or "") != endpoint]
    _save_pnl_push_subscriptions(subs)


def _send_web_push_to_all(
    title: str,
    message: str,
    *,
    slot_id: str = "",
    alert_id: str = "",
) -> tuple[int, int, str]:
    """Returns (ok_count, fail_count, last_error)."""
    if not _HAS_WEBPUSH or not webpush:
        return 0, 0, "pywebpush not installed"
    vapid = _load_vapid_signer()
    if not vapid:
        return 0, 0, "VAPID keys unavailable"
    subs = _load_pnl_push_subscriptions()
    if not subs:
        return 0, 0, "no push subscriptions"
    aid = alert_id or str(int(time.time() * 1000))
    payload = json.dumps(
        {
            "title": title,
            "body": message,
            "slot_id": slot_id or "alert",
            "alert_id": aid,
        }
    )
    push_headers = {"Urgency": "high", "Topic": "alphafx-pnl"}
    ok_n = 0
    fail_n = 0
    last_err = ""
    stale: list[str] = []
    for sub in subs:
        info = {"endpoint": sub["endpoint"], "keys": sub["keys"]}
        try:
            webpush(
                subscription_info=info,
                data=payload,
                vapid_private_key=vapid,
                vapid_claims={"sub": _vapid_sub_claim()},
                headers=push_headers,
            )
            ok_n += 1
        except WebPushException as exc:
            fail_n += 1
            last_err = str(exc)[:200]
            resp = getattr(exc, "response", None)
            code = getattr(resp, "status_code", None) if resp is not None else None
            if code in (404, 410):
                stale.append(sub["endpoint"])
        except Exception as exc:
            fail_n += 1
            last_err = str(exc)[:200]
    if stale:
        subs = [s for s in subs if s["endpoint"] not in stale]
        _save_pnl_push_subscriptions(subs)
    return ok_n, fail_n, last_err


def _collect_push_event_notifications(
    snap: dict[str, Any], ev_cfg: PnlPushEventsConfig, ev_state: dict[str, Any]
) -> list[tuple[str, str, str]]:
    """Returns list of (event_id, title, body) to send this poll tick."""
    if not snap.get("ok") or not ev_cfg.enabled:
        return []
    out: list[tuple[str, str, str]] = []
    now = time.time()
    fl = float((snap.get("totals") or {}).get("total_floating") or 0)
    ev_state["last_float"] = round(fl, 2)
    fired = set(ev_state.get("fired_levels") or [])
    stable_max = float(ev_cfg.stable_max_float_usd)
    hold = float(ev_cfg.stable_hold_sec)

    if ev_cfg.rip_enabled:
        rip_fired: dict[str, bool] = dict(ev_state.get("rip_fired") or {})
        for acc in snap.get("accounts") or []:
            if not acc.get("online"):
                continue
            aid = str(acc.get("id") or acc.get("host") or "")
            if not aid:
                continue
            bal = float(acc.get("balance") or 0)
            name = str(acc.get("label") or acc.get("login") or aid).strip()
            if bal <= float(ev_cfg.rip_balance_max_usd):
                if not rip_fired.get(aid):
                    out.append((f"rip-{aid}", "AlphaFX RIP", f"ACCOUNT {name} is RIP!"))
                    rip_fired[aid] = True
            elif rip_fired.get(aid):
                del rip_fired[aid]
        ev_state["rip_fired"] = rip_fired

    if fl > stable_max:
        since = ev_state.get("stable_above_since")
        if since is None:
            ev_state["stable_above_since"] = now
        elif not ev_state.get("stable_sent") and (now - float(since)) >= hold:
            out.append(("stable", str(ev_cfg.stable_title), str(ev_cfg.stable_body)))
            ev_state["stable_sent"] = True
            ev_state["fired_levels"] = []
            fired = set()
    else:
        ev_state["stable_above_since"] = None
        ev_state["stable_sent"] = False

    levels = sorted(ev_cfg.levels or [], key=lambda x: float(x.get("threshold_usd") or 0), reverse=True)
    for lev in levels:
        lid = str(lev.get("id") or "")
        thr = float(lev.get("threshold_usd") or 0)
        if lid in fired:
            continue
        if fl <= thr:
            title = str(lev.get("title") or f"AlphaFX {lid}")
            body = str(lev.get("body") or f"{lid} ALERT")
            out.append((lid, title, body))
            fired.add(lid)
            ev_state["fired_levels"] = sorted(fired)
            break

    if not out:
        ev_state["fired_levels"] = sorted(fired)
    return out


def _send_ntfy(topic: str, title: str, message: str, *, base_url: str = "https://ntfy.sh") -> tuple[bool, str]:
    topic = _sanitize_ntfy_topic(topic)
    if not topic:
        return False, "topic required"
    base = (base_url or "https://ntfy.sh").strip().rstrip("/")
    if not base.startswith("https://"):
        return False, "invalid ntfy base url"
    url = f"{base}/{topic}"
    body = message.encode("utf-8")
    req = Request(
        url,
        data=body,
        method="POST",
        headers={
            "User-Agent": "AlphaFX-AccumDashboard/1.0",
            "Title": title[:250],
            "Priority": "high",
            "Tags": "money_with_wings",
        },
    )
    try:
        with urlopen(req, timeout=10) as resp:
            if 200 <= resp.status < 300:
                return True, ""
            return False, f"HTTP {resp.status}"
    except Exception as exc:
        return False, str(exc)


def _dispatch_one_mobile_push(
    push_cfg: PnlPushConfig,
    *,
    use_web: bool,
    use_ntfy: bool,
    event_id: str,
    title: str,
    msg: str,
) -> tuple[bool, str]:
    now = time.time()
    ok = False
    err = ""
    if use_web:
        ok_n, fail_n, werr = _send_web_push_to_all(
            title, msg, slot_id=event_id, alert_id=str(int(now * 1000))
        )
        ok = ok_n > 0
        if not ok and werr:
            err = werr
        elif fail_n and werr:
            err = werr
        if ok_n:
            print(f"[Accum] web push → {ok_n} device(s): {msg}")
    if use_ntfy and (not use_web or not ok) and push_cfg.ntfy_topic:
        n_ok, n_err = _send_ntfy(push_cfg.ntfy_topic, title, msg, base_url=push_cfg.ntfy_base_url)
        ok = ok or n_ok
        if n_err and not err:
            err = n_err
        if n_ok:
            print(f"[Accum] ntfy push → {push_cfg.ntfy_topic}: {msg}")
    return ok, err


def _process_pnl_mobile_alerts(snap: dict[str, Any]) -> None:
    """Lock-screen alerts — push event rules (L1–L5, stable, RIP), not sound slots."""
    push_cfg = _load_pnl_push_config()
    ev_cfg = _load_pnl_push_events_config()
    subs = _load_pnl_push_subscriptions()
    use_web = push_cfg.enabled and bool(subs)
    use_ntfy = push_cfg.enabled and bool(push_cfg.ntfy_topic)
    if not ev_cfg.enabled or (not use_web and not use_ntfy):
        return
    ev_state = _load_pnl_push_event_state()
    pending = _collect_push_event_notifications(snap, ev_cfg, ev_state)
    _save_pnl_push_event_state(ev_state)
    if not pending:
        return
    meta = _load_pnl_push_state()
    last_at = float(meta.get("last_notify_at") or 0)
    any_ok = False
    last_err = ""
    for event_id, title, msg in pending:
        ok, err = _dispatch_one_mobile_push(
            push_cfg, use_web=use_web, use_ntfy=use_ntfy, event_id=event_id, title=title, msg=msg
        )
        any_ok = any_ok or ok
        if err:
            last_err = err
    meta["last_slot_id"] = pending[-1][0]
    meta["last_float"] = ev_state.get("last_float")
    meta["last_notify_at"] = time.time() if any_ok else last_at
    meta["last_error"] = last_err[:200] if last_err else ""
    meta["last_ok"] = any_ok
    meta["web_push_devices"] = len(_load_pnl_push_subscriptions())
    meta["fired_levels"] = ev_state.get("fired_levels")
    meta["stable_sent"] = ev_state.get("stable_sent")
    _save_pnl_push_state(meta)
    if last_err and not any_ok:
        print(f"[Accum] mobile push failed: {last_err}")


def _pnl_push_status_dict() -> dict[str, Any]:
    cfg = _load_pnl_push_config()
    st = _load_pnl_push_state()
    subs_n = len(_load_pnl_push_subscriptions())
    pub, _ = _ensure_vapid_keys()
    return {
        "enabled": cfg.enabled,
        "web_push_ready": bool(pub) and _HAS_WEBPUSH,
        "web_push_devices": subs_n,
        "ntfy_topic_set": bool(cfg.ntfy_topic),
        "ntfy_topic_hint": (cfg.ntfy_topic[:4] + "…") if len(cfg.ntfy_topic) > 4 else cfg.ntfy_topic,
        "last_notify_at": st.get("last_notify_at"),
        "last_slot_id": st.get("last_slot_id"),
        "last_float": st.get("last_float"),
        "last_error": (st.get("last_error") or "")[:120],
        "fired_levels": st.get("fired_levels") or [],
        "push_events": _pnl_push_events_config_dict(_load_pnl_push_events_config()),
    }


def _load_auto_hedge_state() -> dict[str, Any]:
    with _auto_hedge_lock:
        if not os.path.isfile(AUTO_HEDGE_STATE_PATH):
            return {"servers": {}}
        try:
            with open(AUTO_HEDGE_STATE_PATH, encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                return {"servers": {}}
            servers = data.get("servers")
            if not isinstance(servers, dict):
                return {"servers": {}}
            return {"servers": dict(servers)}
        except (OSError, json.JSONDecodeError):
            return {"servers": {}}


def _save_auto_hedge_state(state: dict[str, Any]) -> None:
    with _auto_hedge_lock:
        tmp = AUTO_HEDGE_STATE_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)
        os.replace(tmp, AUTO_HEDGE_STATE_PATH)


def _server_auto_state(state: dict[str, Any], server_id: str) -> dict[str, Any]:
    servers = state.setdefault("servers", {})
    row = servers.get(server_id)
    if not isinstance(row, dict):
        row = {}
        servers[server_id] = row
    return row


def _attach_auto_hedge_fields(accounts: list[dict[str, Any]], cfg: AutoHedgeConfig) -> None:
    state = _load_auto_hedge_state()
    now = time.time()
    for acc in accounts:
        sid = str(acc.get("id") or "")
        st = (state.get("servers") or {}).get(sid) or {}
        acc["auto_hedge_enabled"] = cfg.enabled or cfg.loss_enabled
        acc["auto_hedge_profit_enabled"] = cfg.enabled
        acc["auto_hedge_threshold"] = cfg.profit_threshold_usd
        acc["auto_hedge_loss_enabled"] = cfg.loss_enabled
        acc["auto_hedge_loss_threshold"] = cfg.loss_threshold_usd
        acc["auto_hedge_auto_locked"] = bool(st.get("auto_locked"))
        resume_at = float(st.get("resume_at") or 0)
        if st.get("auto_locked") and resume_at > now:
            acc["auto_hedge_resume_in_sec"] = int(resume_at - now)
        else:
            acc["auto_hedge_resume_in_sec"] = 0
        if st.get("last_error"):
            acc["auto_hedge_last_error"] = str(st.get("last_error"))[:120]


def _auto_hedge_should_lock(cfg: AutoHedgeConfig, floating: float) -> bool:
    if cfg.enabled and floating >= cfg.profit_threshold_usd:
        return True
    if cfg.loss_enabled and floating <= -abs(cfg.loss_threshold_usd):
        return True
    return False


def _process_auto_hedge(snap: dict[str, Any]) -> None:
    """Lock V1.3 grid on profit or loss float thresholds; resume after N minutes."""
    cfg = _load_auto_hedge_config()
    if not cfg.enabled and not cfg.loss_enabled:
        return
    accounts = snap.get("accounts") or []
    if not accounts:
        return
    entries = _load_config()
    by_id = {e.id: e for e in entries}
    state = _load_auto_hedge_state()
    now = time.time()
    changed = False

    for acc in accounts:
        sid = str(acc.get("id") or "")
        entry = by_id.get(sid)
        if not entry or not acc.get("online"):
            continue
        st = _server_auto_state(state, sid)
        floating = float(acc.get("floating") or 0)
        hedged = bool(acc.get("hedge_lock_active"))
        ig_on = _orchestrator_active(acc)
        pos = int(acc.get("positions_count") or 0)
        ig_path = _ig_path_from_acc(acc)

        if st.get("auto_locked") and not hedged:
            st.pop("auto_locked", None)
            st.pop("locked_at", None)
            st.pop("resume_at", None)
            changed = True

        if st.get("auto_locked") and hedged:
            resume_at = float(st.get("resume_at") or 0)
            if resume_at > 0 and now >= resume_at:
                resume_body = {"close_hedge": cfg.resume_close_hedge}
                if not cfg.resume_close_hedge:
                    resume_body = {"keep_hedge": True}
                res = _post_mt5_path(entry, f"{ig_path}/hedgeResume", resume_body)
                if res.get("ok"):
                    mode = "close hedge" if cfg.resume_close_hedge else "keep hedge"
                    print(
                        f"[Accum] auto-hedge resume ({mode}) {entry.label or entry.host} "
                        f"after {cfg.resume_after_minutes}m"
                    )
                    st.pop("auto_locked", None)
                    st.pop("locked_at", None)
                    st.pop("resume_at", None)
                    st.pop("last_error", None)
                    acc["hedge_lock_active"] = False
                    changed = True
                else:
                    err = (res.get("data") or {}).get("error") or res.get("data") or "resume failed"
                    st["last_error"] = str(err)[:200]
                    st["last_attempt_at"] = now
                    changed = True
            continue

        if hedged or st.get("auto_locked"):
            continue

        if not _auto_hedge_should_lock(cfg, floating):
            continue

        if not cfg.hedge_when_v13_off and not ig_on:
            continue

        last_attempt = float(st.get("last_attempt_at") or 0)
        if last_attempt and (now - last_attempt) < cfg.retry_failed_sec:
            continue

        res = _post_mt5_path(entry, f"{ig_path}/hedgeLock")
        st["last_attempt_at"] = now
        changed = True
        if res.get("ok"):
            resume_at = now + cfg.resume_after_minutes * 60
            st["auto_locked"] = True
            st["locked_at"] = now
            st["resume_at"] = resume_at
            st["trigger_floating"] = round(floating, 2)
            st.pop("last_error", None)
            acc["hedge_lock_active"] = True
            why = (
                f"loss ≥ ${cfg.loss_threshold_usd:.2f}"
                if floating <= -abs(cfg.loss_threshold_usd)
                else f"profit ≥ ${cfg.profit_threshold_usd:.2f}"
            )
            print(
                f"[Accum] auto-hedge LOCK {entry.label or entry.host} "
                f"float=${floating:.2f} ({why}) → resume in {cfg.resume_after_minutes}m"
            )
        else:
            err = (res.get("data") or {}).get("error") or "hedge lock failed"
            st["last_error"] = str(err)[:200]
            print(f"[Accum] auto-hedge lock skipped {entry.label or entry.host}: {err}")

    if changed:
        _save_auto_hedge_state(state)


def _default_auto_rms_config() -> AutoRmsConfig:
    enabled = os.environ.get("ACCUM_AUTO_RMS_ENABLED", "").strip().lower() in ("1", "true", "yes")
    try:
        thr = float(os.environ.get("ACCUM_AUTO_RMS_LOSS_USD", "50"))
    except ValueError:
        thr = 50.0
    try:
        mins = int(os.environ.get("ACCUM_AUTO_RMS_RESUME_MINUTES", "15"))
    except ValueError:
        mins = 15
    return AutoRmsConfig(
        enabled=enabled,
        loss_threshold_usd=max(1.0, thr),
        resume_after_minutes=max(1, mins),
        drain_when_v13_off=False,
    )


def _load_auto_rms_config() -> AutoRmsConfig:
    base = _default_auto_rms_config()
    if not os.path.isfile(RMS_CONFIG_PATH):
        return base
    try:
        with open(RMS_CONFIG_PATH, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return base
        return AutoRmsConfig(
            enabled=bool(data.get("enabled", base.enabled)),
            loss_threshold_usd=max(1.0, float(data.get("loss_threshold_usd", base.loss_threshold_usd))),
            resume_after_minutes=max(1, int(data.get("resume_after_minutes", base.resume_after_minutes))),
            drain_when_v13_off=bool(data.get("drain_when_v13_off", base.drain_when_v13_off)),
            retry_failed_sec=max(30.0, float(data.get("retry_failed_sec", base.retry_failed_sec))),
        )
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return base


def _save_auto_rms_config(cfg: AutoRmsConfig) -> None:
    payload = asdict(cfg)
    tmp = RMS_CONFIG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp, RMS_CONFIG_PATH)


def _load_rms_state() -> dict[str, Any]:
    with _rms_lock:
        if not os.path.isfile(RMS_STATE_PATH):
            return {"servers": {}}
        try:
            with open(RMS_STATE_PATH, encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                return {"servers": {}}
            servers = data.get("servers")
            if not isinstance(servers, dict):
                return {"servers": {}}
            return {"servers": dict(servers)}
        except (OSError, json.JSONDecodeError):
            return {"servers": {}}


def _save_rms_state(state: dict[str, Any]) -> None:
    with _rms_lock:
        tmp = RMS_STATE_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)
        os.replace(tmp, RMS_STATE_PATH)


def _server_rms_state(state: dict[str, Any], server_id: str) -> dict[str, Any]:
    servers = state.setdefault("servers", {})
    row = servers.get(server_id)
    if not isinstance(row, dict):
        row = {}
        servers[server_id] = row
    return row


def _attach_auto_rms_fields(accounts: list[dict[str, Any]], cfg: AutoRmsConfig) -> None:
    state = _load_rms_state()
    now = time.time()
    for acc in accounts:
        sid = str(acc.get("id") or "")
        st = (state.get("servers") or {}).get(sid) or {}
        acc["rms_enabled"] = cfg.enabled
        acc["rms_loss_threshold"] = cfg.loss_threshold_usd
        acc["rms_auto_paused"] = bool(st.get("auto_paused"))
        resume_at = float(st.get("resume_at") or 0)
        if st.get("auto_paused") and resume_at > now:
            acc["rms_resume_in_sec"] = int(resume_at - now)
        else:
            acc["rms_resume_in_sec"] = 0
        if st.get("last_error"):
            acc["rms_last_error"] = str(st.get("last_error"))[:120]


def _process_auto_rms(snap: dict[str, Any]) -> None:
    """Drain V1.3 when account floating loss >= threshold; start again after N minutes."""
    cfg = _load_auto_rms_config()
    if not cfg.enabled:
        return
    accounts = snap.get("accounts") or []
    if not accounts:
        return
    entries = _load_config()
    by_id = {e.id: e for e in entries}
    state = _load_rms_state()
    now = time.time()
    changed = False
    loss_limit = -abs(cfg.loss_threshold_usd)

    for acc in accounts:
        sid = str(acc.get("id") or "")
        entry = by_id.get(sid)
        if not entry or not acc.get("online"):
            continue
        st = _server_rms_state(state, sid)
        floating = float(acc.get("floating") or 0)
        ig_on = _orchestrator_active(acc)
        draining = bool(acc.get("v13_drain_stop") or acc.get("v14_drain_stop"))
        ig_path = _ig_path_from_acc(acc)

        if st.get("auto_paused"):
            resume_at = float(st.get("resume_at") or 0)
            if resume_at > 0 and now >= resume_at:
                res = _post_mt5_path(entry, f"{ig_path}/start", {})
                st["last_attempt_at"] = now
                changed = True
                if res.get("ok"):
                    print(
                        f"[Accum] RMS resume (start grid) {entry.label or entry.host} "
                        f"after {cfg.resume_after_minutes}m"
                    )
                    st.pop("auto_paused", None)
                    st.pop("paused_at", None)
                    st.pop("resume_at", None)
                    st.pop("last_error", None)
                    if ig_path.endswith("V14"):
                        acc["v14_orchestrator"] = True
                    else:
                        acc["v13_orchestrator"] = True
                else:
                    err = (res.get("data") or {}).get("error") or res.get("data") or "start failed"
                    st["last_error"] = str(err)[:200]
                    print(f"[Accum] RMS resume failed {entry.label or entry.host}: {err}")
            continue

        if floating > loss_limit:
            continue

        if not cfg.drain_when_v13_off and not ig_on and not draining:
            continue

        last_attempt = float(st.get("last_attempt_at") or 0)
        if last_attempt and (now - last_attempt) < cfg.retry_failed_sec:
            continue

        res = _post_mt5_path(entry, f"{ig_path}/stop", {})
        st["last_attempt_at"] = now
        changed = True
        if res.get("ok"):
            resume_at = now + cfg.resume_after_minutes * 60
            st["auto_paused"] = True
            st["paused_at"] = now
            st["resume_at"] = resume_at
            st["trigger_floating"] = round(floating, 2)
            st.pop("last_error", None)
            if ig_path.endswith("V14"):
                acc["v14_drain_stop"] = True
            else:
                acc["v13_drain_stop"] = True
            print(
                f"[Accum] RMS DRAIN {entry.label or entry.host} "
                f"float=${floating:.2f} <= ${loss_limit:.2f} "
                f"→ start again in {cfg.resume_after_minutes}m"
            )
        else:
            err = (res.get("data") or {}).get("error") or "V1.3 stop failed"
            st["last_error"] = str(err)[:200]
            print(f"[Accum] RMS drain skipped {entry.label or entry.host}: {err}")

    if changed:
        _save_rms_state(state)


def _http_json(url: str, api_key: str | None = None) -> tuple[Any, int | None, str | None]:
    headers = {"User-Agent": "AlphaFX-AccumDashboard/1.0"}
    if api_key:
        headers["X-API-Key"] = api_key
    req = Request(url, headers=headers)
    try:
        with urlopen(req, timeout=HTTP_TIMEOUT) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else {}, resp.status, None
    except HTTPError as exc:
        try:
            err_body = exc.read().decode("utf-8")
            data = json.loads(err_body)
        except Exception:
            data = {"error": exc.reason}
        return data, exc.code, str(data.get("error") or exc.reason)
    except URLError as exc:
        return None, None, str(exc.reason)
    except Exception as exc:
        return None, None, str(exc)


def _v13_config_ready_from_status(ig: dict[str, Any]) -> bool:
    if ig.get("config_ready") or ig.get("can_start_from_accum"):
        return True
    return bool(ig.get("config_ready_at") or ig.get("started_at"))


def _ig_path_for_row(row: dict[str, Any]) -> str:
    """Prefer V1.4 API when that orchestrator is running."""
    if row.get("v14_orchestrator"):
        return "/inverseGridV14"
    return "/inverseGridV13"


def _ig_path_from_acc(acc: dict[str, Any]) -> str:
    if acc.get("v14_orchestrator") or acc.get("v14_drain_stop"):
        return "/inverseGridV14"
    return "/inverseGridV13"


def _orchestrator_active(acc: dict[str, Any]) -> bool:
    return bool(
        acc.get("v13_orchestrator")
        or acc.get("v14_orchestrator")
        or acc.get("v13_drain_stop")
        or acc.get("v14_drain_stop")
    )


def _merge_inverse_grid_status(row: dict[str, Any], entry: ServerEntry, base: str, ver: str) -> None:
    path = f"/inverseGridV{ver}/status"
    ig, ig_status, ig_err = _http_json(f"{base}{path}", entry.api_key)
    pfx = f"v{ver}"
    if isinstance(ig, dict) and ig.get("ok"):
        if ver == "13":
            row["hedge_lock_active"] = bool(ig.get("hedge_lock_active"))
            row["hedge_leg_open"] = bool(ig.get("hedge_leg_open"))
        row[f"{pfx}_orchestrator"] = bool(ig.get("orchestrator_running"))
        row[f"{pfx}_drain_stop"] = bool(ig.get("drain_stop_requested"))
        row[f"{pfx}_config_ready"] = _v13_config_ready_from_status(ig)
        row[f"{pfx}_first_side"] = ig.get("first_side")
        row[f"{pfx}_open_orders"] = int(ig.get("open_orders") or 0)
        if ver == "14":
            row[f"{pfx}_max_pending"] = int(ig.get("max_pending_orders") or 2)
        if ig.get("hedge_lock_active"):
            row["hedge_lock_active"] = True
    elif isinstance(ig, dict) and ig_status == 404:
        row[f"{pfx}_config_ready"] = None
        row[f"{pfx}_status_hint"] = f"V{ver} API not on this host"
    else:
        row[f"{pfx}_config_ready"] = None
        if ig_err:
            row[f"{pfx}_status_hint"] = ig_err


def _fetch_one(entry: ServerEntry) -> dict[str, Any]:
    base = entry.host
    disp = _host_display(base)
    label = entry.label or disp
    row: dict[str, Any] = {
        "id": entry.id,
        "host": disp,
        "label": label,
        "online": False,
        "login": None,
        "broker": None,
        "balance": 0.0,
        "equity": 0.0,
        "floating": 0.0,
        "closed_today": 0.0,
        "positions_count": 0,
        "positions": [],
        "positions_error": None,
        "health_status": None,
        "error": None,
        "version": None,
    }
    health_url = f"{base}/getAccountHealth"
    health, status, err = _http_json(health_url, entry.api_key)
    if err and health is None:
        row["error"] = err
        return row
    if not isinstance(health, dict) or not health.get("ok"):
        row["error"] = (health or {}).get("error") if isinstance(health, dict) else err or "health failed"
        return row

    acct = health.get("account") or {}
    bal = health.get("balance") or {}
    fl = health.get("floating") or {}
    today = health.get("today") or {}

    row["online"] = bool(health.get("connected", True))
    row["login"] = acct.get("login")
    row["broker"] = acct.get("server")
    row["balance"] = float(bal.get("balance") or 0)
    row["equity"] = float(bal.get("equity") or 0)
    row["floating"] = float(fl.get("profit") or 0)
    row["positions_count"] = int(fl.get("positions_count") or 0)
    row["closed_today"] = float(today.get("closed_pl") or 0)
    row["health_status"] = health.get("health_status")
    row["online"] = True

    ver, _, _ = _http_json(f"{base}/version", None)
    if isinstance(ver, dict):
        row["version"] = ver.get("version")
    row["hedge_lock_active"] = False
    _merge_inverse_grid_status(row, entry, base, "13")
    _merge_inverse_grid_status(row, entry, base, "14")
    row["ig_active_path"] = _ig_path_for_row(row)
    return row


def _post_mt5_path(entry: ServerEntry, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
    url = f"{entry.host}{path}"
    headers = {"User-Agent": "AlphaFX-AccumDashboard/1.0", "X-API-Key": entry.api_key}
    payload = json.dumps(body if body is not None else {}).encode("utf-8")
    req = Request(
        url,
        data=payload,
        method="POST",
        headers={**headers, "Content-Type": "application/json"},
    )
    try:
        with urlopen(req, timeout=HTTP_TIMEOUT) as resp:
            body = resp.read().decode("utf-8")
            data = json.loads(body) if body else {}
            return {"ok": bool(data.get("ok")), "status": resp.status, "data": data, "host": _host_display(entry.host)}
    except HTTPError as exc:
        try:
            data = json.loads(exc.read().decode("utf-8"))
        except Exception:
            data = {"error": exc.reason}
        return {"ok": False, "status": exc.code, "data": data, "host": _host_display(entry.host)}
    except Exception as exc:
        return {"ok": False, "status": None, "data": {"error": str(exc)}, "host": _host_display(entry.host)}


def _default_series_history(total_label: str) -> dict[str, Any]:
    return {
        "points": [],
        "labels": {"__total__": total_label},
        "updated_at": 0.0,
    }


def _default_pnl_float_history() -> dict[str, Any]:
    return _default_series_history("Combined (all accounts)")


def _read_series_history_file(path: str, total_label: str) -> dict[str, Any]:
    base = _default_series_history(total_label)
    if not os.path.isfile(path):
        return base
    try:
        with open(path, encoding="utf-8") as f:
            raw = json.load(f)
        if not isinstance(raw, dict):
            return base
        points = raw.get("points")
        labels = raw.get("labels")
        if not isinstance(points, list):
            points = []
        if not isinstance(labels, dict):
            labels = base["labels"]
        return {
            "points": points,
            "labels": {**base["labels"], **labels},
            "updated_at": float(raw.get("updated_at") or 0),
        }
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return base


def _read_pnl_float_history_file() -> dict[str, Any]:
    return _read_series_history_file(PNL_FLOAT_HISTORY_PATH, "Combined (all accounts)")


def _default_equity_history() -> dict[str, Any]:
    return {
        "points": [],
        "labels": {
            "__total__": "Combined equity",
            "__total_bal__": "Combined balance",
        },
        "updated_at": 0.0,
    }


def _read_equity_history_file() -> dict[str, Any]:
    base = _default_equity_history()
    if not os.path.isfile(EQUITY_HISTORY_PATH):
        return base
    try:
        with open(EQUITY_HISTORY_PATH, encoding="utf-8") as f:
            raw = json.load(f)
        if not isinstance(raw, dict):
            return base
        points = raw.get("points")
        labels = raw.get("labels")
        if not isinstance(points, list):
            points = []
        if not isinstance(labels, dict):
            labels = base["labels"]
        return {
            "points": points,
            "labels": {**base["labels"], **labels},
            "updated_at": float(raw.get("updated_at") or 0),
        }
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return base


def _compact_pnl_float_points(points: list[dict[str, Any]], now_ms: float) -> list[dict[str, Any]]:
    """Keep full resolution for recent window; older samples → one point per minute."""
    if PNL_FLOAT_MAX_POINTS <= 0 or len(points) <= PNL_FLOAT_MAX_POINTS:
        return points
    recent_cut = now_ms - PNL_FLOAT_COMPACT_AFTER_HOURS * 3600.0 * 1000.0
    recent = [p for p in points if float(p.get("t") or 0) >= recent_cut]
    old = [p for p in points if float(p.get("t") or 0) < recent_cut]
    buckets: dict[int, dict[str, Any]] = {}
    for p in old:
        if not isinstance(p, dict):
            continue
        bucket = int(float(p.get("t") or 0) // 60000)
        buckets[bucket] = p
    old_compact = sorted(buckets.values(), key=lambda p: float(p.get("t") or 0))
    merged = old_compact + recent
    if len(merged) > PNL_FLOAT_MAX_POINTS:
        merged = merged[-PNL_FLOAT_MAX_POINTS:]
    return merged


def _trim_pnl_float_history(data: dict[str, Any], now_ms: float | None = None) -> dict[str, Any]:
    now_ms = float(now_ms if now_ms is not None else time.time() * 1000)
    points = [p for p in (data.get("points") or []) if isinstance(p, dict)]
    if PNL_FLOAT_RETAIN_SEC > 0:
        cut = now_ms - PNL_FLOAT_RETAIN_SEC * 1000.0
        points = [p for p in points if float(p.get("t") or 0) >= cut]
    points = _compact_pnl_float_points(points, now_ms)
    out = {
        "points": points,
        "labels": data.get("labels") if isinstance(data.get("labels"), dict) else _default_pnl_float_history()["labels"],
        "updated_at": now_ms / 1000.0,
    }
    return out


def _save_pnl_float_history(data: dict[str, Any]) -> None:
    global _pnl_history_last_save
    tmp = PNL_FLOAT_HISTORY_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, separators=(",", ":"))
    os.replace(tmp, PNL_FLOAT_HISTORY_PATH)
    _pnl_history_last_save = time.time()


def _pnl_history_cache() -> dict[str, Any]:
    global _pnl_history_memory
    if _pnl_history_memory is None:
        _pnl_history_memory = _trim_pnl_float_history(_read_pnl_float_history_file())
    return _pnl_history_memory


def _append_pnl_float_history_from_snapshot(snap: dict[str, Any]) -> None:
    """Record combined + per-account floating P/L (~1 sample per poll). Persists all-time (compact older data)."""
    if not snap.get("ok"):
        return
    global _pnl_history_last_save, _pnl_history_memory
    now_ms = time.time() * 1000.0
    acc: dict[str, Any] = {}
    labels: dict[str, str] = {"__total__": "Combined (all accounts)"}
    for a in snap.get("accounts") or []:
        if not isinstance(a, dict):
            continue
        sid = str(a.get("id") or "").strip()
        if not sid:
            continue
        labels[sid] = str(a.get("label") or a.get("host") or sid)
        if not a.get("online"):
            acc[sid] = None
        else:
            acc[sid] = round(float(a.get("floating") or 0), 2)
    total = round(float((snap.get("totals") or {}).get("total_floating") or 0), 2)
    point = {"t": now_ms, "total": total, "acc": acc}

    with _pnl_history_lock:
        data = _pnl_history_cache()
        points: list[dict[str, Any]] = list(data.get("points") or [])
        if points:
            last = points[-1]
            if abs(float(last.get("t") or 0) - now_ms) < 400 and float(last.get("total") or 0) == total:
                return
        points.append(point)
        data["points"] = points
        data["labels"] = {**data.get("labels", {}), **labels}
        _pnl_history_memory = _trim_pnl_float_history(data, now_ms)
        if time.time() - _pnl_history_last_save >= PNL_FLOAT_SAVE_EVERY_SEC:
            _save_pnl_float_history(_pnl_history_memory)


def _series_history_payload(
    data: dict[str, Any],
    default_labels: dict[str, str],
    from_ms: float | None = None,
    to_ms: float | None = None,
) -> dict[str, Any]:
    points: list[dict[str, Any]] = list(data.get("points") or [])
    if from_ms is not None:
        points = [p for p in points if float(p.get("t") or 0) >= float(from_ms)]
    if to_ms is not None:
        points = [p for p in points if float(p.get("t") or 0) <= float(to_ms)]
    retain_h = (PNL_FLOAT_RETAIN_SEC / 3600.0) if PNL_FLOAT_RETAIN_SEC > 0 else None
    return {
        "ok": True,
        "all_time": PNL_FLOAT_RETAIN_SEC <= 0,
        "retain_hours": retain_h,
        "max_points": PNL_FLOAT_MAX_POINTS,
        "points": points,
        "labels": data.get("labels") or default_labels,
        "updated_at": data.get("updated_at"),
        "point_count_total": len(data.get("points") or []),
    }


def get_pnl_float_history_payload(
    from_ms: float | None = None,
    to_ms: float | None = None,
) -> dict[str, Any]:
    with _pnl_history_lock:
        data = _pnl_history_cache()
    return _series_history_payload(
        data, _default_pnl_float_history()["labels"], from_ms=from_ms, to_ms=to_ms
    )


def _save_equity_history(data: dict[str, Any]) -> None:
    global _equity_history_last_save
    tmp = EQUITY_HISTORY_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, separators=(",", ":"))
    os.replace(tmp, EQUITY_HISTORY_PATH)
    _equity_history_last_save = time.time()


def _equity_history_cache() -> dict[str, Any]:
    global _equity_history_memory
    if _equity_history_memory is None:
        _equity_history_memory = _trim_pnl_float_history(_read_equity_history_file())
    return _equity_history_memory


def _append_equity_history_from_snapshot(snap: dict[str, Any]) -> None:
    if not snap.get("ok"):
        return
    global _equity_history_last_save, _equity_history_memory
    now_ms = time.time() * 1000.0
    acc: dict[str, Any] = {}
    acc_bal: dict[str, Any] = {}
    labels: dict[str, str] = {
        "__total__": "Combined equity",
        "__total_bal__": "Combined balance",
    }
    for a in snap.get("accounts") or []:
        if not isinstance(a, dict):
            continue
        sid = str(a.get("id") or "").strip()
        if not sid:
            continue
        name = str(a.get("label") or a.get("host") or sid)
        labels[sid] = name
        labels[f"{sid}__bal"] = f"{name} (balance)"
        if not a.get("online"):
            acc[sid] = None
            acc_bal[sid] = None
        else:
            acc[sid] = round(float(a.get("equity") or 0), 2)
            acc_bal[sid] = round(float(a.get("balance") or 0), 2)
    totals = snap.get("totals") or {}
    total = round(float(totals.get("total_equity") or 0), 2)
    total_bal = round(float(totals.get("total_balance") or 0), 2)
    point = {"t": now_ms, "total": total, "total_bal": total_bal, "acc": acc, "acc_bal": acc_bal}

    with _equity_history_lock:
        data = _equity_history_cache()
        points: list[dict[str, Any]] = list(data.get("points") or [])
        if points:
            last = points[-1]
            if (
                abs(float(last.get("t") or 0) - now_ms) < 400
                and float(last.get("total") or 0) == total
                and float(last.get("total_bal") or 0) == total_bal
            ):
                return
        points.append(point)
        data["points"] = points
        data["labels"] = {**data.get("labels", {}), **labels}
        _equity_history_memory = _trim_pnl_float_history(data, now_ms)
        if time.time() - _equity_history_last_save >= PNL_FLOAT_SAVE_EVERY_SEC:
            _save_equity_history(_equity_history_memory)


def get_equity_history_payload(
    from_ms: float | None = None,
    to_ms: float | None = None,
) -> dict[str, Any]:
    with _equity_history_lock:
        data = _equity_history_cache()
    return _series_history_payload(
        data, _default_equity_history()["labels"], from_ms=from_ms, to_ms=to_ms
    )


def _fetch_open_positions(entry: ServerEntry) -> tuple[list[dict[str, Any]], str | None]:
    now = time.time()
    with _positions_cache_lock:
        cached = _positions_cache.get(entry.id)
        if cached and now - cached[0] < POSITIONS_REFRESH_SEC:
            return list(cached[1]), cached[2]
    data, _, err = _http_json(f"{entry.host}/getPositions", entry.api_key)
    rows: list[dict[str, Any]] = []
    if err and data is None:
        with _positions_cache_lock:
            _positions_cache[entry.id] = (now, [], err)
        return [], err
    if not isinstance(data, dict) or not data.get("ok"):
        msg = (data or {}).get("error") if isinstance(data, dict) else err or "positions failed"
        with _positions_cache_lock:
            _positions_cache[entry.id] = (now, [], str(msg))
        return [], str(msg)
    for p in data.get("positions") or []:
        if not isinstance(p, dict):
            continue
        profit = round(float(p.get("profit") or 0) + float(p.get("swap") or 0), 2)
        rows.append(
            {
                "ticket": p.get("ticket"),
                "symbol": p.get("symbol"),
                "type": p.get("type"),
                "volume": p.get("volume"),
                "price_open": p.get("price_open"),
                "price_current": p.get("price_current"),
                "sl": p.get("sl"),
                "tp": p.get("tp"),
                "profit": profit,
                "magic": p.get("magic"),
                "comment": p.get("comment"),
            }
        )
    with _positions_cache_lock:
        _positions_cache[entry.id] = (now, rows, None)
    return rows, None


def _today_ist_key() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d")


# MT5 Account History month profit: OUT closes + partial OUT_BY (excludes balance IN legs).
_REALIZED_CLOSE_ENTRIES = frozenset({"out", "out_by", "inout"})


def _deal_journal_pl(deal: dict[str, Any]) -> float | None:
    """Profit field on realized closes — matches MT5 terminal History profit totals."""
    if (deal.get("entry") or "").lower() not in _REALIZED_CLOSE_ENTRIES:
        return None
    return float(deal.get("profit") if deal.get("profit") is not None else 0)


def _deal_ist_day_key(deal: dict[str, Any]) -> str | None:
    raw = deal.get("time")
    if not raw:
        return None
    try:
        s = str(raw).replace("Z", "+00:00")
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(IST).strftime("%Y-%m-%d")
    except (TypeError, ValueError):
        return None


def _fetch_history_deals(entry: ServerEntry) -> tuple[list[dict[str, Any]], str | None]:
    # closed_only=false — filter OUT/OUT_BY here (API closed_only drops partial closes).
    url = (
        f"{entry.host}/getHistory?days={HISTORY_DAYS}&closed_only=false&limit=10000"
    )
    data, _, err = _http_json(url, entry.api_key)
    if err and data is None:
        return [], err
    if not isinstance(data, dict) or not data.get("ok"):
        msg = (data or {}).get("error") if isinstance(data, dict) else err
        return [], str(msg or "history failed")
    return list(data.get("deals") or []), None


def _journal_days_from_account_maps(
    acct_pl: dict[str, dict[str, float]],
    acct_trades: dict[str, dict[str, int]],
) -> dict[str, dict[str, dict[str, Any]]]:
    out: dict[str, dict[str, dict[str, Any]]] = {}
    aids = set(acct_pl.keys()) | set(acct_trades.keys())
    for aid in aids:
        pl_map = acct_pl.get(aid) or {}
        tr_map = acct_trades.get(aid) or {}
        days_out: dict[str, dict[str, Any]] = {}
        for day in set(pl_map.keys()) | set(tr_map.keys()):
            pl = round(float(pl_map.get(day, 0)), 2)
            trades = int(tr_map.get(day, 0))
            if trades == 0 and pl == 0:
                continue
            days_out[day] = {"pl": pl, "trades": trades}
        if days_out:
            out[aid] = days_out
    return out


def _patch_journal_today(
    days_map: dict[str, dict[str, Any]], closed_today: float | None
) -> dict[str, dict[str, Any]]:
    if closed_today is None:
        return days_map
    out = dict(days_map)
    today_key = _today_ist_key()
    prev = out.get(today_key) or {"trades": 0}
    if int(prev.get("trades") or 0) > 0:
        return out
    out[today_key] = {
        "pl": round(float(closed_today), 2),
        "trades": max(int(prev.get("trades") or 0), 1 if closed_today else 0),
    }
    return out


def build_journal_data(today_closed_override: float | None = None) -> dict[str, Any]:
    """Sum realized close profit by IST day (MT5 History-style, incl. OUT_BY)."""
    entries = _load_config()
    day_pl: dict[str, float] = defaultdict(float)
    day_trades: dict[str, int] = defaultdict(int)
    acct_day_pl: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    acct_day_trades: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    errors: list[str] = []

    if entries:
        with ThreadPoolExecutor(max_workers=min(16, len(entries))) as pool:
            futs = {pool.submit(_fetch_history_deals, e): e for e in entries}
            for fut in as_completed(futs):
                ent = futs[fut]
                aid = str(ent.id)
                try:
                    deals, err = fut.result()
                except Exception as exc:
                    errors.append(f"{_host_display(ent.host)}: {exc}")
                    continue
                if err:
                    errors.append(f"{_host_display(ent.host)}: {err}")
                    continue
                for deal in deals:
                    pl = _deal_journal_pl(deal)
                    if pl is None:
                        continue
                    day = _deal_ist_day_key(deal)
                    if not day:
                        continue
                    day_pl[day] += pl
                    day_trades[day] += 1
                    acct_day_pl[aid][day] += pl
                    acct_day_trades[aid][day] += 1

    today_key = _today_ist_key()
    if today_closed_override is not None and not day_trades.get(today_key, 0):
        day_pl[today_key] = float(today_closed_override)
        if today_closed_override != 0:
            day_trades[today_key] = max(1, day_trades.get(today_key, 0))

    days_out: dict[str, dict[str, Any]] = {}
    for day in set(day_pl.keys()) | set(day_trades.keys()):
        pl = round(float(day_pl.get(day, 0)), 2)
        trades = int(day_trades.get(day, 0))
        if trades == 0 and pl == 0:
            continue
        days_out[day] = {"pl": pl, "trades": trades}

    days_by_account = _journal_days_from_account_maps(acct_day_pl, acct_day_trades)

    return {
        "ok": True,
        "timezone": "IST",
        "updated_at": time.time(),
        "history_days": HISTORY_DAYS,
        "days": days_out,
        "days_by_account": days_by_account,
        "errors": errors[:8],
    }


def journal_for_month(year: int, month: int, days_map: dict[str, dict[str, Any]]) -> dict[str, Any]:
    prefix = f"{year:04d}-{month:02d}-"
    month_days = {k: v for k, v in days_map.items() if k.startswith(prefix)}
    month_total = round(sum(float(v.get("pl") or 0) for v in month_days.values()), 2)
    trading_days = sum(1 for v in month_days.values() if int(v.get("trades") or 0) > 0)
    return {
        "year": year,
        "month": month,
        "month_key": f"{year:04d}-{month:02d}",
        "month_total": month_total,
        "trading_days": trading_days,
        "days": month_days,
    }


def build_aggregate_snapshot() -> dict[str, Any]:
    entries = _load_config()
    accounts: list[dict[str, Any]] = []
    if entries:
        with ThreadPoolExecutor(max_workers=min(32, len(entries))) as pool:
            futs = {pool.submit(_fetch_one, e): e for e in entries}
            for fut in as_completed(futs):
                try:
                    accounts.append(fut.result())
                except Exception as exc:
                    ent = futs[fut]
                    accounts.append({
                        "id": ent.id,
                        "host": _host_display(ent.host),
                        "label": ent.label or _host_display(ent.host),
                        "online": False,
                        "error": str(exc),
                        "balance": 0,
                        "equity": 0,
                        "floating": 0,
                        "closed_today": 0,
                        "positions_count": 0,
                    })

    accounts.sort(key=lambda a: (a.get("label") or a.get("host") or ""))

    entry_by_id = {e.id: e for e in entries}
    online_ids = [str(a.get("id")) for a in accounts if a.get("online") and a.get("id")]
    if online_ids:
        workers = min(32, len(online_ids))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {
                pool.submit(_fetch_open_positions, entry_by_id[sid]): sid
                for sid in online_ids
                if sid in entry_by_id
            }
            for fut in as_completed(futs):
                sid = futs[fut]
                try:
                    rows, pos_err = fut.result()
                except Exception as exc:
                    rows, pos_err = [], str(exc)
                for a in accounts:
                    if str(a.get("id")) != sid:
                        continue
                    a["positions"] = rows
                    a["positions_error"] = pos_err
                    if rows:
                        a["positions_count"] = len(rows)
                    break

    open_positions: list[dict[str, Any]] = []
    for a in accounts:
        if not a.get("online"):
            continue
        label = str(a.get("label") or a.get("host") or a.get("id") or "")
        aid = str(a.get("id") or "")
        for p in a.get("positions") or []:
            open_positions.append({**p, "account_id": aid, "account_label": label, "host": a.get("host")})

    online = [a for a in accounts if a.get("online")]
    totals = {
        "servers_configured": len(entries),
        "servers_online": len(online),
        "total_balance": round(sum(float(a.get("balance") or 0) for a in online), 2),
        "total_equity": round(sum(float(a.get("equity") or 0) for a in online), 2),
        "total_floating": round(sum(float(a.get("floating") or 0) for a in online), 2),
        "total_closed_today": round(sum(float(a.get("closed_today") or 0) for a in online), 2),
        "total_positions": sum(int(a.get("positions_count") or 0) for a in online),
    }

    with _journal_lock:
        journal_days = dict(_journal_cache.get("days") or {})
    today_key = _today_ist_key()
    if journal_days.get(today_key) is not None or totals["total_closed_today"]:
        journal_days = dict(journal_days)
        prev = journal_days.get(today_key) or {"pl": 0, "trades": 0}
        journal_days[today_key] = {
            "pl": round(float(totals["total_closed_today"]), 2),
            "trades": max(int(prev.get("trades") or 0), 1 if totals["total_closed_today"] else 0),
        }
    now_ist = datetime.now(IST)
    journal_view = journal_for_month(now_ist.year, now_ist.month, journal_days)

    auto_cfg = _load_auto_hedge_config()
    _attach_auto_hedge_fields(accounts, auto_cfg)
    rms_cfg = _load_auto_rms_config()
    _attach_auto_rms_fields(accounts, rms_cfg)
    sound_cfg = _load_pnl_sound_config()

    return {
        "ok": True,
        "ts": time.time(),
        "poll_interval_sec": POLL_SEC,
        "totals": totals,
        "accounts": accounts,
        "open_positions": open_positions,
        "journal": journal_view,
        "auto_hedge": {
            "enabled": auto_cfg.enabled,
            "profit_threshold_usd": auto_cfg.profit_threshold_usd,
            "loss_enabled": auto_cfg.loss_enabled,
            "loss_threshold_usd": auto_cfg.loss_threshold_usd,
            "resume_after_minutes": auto_cfg.resume_after_minutes,
            "resume_close_hedge": auto_cfg.resume_close_hedge,
            "hedge_when_v13_off": auto_cfg.hedge_when_v13_off,
        },
        "rms": {
            "enabled": rms_cfg.enabled,
            "loss_threshold_usd": rms_cfg.loss_threshold_usd,
            "resume_after_minutes": rms_cfg.resume_after_minutes,
            "drain_when_v13_off": rms_cfg.drain_when_v13_off,
        },
        "pnl_sound": _pnl_sound_config_dict(sound_cfg),
        "pnl_push": _pnl_push_status_dict(),
    }


def _refresh_journal_cache() -> None:
    global _journal_cache
    snap = _last_snapshot if isinstance(_last_snapshot, dict) and _last_snapshot.get("ok") else {}
    override = float((snap.get("totals") or {}).get("total_closed_today") or 0)
    data = build_journal_data(today_closed_override=override)
    with _journal_lock:
        _journal_cache = data
    now_ist = datetime.now(IST)
    view = journal_for_month(now_ist.year, now_ist.month, data.get("days") or {})
    socketio.emit("journal_update", {**view, "timezone": "IST", "updated_at": data.get("updated_at")})


def _journal_loop() -> None:
    while True:
        try:
            _refresh_journal_cache()
        except Exception as exc:
            socketio.emit("journal_update", {"ok": False, "error": str(exc)})
        socketio.sleep(max(30.0, JOURNAL_REFRESH_SEC))


def _ensure_journal_thread() -> None:
    global _journal_started
    if _journal_started:
        return
    _journal_started = True
    threading.Thread(target=_journal_loop, daemon=True, name="accum-journal").start()


def _schedule_journal_refresh() -> None:
    """Rebuild calendar cache after server list changes (new VPS, removed host, etc.)."""
    _ensure_journal_thread()

    def _run() -> None:
        try:
            _refresh_journal_cache()
        except Exception as exc:
            print(f"[Accum] journal refresh after config change: {exc}")

    threading.Thread(target=_run, daemon=True, name="accum-journal-refresh").start()


def _poll_loop() -> None:
    global _last_snapshot
    while True:
        try:
            snap = build_aggregate_snapshot()
            try:
                _process_auto_hedge(snap)
                _process_auto_rms(snap)
                auto_cfg = _load_auto_hedge_config()
                _attach_auto_hedge_fields(snap.get("accounts") or [], auto_cfg)
                rms_cfg = _load_auto_rms_config()
                _attach_auto_rms_fields(snap.get("accounts") or [], rms_cfg)
            except Exception as exc:
                print(f"[Accum] auto rules error: {exc}")
            try:
                _append_pnl_float_history_from_snapshot(snap)
                _append_equity_history_from_snapshot(snap)
            except Exception as exc:
                print(f"[Accum] metric history error: {exc}")
            try:
                _process_pnl_mobile_alerts(snap)
            except Exception as exc:
                print(f"[Accum] pnl push error: {exc}")
            _last_snapshot = snap
            socketio.emit("live_snapshot", snap)
        except Exception as exc:
            err = {"ok": False, "error": str(exc), "ts": time.time()}
            _last_snapshot = err
            socketio.emit("live_snapshot", err)
        socketio.sleep(max(0.25, POLL_SEC))


def _ensure_poll_thread() -> None:
    global _poll_started
    if _poll_started:
        return
    _poll_started = True
    threading.Thread(target=_poll_loop, daemon=True, name="accum-poll").start()


def _check_admin() -> bool:
    key = request.headers.get("X-Admin-Key") or request.args.get("admin_key") or ""
    return key == ADMIN_KEY


@app.route("/sw.js")
def service_worker_js():
    return send_from_directory(app.static_folder, "sw.js", mimetype="application/javascript")


@app.route("/manifest.webmanifest")
def web_manifest():
    return send_from_directory(
        app.static_folder, "manifest.webmanifest", mimetype="application/manifest+json"
    )


@app.route("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


@app.after_request
def cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Admin-Key"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, DELETE, OPTIONS"
    return resp


@app.route("/api/snapshot", methods=["GET"])
def api_snapshot():
    return jsonify(_last_snapshot)


@app.route("/api/pnl-history", methods=["GET"])
def api_pnl_history():
    from_ms = request.args.get("from_ms") or request.args.get("from")
    to_ms = request.args.get("to_ms") or request.args.get("to")
    try:
        f_ms = float(from_ms) if from_ms not in (None, "") else None
        t_ms = float(to_ms) if to_ms not in (None, "") else None
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "from_ms and to_ms must be numbers"}), 400
    return jsonify(get_pnl_float_history_payload(from_ms=f_ms, to_ms=t_ms))


@app.route("/api/equity-history", methods=["GET"])
def api_equity_history():
    from_ms = request.args.get("from_ms") or request.args.get("from")
    to_ms = request.args.get("to_ms") or request.args.get("to")
    try:
        f_ms = float(from_ms) if from_ms not in (None, "") else None
        t_ms = float(to_ms) if to_ms not in (None, "") else None
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "from_ms and to_ms must be numbers"}), 400
    return jsonify(get_equity_history_payload(from_ms=f_ms, to_ms=t_ms))


@app.route("/api/journal", methods=["GET"])
def api_journal():
    try:
        year = int(request.args.get("year", datetime.now(IST).year))
        month = int(request.args.get("month", datetime.now(IST).month))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "year and month required"}), 400
    if month < 1 or month > 12:
        return jsonify({"ok": False, "error": "invalid month"}), 400
    account_id = (request.args.get("account_id") or "").strip()
    with _journal_lock:
        if account_id:
            by_acct = _journal_cache.get("days_by_account") or {}
            days_map = dict(by_acct.get(account_id) or {})
        else:
            days_map = dict(_journal_cache.get("days") or {})
        updated_at = _journal_cache.get("updated_at")
    snap = _last_snapshot if isinstance(_last_snapshot, dict) else {}
    totals = snap.get("totals") or {}
    if account_id:
        acct = next(
            (a for a in snap.get("accounts") or [] if str(a.get("id")) == account_id),
            None,
        )
        closed = float(acct.get("closed_today") or 0) if acct else None
        days_map = _patch_journal_today(days_map, closed)
    else:
        days_map = _patch_journal_today(
            days_map,
            float(totals.get("total_closed_today") or 0)
            if totals.get("total_closed_today") is not None
            else None,
        )
    view = journal_for_month(year, month, days_map)
    return jsonify({
        "ok": True,
        "timezone": "IST",
        "account_id": account_id or None,
        **view,
        "updated_at": updated_at,
    })


@app.route("/api/pnl-sound", methods=["GET"])
def api_pnl_sound_get():
    return jsonify({"ok": True, "config": _pnl_sound_config_dict(_load_pnl_sound_config())})


@app.route("/api/pnl-sound", methods=["POST", "OPTIONS"])
def api_pnl_sound_save():
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    data = request.get_json(silent=True) or {}
    cur = _load_pnl_sound_config()
    try:
        cfg = _parse_pnl_sound_payload(data, cur)
    except (TypeError, ValueError) as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    _save_pnl_sound_config(cfg)
    return jsonify({"ok": True, "config": _pnl_sound_config_dict(cfg)})


@app.route("/api/pnl-push", methods=["GET"])
def api_pnl_push_get():
    cfg = _load_pnl_push_config()
    return jsonify({
        "ok": True,
        "config": asdict(cfg),
        "status": _pnl_push_status_dict(),
    })


@app.route("/api/pnl-push", methods=["POST", "OPTIONS"])
def api_pnl_push_save():
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    data = request.get_json(silent=True) or {}
    cur = _load_pnl_push_config()
    cfg = PnlPushConfig(
        enabled=bool(data.get("enabled", cur.enabled)),
        ntfy_topic=_sanitize_ntfy_topic(str(data.get("ntfy_topic", cur.ntfy_topic))),
        ntfy_base_url=str(data.get("ntfy_base_url", cur.ntfy_base_url)).strip().rstrip("/") or "https://ntfy.sh",
    )
    if not cfg.ntfy_base_url.startswith("https://"):
        cfg.ntfy_base_url = "https://ntfy.sh"
    _save_pnl_push_config(cfg)
    return jsonify({"ok": True, "config": asdict(cfg), "status": _pnl_push_status_dict()})


@app.route("/api/pnl-push/vapid-public", methods=["GET"])
def api_pnl_push_vapid_public():
    pub, _ = _ensure_vapid_keys()
    if not pub:
        return jsonify({"ok": False, "error": "web push not available on server"}), 503
    return jsonify({"ok": True, "publicKey": pub})


@app.route("/api/pnl-push/subscribe", methods=["POST", "OPTIONS"])
def api_pnl_push_subscribe():
    if request.method == "OPTIONS":
        return "", 204
    data = request.get_json(silent=True) or {}
    sub = data.get("subscription")
    if not isinstance(sub, dict):
        return jsonify({"ok": False, "error": "subscription object required"}), 400
    _upsert_push_subscription(sub)
    return jsonify({"ok": True, "status": _pnl_push_status_dict()})


@app.route("/api/pnl-push/unsubscribe", methods=["POST", "OPTIONS"])
def api_pnl_push_unsubscribe():
    if request.method == "OPTIONS":
        return "", 204
    data = request.get_json(silent=True) or {}
    endpoint = str(data.get("endpoint") or "")
    if not endpoint and isinstance(data.get("subscription"), dict):
        endpoint = str(data["subscription"].get("endpoint") or "")
    if not endpoint:
        return jsonify({"ok": False, "error": "endpoint required"}), 400
    _remove_push_subscription(endpoint)
    return jsonify({"ok": True, "status": _pnl_push_status_dict()})


@app.route("/api/pnl-push-events", methods=["GET"])
def api_pnl_push_events_get():
    cfg = _load_pnl_push_events_config()
    st = _load_pnl_push_event_state()
    return jsonify({
        "ok": True,
        "config": _pnl_push_events_config_dict(cfg),
        "state": {
            "fired_levels": st.get("fired_levels") or [],
            "stable_above_since": st.get("stable_above_since"),
            "stable_sent": st.get("stable_sent"),
            "last_float": st.get("last_float"),
        },
    })


@app.route("/api/pnl-push-events", methods=["POST", "OPTIONS"])
def api_pnl_push_events_save():
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    data = request.get_json(silent=True) or {}
    cur = _load_pnl_push_events_config()
    raw_levels = data.get("levels")
    levels = cur.levels
    if isinstance(raw_levels, list):
        levels = [_normalize_push_event_level(s, i) for i, s in enumerate(raw_levels) if isinstance(s, dict)]
    try:
        cfg = PnlPushEventsConfig(
            enabled=bool(data.get("enabled", cur.enabled)),
            stable_max_float_usd=float(data.get("stable_max_float_usd", cur.stable_max_float_usd)),
            stable_hold_sec=max(0.5, float(data.get("stable_hold_sec", cur.stable_hold_sec))),
            stable_title=str(data.get("stable_title", cur.stable_title)),
            stable_body=str(data.get("stable_body", cur.stable_body)),
            rip_enabled=bool(data.get("rip_enabled", cur.rip_enabled)),
            rip_balance_max_usd=float(data.get("rip_balance_max_usd", cur.rip_balance_max_usd)),
            levels=levels or _default_pnl_push_event_levels(),
        )
    except (TypeError, ValueError) as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    _save_pnl_push_events_config(cfg)
    return jsonify({"ok": True, "config": _pnl_push_events_config_dict(cfg)})


@app.route("/api/pnl-push-events/reset-state", methods=["POST", "OPTIONS"])
def api_pnl_push_events_reset_state():
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    _save_pnl_push_event_state(
        {"fired_levels": [], "stable_above_since": None, "stable_sent": False, "rip_fired": {}}
    )
    return jsonify({"ok": True})


@app.route("/api/pnl-push/test", methods=["POST", "OPTIONS"])
def api_pnl_push_test():
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    title = "AlphaFX test"
    msg = "6060 push OK — you should see this on your lock screen."
    ok_n, fail_n, werr = _send_web_push_to_all(
        title, msg, slot_id="test", alert_id=str(int(time.time() * 1000))
    )
    if ok_n > 0:
        return jsonify({"ok": True, "channel": "web_push", "sent": ok_n, "failed": fail_n})
    cfg = _load_pnl_push_config()
    if cfg.ntfy_topic:
        ok, err = _send_ntfy(cfg.ntfy_topic, title, msg, base_url=cfg.ntfy_base_url)
        return jsonify({"ok": ok, "channel": "ntfy", "error": err or None})
    hint = werr or "enable lock-screen alerts on your phone first (Settings)"
    return jsonify({"ok": False, "error": hint}), 400


@app.route("/api/auto-hedge", methods=["GET"])
def api_auto_hedge_get():
    cfg = _load_auto_hedge_config()
    state = _load_auto_hedge_state()
    return jsonify({
        "ok": True,
        "config": asdict(cfg),
        "state": state.get("servers") or {},
    })


@app.route("/api/auto-hedge", methods=["POST", "OPTIONS"])
def api_auto_hedge_save():
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    data = request.get_json(silent=True) or {}
    cur = _load_auto_hedge_config()
    try:
        cfg = AutoHedgeConfig(
            enabled=bool(data.get("enabled", cur.enabled)),
            profit_threshold_usd=max(1.0, float(data.get("profit_threshold_usd", cur.profit_threshold_usd))),
            loss_enabled=bool(data.get("loss_enabled", cur.loss_enabled)),
            loss_threshold_usd=max(1.0, float(data.get("loss_threshold_usd", cur.loss_threshold_usd))),
            resume_after_minutes=max(1, int(data.get("resume_after_minutes", cur.resume_after_minutes))),
            resume_close_hedge=bool(data.get("resume_close_hedge", cur.resume_close_hedge)),
            hedge_when_v13_off=bool(data.get("hedge_when_v13_off", cur.hedge_when_v13_off)),
            retry_failed_sec=max(30.0, float(data.get("retry_failed_sec", cur.retry_failed_sec))),
        )
    except (TypeError, ValueError) as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    _save_auto_hedge_config(cfg)
    return jsonify({"ok": True, "config": asdict(cfg)})


def _hedge_resume_body_from_request() -> dict[str, Any]:
    data = request.get_json(silent=True) or {}
    if bool(data.get("keep_hedge")):
        return {"keep_hedge": True}
    if "close_hedge" in data:
        return {"close_hedge": bool(data.get("close_hedge"))}
    return {}


@app.route("/api/rms", methods=["GET"])
def api_rms_get():
    cfg = _load_auto_rms_config()
    state = _load_rms_state()
    return jsonify({
        "ok": True,
        "config": asdict(cfg),
        "state": state.get("servers") or {},
    })


@app.route("/api/rms", methods=["POST", "OPTIONS"])
def api_rms_save():
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    data = request.get_json(silent=True) or {}
    cur = _load_auto_rms_config()
    try:
        cfg = AutoRmsConfig(
            enabled=bool(data.get("enabled", cur.enabled)),
            loss_threshold_usd=max(1.0, float(data.get("loss_threshold_usd", cur.loss_threshold_usd))),
            resume_after_minutes=max(1, int(data.get("resume_after_minutes", cur.resume_after_minutes))),
            drain_when_v13_off=bool(data.get("drain_when_v13_off", cur.drain_when_v13_off)),
            retry_failed_sec=max(30.0, float(data.get("retry_failed_sec", cur.retry_failed_sec))),
        )
    except (TypeError, ValueError) as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    _save_auto_rms_config(cfg)
    return jsonify({"ok": True, "config": asdict(cfg)})


@app.route("/api/servers", methods=["GET"])
def api_servers_list():
    entries = _load_config()
    rows = []
    for e in entries:
        rows.append({
            "id": e.id,
            "host": _host_display(e.host),
            "label": e.label or _host_display(e.host),
            "added_at": e.added_at,
            "api_key_set": bool(e.api_key),
        })
    return jsonify({"ok": True, "servers": rows, "count": len(rows)})


@app.route("/api/servers", methods=["POST", "OPTIONS"])
def api_servers_add():
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized — set X-Admin-Key"}), 401
    data = request.get_json(silent=True) or {}
    try:
        host = _normalize_host(str(data.get("host") or ""))
    except ValueError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    label = str(data.get("label") or "").strip() or _host_display(host)
    api_key = str(data.get("api_key") or DEFAULT_MT5_API_KEY).strip()
    entries = _load_config()
    disp = _host_display(host)
    for e in entries:
        if _host_display(e.host) == disp:
            return jsonify({"ok": False, "error": f"server already configured: {disp}"}), 409
    entry = ServerEntry(
        id=str(uuid.uuid4()),
        host=host,
        label=label,
        api_key=api_key,
        added_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    )
    entries.append(entry)
    _save_config(entries)
    _schedule_journal_refresh()
    return jsonify({"ok": True, "server": {"id": entry.id, "host": disp, "label": label}})


def _entry_by_id(server_id: str) -> ServerEntry | None:
    for e in _load_config():
        if e.id == server_id:
            return e
    return None


def _preferred_ig_api_path(entry: ServerEntry) -> str:
    base = entry.host
    for ver in ("14", "13"):
        st, code, _ = _http_json(f"{base}/inverseGridV{ver}/status", entry.api_key)
        if isinstance(st, dict) and st.get("ok") and (
            st.get("orchestrator_running") or st.get("hedge_lock_active") or st.get("drain_stop_requested")
        ):
            return f"/inverseGridV{ver}"
    return "/inverseGridV13"


def _stop_both_grids(entry: ServerEntry, body: dict[str, Any] | None = None) -> dict[str, Any]:
    body = body if body is not None else {}
    r13 = _post_mt5_path(entry, "/inverseGridV13/stop", body)
    r14 = _post_mt5_path(entry, "/inverseGridV14/stop", body)
    if r13.get("ok") or r14.get("ok"):
        return {"ok": True, "v13": r13, "v14": r14, "host": entry.host, "label": entry.label}
    return r13 if r13.get("data") else r14


@app.route("/api/v13/stop-all", methods=["POST", "OPTIONS"])
def api_v13_stop_all():
    """Drain stop on every VPS — finish current grid, no new HA setups."""
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entries = _load_config()
    results = []
    ok_n = 0
    with ThreadPoolExecutor(max_workers=min(16, max(1, len(entries)))) as pool:
        futs = {pool.submit(_stop_both_grids, e): e for e in entries}
        for fut in as_completed(futs):
            r = fut.result()
            results.append(r)
            if r.get("ok"):
                ok_n += 1
    return jsonify({"ok": ok_n > 0, "success": ok_n, "total": len(entries), "results": results})


@app.route("/api/v13/stop-all-close", methods=["POST", "OPTIONS"])
def api_v13_stop_all_close():
    """Stop V1.3 and close basket immediately on every VPS."""
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entries = _load_config()
    results = []
    ok_n = 0
    body = {"close_basket": True}
    with ThreadPoolExecutor(max_workers=min(16, max(1, len(entries)))) as pool:
        futs = {pool.submit(_stop_both_grids, e, body): e for e in entries}
        for fut in as_completed(futs):
            r = fut.result()
            results.append(r)
            if r.get("ok"):
                ok_n += 1
    return jsonify({"ok": ok_n > 0, "success": ok_n, "total": len(entries), "results": results})


@app.route("/api/v13/start-all", methods=["POST", "OPTIONS"])
def api_v13_start_all():
    """Start V1.3 on each VPS using saved config (9090 Save settings required)."""
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entries = _load_config()
    results = []
    ok_n = 0
    with ThreadPoolExecutor(max_workers=min(16, max(1, len(entries)))) as pool:
        futs = {pool.submit(_post_mt5_path, e, "/inverseGridV13/start"): e for e in entries}
        for fut in as_completed(futs):
            r = fut.result()
            results.append(r)
            if r.get("ok"):
                ok_n += 1
    not_cfg = [
        r for r in results
        if not r.get("ok") and isinstance(r.get("data"), dict)
        and "not configured" in str(r["data"].get("error", "")).lower()
    ]
    return jsonify({
        "ok": ok_n > 0,
        "success": ok_n,
        "total": len(entries),
        "not_configured": len(not_cfg),
        "results": results,
        "hint": (
            "Configure each VPS on /manager/ (MT5 control) — V1.3 card → Save settings, then Start all here."
            if not_cfg else ""
        ),
    })


@app.route("/api/v14/start-all", methods=["POST", "OPTIONS"])
def api_v14_start_all():
    """Start V1.4 on each VPS using saved inverse_grid_v14_meta config."""
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entries = _load_config()
    results = []
    ok_n = 0
    with ThreadPoolExecutor(max_workers=min(16, max(1, len(entries)))) as pool:
        futs = {pool.submit(_post_mt5_path, e, "/inverseGridV14/start"): e for e in entries}
        for fut in as_completed(futs):
            r = fut.result()
            results.append(r)
            if r.get("ok"):
                ok_n += 1
    not_cfg = [
        r for r in results
        if not r.get("ok") and isinstance(r.get("data"), dict)
        and "not configured" in str(r["data"].get("error", "")).lower()
    ]
    return jsonify({
        "ok": ok_n > 0,
        "success": ok_n,
        "total": len(entries),
        "not_configured": len(not_cfg),
        "results": results,
        "hint": (
            "Configure each VPS on /manager/ — V1.4 card → Save settings, then Start V1.4 all."
            if not_cfg else ""
        ),
    })


@app.route("/api/hedge/lock-all", methods=["POST", "OPTIONS"])
def api_hedge_lock_all():
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entries = _load_config()
    results = []
    ok_n = 0
    with ThreadPoolExecutor(max_workers=min(16, max(1, len(entries)))) as pool:
        futs = {
            pool.submit(_post_mt5_path, e, f"{_preferred_ig_api_path(e)}/hedgeLock"): e for e in entries
        }
        for fut in as_completed(futs):
            r = fut.result()
            results.append(r)
            if r.get("ok"):
                ok_n += 1
    return jsonify({"ok": ok_n > 0, "success": ok_n, "total": len(entries), "results": results})


@app.route("/api/hedge/resume-all", methods=["POST", "OPTIONS"])
def api_hedge_resume_all():
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entries = _load_config()
    body = _hedge_resume_body_from_request()
    results = []
    ok_n = 0
    with ThreadPoolExecutor(max_workers=min(16, max(1, len(entries)))) as pool:
        futs = {
            pool.submit(_post_mt5_path, e, f"{_preferred_ig_api_path(e)}/hedgeResume", body or None): e
            for e in entries
        }
        for fut in as_completed(futs):
            r = fut.result()
            results.append(r)
            if r.get("ok"):
                ok_n += 1
    return jsonify({"ok": ok_n > 0, "success": ok_n, "total": len(entries), "results": results})


@app.route("/api/servers/<server_id>/v13-stop", methods=["POST", "OPTIONS"])
def api_server_v13_stop(server_id: str):
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entry = _entry_by_id(server_id)
    if not entry:
        return jsonify({"ok": False, "error": "not found"}), 404
    return jsonify(_stop_both_grids(entry))


@app.route("/api/servers/<server_id>/v13-stop-close", methods=["POST", "OPTIONS"])
def api_server_v13_stop_close(server_id: str):
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entry = _entry_by_id(server_id)
    if not entry:
        return jsonify({"ok": False, "error": "not found"}), 404
    return jsonify(_stop_both_grids(entry, {"close_basket": True}))


@app.route("/api/servers/<server_id>/v14-stop", methods=["POST", "OPTIONS"])
def api_server_v14_stop(server_id: str):
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entry = _entry_by_id(server_id)
    if not entry:
        return jsonify({"ok": False, "error": "not found"}), 404
    return jsonify(_post_mt5_path(entry, "/inverseGridV14/stop", {}))


@app.route("/api/servers/<server_id>/hedge-lock", methods=["POST", "OPTIONS"])
def api_server_hedge_lock(server_id: str):
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entry = _entry_by_id(server_id)
    if not entry:
        return jsonify({"ok": False, "error": "not found"}), 404
    return jsonify(_post_mt5_path(entry, f"{_preferred_ig_api_path(entry)}/hedgeLock"))


@app.route("/api/servers/<server_id>/hedge-resume", methods=["POST", "OPTIONS"])
def api_server_hedge_resume(server_id: str):
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entry = _entry_by_id(server_id)
    if not entry:
        return jsonify({"ok": False, "error": "not found"}), 404
    body = _hedge_resume_body_from_request()
    return jsonify(_post_mt5_path(entry, f"{_preferred_ig_api_path(entry)}/hedgeResume", body or None))


@app.route("/api/servers/<server_id>", methods=["DELETE", "OPTIONS"])
def api_servers_remove(server_id: str):
    if request.method == "OPTIONS":
        return "", 204
    if not _check_admin():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    entries = _load_config()
    new_list = [e for e in entries if e.id != server_id]
    if len(new_list) == len(entries):
        return jsonify({"ok": False, "error": "not found"}), 404
    _save_config(new_list)
    _schedule_journal_refresh()
    return jsonify({"ok": True, "removed": server_id})


@socketio.on("connect")
def ws_connect():
    _ensure_poll_thread()
    _ensure_journal_thread()
    emit("live_snapshot", _last_snapshot)
    with _journal_lock:
        days_map = dict(_journal_cache.get("days") or {})
    now_ist = datetime.now(IST)
    emit(
        "journal_update",
        journal_for_month(now_ist.year, now_ist.month, days_map),
    )
    emit("pnl_history", get_pnl_float_history_payload())
    emit("equity_history", get_equity_history_payload())


if __name__ == "__main__":
    # History JSON loads lazily on first /api/pnl-history or socket connect (lower boot RAM).
    _ensure_poll_thread()
    _ensure_journal_thread()
    print(f"[Accum] AlphaFX Accumulative Profit Dashboard on http://{HOST}:{PORT}")
    print(f"[Accum] Config: {CONFIG_PATH} | admin key env ACCUM_ADMIN_KEY")
    socketio.run(app, host=HOST, port=PORT, allow_unsafe_werkzeug=True)
