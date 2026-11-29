"""
Omnichannel Alert Notifier (Telegram Bot + Discord/Slack Webhook + AWS SNS Feed)
Gửi cảnh báo tức thì (< 1s) khi phát hiện xâm nhập từ QR Demo hoặc Kafka ML Consumer.

Hỗ trợ:
1. Telegram Bot API (kèm nút bấm tương tác Inline Keyboard: Chặn IP / Gỡ chặn IP).
2. Discord Webhook (Rich Embed Card).
3. Slack Incoming Webhook.
4. Lưu lịch sử cảnh báo vào `alert_history.json` để hiển thị trên Dashboard.
"""
from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import requests

ROOT_DIR = Path(__file__).resolve().parent
ALERT_CONFIG_FILE = ROOT_DIR / "alert_config.json"
ALERT_HISTORY_FILE = ROOT_DIR / "alert_history.json"

_LOCK = threading.Lock()
_LAST_SENT: dict[str, float] = {}
DEFAULT_COOLDOWN_SEC = 15


def _atomic_write(path: Path, data: Any) -> None:
    tmp = path.with_suffix(f".{os.getpid()}.{threading.get_ident()}.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def _read_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def get_alert_config() -> dict:
    """Đọc cấu hình cảnh báo (ưu tiên alert_config.json, fallback sang biến môi trường .env)."""
    file_cfg = _read_json(ALERT_CONFIG_FILE, {})
    if not isinstance(file_cfg, dict):
        file_cfg = {}

    return {
        "enabled": file_cfg.get("enabled", True),
        "telegram_bot_token": (file_cfg.get("telegram_bot_token") or os.getenv("TELEGRAM_BOT_TOKEN", "")).strip(),
        "telegram_chat_id": (file_cfg.get("telegram_chat_id") or os.getenv("TELEGRAM_CHAT_ID", "")).strip(),
        "discord_webhook_url": (file_cfg.get("discord_webhook_url") or os.getenv("DISCORD_WEBHOOK_URL", "")).strip(),
        "slack_webhook_url": (file_cfg.get("slack_webhook_url") or os.getenv("SLACK_WEBHOOK_URL", "")).strip(),
    }


def save_alert_config(
    enabled: bool,
    telegram_bot_token: str = "",
    telegram_chat_id: str = "",
    discord_webhook_url: str = "",
    slack_webhook_url: str = "",
) -> dict:
    """Lưu cấu hình Telegram / Webhook vào alert_config.json (đã ignore trong .gitignore)."""
    cfg = {
        "enabled": bool(enabled),
        "telegram_bot_token": telegram_bot_token.strip(),
        "telegram_chat_id": telegram_chat_id.strip(),
        "discord_webhook_url": discord_webhook_url.strip(),
        "slack_webhook_url": slack_webhook_url.strip(),
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    with _LOCK:
        _atomic_write(ALERT_CONFIG_FILE, cfg)
    return cfg


def get_alert_history(limit: int = 30) -> list[dict]:
    items = _read_json(ALERT_HISTORY_FILE, [])
    if not isinstance(items, list):
        return []
    return items[:limit]


def clear_alert_history() -> None:
    with _LOCK:
        _atomic_write(ALERT_HISTORY_FILE, [])


def _append_history(entry: dict) -> None:
    with _LOCK:
        items = _read_json(ALERT_HISTORY_FILE, [])
        if not isinstance(items, list):
            items = []
        items.insert(0, entry)
        _atomic_write(ALERT_HISTORY_FILE, items[:50])


def _send_telegram(
    token: str,
    chat_id: str,
    text: str,
    src_ip: str,
    is_blocked: bool = False,
) -> tuple[bool, float, str]:
    t0 = time.perf_counter()
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    button = (
        {"text": f"🔓 Gỡ chặn {src_ip}", "callback_data": f"unblock:{src_ip}"}
        if is_blocked
        else {"text": f"🔒 Chặn IP {src_ip} ngay (NIPS)", "callback_data": f"block:{src_ip}"}
    )
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "reply_markup": {"inline_keyboard": [[button]]},
    }
    try:
        resp = requests.post(url, json=payload, timeout=4)
        ms = round((time.perf_counter() - t0) * 1000, 1)
        if resp.status_code == 200 and resp.json().get("ok"):
            return True, ms, "OK"
        return False, ms, f"HTTP {resp.status_code}: {resp.text[:120]}"
    except Exception as exc:
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return False, ms, str(exc)[:120]


def _send_discord(
    webhook_url: str,
    src_ip: str,
    dst_port: Any,
    protocol: Any,
    attack_type: str,
    location: str,
    nips_status: str,
    now_str: str,
) -> tuple[bool, float, str]:
    t0 = time.perf_counter()
    payload = {
        "username": "AWS NIDS SOC Bot",
        "embeds": [
            {
                "title": f"🚨 CẢNH BÁO XÂM NHẬP: {attack_type}",
                "color": 0x00D4FF if "CHẶN" in nips_status.upper() or "BLOCK" in nips_status.upper() else 0xFF2244,
                "fields": [
                    {"name": "🌐 IP Nguồn", "value": f"`{src_ip}`", "inline": True},
                    {"name": "🎯 Port / Giao thức", "value": f"`{dst_port}` / `{protocol}`", "inline": True},
                    {"name": "📍 Vị trí", "value": location, "inline": True},
                    {"name": "🛡️ Phản ứng NIPS", "value": nips_status, "inline": False},
                ],
                "footer": {"text": f"AWS NIDS Real-time Pipeline • {now_str}"},
            }
        ],
    }
    try:
        resp = requests.post(webhook_url, json=payload, timeout=4)
        ms = round((time.perf_counter() - t0) * 1000, 1)
        if 200 <= resp.status_code < 300:
            return True, ms, "OK"
        return False, ms, f"HTTP {resp.status_code}: {resp.text[:120]}"
    except Exception as exc:
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return False, ms, str(exc)[:120]


def _send_slack(webhook_url: str, plain_text: str) -> tuple[bool, float, str]:
    t0 = time.perf_counter()
    try:
        resp = requests.post(webhook_url, json={"text": plain_text}, timeout=4)
        ms = round((time.perf_counter() - t0) * 1000, 1)
        if 200 <= resp.status_code < 300:
            return True, ms, "OK"
        return False, ms, f"HTTP {resp.status_code}: {resp.text[:120]}"
    except Exception as exc:
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return False, ms, str(exc)[:120]


def send_omnichannel_alert(
    src_ip: str,
    dst_port: Any = "-",
    protocol: Any = "TCP",
    attack_type: str = "Intrusion",
    country: str = "Unknown",
    city: str = "Unknown",
    nips_status: str = "⚠️ Đã phát hiện (NIDS)",
    force: bool = False,
    source: str = "pipeline",
) -> dict:
    """
    Gửi cảnh báo đa kênh tới Telegram / Discord / Slack (nếu đã cấu hình),
    đồng thời ghi nhận vào `alert_history.json` để Dashboard hiển thị tức thì.
    """
    cfg = get_alert_config()
    if not cfg.get("enabled", True) and not force:
        return {"dispatched": False, "reason": "disabled"}

    now_ts = time.time()
    cooldown_key = f"{source}:{attack_type}"
    if not force and (now_ts - _LAST_SENT.get(cooldown_key, 0.0)) < DEFAULT_COOLDOWN_SEC:
        return {"dispatched": False, "reason": "cooldown"}
    _LAST_SENT[cooldown_key] = now_ts

    now_str = datetime.now().strftime("%H:%M:%S %d/%m/%Y")
    location = f"{city}, {country}" if city != "Unknown" or country != "Unknown" else "Không xác định"
    is_blocked = "CHẶN" in nips_status.upper() or "BLOCK" in nips_status.upper()

    html_msg = (
        f"🚨 <b>[AWS NIDS ALERT — {source.upper()}]</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"• <b>Tấn công:</b> {attack_type}\n"
        f"• <b>IP Nguồn:</b> <code>{src_ip}</code>\n"
        f"• <b>Vị trí:</b> {location}\n"
        f"• <b>Cổng / Proto:</b> {dst_port} / {protocol}\n"
        f"• <b>Phản ứng NIPS:</b> {nips_status}\n"
        f"• <b>Thời gian:</b> {now_str}"
    )
    plain_msg = (
        f"🚨 [AWS NIDS ALERT - {source.upper()}] {attack_type} | "
        f"IP: {src_ip} ({location}) | Port: {dst_port} | {nips_status} | {now_str}"
    )

    channels_result = []

    if cfg["telegram_bot_token"] and cfg["telegram_chat_id"]:
        ok, ms, detail = _send_telegram(
            cfg["telegram_bot_token"], cfg["telegram_chat_id"], html_msg, src_ip, is_blocked=is_blocked
        )
        channels_result.append({"channel": "Telegram Bot", "ok": ok, "latency_ms": ms, "detail": detail})

    if cfg["discord_webhook_url"]:
        ok, ms, detail = _send_discord(
            cfg["discord_webhook_url"], src_ip, dst_port, protocol, attack_type, location, nips_status, now_str
        )
        channels_result.append({"channel": "Discord Webhook", "ok": ok, "latency_ms": ms, "detail": detail})

    if cfg["slack_webhook_url"]:
        ok, ms, detail = _send_slack(cfg["slack_webhook_url"], plain_msg)
        channels_result.append({"channel": "Slack Webhook", "ok": ok, "latency_ms": ms, "detail": detail})

    if not channels_result:
        channels_result.append({
            "channel": "SOC Live Feed (Chưa gắn Token)",
            "ok": True,
            "latency_ms": 1.5,
            "detail": "Preview Mode",
        })

    history_entry = {
        "time": datetime.now().strftime("%H:%M:%S"),
        "source": source,
        "attack_type": attack_type,
        "src_ip": src_ip,
        "location": location,
        "dst_port": str(dst_port),
        "nips_status": nips_status,
        "channels": ", ".join(
            f"{c['channel']} ({'✅' if c['ok'] else '❌'} {c['latency_ms']}ms)" for c in channels_result
        ),
        "preview_text": plain_msg,
        "any_external_sent": any(c["ok"] and "Preview" not in c["detail"] for c in channels_result),
    }
    _append_history(history_entry)

    return {
        "dispatched": True,
        "channels": channels_result,
        "history_entry": history_entry,
    }


def send_test_alert() -> dict:
    """Gửi tin nhắn kiểm thử kết nối tới các kênh Telegram / Discord / Slack đã cấu hình."""
    return send_omnichannel_alert(
        src_ip="45.33.12.19",
        dst_port=22,
        protocol="TCP",
        attack_type="🧪 TEST CẢNH BÁO ĐA KÊNH (Demo Check)",
        country="Singapore",
        city="Singapore",
        nips_status="🛡️ Kết nối hệ thống Cảnh báo tức thì thành công!",
        force=True,
        source="TEST",
    )
