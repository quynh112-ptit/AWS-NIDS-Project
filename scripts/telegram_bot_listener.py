"""
Telegram Interactive Bot Listener (ChatOps cho NIDS/NIPS)
Lắng nghe nút bấm Inline Keyboard trên tin nhắn cảnh báo Telegram ("🔒 Chặn IP ngay" / "🔓 Gỡ chặn IP")
và các lệnh điều khiển từ xa (/status, /blocked, /unblock_all).

Cách chạy:
  python scripts/telegram_bot_listener.py
(Yêu cầu đã điền TELEGRAM_BOT_TOKEN trong .env hoặc trong Dashboard Sidebar)
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

import requests

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from active_defense import block_ip, clear_blocked_ips, get_blocked_ips, get_defense_stats, unblock_ip
from alert_notifier import get_alert_config


def _tg_post(token: str, method: str, payload: dict) -> dict | None:
    try:
        r = requests.post(f"https://api.telegram.org/bot{token}/{method}", json=payload, timeout=15)
        if r.status_code == 200:
            return r.json()
    except Exception:
        pass
    return None


def _handle_callback(token: str, cb: dict) -> None:
    cb_id = cb.get("id")
    data = cb.get("data", "")
    msg = cb.get("message", {})
    chat_id = msg.get("chat", {}).get("id")

    if data.startswith("block:"):
        ip = data.split(":", 1)[1]
        res = block_ip(ip, reason="Blocked via Telegram ChatOps", attack_type="telegram_action")
        _tg_post(token, "answerCallbackQuery", {
            "callback_query_id": cb_id,
            "text": f"🔒 Đã cô lập IP {ip} ({res['mitigation_ms']}ms)!",
            "show_alert": False,
        })
        if chat_id:
            _tg_post(token, "sendMessage", {
                "chat_id": chat_id,
                "text": f"🛡️ <b>[ChatOps NIPS]</b> Đã chặn IP <code>{ip}</code> trong <b>{res['mitigation_ms']} ms</b> ({res['method']}).",
                "parse_mode": "HTML",
            })
    elif data.startswith("unblock:"):
        ip = data.split(":", 1)[1]
        ok = unblock_ip(ip)
        _tg_post(token, "answerCallbackQuery", {
            "callback_query_id": cb_id,
            "text": f"🔓 Đã gỡ chặn IP {ip}" if ok else f"IP {ip} không nằm trong danh sách chặn",
        })
        if chat_id:
            _tg_post(token, "sendMessage", {
                "chat_id": chat_id,
                "text": f"🔓 <b>[ChatOps NIPS]</b> Đã gỡ phong tỏa IP <code>{ip}</code>.",
                "parse_mode": "HTML",
            })


def _handle_command(token: str, message: dict) -> None:
    chat_id = message.get("chat", {}).get("id")
    text = (message.get("text") or "").strip()
    if not chat_id or not text.startswith("/"):
        return

    cmd = text.split()[0].lower()
    if cmd in ("/start", "/help"):
        reply = (
            "🛡️ <b>AWS NIDS ChatOps Bot</b>\n"
            "• /status — Xem trạng thái NIPS & số IP đang bị chặn\n"
            "• /blocked — Liệt kê danh sách IP đang bị cô lập\n"
            "• /unblock_all — Gỡ phong tỏa toàn bộ IP"
        )
    elif cmd == "/status":
        st = get_defense_stats()
        reply = (
            f"📊 <b>Trạng thái AWS NIDS/NIPS</b>\n"
            f"• Auto-Block: <b>{'BẬT' if st['auto_block_enabled'] else 'TẮT'}</b>\n"
            f"• IP đang cô lập: <b>{st['blocked_ip_count']}</b>\n"
            f"• Tổng lượt đánh chặn: <b>{st['total_hits_blocked']}</b>\n"
            f"• MTTR trung bình: <b>{st['avg_mitigation_ms']} ms</b>"
        )
    elif cmd == "/blocked":
        items = get_blocked_ips()
        if not items:
            reply = "✅ Danh sách phong tỏa hiện đang trống."
        else:
            lines = [f"• <code>{b['ip']}</code> — {b['reason']} ({b['hits_blocked']} hits)" for b in items[:15]]
            reply = "🔒 <b>Danh sách IP đang bị cô lập:</b>\n" + "\n".join(lines)
    elif cmd == "/unblock_all":
        cnt = clear_blocked_ips()
        reply = f"🧹 Đã gỡ phong tỏa toàn bộ <b>{cnt}</b> IP."
    else:
        return

    _tg_post(token, "sendMessage", {"chat_id": chat_id, "text": reply, "parse_mode": "HTML"})


def main() -> None:
    print("=" * 60, flush=True)
    print("  AWS NIDS Telegram ChatOps Listener", flush=True)
    print("=" * 60, flush=True)

    offset = 0
    while True:
        cfg = get_alert_config()
        token = cfg.get("telegram_bot_token", "")
        if not token:
            print("[!] Chưa cấu hình TELEGRAM_BOT_TOKEN. Đang chờ cấu hình...", flush=True)
            time.sleep(5)
            continue

        try:
            resp = requests.get(
                f"https://api.telegram.org/bot{token}/getUpdates",
                params={"timeout": 20, "offset": offset},
                timeout=25,
            )
            if resp.status_code != 200:
                time.sleep(3)
                continue
            updates = resp.json().get("result", [])
            for upd in updates:
                offset = max(offset, upd["update_id"] + 1)
                if "callback_query" in upd:
                    _handle_callback(token, upd["callback_query"])
                elif "message" in upd:
                    _handle_command(token, upd["message"])
        except KeyboardInterrupt:
            print("\n[*] Đã dừng Telegram Listener.")
            break
        except Exception as exc:
            print(f"[!] Lỗi polling Telegram: {exc}", flush=True)
            time.sleep(3)


if __name__ == "__main__":
    main()
