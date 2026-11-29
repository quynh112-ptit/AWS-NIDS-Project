"""Điện thoại gửi bản ghi mô phỏng vào Kafka bằng các nút đã định sẵn."""
from datetime import datetime, timezone
import hmac
import json
import os
from pathlib import Path
import sys
import threading
import time
import uuid

import streamlit as st
from kafka import KafkaProducer
from kafka.errors import KafkaError

from tv3_config import FEATURES, TOPIC, kafka_servers
from tv3_ui import apply_theme, heading, hero

_PARENT = Path(__file__).resolve().parent.parent
if str(_PARENT) not in sys.path:
    sys.path.insert(0, str(_PARENT))

from active_defense import block_ip, is_auto_block_enabled, is_ip_blocked, record_blocked_hit
from alert_notifier import send_omnichannel_alert

LOCAL_EVENTS_FILE = _PARENT / "local_demo_events.json"
SCENARIO_CODES = {"normal": 0, "ddos": 1, "port_scan": 2, "brute_force": 3}

SCENARIOS = {
    "Bình thường": ("normal", (443, 6, 750, 3, 42, 0, 1)),
    "DDoS": ("ddos", (80, 6, 120, 0.04, 7000, 1, 0)),
    "Port Scan": ("port_scan", (3306, 6, 54, 0.02, 125, 1, 0)),
    "Brute Force": ("brute_force", (22, 6, 280, 2, 38, 0, 1)),
}


@st.cache_resource
def publisher():
    return KafkaProducer(
        bootstrap_servers=kafka_servers(), acks="all",
        api_version_auto_timeout_ms=10000, max_block_ms=5000,
        request_timeout_ms=10000, retries=0,
        value_serializer=lambda payload: json.dumps(payload).encode("utf-8"),
    )


@st.cache_resource
def rate_gate():
    return threading.Lock(), [0.0]


def make_event(label):
    scenario, values = SCENARIOS[label]
    demo_id = uuid.uuid4().hex[:12]
    return {**dict(zip(FEATURES, values)), "src_ip": "192.0.2.3",
            "traffic_type": scenario, "demo_id": demo_id}


def _save_local_qr_event(event: dict):
    items = []
    if LOCAL_EVENTS_FILE.exists():
        try:
            items = json.loads(LOCAL_EVENTS_FILE.read_text(encoding="utf-8"))
        except Exception:
            items = []
    scen = event.get("traffic_type", "normal")
    items.append({
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "src_ip": event["src_ip"],
        "dst_port": int(event["dst_port"]),
        "protocol": int(event["protocol"]),
        "prediction": SCENARIO_CODES.get(scen, 0),
        "scenario": scen,
        "demo_id": event["demo_id"],
    })
    LOCAL_EVENTS_FILE.write_text(json.dumps(items[-300:], ensure_ascii=False), encoding="utf-8")


def main():
    st.set_page_config(page_title="NIDS QR Demo", page_icon="📲", layout="centered")
    apply_theme()
    hero("Mô phỏng lưu lượng", "QR DEMO")

    access_code = os.getenv("NIDS_QR_CODE", "")
    if len(access_code) < 12:
        st.info("Chưa cấu hình mã truy cập.")
        return

    with st.form("send_demo", clear_on_submit=True):
        heading("Kịch bản")
        label = st.radio("Kịch bản", tuple(SCENARIOS), horizontal=True, label_visibility="collapsed")
        entered = st.text_input("Mã truy cập", type="password", max_chars=128)
        send = st.form_submit_button("Gửi mô phỏng", type="primary", width="stretch")
    if not send:
        return
    if not hmac.compare_digest(entered.encode("utf-8"), access_code.encode("utf-8")):
        st.error("Mã truy cập không đúng.")
        return

    event = make_event(label)
    client_ip = event["src_ip"]
    existing_block = is_ip_blocked(client_ip)
    if existing_block:
        updated = record_blocked_hit(client_ip) or existing_block
        st.error(
            f"🔒 Kết nối từ IP {client_ip} đã bị hệ thống AWS NIPS phong tỏa! "
            f"(Lượt chặn #{updated.get('hits_blocked', 1)} · {updated.get('method')})"
        )
        return

    lock, next_send = rate_gate()
    with lock:
        now = time.monotonic()
        if now < next_send[0]:
            st.warning("Thử lại sau 3 giây.")
            return
        next_send[0] = now + 3

    sent_mode = "Kafka xác nhận"
    try:
        with st.spinner("Đang gửi…"):
            publisher().send(TOPIC, event).get(timeout=5)
    except (KafkaError, Exception):
        _save_local_qr_event(event)
        sent_mode = "Chế độ Demo cục bộ (Kafka EC2 đang tắt)"

    nips_status = "✅ An toàn"
    if event["traffic_type"] != "normal":
        nips_status = "⚠️ Đã phát hiện (NIDS)"
        if is_auto_block_enabled():
            res_blk = block_ip(
                ip=client_ip,
                reason=f"QR Demo: {label}",
                attack_type=event["traffic_type"],
                dst_port=event["dst_port"],
            )
            nips_status = f"🔒 ĐÃ CÔ LẬP ({res_blk['mitigation_ms']} ms)"
        send_omnichannel_alert(
            src_ip=client_ip,
            dst_port=event["dst_port"],
            protocol="TCP",
            attack_type=f"QR Demo: {label}",
            nips_status=nips_status,
            force=True,
            source="WEB_QR",
        )

    st.success(f"Đã gửi · {sent_mode}")
    if "ĐÃ CÔ LẬP" in nips_status:
        st.warning(f"🛡️ NIPS Auto-Block đã cô lập IP `{client_ip}`! Thử gửi lại để kiểm chứng tường lửa.")
    heading("Mã sự kiện")
    st.code(event["demo_id"], language=None)


if __name__ == "__main__":
    main()
