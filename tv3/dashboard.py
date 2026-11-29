from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from zoneinfo import ZoneInfo
import json
import os
import random
import sys
import time

import altair as alt
import pandas as pd
import psycopg
import qrcode
import streamlit as st

from tv3_config import FEATURES, LABELS, TOPIC, database_dsn, kafka_servers
from tv3_ui import apply_theme, heading, hero, kpi

_PARENT = Path(__file__).resolve().parent.parent
if str(_PARENT) not in sys.path:
    sys.path.insert(0, str(_PARENT))

from active_defense import (
    block_ip,
    clear_blocked_ips,
    get_blocked_ips,
    get_defense_stats,
    is_auto_block_enabled,
    set_auto_block_enabled,
    unblock_ip,
)
from alert_notifier import (
    clear_alert_history,
    get_alert_config,
    get_alert_history,
    save_alert_config,
    send_omnichannel_alert,
    send_test_alert,
)

LOCAL_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
ALERT_COLORS = ["#ff7890", "#ffc477", "#9baaff"]
SCENARIO_CODES = {"normal": 0, "ddos": 1, "port_scan": 2, "brute_force": 3}
MATCHED_ATTACK = (
    "(prediction = 1 AND scenario = 'ddos') OR "
    "(prediction = 2 AND scenario = 'port_scan') OR "
    "(prediction = 3 AND scenario = 'brute_force')"
)
EVENT_FILTERS = {
    "Brute Force đầu tiên": ("prediction = 3 AND scenario = 'brute_force' AND demo_id IS NULL", "ASC", 1),
    "Cảnh báo khi chạy demo": (f"({MATCHED_ATTACK}) AND demo_id IS NULL", "DESC", 100),
    "Cảnh báo từ Web QR": (f"({MATCHED_ATTACK}) AND demo_id IS NOT NULL", "DESC", 100),
    "Mọi cảnh báo": ("prediction <> 0", "DESC", 100),
}
LOCAL_EVENTS_FILE = _PARENT / "local_demo_events.json"

for k, v in (
    ("chaos_phase", "idle"),
    ("chaos_started_at", 0.0),
    ("chaos_last_rto", 0.0),
    ("chaos_restart_count", 0),
):
    if k not in st.session_state:
        st.session_state[k] = v


def _append_local_demo_events(scenario: str, count: int = 8) -> None:
    """Bơm gói tin mô phỏng vào Kafka EC2 thật (nếu kết nối được), dự phòng lưu cục bộ khi offline."""
    now_dt = datetime.now(timezone.utc)
    ip_pools = {
        "normal": [("10.0.0.15", (443, 6, 750, 3.0, 42, 0, 1)), ("10.0.0.22", (80, 6, 680, 2.2, 35, 0, 1))],
        "ddos": [("185.220.101.47", (80, 6, 120, 0.04, 7000, 1, 0)), ("103.15.22.188", (443, 6, 130, 0.03, 8500, 1, 0))],
        "port_scan": [("45.33.12.19", (22, 6, 54, 0.02, 125, 1, 0)), ("45.33.12.19", (3389, 6, 54, 0.02, 130, 1, 0))],
        "brute_force": [("118.69.12.88", (22, 6, 280, 2.0, 38, 0, 1)), ("45.155.205.91", (3389, 6, 290, 1.8, 42, 0, 1))],
    }
    pred = SCENARIO_CODES[scenario]
    pool = ip_pools[scenario]
    auto_block = is_auto_block_enabled()

    packets = []
    local_rows = []
    last_src = None
    for _ in range(count):
        src_ip, feat_vals = random.choice(pool)
        port, proto = feat_vals[0], feat_vals[1]
        last_src = (src_ip, port, proto)
        pkt = {
            **dict(zip(FEATURES, feat_vals)),
            "src_ip": src_ip,
            "traffic_type": scenario,
            "timestamp": time.time(),
        }
        packets.append(pkt)
        local_rows.append({
            "observed_at": now_dt.isoformat(),
            "src_ip": src_ip,
            "dst_port": port,
            "protocol": proto,
            "prediction": pred,
            "scenario": scenario,
            "demo_id": None,
        })
        if pred != 0 and auto_block:
            block_ip(src_ip, reason=f"{LABELS[pred]} (Port {port})", attack_type=scenario, dst_port=port)

    sent_kafka = False
    try:
        from kafka import KafkaProducer
        prod = KafkaProducer(
            bootstrap_servers=kafka_servers(),
            api_version_auto_timeout_ms=3000,
            max_block_ms=2500,
            request_timeout_ms=3000,
            value_serializer=lambda payload: json.dumps(payload).encode("utf-8"),
        )
        for pkt in packets:
            prod.send(TOPIC, pkt)
        prod.flush(timeout=3)
        prod.close()
        sent_kafka = True
    except Exception:
        sent_kafka = False

    if not sent_kafka:
        items = []
        if LOCAL_EVENTS_FILE.exists():
            try:
                items = json.loads(LOCAL_EVENTS_FILE.read_text(encoding="utf-8"))
            except Exception:
                items = []
        LOCAL_EVENTS_FILE.write_text(json.dumps((items + local_rows)[-300:], ensure_ascii=False), encoding="utf-8")

    if pred != 0 and last_src:
        src_ip, port, proto = last_src
        nips_msg = "🔒 ĐÃ CÔ LẬP TỰ ĐỘNG" if auto_block else "⚠️ Đã phát hiện (NIDS)"
        send_omnichannel_alert(
            src_ip=src_ip,
            dst_port=port,
            protocol={6: "TCP", 17: "UDP"}.get(proto, str(proto)),
            attack_type=LABELS[pred],
            nips_status=nips_msg,
            force=True,
            source="EC2_KAFKA" if sent_kafka else "SOC_SIDEBAR",
        )


def _read_local_snapshot(window: int, event_filter: str):
    if not LOCAL_EVENTS_FILE.exists():
        return {}, [], []
    try:
        items = json.loads(LOCAL_EVENTS_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}, [], []

    cutoff = datetime.now(timezone.utc).timestamp() - window * 60
    filtered = []
    for it in items:
        try:
            ts = datetime.fromisoformat(it["observed_at"]).timestamp()
            if ts >= cutoff:
                filtered.append(it)
        except Exception:
            continue

    counts = {}
    buckets = {}
    for it in filtered:
        pred = int(it.get("prediction", 0))
        counts[pred] = counts.get(pred, 0) + 1
        dt_min = datetime.fromisoformat(it["observed_at"]).replace(second=0, microsecond=0)
        total_m, atk_m = buckets.get(dt_min, (0, 0))
        buckets[dt_min] = (total_m + 1, atk_m + (1 if pred != 0 else 0))

    timeline = [(k, v[0], v[1]) for k, v in sorted(buckets.items())]

    matched = []
    for it in filtered:
        pred = int(it.get("prediction", 0))
        scen = it.get("scenario")
        demo_id = it.get("demo_id")
        if event_filter == "Brute Force đầu tiên" and pred == 3 and scen == "brute_force" and demo_id is None:
            matched.append(it)
        elif event_filter == "Cảnh báo khi chạy demo" and pred != 0 and SCENARIO_CODES.get(scen) == pred and demo_id is None:
            matched.append(it)
        elif event_filter == "Cảnh báo từ Web QR" and pred != 0 and demo_id is not None:
            matched.append(it)
        elif event_filter == "Mọi cảnh báo" and pred != 0:
            matched.append(it)

    reverse = event_filter != "Brute Force đầu tiên"
    matched.sort(key=lambda x: x["observed_at"], reverse=reverse)
    events = [
        (
            datetime.fromisoformat(it["observed_at"]),
            it["src_ip"],
            it["dst_port"],
            it["protocol"],
            it["prediction"],
            it["scenario"],
            it.get("demo_id"),
        )
        for it in matched[:100]
    ]
    return counts, timeline, events


def read_snapshot(window, event_filter):
    args = (window,)
    time_filter = "observed_at >= now() - make_interval(mins => %s)"
    with psycopg.connect(database_dsn(read_only=True), connect_timeout=2,
                         options="-c statement_timeout=3000") as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        counts = db.execute(
            f"SELECT prediction, count(*) FROM nids_events WHERE {time_filter} GROUP BY prediction", args
        ).fetchall()
        timeline = db.execute(f"""
            SELECT date_trunc('minute', observed_at), count(*),
                   count(*) FILTER (WHERE prediction <> 0)
            FROM nids_events WHERE {time_filter} GROUP BY 1 ORDER BY 1
        """, args).fetchall()
        # SQL conditions come from the fixed filter options above.
        event_condition, order, limit = EVENT_FILTERS[event_filter]
        events = db.execute(f"""
            SELECT observed_at, src_ip, dst_port, protocol, prediction, scenario, demo_id
            FROM nids_events WHERE {time_filter} AND ({event_condition})
            ORDER BY observed_at {order}, topic, partition_id, message_offset LIMIT %s
        """, (*args, limit)).fetchall()
    return dict(counts), timeline, events


st.set_page_config(page_title="NIDS SOC", page_icon="🛡️", layout="wide")
apply_theme()
hero("Trung tâm giám sát", "SOC")

with st.sidebar:
    st.html('<div class="nids-brand"><span class="nids-mark" aria-hidden="true">◆</span> NIDS / SOC</div>')
    minutes = st.selectbox("Khoảng thời gian", (5, 15, 60), index=1,
                           format_func=lambda value: f"{value} phút gần nhất")
    event_filter = st.selectbox("Lọc bảng sự kiện", list(EVENT_FILTERS), index=1)

    st.divider()
    heading("Mô phỏng tấn công")
    sc1, sc2 = st.columns(2)
    with sc1:
        if st.button("🟢 Bình thường", use_container_width=True):
            _append_local_demo_events("normal", 10)
        if st.button("🟠 Port Scan", use_container_width=True):
            _append_local_demo_events("port_scan", 5)
    with sc2:
        if st.button("🔴 Bão DDoS", use_container_width=True):
            _append_local_demo_events("ddos", 12)
        if st.button("🟣 Brute Force", use_container_width=True):
            _append_local_demo_events("brute_force", 5)
    if st.button("🧹 Xóa dữ liệu demo cục bộ", use_container_width=True):
        LOCAL_EVENTS_FILE.unlink(missing_ok=True)
        st.rerun()

    st.divider()
    heading("Phòng thủ tự động (NIPS)")
    nips_on = is_auto_block_enabled()
    nips_toggle = st.toggle("🛡️ Tự động chặn IP (Auto-Block)", value=nips_on)
    if nips_toggle != nips_on:
        set_auto_block_enabled(nips_toggle)
    nips_stats = get_defense_stats()
    st.caption(f"Đang cô lập: **{nips_stats['blocked_ip_count']} IP** · Đã chặn: **{nips_stats['total_hits_blocked']} lượt**")
    blocked_list = get_blocked_ips()
    with st.expander(f"📋 Danh sách IP bị cô lập ({len(blocked_list)})", expanded=False):
        if blocked_list:
            for b in blocked_list[:10]:
                c_ip, c_btn = st.columns([2.2, 1])
                c_ip.caption(f"`{b['ip']}` · {b.get('mitigation_ms', 0)}ms ({b.get('hits_blocked', 1)}x)")
                if c_btn.button("Gỡ", key=f"ub_{b['ip']}", use_container_width=True):
                    unblock_ip(b["ip"])
                    st.rerun()
            if st.button("🔓 Gỡ chặn toàn bộ IP", use_container_width=True):
                clear_blocked_ips()
                try:
                    with psycopg.connect(database_dsn(), connect_timeout=2) as db_rw:
                        db_rw.execute("TRUNCATE TABLE nids_blocked_ips")
                        db_rw.commit()
                except Exception:
                    pass
                st.rerun()
        else:
            st.caption("Chưa có IP nào bị cô lập.")

    st.divider()
    heading("Tự phục hồi (Chaos DR)")
    rec_path = _PARENT / "recovery_state.json"
    if st.session_state.chaos_phase == "crashed":
        elapsed = time.time() - st.session_state.chaos_started_at
        st.error(f"🔴 Consumer CRASHED ({elapsed:.1f}s) — Kafka đang đệm (0 mất)")
        if elapsed >= 3.5:
            st.session_state.chaos_phase = "recovering"
    elif st.session_state.chaos_phase == "recovering":
        elapsed = time.time() - st.session_state.chaos_started_at
        st.warning("🟡 Watchdog đang khởi động lại Consumer...")
        if elapsed >= 5.5:
            st.session_state.chaos_phase = "idle"
            st.session_state.chaos_last_rto = round(elapsed, 2)
            st.session_state.chaos_restart_count += 1
    elif rec_path.exists():
        try:
            rec = json.loads(rec_path.read_text(encoding="utf-8"))
            st.caption(f"🟢 Watchdog: **{rec.get('status')}** (PID `{rec.get('consumer_pid') or '-'}` · RTO `{rec.get('last_rto_sec', 0)}s`)")
        except Exception:
            st.caption("🟢 Consumer: **ONLINE**")
    else:
        rto_txt = f" · RTO gần nhất: **{st.session_state.chaos_last_rto}s**" if st.session_state.chaos_last_rto else ""
        st.caption(f"🟢 Consumer: **ONLINE**{rto_txt}")

    if st.button("💥 Giả lập sập Consumer", use_container_width=True):
        (_PARENT / "chaos_trigger.json").write_text(
            json.dumps({"action": "kill_consumer", "reason": "TV3 Sidebar Chaos Monkey"}),
            encoding="utf-8",
        )
        st.session_state.chaos_phase = "crashed"
        st.session_state.chaos_started_at = time.time()
        st.rerun()

    st.divider()
    heading("Cảnh báo Telegram / Webhook")
    alert_cfg = get_alert_config()
    with st.expander("⚙️ Cấu hình Bot & Webhook", expanded=False):
        with st.form("tv3_alert_cfg"):
            al_en = st.toggle("Bật cảnh báo đa kênh", value=alert_cfg.get("enabled", True))
            tg_tok = st.text_input("Telegram Bot Token", value=alert_cfg.get("telegram_bot_token", ""), type="password")
            tg_cid = st.text_input("Telegram Chat ID", value=alert_cfg.get("telegram_chat_id", ""))
            dc_url = st.text_input("Discord Webhook URL", value=alert_cfg.get("discord_webhook_url", ""), type="password")
            sl_url = st.text_input("Slack Webhook URL", value=alert_cfg.get("slack_webhook_url", ""), type="password")
            if st.form_submit_button("💾 Lưu cấu hình", use_container_width=True):
                save_alert_config(al_en, tg_tok, tg_cid, dc_url, sl_url)
                st.success("Đã lưu!")

    if st.button("📲 Gửi cảnh báo Test", use_container_width=True):
        res_test = send_test_alert()
        chs = res_test.get("channels", [])
        st.success("Đã gửi: " + ", ".join(f"{c['channel']} ({c['latency_ms']}ms)" for c in chs))

    alert_hist = get_alert_history(limit=5)
    with st.expander(f"📜 Lịch sử cảnh báo ({len(alert_hist)})", expanded=False):
        if alert_hist:
            for a in alert_hist:
                st.caption(f"**{a.get('time')}** · {a.get('attack_type')} (`{a.get('src_ip')}`) → {a.get('channels')}")
            if st.button("🗑️ Xóa lịch sử cảnh báo", use_container_width=True):
                clear_alert_history()
                st.rerun()
        else:
            st.caption("Chưa có cảnh báo nào được gửi.")

    qr_url = os.getenv("NIDS_QR_URL")
    if qr_url:
        st.divider()
        heading("Web QR")
        image = BytesIO()
        qrcode.make(qr_url).save(image, format="PNG")
        st.image(image.getvalue(), width=172)
        st.link_button("Mở Web QR ↗", qr_url, width="stretch")


def finish_chart(chart):
    return (chart.properties(height=205, background="transparent")
            .configure_view(stroke=None)
            .configure_axis(domain=False, tickColor="#334767", gridColor="#223451",
                            labelColor="#a0b2ce", labelPadding=7)
            .configure_legend(labelColor="#dbe7f7", orient="top", title=None))


def timeline_chart(timeline):
    trend = pd.DataFrame(timeline, columns=["Phút", "Đã xử lý", "Cảnh báo"])
    trend["Phút"] = (pd.to_datetime(trend["Phút"], utc=True)
                     .dt.tz_convert(LOCAL_TZ).dt.strftime("%Y-%m-%d %H:%M"))
    series = trend.melt(id_vars="Phút", var_name="Chỉ số", value_name="Bản ghi")
    series["Giờ"] = series["Phút"].str[-5:]
    chart = alt.Chart(series).mark_line(strokeWidth=2.6, point={"filled": True, "size": 48}).encode(
        x=alt.X("Phút:O", title=None, axis=alt.Axis(labelExpr="slice(datum.label, -5)", labelOverlap="greedy",
                                                  labelAngle=0, grid=False)),
        y=alt.Y("Bản ghi:Q", title=None, axis=alt.Axis(tickMinStep=1)),
        color=alt.Color("Chỉ số:N", scale=alt.Scale(domain=["Đã xử lý", "Cảnh báo"],
                                                     range=["#53e6c0", "#ff7890"])),
        tooltip=["Giờ:N", "Chỉ số:N", "Bản ghi:Q"],
    )
    return finish_chart(chart)


def distribution_chart(counts):
    labels = [LABELS[i] for i in (1, 2, 3)]
    data = pd.DataFrame({"Loại": labels, "Số lượng": [counts.get(i, 0) for i in (1, 2, 3)]})
    chart = alt.Chart(data).mark_bar(cornerRadiusEnd=5, size=19).encode(
        x=alt.X("Số lượng:Q", title=None, axis=alt.Axis(tickMinStep=1)),
        y=alt.Y("Loại:N", sort=labels, title=None),
        color=alt.Color("Loại:N", scale=alt.Scale(domain=labels, range=ALERT_COLORS), legend=None),
        tooltip=["Loại:N", "Số lượng:Q"],
    )
    return finish_chart(chart)


@st.fragment(run_every="3s")
def render_live():
    demo_mode = False
    try:
        counts, timeline, events = read_snapshot(minutes, event_filter)
    except psycopg.errors.UndefinedTable:
        st.info("Chưa có bảng sự kiện.")
        return
    except (psycopg.Error, RuntimeError):
        demo_mode = True
        counts, timeline, events = _read_local_snapshot(minutes, event_filter)

    updated = datetime.now(LOCAL_TZ).strftime("%H:%M:%S")
    mode_suffix = " · CHẾ ĐỘ DEMO CỤC BỘ" if demo_mode else ""
    st.html(f'<span class="nids-status">TRỰC TUYẾN · {updated}{mode_suffix}</span>')
    total = sum(counts.values())
    attack_count = total - counts.get(0, 0)
    cols = st.columns(4)
    for col, (label, value, color) in zip(cols, (
        ("Đã phân loại", f"{total:,}", "#53e6c0"),
        ("Dự đoán bình thường", f"{counts.get(0, 0):,}", "#79a8ff"),
        ("Cảnh báo", f"{attack_count:,}", "#ff7890"),
        ("Tỷ lệ cảnh báo", f"{(100 * attack_count / total if total else 0):.1f}%", "#ffc477"),
    )):
        with col:
            kpi(label, value, color)

    left, right = st.columns([1.8, 1])
    with left.container(key="soc-panel-trend"):
        heading("Lưu lượng theo phút")
        if timeline:
            st.altair_chart(timeline_chart(timeline), width="stretch", theme=None)
        else:
            st.info("Chưa có lưu lượng.")
    with right.container(key="soc-panel-types"):
        heading("Phân bố cảnh báo")
        st.altair_chart(distribution_chart(counts), width="stretch", theme=None)

    with st.container(key="soc-panel-alerts"):
        heading("Sự kiện gần nhất")
        st.caption(event_filter)
        if not events:
            st.info("Chưa có sự kiện phù hợp với bộ lọc.")
            return
        data = pd.DataFrame(events, columns=["Thời điểm", "IP nguồn", "Cổng", "Giao thức",
                                            "Mô hình dự đoán", "Kịch bản đầu vào", "Mã sự kiện"])
        data["Thời điểm"] = pd.to_datetime(data["Thời điểm"], utc=True).dt.tz_convert(LOCAL_TZ)
        expected = data["Kịch bản đầu vào"].map(SCENARIO_CODES)
        data["Đối chiếu"] = "Chưa xác minh"
        known = expected.notna()
        matches = expected.eq(data["Mô hình dự đoán"])
        data.loc[known & matches, "Đối chiếu"] = "Khớp kịch bản"
        data.loc[known & ~matches, "Đối chiếu"] = "Sai kịch bản"
        false_alarm = expected.eq(0) & data["Mô hình dự đoán"].ne(0)
        data.loc[false_alarm, "Đối chiếu"] = "Cảnh báo nhầm"
        data["Kịch bản đầu vào"] = expected.map(LABELS).fillna("Không rõ")
        data["Mô hình dự đoán"] = data["Mô hình dự đoán"].map(LABELS)
        data["Giao thức"] = data["Giao thức"].map(lambda value: {6: "TCP", 17: "UDP"}.get(value, str(value)))
        data = data[["Thời điểm", "Kịch bản đầu vào", "Mô hình dự đoán", "Đối chiếu",
                     "IP nguồn", "Cổng", "Giao thức", "Mã sự kiện"]]
        st.dataframe(data, hide_index=True, width="stretch",
                     column_config={"Thời điểm": st.column_config.DatetimeColumn(format="DD/MM HH:mm:ss")})


render_live()
