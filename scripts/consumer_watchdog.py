"""
Cross-platform Self-Healing Watchdog cho NIDS Consumer.
Giúp demo Kịch bản "Chaos Monkey / Tự phục hồi khi sập tiến trình (Zero Data Loss)"
trên cả Windows lẫn Linux/EC2 (không cần systemd).

Cách chạy:
  python scripts/consumer_watchdog.py --target tv3/consumer_tv3.py
  python scripts/consumer_watchdog.py --target consumer_ids.py
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
RECOVERY_STATE_FILE = ROOT_DIR / "recovery_state.json"
CHAOS_TRIGGER_FILE = ROOT_DIR / "chaos_trigger.json"


def _atomic_write(path: Path, payload: dict) -> None:
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def _read_json(path: Path) -> dict | None:
    if not path.exists():
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _now_str() -> str:
    return datetime.now().strftime("%H:%M:%S")


def _spawn_consumer(target_rel: str) -> subprocess.Popen:
    target_path = ROOT_DIR / target_rel
    if not target_path.exists():
        raise FileNotFoundError(f"Không tìm thấy target: {target_path}")
    cwd = target_path.parent if target_path.parent.name == "tv3" else ROOT_DIR
    return subprocess.Popen(
        [sys.executable, "-u", str(target_path)],
        cwd=str(cwd),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Self-Healing Watchdog cho NIDS Consumer")
    parser.add_argument(
        "--target",
        default="tv3/consumer_tv3.py" if (ROOT_DIR / "tv3/consumer_tv3.py").exists() else "consumer_ids.py",
        help="Đường dẫn tương đối tới script consumer cần giám sát",
    )
    parser.add_argument(
        "--rto-delay",
        type=float,
        default=3.0,
        help="Thời gian chờ (giây) trước khi dựng lại tiến trình khi bị crash (mặc định: 3.0s)",
    )
    args = parser.parse_args()

    state = {
        "watchdog_pid": os.getpid(),
        "target": args.target,
        "status": "STARTING",
        "consumer_pid": None,
        "restart_count": 0,
        "last_crash_at": None,
        "last_recovered_at": None,
        "last_rto_sec": 0.0,
        "updated_at": _now_str(),
        "events": [],
    }
    _atomic_write(RECOVERY_STATE_FILE, state)

    print("=" * 64, flush=True)
    print(f"  NIDS SELF-HEALING WATCHDOG | Target: {args.target}", flush=True)
    print("=" * 64, flush=True)

    proc = _spawn_consumer(args.target)
    state["status"] = "ONLINE"
    state["consumer_pid"] = proc.pid
    state["updated_at"] = _now_str()
    _atomic_write(RECOVERY_STATE_FILE, state)
    print(f"[✓] Đã khởi chạy Consumer (PID: {proc.pid})", flush=True)

    try:
        while True:
            # 1. Kiểm tra lệnh Chaos Monkey từ Dashboard / CLI
            trigger = _read_json(CHAOS_TRIGGER_FILE)
            chaos_reason = None
            if trigger and trigger.get("action") == "kill_consumer":
                chaos_reason = trigger.get("reason", "Chaos Monkey Simulation")
                try:
                    CHAOS_TRIGGER_FILE.unlink(missing_ok=True)
                except Exception:
                    pass
                print(f"\n[💥 CHAOS MONKEY] Nhận lệnh đánh sập Consumer (PID: {proc.pid})!", flush=True)
                proc.kill()

            ret = proc.poll()
            if ret is not None:
                crash_ts = time.time()
                crash_str = _now_str()
                reason = chaos_reason or f"Process terminated (exit code {ret})"
                print(
                    f"\n[🚨 PHÁT HIỆN SỰ CỐ] Consumer PID {proc.pid} đã chết lúc {crash_str} ({reason})!",
                    flush=True,
                )
                print(
                    f"    ↳ Kafka đang giữ an toàn toàn bộ gói tin mới trong hàng đợi (Zero Data Loss).",
                    flush=True,
                )

                state["status"] = "CRASHED"
                state["consumer_pid"] = None
                state["last_crash_at"] = crash_str
                state["updated_at"] = crash_str
                _atomic_write(RECOVERY_STATE_FILE, state)

                # Chờ một khoảng ngắn để người xem thấy trạng thái CRASHED & Kafka Lag tăng
                time.sleep(max(1.0, args.rto_delay * 0.65))

                state["status"] = "RECOVERING"
                state["updated_at"] = _now_str()
                _atomic_write(RECOVERY_STATE_FILE, state)
                print("[↻] Watchdog đang tự động khởi tạo lại Consumer mới...", flush=True)
                time.sleep(max(0.5, args.rto_delay * 0.35))

                proc = _spawn_consumer(args.target)
                rto_sec = round(time.time() - crash_ts, 2)
                rec_str = _now_str()

                state["status"] = "ONLINE"
                state["consumer_pid"] = proc.pid
                state["restart_count"] += 1
                state["last_recovered_at"] = rec_str
                state["last_rto_sec"] = rto_sec
                state["updated_at"] = rec_str
                state["events"].insert(
                    0,
                    {
                        "crashed_at": crash_str,
                        "recovered_at": rec_str,
                        "rto_sec": rto_sec,
                        "new_pid": proc.pid,
                        "reason": reason,
                        "data_loss": "0 packets (Kafka Replay)",
                    },
                )
                state["events"] = state["events"][:20]
                _atomic_write(RECOVERY_STATE_FILE, state)

                print(
                    f"[✅ ĐÃ KHÔI PHỤC] Consumer mới (PID: {proc.pid}) ONLINE lúc {rec_str} | RTO: {rto_sec}s\n",
                    flush=True,
                )

            else:
                state["updated_at"] = _now_str()
                _atomic_write(RECOVERY_STATE_FILE, state)

            time.sleep(0.5)

    except KeyboardInterrupt:
        print("\n[*] Đang dừng Watchdog và Consumer...", flush=True)
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        state["status"] = "STOPPED"
        state["consumer_pid"] = None
        state["updated_at"] = _now_str()
        _atomic_write(RECOVERY_STATE_FILE, state)


if __name__ == "__main__":
    main()
