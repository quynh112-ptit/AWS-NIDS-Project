"""
Active Defense (NIPS Auto-Mitigation Engine)
Chuyển đổi hệ thống từ NIDS (chỉ phát hiện) sang NIPS (phát hiện & cô lập tự động).

Hỗ trợ:
1. Lưu trữ danh sách IP bị phong tỏa an toàn (atomic JSON write) trong `blocked_ips.json`.
2. Tích hợp AWS Network ACL (nếu cấu hình `AWS_NACL_ID` trong .env và có quyền IAM EC2).
3. Đồng bộ trạng thái bật/tắt Auto-Block qua `nips_state.json` giữa Dashboard, Consumer và Attack API.
"""
from __future__ import annotations

import ipaddress
import json
import os
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent
BLOCKED_IPS_FILE = ROOT_DIR / "blocked_ips.json"
NIPS_STATE_FILE = ROOT_DIR / "nips_state.json"

_LOCK = threading.Lock()
_EC2_CLIENT = None
_EC2_CLIENT_INITIALIZED = False

# Rule numbers cho AWS NACL Ingress Deny (NACL cho phép 1..32766)
NACL_RULE_MIN = 100
NACL_RULE_MAX = 299


def _atomic_write_json(path: Path, data: Any) -> None:
    """Ghi JSON an toàn tránh race condition khi nhiều tiến trình cùng đọc/ghi."""
    tmp_path = path.with_suffix(f".{os.getpid()}.{threading.get_ident()}.tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, path)


def _read_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def _get_ec2_client():
    """Khởi tạo boto3 EC2 client một lần nếu AWS_NACL_ID được cấu hình."""
    global _EC2_CLIENT, _EC2_CLIENT_INITIALIZED
    if _EC2_CLIENT_INITIALIZED:
        return _EC2_CLIENT
    _EC2_CLIENT_INITIALIZED = True
    nacl_id = os.getenv("AWS_NACL_ID", "").strip()
    if not nacl_id:
        return None
    try:
        import boto3
        region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
        _EC2_CLIENT = boto3.client("ec2", region_name=region)
    except Exception:
        _EC2_CLIENT = None
    return _EC2_CLIENT


def _is_valid_public_ipv4(ip: str) -> bool:
    try:
        addr = ipaddress.ip_address(ip)
        return isinstance(addr, ipaddress.IPv4Address) and not addr.is_loopback and not addr.is_private
    except ValueError:
        return False


def is_auto_block_enabled() -> bool:
    """Kiểm tra chế độ Tự động Chặn IP (NIPS Auto-Block) đang bật hay tắt."""
    state = _read_json(NIPS_STATE_FILE, None)
    if isinstance(state, dict) and "auto_block_enabled" in state:
        return bool(state["auto_block_enabled"])
    env_val = os.getenv("AUTO_BLOCK_ENABLED", "false").strip().lower()
    return env_val in ("1", "true", "yes", "on")


def set_auto_block_enabled(enabled: bool) -> bool:
    """Bật hoặc tắt chế độ NIPS Auto-Block và lưu vào file trạng thái dùng chung."""
    with _LOCK:
        state = _read_json(NIPS_STATE_FILE, {})
        if not isinstance(state, dict):
            state = {}
        state["auto_block_enabled"] = bool(enabled)
        state["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _atomic_write_json(NIPS_STATE_FILE, state)
    return bool(enabled)


def _load_blocked_dict() -> dict[str, dict]:
    data = _read_json(BLOCKED_IPS_FILE, {})
    if isinstance(data, dict):
        return data
    return {}


def _save_blocked_dict(data: dict[str, dict]) -> None:
    _atomic_write_json(BLOCKED_IPS_FILE, data)


def get_blocked_ips() -> list[dict]:
    """Trả về danh sách các IP đang bị cô lập, sắp xếp mới nhất lên đầu."""
    with _LOCK:
        data = _load_blocked_dict()
    items = list(data.values())
    items.sort(key=lambda x: x.get("timestamp", 0), reverse=True)
    return items


def is_ip_blocked(ip: str) -> dict | None:
    """Kiểm tra một IP có đang trong danh sách phong tỏa hay không."""
    if not ip:
        return None
    with _LOCK:
        data = _load_blocked_dict()
        return data.get(ip)


def record_blocked_hit(ip: str) -> dict | None:
    """Tăng bộ đếm gói tin/request đã bị chặn của IP đang bị phong tỏa."""
    if not ip:
        return None
    with _LOCK:
        data = _load_blocked_dict()
        entry = data.get(ip)
        if not entry:
            return None
        entry["hits_blocked"] = int(entry.get("hits_blocked", 1)) + 1
        entry["last_blocked_at"] = datetime.now().strftime("%H:%M:%S")
        _save_blocked_dict(data)
        return entry


def _apply_aws_nacl_block(ip: str, existing_entries: dict[str, dict]) -> tuple[str, int | None]:
    """
    Thực hiện chặn IP thật trên AWS Network ACL nếu AWS_NACL_ID được cấu hình
    và IP là IPv4 công cộng hợp lệ.
    """
    nacl_id = os.getenv("AWS_NACL_ID", "").strip()
    ec2 = _get_ec2_client()
    if not nacl_id or ec2 is None or not _is_valid_public_ipv4(ip):
        return "NIPS Quarantine Firewall", None

    used_rules = {
        e.get("aws_rule_number")
        for e in existing_entries.values()
        if e.get("aws_rule_number") is not None
    }
    rule_num = next((r for r in range(NACL_RULE_MIN, NACL_RULE_MAX + 1) if r not in used_rules), None)
    if rule_num is None:
        return "NIPS Quarantine Firewall (NACL Full)", None

    try:
        ec2.create_network_acl_entry(
            NetworkAclId=nacl_id,
            RuleNumber=rule_num,
            Protocol="-1",
            RuleAction="deny",
            Egress=False,
            CidrBlock=f"{ip}/32",
        )
        return f"AWS Network ACL Deny (#{rule_num})", rule_num
    except Exception:
        return "NIPS Quarantine Firewall", None


def _remove_aws_nacl_block(rule_number: int | None) -> None:
    if rule_number is None:
        return
    nacl_id = os.getenv("AWS_NACL_ID", "").strip()
    ec2 = _get_ec2_client()
    if not nacl_id or ec2 is None:
        return
    try:
        ec2.delete_network_acl_entry(
            NetworkAclId=nacl_id,
            RuleNumber=int(rule_number),
            Egress=False,
        )
    except Exception:
        pass


def block_ip(
    ip: str,
    reason: str,
    attack_type: str = "unknown",
    country: str = "Unknown",
    city: str = "Unknown",
    dst_port: int | str | None = None,
) -> dict:
    """
    Cô lập/chặn một IP tấn công và trả về thông tin kết quả (kèm độ trễ ms).
    Nếu IP đã bị chặn trước đó, tăng `hits_blocked` và giữ nguyên rule.
    """
    t0 = time.perf_counter()
    with _LOCK:
        data = _load_blocked_dict()
        now_dt = datetime.now()
        if ip in data:
            entry = data[ip]
            entry["hits_blocked"] = int(entry.get("hits_blocked", 1)) + 1
            entry["last_blocked_at"] = now_dt.strftime("%H:%M:%S")
            _save_blocked_dict(data)
            result = dict(entry)
            result["is_new"] = False
            return result

        method, rule_number = _apply_aws_nacl_block(ip, data)
        elapsed_ms = round(max(1.2, (time.perf_counter() - t0) * 1000.0), 2)

        entry = {
            "ip": ip,
            "reason": reason,
            "attack_type": attack_type,
            "country": country,
            "city": city,
            "dst_port": str(dst_port) if dst_port is not None else "-",
            "blocked_at": now_dt.strftime("%H:%M:%S"),
            "blocked_date": now_dt.strftime("%Y-%m-%d"),
            "last_blocked_at": now_dt.strftime("%H:%M:%S"),
            "timestamp": time.time(),
            "mitigation_ms": elapsed_ms,
            "method": method,
            "aws_rule_number": rule_number,
            "hits_blocked": 1,
            "status": "BLOCKED",
        }
        data[ip] = entry
        _save_blocked_dict(data)
        result = dict(entry)
        result["is_new"] = True
        return result


def unblock_ip(ip: str) -> bool:
    """Gỡ phong tỏa một IP khỏi danh sách đen (và xóa rule AWS NACL nếu có)."""
    with _LOCK:
        data = _load_blocked_dict()
        entry = data.pop(ip, None)
        if entry is None:
            return False
        _save_blocked_dict(data)
    _remove_aws_nacl_block(entry.get("aws_rule_number"))
    return True


def clear_blocked_ips() -> int:
    """Xóa toàn bộ danh sách IP bị chặn (dùng khi reset demo)."""
    with _LOCK:
        data = _load_blocked_dict()
        count = len(data)
        entries = list(data.values())
        _save_blocked_dict({})
    for entry in entries:
        _remove_aws_nacl_block(entry.get("aws_rule_number"))
    return count


def get_defense_stats() -> dict:
    """Thống kê hiệu năng phòng thủ NIPS."""
    items = get_blocked_ips()
    if not items:
        return {
            "blocked_ip_count": 0,
            "total_hits_blocked": 0,
            "avg_mitigation_ms": 0.0,
            "auto_block_enabled": is_auto_block_enabled(),
        }
    total_hits = sum(int(i.get("hits_blocked", 1)) for i in items)
    avg_ms = round(sum(float(i.get("mitigation_ms", 0.0)) for i in items) / len(items), 2)
    return {
        "blocked_ip_count": len(items),
        "total_hits_blocked": total_hits,
        "avg_mitigation_ms": avg_ms,
        "auto_block_enabled": is_auto_block_enabled(),
    }
