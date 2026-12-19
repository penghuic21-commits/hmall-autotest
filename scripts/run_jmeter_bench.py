"""JMeter 5.6.3 交叉商品下单压测编排与汇总脚本（支持 before / after 对比与 jstack 抓取）。"""

from __future__ import annotations

import argparse
import csv
import json
import math
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, List

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core.api_client import HmallApiClient, parse_long_id
from core.config_loader import load_config
from core.db_client import HmallDbClient

JMETER_BAT = r"D:\Developer_tools\apache-jmeter-5.6.3\bin\jmeter.bat"
JSTACK_EXE = r"D:\Developer_tools\jdk-17\bin\jstack.exe"
JMX_FILE = PROJECT_ROOT / "jmeter" / "order_create_stress.jmx"
REPORTS_DIR = PROJECT_ROOT / "reports"
PID_FILE = PROJECT_ROOT / "logs" / "service_pids.json"
ITEM_OUT_LOG = PROJECT_ROOT / "logs" / "svc_item.out.log"


def _percentile(values: List[float], pct: float) -> float:
    """按线性插值近似计算百分位耗时（ms）。"""
    if not values:
        return 0.0
    sorted_vals = sorted(values)
    idx = min(len(sorted_vals) - 1, max(0, math.ceil(len(sorted_vals) * pct / 100.0) - 1))
    return round(sorted_vals[idx], 2)


def _capture_item_jstack(out_path: Path, delay_sec: float = 2.5) -> None:
    """压测进行中抓取 item-service 线程栈快照，用于定位 sleep(500) 等阻塞瓶颈。"""
    time.sleep(delay_sec)
    if not PID_FILE.exists():
        return
    try:
        pid_map = json.loads(PID_FILE.read_text(encoding="utf-8-sig"))
        item_pid = pid_map.get("item")
        if not item_pid:
            return
        res = subprocess.run(
            [JSTACK_EXE, str(item_pid)],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=15,
        )
        out_path.write_text(res.stdout + ("\n" + res.stderr if res.stderr else ""), encoding="utf-8")
    except Exception as exc:
        out_path.write_text(f"jstack 抓取失败: {exc}\n", encoding="utf-8")


def _parse_jtl(jtl_path: Path) -> Dict[str, Any]:
    """解析 JMeter JTL CSV 结果并输出关键性能指标。"""
    elapsed_list: List[float] = []
    timestamps: List[int] = []
    end_timestamps: List[int] = []
    success = 0
    errors = 0
    status_dist: Dict[str, int] = {}

    with jtl_path.open("r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            ts = int(row["timeStamp"])
            el = float(row["elapsed"])
            ok = row.get("success", "").lower() == "true"
            code = str(row.get("responseCode", ""))
            timestamps.append(ts)
            end_timestamps.append(ts + int(el))
            elapsed_list.append(el)
            status_dist[code] = status_dist.get(code, 0) + 1
            if ok:
                success += 1
            else:
                errors += 1

    total = success + errors
    duration_sec = ((max(end_timestamps) - min(timestamps)) / 1000.0) if total > 0 else 0.0
    tps = round(total / duration_sec, 2) if duration_sec > 0 else 0.0
    avg_ms = round(sum(elapsed_list) / len(elapsed_list), 2) if elapsed_list else 0.0

    return {
        "total": total,
        "success": success,
        "errors": errors,
        "error_rate_pct": round(errors * 100.0 / total, 2) if total else 0.0,
        "duration_sec": round(duration_sec, 2),
        "tps": tps,
        "avg_ms": avg_ms,
        "p90_ms": _percentile(elapsed_list, 90),
        "p95_ms": _percentile(elapsed_list, 95),
        "p99_ms": _percentile(elapsed_list, 99),
        "max_ms": round(max(elapsed_list), 2) if elapsed_list else 0.0,
        "status_code_distribution": status_dist,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--tag", required=True, choices=["before", "after"])
    parser.add_argument("--threads-per-group", type=int, default=10)
    parser.add_argument("--loops", type=int, default=5)
    parser.add_argument("--ramp-up", type=int, default=1)
    args = parser.parse_args()

    cfg = load_config()
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    m = cfg["mysql"]
    db = HmallDbClient(host=m["host"], port=int(m["port"]), user=m["user"], password=m["password"])
    api = HmallApiClient(cfg["gateway"]["base_url"], timeout=15, attach_trace=False)

    acct = cfg["test_account"]
    login_data = api.login(acct["username"], acct["password"])
    user_id = parse_long_id(login_data["userId"])
    orig_balance = int(db.get_user(user_id)["balance"])  # type: ignore[index]
    addrs = api.list_addresses()
    address_id = parse_long_id(addrs[0]["id"])

    item_a = db.create_isolated_item(name=f"[JMETER]_{args.tag}_A", price=10, stock=5000, status=1)
    item_b = db.create_isolated_item(name=f"[JMETER]_{args.tag}_B", price=10, stock=5000, status=1)

    jtl_path = REPORTS_DIR / f"jmeter_{args.tag}.jtl"
    html_dir = REPORTS_DIR / f"jmeter_{args.tag}_html"
    summary_path = REPORTS_DIR / f"jmeter_{args.tag}_summary.json"
    jstack_path = REPORTS_DIR / f"jstack_item_{args.tag}.txt"

    if jtl_path.exists():
        jtl_path.unlink()
    if html_dir.exists():
        shutil.rmtree(html_dir)

    log_offset = ITEM_OUT_LOG.stat().st_size if ITEM_OUT_LOG.exists() else 0

    jstack_thread = None
    if args.tag == "before":
        jstack_thread = threading.Thread(target=_capture_item_jstack, args=(jstack_path, 2.5), daemon=True)
        jstack_thread.start()

    cmd = [
        JMETER_BAT,
        "-n",
        "-t",
        str(JMX_FILE),
        "-l",
        str(jtl_path),
        "-e",
        "-o",
        str(html_dir),
        f"-Jtoken={api.token}",
        f"-JaddressId={address_id}",
        f"-JitemA={item_a}",
        f"-JitemB={item_b}",
        f"-JthreadsPerGroup={args.threads_per_group}",
        f"-Jloops={args.loops}",
        f"-JrampUp={args.ramp_up}",
    ]
    print(f"[JMETER] 开始执行 --tag {args.tag}（2 组 × {args.threads_per_group} 线程 × {args.loops} 循环）...")
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=180)
        if res.returncode != 0:
            print(f"[ERROR] JMeter 退出码={res.returncode}\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")
            return res.returncode

        if jstack_thread:
            jstack_thread.join(timeout=15)

        summary = _parse_jtl(jtl_path)
        deadlock_hits = 0
        if ITEM_OUT_LOG.exists():
            with ITEM_OUT_LOG.open("rb") as f:
                f.seek(log_offset)
                added = f.read().decode("utf-8", errors="replace")
            deadlock_hits = sum(
                1 for line in added.splitlines() if "Deadlock found" in line or "DeadlockLoserDataAccessException" in line
            )
        summary["tag"] = args.tag
        summary["deadlock_log_hits"] = deadlock_hits
        summary["threads_total"] = args.threads_per_group * 2
        summary["loops"] = args.loops
        summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[JMETER] 完成 --tag {args.tag}: {json.dumps(summary, ensure_ascii=False)}")
        return 0
    finally:
        # 彻底清理压测产生的临时订单、商品并恢复余额
        cleaned = db.cleanup_orders_by_items([item_a, item_b])
        db.delete_item(item_a)
        db.delete_item(item_b)
        db.set_user_balance(user_id, orig_balance)
        api.close()
        print(f"[CLEANUP] 已清理压测订单 {cleaned} 条与临时商品 {item_a}, {item_b}")


if __name__ == "__main__":
    raise SystemExit(main())
