"""hmall 自动化测试前置环境体检脚本。"""

from __future__ import annotations

import socket
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core.api_client import HmallApiClient, parse_long_id
from core.config_loader import load_config
from core.db_client import HmallDbClient


def check_tcp(host: str, port: int, timeout: float = 1.5) -> bool:
    """快速探测 TCP 端口是否可连。"""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def main() -> int:
    cfg = load_config()
    all_ok = True

    print("=== 1. 微服务端口探活 ===")
    for name, svc in cfg.get("services", {}).items():
        host, port = svc["host"], int(svc["port"])
        ok = check_tcp(host, port)
        status = "[OK]" if ok else "[FAIL]"
        print(f"  {status} {name:<10} {host}:{port}")
        if not ok:
            all_ok = False

    print("\n=== 2. 中间件与数据库体检 ===")
    mq = cfg["rabbitmq"]
    mq_ok = check_tcp(mq["host"], int(mq["port"]))
    print(f"  {'[OK]' if mq_ok else '[FAIL]'} RabbitMQ   {mq['host']}:{mq['port']} (vhost={mq['vhost']})")
    if not mq_ok:
        all_ok = False

    mysql_cfg = cfg["mysql"]
    db_ok = check_tcp(mysql_cfg["host"], int(mysql_cfg["port"]))
    print(f"  {'[OK]' if db_ok else '[FAIL]'} MySQL TCP  {mysql_cfg['host']}:{mysql_cfg['port']}")
    if db_ok:
        db = HmallDbClient(
            host=mysql_cfg["host"],
            port=int(mysql_cfg["port"]),
            user=mysql_cfg["user"],
            password=mysql_cfg["password"],
            charset=mysql_cfg.get("charset", "utf8mb4"),
        )
        try:
            dbs = set(db.list_databases())
            for schema in ("hm-user", "hm-item", "hm-trade", "hm-pay"):
                present = schema in dbs
                print(f"  {'[OK]' if present else '[FAIL]'} Schema     `{schema}`")
                if not present:
                    all_ok = False

            ledger_ok = db.table_exists("hm-user", "user_balance_ledger")
            uk_ok = db.index_exists("hm-pay", "pay_order", "uk_pay_order_biz_order_no")
            print(f"  {'[OK]' if ledger_ok else '[WARN]'} Table      `hm-user`.`user_balance_ledger` (幂等账本表)")
            print(f"  {'[OK]' if uk_ok else '[WARN]'} UniqueKey  `hm-pay`.`pay_order`.uk_pay_order_biz_order_no")
        except Exception as exc:
            print(f"  [FAIL] MySQL 查询异常: {exc}")
            all_ok = False
    else:
        all_ok = False

    print("\n=== 3. 网关登录与基础链路校验 ===")
    gw_ok = check_tcp(cfg["services"]["gateway"]["host"], int(cfg["services"]["gateway"]["port"]))
    user_ok = check_tcp(cfg["services"]["user"]["host"], int(cfg["services"]["user"]["port"]))
    if gw_ok and user_ok:
        acct = cfg["test_account"]
        client = HmallApiClient(cfg["gateway"]["base_url"], timeout=int(cfg["gateway"].get("timeout", 10)), attach_trace=False)
        try:
            login_res = client.login(acct["username"], acct["password"])
            uid = parse_long_id(login_res["userId"])
            addrs = client.list_addresses()
            print(f"  [OK] 登录成功 userId={uid}, 余额={login_res.get('balance')}, 地址数={len(addrs)}")
            if not addrs:
                print("  [FAIL] 测试账号无收货地址，无法下单")
                all_ok = False
        except Exception as exc:
            print(f"  [FAIL] 网关登录或地址查询失败: {exc}")
            all_ok = False
        finally:
            client.close()
    else:
        print("  [SKIP] 网关或用户服务未启动，跳过登录链路验证")

    print("\n=== 体检结论 ===")
    if all_ok:
        print("  [READY] 环境全部就绪，可执行 pytest 运行专项测试。")
        return 0
    print("  [NOT READY] 部分服务或中间件未启动，请先按上述 [FAIL] 项拉起对应服务后再实跑。")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
