"""pytest 全局夹具与测试沙箱隔离配置。"""

from __future__ import annotations

import sys
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core.api_client import HmallApiClient, parse_long_id
from core.config_loader import load_config
from core.db_client import HmallDbClient
from core.mq_client import HmallMqClient


@pytest.fixture(scope="session")
def cfg() -> Dict[str, Any]:
    """加载全局环境配置。"""
    return load_config()


@pytest.fixture(scope="session")
def db(cfg: Dict[str, Any]) -> HmallDbClient:
    """提供会话级 MySQL 数据库客户端。"""
    m = cfg["mysql"]
    return HmallDbClient(
        host=m["host"],
        port=int(m["port"]),
        user=m["user"],
        password=m["password"],
        charset=m.get("charset", "utf8mb4"),
    )


@pytest.fixture(scope="session")
def mq(cfg: Dict[str, Any]) -> HmallMqClient:
    """提供会话级 RabbitMQ 消息注入与观测客户端。"""
    r = cfg["rabbitmq"]
    return HmallMqClient(
        host=r["host"],
        port=int(r["port"]),
        vhost=r["vhost"],
        username=r["username"],
        password=r["password"],
        management_port=int(r.get("management_port", 15672)),
    )


@pytest.fixture(scope="session")
def api(cfg: Dict[str, Any]) -> HmallApiClient:
    """提供已登录测试账号的网关客户端，并附带 default_address_id。"""
    client = HmallApiClient(
        base_url=cfg["gateway"]["base_url"],
        timeout=int(cfg["gateway"].get("timeout", 10)),
        attach_trace=True,
    )
    acct = cfg["test_account"]
    client.login(acct["username"], acct["password"])
    addrs = client.list_addresses()
    if not addrs:
        raise RuntimeError(f"测试账号 {acct['username']} 没有可用收货地址，请先在数据库补充地址记录")
    client.default_address_id = parse_long_id(addrs[0]["id"])  # type: ignore[attr-defined]
    yield client
    client.close()


class TradeSandbox:
    """单用例级交易沙箱：负责创建隔离商品、追踪测试订单，并在结束后彻底回滚清理。"""

    def __init__(self, db_client: HmallDbClient, user_id: int) -> None:
        self.db = db_client
        self.user_id = user_id
        self.created_item_ids: List[int] = []
        self.tracked_order_ids: List[int] = []

    def create_item(self, price: int, stock: int, name_suffix: str = "") -> int:
        """创建专属隔离测试商品，避免污染线上或已有商品库存。"""
        suffix = name_suffix or uuid.uuid4().hex[:8]
        item_id = self.db.create_isolated_item(
            name=f"[AUTOTEST]_{suffix}_{uuid.uuid4().hex[:6]}",
            price=price,
            stock=stock,
            status=1,
        )
        self.created_item_ids.append(item_id)
        return item_id

    def track_order(self, order_id: int) -> int:
        """登记用例产生的订单 ID，确保用例结束后一并清理订单、支付单与账本。"""
        oid = int(order_id)
        if oid not in self.tracked_order_ids:
            self.tracked_order_ids.append(oid)
        return oid


@pytest.fixture(scope="function")
def trade_sandbox(api: HmallApiClient, db: HmallDbClient) -> TradeSandbox:
    """为每个测试用例提供独立的商品/余额沙箱，并在 finally 中恢复现场。"""
    assert api.user_id is not None
    user_row = db.get_user(api.user_id)
    if user_row is None:
        raise RuntimeError(f"在 hm-user.user 中未找到 user_id={api.user_id}")
    original_balance = int(user_row["balance"])

    # 确保测试开始前账号至少拥有 100,000 分（1,000 元），避免历史余额不足干扰断言
    if original_balance < 100_000:
        db.set_user_balance(api.user_id, 100_000)

    sandbox = TradeSandbox(db, api.user_id)
    try:
        yield sandbox
    finally:
        # 先清订单与支付流水，再删测试商品，最后精确还原用户原始余额
        db.cleanup_orders_and_payments(sandbox.tracked_order_ids)
        for item_id in sandbox.created_item_ids:
            db.delete_item(item_id)
        db.set_user_balance(api.user_id, original_balance)
