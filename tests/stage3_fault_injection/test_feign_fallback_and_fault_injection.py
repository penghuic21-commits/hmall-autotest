"""Stage 3：OpenFeign 熔断降级、下游停服故障注入与配置一致性审计。"""

from __future__ import annotations

import json
import socket
import subprocess
import time
from pathlib import Path
from typing import Any, Dict

import allure
import pytest

from core.api_client import HmallApiClient, parse_long_id
from core.db_client import HmallDbClient
from tests.conftest import TradeSandbox

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
MANAGE_SCRIPT = PROJECT_ROOT / "scripts" / "manage_services.ps1"
HMALL_REPO_ROOT = Path(r"d:\javacode\hmall")


def _is_port_open(port: int, host: str = "127.0.0.1", timeout: float = 0.5) -> bool:
    """快速探测本机端口是否处于监听状态。"""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _stop_service(service_key: str) -> None:
    """调用 manage_services.ps1 精准停止单个微服务。"""
    subprocess.run(
        [
            "powershell",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(MANAGE_SCRIPT),
            "-Action",
            "stop",
            "-Services",
            service_key,
        ],
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )


@allure.epic("hmall 分布式核心交易专项")
@allure.feature("Stage 3: OpenFeign 熔断降级与故障注入")
@pytest.mark.stage3
@pytest.mark.fault_injection
class TestFeignFallbackAndFaultInjection:
    """下游微服务宕机降级验证、单边账故障实锤与 Sentinel 配置审计。"""

    @allure.story("1. item-service 宕机时，cart-service 触发 Sentinel 降级与语义误导取证")
    @allure.severity(allure.severity_level.CRITICAL)
    def test_item_service_down_cart_sentinel_fallback(
        self,
        api: HmallApiClient,
        db: HmallDbClient,
    ) -> None:
        """要求 item-service (8081) 处于停止状态，验证购物车查询降级保活与加购误报现象。"""
        assert api.user_id is not None
        if _is_port_open(8081):
            pytest.skip("前置条件未满足：请先停止 item-service (8081) 后再执行该故障注入用例")

        cart_id = db.insert_temp_cart_item(
            user_id=api.user_id,
            item_id=99999901,
            name="[AUTOTEST]_FALLBACK_CART",
            price=1234,
            num=1,
        )
        try:
            with allure.step("调用 GET /carts 验证查询降级保活（HTTP 200 返回基础快照）"):
                query_resp = api.query_carts()
                assert query_resp.status_code == 200, (
                    f"item-service 宕机时 GET /carts 应降级返回 200，实际 {query_resp.status_code}: {query_resp.text}"
                )
                cart_list = query_resp.json()
                matched = [c for c in cart_list if int(c.get("itemId", -1)) == 99999901]
                assert matched, "降级响应中未保留临时购物车基础条目"

            with allure.step("调用 POST /carts 验证加购降级把下游故障误报为“商品不存在或已下架”"):
                add_resp = api.add_cart_item(item_id=99999901)
                allure.attach(
                    json.dumps(
                        {
                            "get_carts_status": query_resp.status_code,
                            "get_carts_item_retained": len(matched) == 1,
                            "get_carts_new_price": matched[0].get("newPrice"),
                            "post_carts_status": add_resp.status_code,
                            "post_carts_body": add_resp.text,
                        },
                        ensure_ascii=False,
                        indent=2,
                    ),
                    name="item-service 宕机时 cart-service Sentinel 降级实测证据",
                    attachment_type=allure.attachment_type.JSON,
                )
                assert add_resp.status_code >= 400
        finally:
            db.delete_temp_cart_item(cart_id)

    @allure.story("2. [BUG-005 已修复回归] trade-service 宕机时拒绝扣款或保障支付单不回滚")
    @allure.severity(allure.severity_level.BLOCKER)
    @pytest.mark.bug_repro
    def test_bug005_trade_service_down_causes_pay_rollback_unilateral_deduction(
        self,
        cfg: Dict[str, Any],
        api: HmallApiClient,
        db: HmallDbClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """先正常下单生成支付单，再停止 trade-service，随后发起余额支付验证单边账风险。"""
        assert api.user_id is not None
        if not _is_port_open(8085):
            pytest.skip("前置条件未满足：执行本用例前 trade-service (8085) 必须在线以便创建测试订单")

        item_id = trade_sandbox.create_item(price=300, stock=5, name_suffix="bug005_trade_down")
        order_resp = api.create_order(
            address_id=api.default_address_id,  # type: ignore[attr-defined]
            details=[{"itemId": item_id, "num": 1}],
            payment_type=3,
        )
        assert 200 <= order_resp.status_code < 300, f"前置下单失败: {order_resp.text}"
        order_id = trade_sandbox.track_order(parse_long_id(order_resp.json()))

        apply_resp = api.apply_pay_order(biz_order_no=order_id, amount=300)
        assert 200 <= apply_resp.status_code < 300, f"前置申请支付单失败: {apply_resp.text}"
        pay_order_id = parse_long_id(apply_resp.json())

        with allure.step("注入故障：精准停止 trade-service (8085)"):
            _stop_service("trade")
            time.sleep(2.0)
            assert not _is_port_open(8085), "停止 trade-service 后 8085 端口仍在监听"

        bal_before = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]
        pay_resp = api.try_pay_by_balance(pay_order_id, cfg["test_account"]["pay_password"])
        bal_after = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]

        deducted = bal_before - bal_after
        pay_row = db.get_pay_order(pay_order_id)
        order_row = db.get_order(order_id)
        ledger_cnt = db.count_balance_ledger(pay_order_id)

        evidence = {
            "order_id": order_id,
            "pay_order_id": pay_order_id,
            "pay_http_status": pay_resp.status_code,
            "pay_http_body": pay_resp.text[:500],
            "balance_deducted": deducted,
            "pay_order_status": pay_row["status"] if pay_row else None,
            "order_status": order_row["status"] if order_row else None,
            "ledger_count": ledger_cnt,
        }
        allure.attach(
            json.dumps(evidence, ensure_ascii=False, indent=2),
            name="BUG-005 trade-service 宕机支付单边账实锤证据",
            attachment_type=allure.attachment_type.JSON,
        )

        # 安全不变量：只要扣了钱，支付单必须落为成功(3)绝不能回滚成待支付(1)；否则严禁扣款
        if deducted > 0:
            assert pay_row is not None and int(pay_row["status"]) == 3, (
                f"发生严重单边账：已扣款 {deducted} 分，但支付单状态回滚为 {pay_row['status'] if pay_row else None}"
            )
        else:
            assert deducted == 0

    @allure.story("3. [BUG-006] 静态审计：trade-service 未接 Sentinel 且 PayClientFallback 漏注册")
    @allure.severity(allure.severity_level.NORMAL)
    @pytest.mark.bug_repro
    @pytest.mark.xfail(
        strict=True,
        reason="BUG-006: trade-service 未接入 Sentinel 熔断器，且 DefaultFeignConfig 漏注册 PayClientFallback Bean，导致核心链路熔断降级假生效",
    )
    def test_bug006_trade_missing_sentinel_and_pay_client_fallback_unregistered(self) -> None:
        """审计 hm-api 与 trade-service 源码配置，实锤核心交易链路降级假生效。"""
        feign_cfg_path = HMALL_REPO_ROOT / "hm-api/src/main/java/com/hmall/api/config/DefaultFeignConfig.java"
        trade_pom_path = HMALL_REPO_ROOT / "trade-service/pom.xml"
        trade_yaml_path = HMALL_REPO_ROOT / "trade-service/src/main/resources/application.yaml"

        feign_cfg = feign_cfg_path.read_text(encoding="utf-8")
        trade_pom = trade_pom_path.read_text(encoding="utf-8")
        trade_yaml = trade_yaml_path.read_text(encoding="utf-8")

        has_pay_fallback_bean = "PayClientFallback" in feign_cfg
        trade_has_sentinel_dep = "spring-cloud-starter-alibaba-sentinel" in trade_pom
        trade_enables_feign_sentinel = "sentinel:" in trade_yaml and "enabled: true" in trade_yaml

        allure.attach(
            json.dumps(
                {
                    "DefaultFeignConfig_registers_PayClientFallback": has_pay_fallback_bean,
                    "trade_pom_has_sentinel_starter": trade_has_sentinel_dep,
                    "trade_yaml_enables_feign_sentinel": trade_enables_feign_sentinel,
                },
                ensure_ascii=False,
                indent=2,
            ),
            name="BUG-006 熔断降级配置审计证据",
            attachment_type=allure.attachment_type.JSON,
        )

        assert has_pay_fallback_bean and trade_has_sentinel_dep and trade_enables_feign_sentinel, (
            "核心交易链路熔断降级未真实生效：请补齐 Sentinel 依赖开关与 PayClientFallback Bean 注册"
        )
