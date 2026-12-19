"""Stage 1：分布式交易状态机、资金/库存一致性与源码高危漏洞自动化专项。"""

from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Tuple

import allure
import pytest

from core.api_client import HmallApiClient, parse_long_id
from core.db_client import HmallDbClient
from tests.conftest import TradeSandbox


@allure.epic("hmall 分布式核心交易专项")
@allure.feature("Stage 1: 交易状态机与资金/库存一致性")
@pytest.mark.stage1
class TestTradeStateAndConsistency:
    """交易状态流转、资金/库存守恒与高并发一致性验证。"""

    @allure.story("1. 正常下单 -> 余额支付闭环与跨库守恒")
    @allure.severity(allure.severity_level.BLOCKER)
    def test_normal_order_and_balance_pay_flow(
        self,
        cfg: Dict[str, Any],
        api: HmallApiClient,
        db: HmallDbClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """验证正常交易全链路及 hm-item / hm-trade / hm-pay / hm-user 四库数据强一致。"""
        assert api.user_id is not None
        item_id = trade_sandbox.create_item(price=100, stock=5, name_suffix="normal_flow")
        bal_before = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]

        with allure.step("下单购买 2 件商品，校验订单落库与库存扣减"):
            order_resp = api.create_order(
                address_id=api.default_address_id,  # type: ignore[attr-defined]
                details=[{"itemId": item_id, "num": 2}],
                payment_type=3,
            )
            assert 200 <= order_resp.status_code < 300, f"下单失败: {order_resp.status_code} {order_resp.text}"
            order_id = trade_sandbox.track_order(parse_long_id(order_resp.json()))

            order_row = db.get_order(order_id)
            item_row = db.get_item(item_id)
            assert order_row is not None
            assert int(order_row["status"]) == 1, f"新订单状态应为 1（未付款），实际为 {order_row['status']}"
            assert int(order_row["total_fee"]) == 200, f"订单总价应为 200 分，实际为 {order_row['total_fee']}"
            assert item_row is not None and int(item_row["stock"]) == 3, "下单后商品库存应由 5 扣减为 3"

        with allure.step("申请余额支付单并完成余额支付"):
            pay_apply_resp = api.apply_pay_order(biz_order_no=order_id, amount=200)
            assert 200 <= pay_apply_resp.status_code < 300, f"申请支付单失败: {pay_apply_resp.text}"
            pay_order_id = parse_long_id(pay_apply_resp.json())

            pay_resp = api.try_pay_by_balance(pay_order_id, cfg["test_account"]["pay_password"])
            assert 200 <= pay_resp.status_code < 300, f"余额支付失败: {pay_resp.status_code} {pay_resp.text}"

        with allure.step("跨四库断言最终状态与资金守恒"):
            pay_row = db.get_pay_order(pay_order_id)
            order_after = db.get_order(order_id)
            bal_after = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]
            ledger_cnt = db.count_balance_ledger(pay_order_id)

            assert pay_row is not None and int(pay_row["status"]) == 3, "支付单状态应流转为 3（支付成功）"
            assert order_after is not None and int(order_after["status"]) == 2, "订单状态应流转为 2（已付款）"
            assert bal_before - bal_after == 200, f"余额应精确扣减 200 分，实际扣减 {bal_before - bal_after}"
            assert ledger_cnt == 1, f"扣款账本记录应有 1 条，实际为 {ledger_cnt}"

    @allure.story("2. [BUG-001 已修复回归] 网关拦截 PUT /orders/{orderId} 防止零元白嫖改单")
    @allure.severity(allure.severity_level.CRITICAL)
    @pytest.mark.bug_repro
    @pytest.mark.state_machine
    def test_bug001_unauthorized_mark_order_pay_success_zero_yuan_purchase(
        self,
        api: HmallApiClient,
        db: HmallDbClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """实锤 OrderController.markOrderPaySuccess 允许外部用户绕过支付直接把订单改成已支付。"""
        assert api.user_id is not None
        item_id = trade_sandbox.create_item(price=500, stock=5, name_suffix="bug001_zero_pay")
        bal_before = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]

        order_resp = api.create_order(
            address_id=api.default_address_id,  # type: ignore[attr-defined]
            details=[{"itemId": item_id, "num": 1}],
            payment_type=3,
        )
        assert 200 <= order_resp.status_code < 300
        order_id = trade_sandbox.track_order(parse_long_id(order_resp.json()))

        # 未创建任何支付单、未扣一分钱，直接通过网关调用 PUT /orders/{orderId}
        hack_resp = api.mark_order_pay_success(order_id)

        order_after = db.get_order(order_id)
        pay_row = db.get_pay_order_by_biz_order_no(order_id)
        bal_after = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]

        evidence = {
            "order_id": order_id,
            "put_status_code": hack_resp.status_code,
            "order_status_after": order_after["status"] if order_after else None,
            "pay_order_exists": pay_row is not None,
            "balance_deducted": bal_before - bal_after,
        }
        allure.attach(
            json.dumps(evidence, ensure_ascii=False, indent=2),
            name="BUG-001 零元白嫖越权改单数据库实锤证据",
            attachment_type=allure.attachment_type.JSON,
        )

        # 安全期望：外部用户无权调用内部改单接口，且未付款订单绝不能变成已支付
        assert hack_resp.status_code in (400, 401, 403), f"越权改单竟返回 {hack_resp.status_code}"
        assert order_after is not None and int(order_after["status"]) == 1, "未付款订单被非法改为已支付"

    @allure.story("3. 非法状态跃迁与支付金额篡改防线校验")
    @allure.severity(allure.severity_level.CRITICAL)
    @pytest.mark.state_machine
    @pytest.mark.parametrize("tamper_amount", [1, 0, -100, 99999])
    def test_illegal_state_transition_and_amount_tampering(
        self,
        api: HmallApiClient,
        db: HmallDbClient,
        trade_sandbox: TradeSandbox,
        tamper_amount: int,
    ) -> None:
        """验证篡改支付金额被拒绝且无脏支付单落库；验证已关闭订单禁止重新支付或回退状态。"""
        item_id = trade_sandbox.create_item(price=500, stock=5, name_suffix=f"tamper_{tamper_amount}")
        order_resp = api.create_order(
            address_id=api.default_address_id,  # type: ignore[attr-defined]
            details=[{"itemId": item_id, "num": 1}],
            payment_type=3,
        )
        assert 200 <= order_resp.status_code < 300
        order_id = trade_sandbox.track_order(parse_long_id(order_resp.json()))

        with allure.step(f"子场景 A：篡改支付金额为 {tamper_amount} 分（订单实际 500 分）"):
            apply_resp = api.apply_pay_order(biz_order_no=order_id, amount=tamper_amount)
            assert apply_resp.status_code >= 400, (
                f"金额篡改请求（{tamper_amount} != 500）应当被拒绝，实际返回 {apply_resp.status_code}"
            )
            assert db.get_pay_order_by_biz_order_no(order_id) is None, "金额校验失败后不应写入支付单脏数据"

        with allure.step("子场景 B：订单置为已关闭（status=5）后禁止申请支付或反向改为已支付"):
            db.set_order_status(order_id, 5)
            closed_pay_resp = api.apply_pay_order(biz_order_no=order_id, amount=500)
            assert closed_pay_resp.status_code >= 400, "已关闭订单不应允许生成支付单"

            api.mark_order_pay_success(order_id)
            order_after = db.get_order(order_id)
            assert order_after is not None and int(order_after["status"]) == 5, (
                f"已关闭订单状态被非法覆盖为 {order_after['status'] if order_after else None}"
            )

    @allure.story("4. [BUG-002 已修复回归] 下单总价 long 精确计算拦截 int32 溢出")
    @allure.severity(allure.severity_level.CRITICAL)
    @pytest.mark.bug_repro
    def test_bug002_order_total_fee_int32_overflow_negative_amount(
        self,
        api: HmallApiClient,
        db: HmallDbClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """实锤高价大数量下单触发 Java 32 位 int 溢出，订单 total_fee 变为负数并成功入库。"""
        # 1,000,000 分 * 2,200 件 = 2,200,000,000 > Integer.MAX_VALUE (2,147,483,647)
        item_id = trade_sandbox.create_item(price=1_000_000, stock=3000, name_suffix="bug002_overflow")
        resp = api.create_order(
            address_id=api.default_address_id,  # type: ignore[attr-defined]
            details=[{"itemId": item_id, "num": 2200}],
            payment_type=3,
        )

        if 200 <= resp.status_code < 300:
            order_id = trade_sandbox.track_order(parse_long_id(resp.json()))
            order_row = db.get_order(order_id)
            actual_fee = int(order_row["total_fee"]) if order_row else None
            allure.attach(
                json.dumps(
                    {
                        "order_id": order_id,
                        "expected_total_fee": 2_200_000_000,
                        "actual_db_total_fee": actual_fee,
                        "http_status": resp.status_code,
                    },
                    ensure_ascii=False,
                    indent=2,
                ),
                name="BUG-002 金额溢出负总价落库证据",
                attachment_type=allure.attachment_type.JSON,
            )
            assert actual_fee == 2_200_000_000 and actual_fee > 0, (
                f"发生 32 位整型溢出，订单落库总价竟然为 {actual_fee}"
            )
        else:
            assert resp.status_code >= 400

    @allure.story("5. 单商品高并发抢购：库存守恒防超卖")
    @allure.severity(allure.severity_level.BLOCKER)
    @pytest.mark.concurrency
    def test_concurrent_deduct_stock_no_oversell(
        self,
        api: HmallApiClient,
        db: HmallDbClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """15 线程 Barrier 同步并发抢购 5 件库存，验证扣减条件更新不超卖、库存不出现负数。"""
        init_stock = 5
        workers = 15
        item_id = trade_sandbox.create_item(price=100, stock=init_stock, name_suffix="concurrent_stock")
        barrier = threading.Barrier(workers)

        def worker(_idx: int) -> Tuple[int, int | None, str]:
            client = api.clone_with_token(attach_trace=False)
            try:
                # 所有线程在此栅栏对齐，制造瞬时最大并发冲突
                barrier.wait(timeout=10)
                resp = client.create_order(
                    address_id=api.default_address_id,  # type: ignore[attr-defined]
                    details=[{"itemId": item_id, "num": 1}],
                    payment_type=3,
                )
                if 200 <= resp.status_code < 300:
                    return resp.status_code, parse_long_id(resp.json()), resp.text
                return resp.status_code, None, resp.text
            finally:
                client.close()

        with ThreadPoolExecutor(max_workers=workers) as pool:
            results: List[Tuple[int, int | None, str]] = list(pool.map(worker, range(workers)))

        success_orders = [oid for _, oid, _ in results if oid is not None]
        for oid in success_orders:
            trade_sandbox.track_order(oid)

        fail_count = workers - len(success_orders)
        item_after = db.get_item(item_id)
        final_stock = int(item_after["stock"]) if item_after else -999

        allure.attach(
            json.dumps(
                {
                    "init_stock": init_stock,
                    "workers": workers,
                    "success_count": len(success_orders),
                    "fail_count": fail_count,
                    "final_stock": final_stock,
                    "success_order_ids": success_orders,
                },
                ensure_ascii=False,
                indent=2,
            ),
            name="并发抢购库存一致性统计",
            attachment_type=allure.attachment_type.JSON,
        )

        assert len(success_orders) == init_stock, f"应成功 {init_stock} 单，实际成功 {len(success_orders)} 单"
        assert fail_count == workers - init_stock
        assert final_stock == 0, f"最终库存应为 0（严禁负数或未扣足），实际为 {final_stock}"
        assert init_stock - final_stock == len(success_orders)

        for oid in success_orders:
            assert db.get_order(oid) is not None, f"成功返回的订单 {oid} 未落库"

    @allure.story("6. 同一支付单高并发重复支付：幂等锁与账本防双扣")
    @allure.severity(allure.severity_level.BLOCKER)
    @pytest.mark.concurrency
    def test_concurrent_balance_pay_idempotency(
        self,
        cfg: Dict[str, Any],
        api: HmallApiClient,
        db: HmallDbClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """10 线程 Barrier 同步对同一支付单发起余额支付，验证最多成功 1 次且仅扣款 1 次。"""
        assert api.user_id is not None
        item_id = trade_sandbox.create_item(price=100, stock=5, name_suffix="concurrent_pay")
        order_resp = api.create_order(
            address_id=api.default_address_id,  # type: ignore[attr-defined]
            details=[{"itemId": item_id, "num": 1}],
            payment_type=3,
        )
        assert 200 <= order_resp.status_code < 300
        order_id = trade_sandbox.track_order(parse_long_id(order_resp.json()))

        apply_resp = api.apply_pay_order(biz_order_no=order_id, amount=100)
        assert 200 <= apply_resp.status_code < 300
        pay_order_id = parse_long_id(apply_resp.json())

        bal_before = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]
        pay_pw = cfg["test_account"]["pay_password"]
        workers = 10
        barrier = threading.Barrier(workers)

        def pay_worker(_idx: int) -> Tuple[int, str]:
            client = api.clone_with_token(attach_trace=False)
            try:
                barrier.wait(timeout=10)
                resp = client.try_pay_by_balance(pay_order_id, pay_pw)
                return resp.status_code, resp.text
            finally:
                client.close()

        with ThreadPoolExecutor(max_workers=workers) as pool:
            pay_results = list(pool.map(pay_worker, range(workers)))

        success_cnt = sum(1 for code, _ in pay_results if 200 <= code < 300)
        bal_after = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]
        deducted = bal_before - bal_after
        ledger_cnt = db.count_balance_ledger(pay_order_id)
        pay_row = db.get_pay_order(pay_order_id)
        order_row = db.get_order(order_id)

        allure.attach(
            json.dumps(
                {
                    "workers": workers,
                    "success_cnt": success_cnt,
                    "deducted_amount": deducted,
                    "ledger_count": ledger_cnt,
                    "status_codes": [c for c, _ in pay_results],
                },
                ensure_ascii=False,
                indent=2,
            ),
            name="并发支付幂等防双扣统计",
            attachment_type=allure.attachment_type.JSON,
        )

        assert success_cnt == 1, f"同一支付单并发支付只应成功 1 次，实际成功 {success_cnt} 次"
        assert deducted == 100, f"用户余额应精确扣减 100 分，实际扣减 {deducted} 分"
        assert ledger_cnt == 1, f"扣款账本表应仅 1 条记录，实际为 {ledger_cnt}"
        assert pay_row is not None and int(pay_row["status"]) == 3
        assert order_row is not None and int(order_row["status"]) == 2
