"""Stage 2：RabbitMQ 异步消息幂等、超时关单库存回滚、临界竞态与死信队列专项。"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import allure
import pytest

from core.api_client import HmallApiClient, parse_long_id
from core.db_client import HmallDbClient
from core.mq_client import HmallMqClient
from tests.conftest import TradeSandbox

TRADE_OUT_LOG = Path(__file__).resolve().parent.parent.parent / "logs" / "svc_trade.out.log"


def _wait_until(predicate: Callable[[], bool], timeout: float = 10.0, interval: float = 0.25) -> bool:
    """轮询等待异步消费结果收敛，返回是否在超时前达成条件。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def _create_order(api: HmallApiClient, trade_sandbox: TradeSandbox, item_id: int, num: int = 1) -> int:
    """辅助创建测试订单并自动登记到沙箱清理列表。"""
    resp = api.create_order(
        address_id=api.default_address_id,  # type: ignore[attr-defined]
        details=[{"itemId": item_id, "num": num}],
        payment_type=3,
    )
    assert 200 <= resp.status_code < 300, f"下单失败: {resp.status_code} {resp.text}"
    return trade_sandbox.track_order(parse_long_id(resp.json()))


@allure.epic("hmall 分布式核心交易专项")
@allure.feature("Stage 2: RabbitMQ 幂等、超时关单回滚与并发竞态")
@pytest.mark.stage2
@pytest.mark.mq
class TestMqIdempotencyAndDelayClose:
    """异步消息消费幂等、超时关单自愈与并发竞态验证。"""

    @allure.story("1. pay.success 重复投递与迟到消息双层幂等")
    @allure.severity(allure.severity_level.BLOCKER)
    def test_pay_success_mq_duplicate_delivery_idempotency(
        self,
        api: HmallApiClient,
        db: HmallDbClient,
        mq: HmallMqClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """验证重复支付成功消息不会重复修改 pay_time，且迟到消息无法复活已关闭订单。"""
        with allure.step("阶段 A：连续投递 5 条 + 跨秒后再投递 3 条相同 pay.success 消息"):
            item_id = trade_sandbox.create_item(price=100, stock=5, name_suffix="mq_dup_a")
            order_id = _create_order(api, trade_sandbox, item_id, num=1)

            for _ in range(5):
                mq.publish_pay_success(order_id)

            converged = _wait_until(
                lambda: (row := db.get_order(order_id)) is not None and int(row["status"]) == 2,
                timeout=8.0,
            )
            assert converged, f"重复投递 pay.success 后订单 {order_id} 未流转为已付款(2)"
            first_order = db.get_order(order_id)
            assert first_order is not None and first_order["pay_time"] is not None
            first_pay_time = first_order["pay_time"]

            # 跨过 MySQL DATETIME 秒级精度，确保如果被二次 UPDATE 一定能被观测到
            time.sleep(1.1)
            for _ in range(3):
                mq.publish_pay_success(order_id)
            time.sleep(1.5)

            after_order = db.get_order(order_id)
            assert after_order is not None and int(after_order["status"]) == 2
            assert after_order["pay_time"] == first_pay_time, (
                f"重复消息覆写了 pay_time: 首次={first_pay_time}, 二次后={after_order['pay_time']}"
            )

        with allure.step("阶段 B：订单已关闭(5)后收到迟到 pay.success 消息"):
            item_b = trade_sandbox.create_item(price=100, stock=5, name_suffix="mq_dup_b")
            closed_order_id = _create_order(api, trade_sandbox, item_b, num=1)
            db.set_order_status(closed_order_id, 5)

            mq.publish_pay_success(closed_order_id)
            time.sleep(1.5)

            closed_after = db.get_order(closed_order_id)
            assert closed_after is not None
            assert int(closed_after["status"]) == 5, f"迟到支付消息非法复活了已关闭订单，状态变成 {closed_after['status']}"
            assert closed_after["pay_time"] is None, "已关闭订单不应被写入 pay_time"

    @allure.story("2. 真实 10 秒超时自动关单与库存精确回滚")
    @allure.severity(allure.severity_level.BLOCKER)
    def test_order_timeout_auto_close_and_restore_stock(
        self,
        api: HmallApiClient,
        db: HmallDbClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """不手动发 MQ，真实等待 OrderServiceImpl 投递的 10 秒延迟消息触发关单并退回库存。"""
        item_id = trade_sandbox.create_item(price=100, stock=5, name_suffix="mq_timeout_close")
        start_ts = time.monotonic()
        order_id = _create_order(api, trade_sandbox, item_id, num=2)

        item_after_order = db.get_item(item_id)
        order_init = db.get_order(order_id)
        assert order_init is not None and int(order_init["status"]) == 1
        assert item_after_order is not None and int(item_after_order["stock"]) == 3

        closed = _wait_until(
            lambda: (row := db.get_order(order_id)) is not None and int(row["status"]) == 5,
            timeout=18.0,
            interval=0.5,
        )
        elapsed = round(time.monotonic() - start_ts, 2)
        order_final = db.get_order(order_id)
        item_final = db.get_item(item_id)

        allure.attach(
            json.dumps(
                {
                    "order_id": order_id,
                    "elapsed_seconds": elapsed,
                    "order_status_final": order_final["status"] if order_final else None,
                    "close_time": str(order_final["close_time"]) if order_final else None,
                    "stock_init": 5,
                    "stock_after_order": 3,
                    "stock_after_close": item_final["stock"] if item_final else None,
                },
                ensure_ascii=False,
                indent=2,
            ),
            name="10 秒延迟关单与库存回滚实测统计",
            attachment_type=allure.attachment_type.JSON,
        )

        assert closed, f"等待 18 秒后订单 {order_id} 仍未自动超时关闭（实际耗时 {elapsed}s）"
        assert order_final is not None and order_final["close_time"] is not None
        assert item_final is not None and int(item_final["stock"]) == 5, (
            f"超时关单后库存应精确回滚为 5，实际为 {item_final['stock']}"
        )

    @allure.story("3. pay.success 消息丢失时，延迟查单主动自愈补偿")
    @allure.severity(allure.severity_level.CRITICAL)
    def test_delay_message_compensates_lost_pay_success_event(
        self,
        api: HmallApiClient,
        db: HmallDbClient,
        mq: HmallMqClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """模拟支付单已成功但 MQ 通知丢失，延迟消息查支付服务后应自动将订单补为已付款且不误退库存。"""
        assert api.user_id is not None
        item_id = trade_sandbox.create_item(price=150, stock=5, name_suffix="mq_compensate")
        order_id = _create_order(api, trade_sandbox, item_id, num=2)
        assert int(db.get_item(item_id)["stock"]) == 3  # type: ignore[index]

        # 直接在 hm-pay.pay_order 插入已支付流水，模拟 pay.success 消息丢失场景
        mock_pay_id = db.insert_mock_pay_order(
            biz_order_no=order_id,
            user_id=api.user_id,
            amount=300,
            status=3,
        )
        mq.publish_delay_order(order_id, delay_ms=0)

        compensated = _wait_until(
            lambda: (row := db.get_order(order_id)) is not None and int(row["status"]) == 2,
            timeout=8.0,
        )
        item_after = db.get_item(item_id)

        allure.attach(
            json.dumps(
                {
                    "order_id": order_id,
                    "mock_pay_order_id": mock_pay_id,
                    "compensated_to_paid": compensated,
                    "stock_after": item_after["stock"] if item_after else None,
                },
                ensure_ascii=False,
                indent=2,
            ),
            name="延迟查单自愈补偿证据",
            attachment_type=allure.attachment_type.JSON,
        )

        assert compensated, f"延迟查单未将已支付流水对应的订单 {order_id} 补偿为已付款(2)"
        assert item_after is not None and int(item_after["stock"]) == 3, "已支付订单补偿时不应误回滚库存"

    @allure.story("4. [BUG-003 已修复回归] 余额支付前强校验交易订单状态，阻止已关单扣款")
    @allure.severity(allure.severity_level.BLOCKER)
    @pytest.mark.bug_repro
    def test_bug003_cancel_order_not_closing_pay_order_causes_unilateral_deduction(
        self,
        cfg: Dict[str, Any],
        api: HmallApiClient,
        db: HmallDbClient,
        mq: HmallMqClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """用户先打开收银台生成支付单，订单超时关闭退回库存后，仍可扣款成功造成资损。"""
        assert api.user_id is not None
        item_id = trade_sandbox.create_item(price=200, stock=5, name_suffix="bug003_unilateral")
        order_id = _create_order(api, trade_sandbox, item_id, num=1)

        apply_resp = api.apply_pay_order(biz_order_no=order_id, amount=200)
        assert 200 <= apply_resp.status_code < 300
        pay_order_id = parse_long_id(apply_resp.json())

        # 触发超时关单，等待订单变为已关闭(5)且库存退回 5
        mq.publish_delay_order(order_id, delay_ms=0)
        closed = _wait_until(
            lambda: (row := db.get_order(order_id)) is not None and int(row["status"]) == 5,
            timeout=8.0,
        )
        assert closed, "前置条件失败：订单未能在 8 秒内超时关闭"
        assert int(db.get_item(item_id)["stock"]) == 5  # type: ignore[index]

        bal_before = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]
        pay_resp = api.try_pay_by_balance(pay_order_id, cfg["test_account"]["pay_password"])
        time.sleep(1.0)

        bal_after = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]
        pay_row = db.get_pay_order(pay_order_id)
        order_row = db.get_order(order_id)
        item_row = db.get_item(item_id)
        deducted = bal_before - bal_after

        allure.attach(
            json.dumps(
                {
                    "order_id": order_id,
                    "pay_order_id": pay_order_id,
                    "pay_http_status": pay_resp.status_code,
                    "balance_deducted": deducted,
                    "pay_order_status": pay_row["status"] if pay_row else None,
                    "order_status": order_row["status"] if order_row else None,
                    "item_stock": item_row["stock"] if item_row else None,
                },
                ensure_ascii=False,
                indent=2,
            ),
            name="BUG-003 已关闭订单仍被扣款单边账证据",
            attachment_type=allure.attachment_type.JSON,
        )

        # 安全期望：订单已关闭时，支付接口必须拒绝且绝不扣用户余额
        assert pay_resp.status_code >= 400, f"已关闭订单的余额支付竟然返回 {pay_resp.status_code}"
        assert deducted == 0, f"已关闭订单竟然扣款 {deducted} 分，形成严重单边账资损"

    @allure.story("5. 关单与余额支付毫秒级并发临界竞态探测（3 轮 Barrier 对撞）")
    @allure.severity(allure.severity_level.CRITICAL)
    @pytest.mark.race_condition
    @pytest.mark.concurrency
    def test_concurrent_delay_close_and_balance_pay_race(
        self,
        cfg: Dict[str, Any],
        api: HmallApiClient,
        db: HmallDbClient,
        mq: HmallMqClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """让余额支付线程与立即关单 MQ 投递线程同一毫秒起跑，观测三态收敛一致性。"""
        assert api.user_id is not None
        pay_pw = cfg["test_account"]["pay_password"]
        rounds: List[Dict[str, Any]] = []
        hit_unilateral = False

        for r_idx in range(1, 4):
            item_id = trade_sandbox.create_item(price=100, stock=5, name_suffix=f"race_r{r_idx}")
            order_id = _create_order(api, trade_sandbox, item_id, num=1)
            apply_resp = api.apply_pay_order(biz_order_no=order_id, amount=100)
            assert 200 <= apply_resp.status_code < 300
            pay_order_id = parse_long_id(apply_resp.json())

            bal_before = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]
            barrier = threading.Barrier(2)
            pay_code_holder: List[int] = []

            def do_pay() -> None:
                client = api.clone_with_token(attach_trace=False)
                try:
                    barrier.wait(timeout=10)
                    resp = client.try_pay_by_balance(pay_order_id, pay_pw)
                    pay_code_holder.append(resp.status_code)
                finally:
                    client.close()

            def do_close() -> None:
                barrier.wait(timeout=10)
                mq.publish_delay_order(order_id, delay_ms=0)

            t_pay = threading.Thread(target=do_pay)
            t_close = threading.Thread(target=do_close)
            t_pay.start()
            t_close.start()
            t_pay.join(timeout=15)
            t_close.join(timeout=15)

            # 等待异步消息与事务落库彻底收敛
            time.sleep(1.5)
            bal_after = int(db.get_user(api.user_id)["balance"])  # type: ignore[index]
            deducted = bal_before - bal_after
            pay_row = db.get_pay_order(pay_order_id)
            order_row = db.get_order(order_id)
            item_row = db.get_item(item_id)

            order_status = int(order_row["status"]) if order_row else -1
            is_unilateral = deducted > 0 and order_status == 5
            if is_unilateral:
                hit_unilateral = True

            rounds.append(
                {
                    "round": r_idx,
                    "order_id": order_id,
                    "pay_http_status": pay_code_holder[0] if pay_code_holder else None,
                    "balance_deducted": deducted,
                    "pay_order_status": pay_row["status"] if pay_row else None,
                    "order_status": order_status,
                    "item_stock": item_row["stock"] if item_row else None,
                    "unilateral_hit": is_unilateral,
                }
            )

        allure.attach(
            json.dumps(rounds, ensure_ascii=False, indent=2),
            name="关单与支付 3 轮并发竞态实测结果",
            attachment_type=allure.attachment_type.JSON,
        )

        if hit_unilateral:
            pytest.xfail("并发竞态命中单边账：已扣款但订单被关闭")

    @allure.story("6. [BUG-004] 核心队列缺失死信交换机(DLQ)与毒丸消息审计兜底")
    @allure.severity(allure.severity_level.CRITICAL)
    @pytest.mark.bug_repro
    @pytest.mark.xfail(
        strict=True,
        reason="BUG-004: 核心交易队列未配置死信交换机(DLQ)与重试上限，非法消息被静默丢弃无法审计重放，业务异常则有无限重试风险",
    )
    def test_bug004_mq_missing_dlq_and_poison_message_handling(
        self,
        mq: HmallMqClient,
    ) -> None:
        """检查队列 arguments 是否缺失 x-dead-letter-exchange，并受控注入 1 条非法消息抓取日志证据。"""
        pay_q_info = mq.get_queue_info(HmallMqClient.PAY_SUCCESS_QUEUE)
        delay_q_info = mq.get_queue_info(HmallMqClient.DELAY_QUEUE)

        pay_args = pay_q_info.get("arguments") or {}
        delay_args = delay_q_info.get("arguments") or {}

        log_offset = TRADE_OUT_LOG.stat().st_size if TRADE_OUT_LOG.exists() else 0
        try:
            mq.publish_raw(
                exchange=HmallMqClient.PAY_SUCCESS_EXCHANGE,
                routing_key=HmallMqClient.PAY_SUCCESS_ROUTING_KEY,
                body=b'"not_a_valid_order_id"',
                content_type="application/json",
            )
            time.sleep(1.5)
        finally:
            purged_cnt = mq.purge_queue(HmallMqClient.PAY_SUCCESS_QUEUE)

        new_log_snippet = ""
        if TRADE_OUT_LOG.exists():
            with TRADE_OUT_LOG.open("rb") as f:
                f.seek(log_offset)
                new_log_snippet = f.read().decode("utf-8", errors="replace")[-1200:]

        pay_q_after = mq.get_queue_info(HmallMqClient.PAY_SUCCESS_QUEUE)

        evidence = {
            "pay_queue_arguments": pay_args,
            "delay_queue_arguments": delay_args,
            "pay_queue_messages_after_inject": pay_q_after.get("messages"),
            "purged_residual_count": purged_cnt,
            "trade_log_tail": new_log_snippet,
        }
        allure.attach(
            json.dumps(evidence, ensure_ascii=False, indent=2),
            name="BUG-004 队列缺失 DLQ 与毒丸消息注入证据",
            attachment_type=allure.attachment_type.JSON,
        )

        # 安全期望：核心交易队列均必须配置 x-dead-letter-exchange 死信队列以防毒丸消息丢弃或无限重试
        assert "x-dead-letter-exchange" in pay_args and "x-dead-letter-exchange" in delay_args, (
            "核心交易队列未配置死信交换机(x-dead-letter-exchange)"
        )
