"""Stage 4：交叉多商品并发下单实锤 MySQL 行锁死锁（BUG-007）。"""

from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List, Tuple

import allure
import pytest

from core.api_client import HmallApiClient, parse_long_id
from core.db_client import HmallDbClient
from tests.conftest import TradeSandbox

ITEM_OUT_LOG = Path(__file__).resolve().parent.parent.parent / "logs" / "svc_item.out.log"


@allure.epic("hmall 分布式核心交易专项")
@allure.feature("Stage 4: 并发死锁与性能瓶颈实锤")
@pytest.mark.stage4
@pytest.mark.concurrency
class TestCrossItemDeadlock:
    """验证交叉顺序购买多商品时 item-service 扣库存是否触发 MySQL 行锁死锁。"""

    @allure.story("1. [BUG-007 已修复回归] 交叉顺序 [A,B] vs [B,A] 并发下单零死锁")
    @allure.severity(allure.severity_level.BLOCKER)
    @pytest.mark.bug_repro
    def test_bug007_cross_order_items_concurrent_mysql_deadlock(
        self,
        api: HmallApiClient,
        db: HmallDbClient,
        trade_sandbox: TradeSandbox,
    ) -> None:
        """16 线程 Barrier 同步交叉购买 [A,B] 与 [B,A]，共 32 单，捕获死锁异常日志与失败率。"""
        item_a = trade_sandbox.create_item(price=10, stock=500, name_suffix="deadlock_A")
        item_b = trade_sandbox.create_item(price=10, stock=500, name_suffix="deadlock_B")

        workers = 16
        loops_per_worker = 2
        log_offset = ITEM_OUT_LOG.stat().st_size if ITEM_OUT_LOG.exists() else 0
        barrier = threading.Barrier(workers)

        def worker(idx: int) -> List[Tuple[int, int | None, str]]:
            order_pair = (
                [{"itemId": item_a, "num": 1}, {"itemId": item_b, "num": 1}]
                if idx % 2 == 0
                else [{"itemId": item_b, "num": 1}, {"itemId": item_a, "num": 1}]
            )
            client = api.clone_with_token(attach_trace=False)
            records: List[Tuple[int, int | None, str]] = []
            try:
                barrier.wait(timeout=15)
                for _ in range(loops_per_worker):
                    resp = client.create_order(
                        address_id=api.default_address_id,  # type: ignore[attr-defined]
                        details=order_pair,
                        payment_type=3,
                    )
                    if 200 <= resp.status_code < 300:
                        records.append((resp.status_code, parse_long_id(resp.json()), ""))
                    else:
                        records.append((resp.status_code, None, resp.text[:300]))
                return records
            finally:
                client.close()

        try:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                nested = list(pool.map(worker, range(workers)))

            flat = [item for sub in nested for item in sub]
            success_orders = [oid for _, oid, _ in flat if oid is not None]
            for oid in success_orders:
                trade_sandbox.track_order(oid)

            total = len(flat)
            fail_cnt = total - len(success_orders)
            status_dist: Dict[str, int] = {}
            for code, _, _ in flat:
                status_dist[str(code)] = status_dist.get(str(code), 0) + 1

            deadlock_lines: List[str] = []
            if ITEM_OUT_LOG.exists():
                with ITEM_OUT_LOG.open("rb") as f:
                    f.seek(log_offset)
                    added_log = f.read().decode("utf-8", errors="replace")
                for line in added_log.splitlines():
                    if "Deadlock" in line or "deadlock" in line or "DeadlockLoserDataAccessException" in line:
                        deadlock_lines.append(line.strip())

            allure.attach(
                json.dumps(
                    {
                        "total_requests": total,
                        "success_count": len(success_orders),
                        "fail_count": fail_cnt,
                        "error_rate_pct": round(fail_cnt * 100.0 / total, 2),
                        "status_code_distribution": status_dist,
                        "deadlock_log_hits": len(deadlock_lines),
                        "deadlock_log_samples": deadlock_lines[:6],
                    },
                    ensure_ascii=False,
                    indent=2,
                ),
                name="BUG-007 交叉商品并发下单死锁实锤证据",
                attachment_type=allure.attachment_type.JSON,
            )

            assert fail_cnt == 0 and len(deadlock_lines) == 0, (
                f"交叉多商品并发下单出现 {fail_cnt}/{total} 失败，捕获死锁日志 {len(deadlock_lines)} 行"
            )
        finally:
            # 额外按商品 ID 清理因扣库存失败但未回滚的孤儿订单明细与主单
            db.cleanup_orders_by_items([item_a, item_b])
