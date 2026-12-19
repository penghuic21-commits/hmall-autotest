"""hmall MySQL 数据构造、清理与跨库落库断言封装。"""

from __future__ import annotations

import time
from typing import Any, Dict, Iterable, List, Optional

import pymysql
from pymysql.cursors import DictCursor


class HmallDbClient:
    """面向 hm-user / hm-item / hm-trade / hm-pay 的只读断言与测试夹具客户端。"""

    def __init__(
        self,
        host: str,
        port: int = 3306,
        user: str = "root",
        password: str = "123",
        charset: str = "utf8mb4",
    ) -> None:
        self.conn_params = {
            "host": host,
            "port": port,
            "user": user,
            "password": password,
            "charset": charset,
            "cursorclass": DictCursor,
            # 自动提交避免 REPEATABLE READ 事务快照导致读不到微服务的最新提交
            "autocommit": True,
            "connect_timeout": 5,
            "read_timeout": 10,
            "write_timeout": 10,
        }

    def _connect(self) -> pymysql.connections.Connection:
        return pymysql.connect(**self.conn_params)

    def ping(self) -> bool:
        """检查数据库连通性。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                return cur.fetchone() is not None

    def list_databases(self) -> List[str]:
        """获取当前实例的所有数据库名称。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SHOW DATABASES")
                return [row["Database"] for row in cur.fetchall()]

    def table_exists(self, schema: str, table: str) -> bool:
        """检查指定库表是否存在。"""
        sql = (
            "SELECT COUNT(*) AS cnt FROM information_schema.tables "
            "WHERE table_schema = %s AND table_name = %s"
        )
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (schema, table))
                row = cur.fetchone()
                return bool(row and row["cnt"] > 0)

    def index_exists(self, schema: str, table: str, index_name: str) -> bool:
        """检查指定索引是否存在。"""
        sql = (
            "SELECT COUNT(*) AS cnt FROM information_schema.statistics "
            "WHERE table_schema = %s AND table_name = %s AND index_name = %s"
        )
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (schema, table, index_name))
                row = cur.fetchone()
                return bool(row and row["cnt"] > 0)

    def get_user(self, user_id: int) -> Optional[Dict[str, Any]]:
        """按用户 ID 查询用户记录。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM `hm-user`.`user` WHERE id = %s", (user_id,))
                return cur.fetchone()

    def get_user_by_username(self, username: str) -> Optional[Dict[str, Any]]:
        """按用户名查询用户记录。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM `hm-user`.`user` WHERE username = %s", (username,))
                return cur.fetchone()

    def set_user_balance(self, user_id: int, balance: int) -> None:
        """重置测试用户余额（仅用于测试沙箱初始化与清理恢复）。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE `hm-user`.`user` SET balance = %s WHERE id = %s",
                    (balance, user_id),
                )

    def get_item(self, item_id: int) -> Optional[Dict[str, Any]]:
        """按商品 ID 查询商品记录。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM `hm-item`.`item` WHERE id = %s", (item_id,))
                return cur.fetchone()

    def create_isolated_item(
        self,
        name: str,
        price: int,
        stock: int,
        status: int = 1,
    ) -> int:
        """复制一条现有商品记录构造隔离测试商品，返回新生成的商品 ID。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT category, brand, spec, image, isAD FROM `hm-item`.`item` LIMIT 1"
                )
                template = cur.fetchone()
                if not template:
                    raise RuntimeError("`hm-item`.`item` 表为空，无法构造隔离测试商品")
                insert_sql = """
                    INSERT INTO `hm-item`.`item`
                    (name, price, stock, image, category, brand, spec, sold, comment_count, isAD, status, create_time, update_time)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, 0, 0, %s, %s, NOW(), NOW())
                """
                cur.execute(
                    insert_sql,
                    (
                        name,
                        price,
                        stock,
                        template.get("image") or "",
                        template.get("category") or "测试类目",
                        template.get("brand") or "测试品牌",
                        template.get("spec") or "{}",
                        template.get("isAD") if template.get("isAD") is not None else 0,
                        status,
                    ),
                )
                return int(cur.lastrowid)

    def delete_item(self, item_id: int) -> None:
        """删除隔离测试商品。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM `hm-item`.`item` WHERE id = %s", (item_id,))

    def get_order(self, order_id: int) -> Optional[Dict[str, Any]]:
        """按订单 ID 查询交易主表。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM `hm-trade`.`order` WHERE id = %s", (order_id,))
                return cur.fetchone()

    def get_order_details(self, order_id: int) -> List[Dict[str, Any]]:
        """查询订单明细列表。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM `hm-trade`.`order_detail` WHERE order_id = %s",
                    (order_id,),
                )
                return list(cur.fetchall())

    def set_order_status(self, order_id: int, status: int) -> None:
        """设置订单状态（用于状态机非法跃迁边界测试）。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE `hm-trade`.`order` SET status = %s WHERE id = %s",
                    (status, order_id),
                )

    def get_pay_order_by_biz_order_no(self, biz_order_no: int) -> Optional[Dict[str, Any]]:
        """按业务订单号查询支付单。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM `hm-pay`.`pay_order` WHERE biz_order_no = %s",
                    (biz_order_no,),
                )
                return cur.fetchone()

    def get_pay_order(self, pay_order_id: int) -> Optional[Dict[str, Any]]:
        """按支付单主键 ID 查询支付单。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM `hm-pay`.`pay_order` WHERE id = %s", (pay_order_id,))
                return cur.fetchone()

    def insert_mock_pay_order(
        self,
        biz_order_no: int,
        user_id: int,
        amount: int,
        status: int = 3,
    ) -> int:
        """插入模拟支付单记录（用于验证 pay.success 消息丢失时的延迟查单自愈补偿）。"""
        # 使用微秒时间戳生成唯一主键与支付单号，避免与雪花 ID 冲突
        mock_id = int(time.time() * 1_000_000)
        mock_pay_no = mock_id + 1
        sql = """
            INSERT INTO `hm-pay`.`pay_order`
            (id, biz_order_no, pay_order_no, biz_user_id, pay_channel_code, amount, pay_type, status, pay_success_time, pay_over_time, create_time, update_time, is_delete)
            VALUES (%s, %s, %s, %s, 'balance', %s, 5, %s, NOW(), DATE_ADD(NOW(), INTERVAL 2 HOUR), NOW(), NOW(), 0)
        """
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (mock_id, biz_order_no, mock_pay_no, user_id, amount, status))
        return mock_id

    def count_balance_ledger(self, payment_id: int) -> int:
        """查询指定支付单在用户余额扣款账本表中的幂等记录数。"""
        if not self.table_exists("hm-user", "user_balance_ledger"):
            return -1
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS cnt FROM `hm-user`.`user_balance_ledger` WHERE payment_id = %s",
                    (payment_id,),
                )
                row = cur.fetchone()
                return int(row["cnt"]) if row else 0

    def cleanup_orders_and_payments(self, order_ids: Iterable[int]) -> None:
        """按顺序清理指定订单关联的明细、主单、支付单及余额扣款账本记录。"""
        ids = [int(oid) for oid in order_ids if oid is not None]
        if not ids:
            return
        placeholders = ",".join(["%s"] * len(ids))
        has_ledger = self.table_exists("hm-user", "user_balance_ledger")

        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT id FROM `hm-pay`.`pay_order` WHERE biz_order_no IN ({placeholders})",
                    ids,
                )
                pay_ids = [int(r["id"]) for r in cur.fetchall()]

                if has_ledger and pay_ids:
                    pay_ph = ",".join(["%s"] * len(pay_ids))
                    cur.execute(
                        f"DELETE FROM `hm-user`.`user_balance_ledger` WHERE payment_id IN ({pay_ph})",
                        pay_ids,
                    )

                cur.execute(
                    f"DELETE FROM `hm-pay`.`pay_order` WHERE biz_order_no IN ({placeholders})",
                    ids,
                )
                cur.execute(
                    f"DELETE FROM `hm-trade`.`order_detail` WHERE order_id IN ({placeholders})",
                    ids,
                )
                cur.execute(
                    f"DELETE FROM `hm-trade`.`order` WHERE id IN ({placeholders})",
                    ids,
                )

    def insert_temp_cart_item(
        self,
        user_id: int,
        item_id: int,
        name: str = "[AUTOTEST]_CART_ITEM",
        price: int = 100,
        num: int = 1,
    ) -> int:
        """直接写入临时购物车记录（用于下游 item-service 宕机时验证购物车降级查询）。"""
        sql = """
            INSERT INTO `hm-cart`.`cart`
            (user_id, item_id, num, name, spec, price, image, create_time, update_time)
            VALUES (%s, %s, %s, %s, '{}', %s, '', NOW(), NOW())
        """
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (user_id, item_id, num, name, price))
                return int(cur.lastrowid)

    def delete_temp_cart_item(self, cart_id: int) -> None:
        """删除临时购物车记录。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM `hm-cart`.`cart` WHERE id = %s", (cart_id,))

    def cleanup_orders_by_items(self, item_ids: Iterable[int]) -> int:
        """根据商品 ID 反查并清理所有关联订单（含压测/死锁场景残留订单），返回清理订单数。"""
        ids = [int(iid) for iid in item_ids if iid is not None]
        if not ids:
            return 0
        placeholders = ",".join(["%s"] * len(ids))
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT DISTINCT order_id FROM `hm-trade`.`order_detail` WHERE item_id IN ({placeholders})",
                    ids,
                )
                order_ids = [int(r["order_id"]) for r in cur.fetchall()]
        if order_ids:
            self.cleanup_orders_and_payments(order_ids)
        return len(order_ids)
