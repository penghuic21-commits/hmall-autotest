"""RabbitMQ 直连消息注入与队列观测客户端封装。"""

from __future__ import annotations

from typing import Any, Dict, Optional
from urllib.parse import quote

import pika
import requests


class HmallMqClient:
    """面向 hmall 核心交易链路（vhost=/hmall）的 RabbitMQ 测试客户端。"""

    PAY_SUCCESS_EXCHANGE = "pay.direct"
    PAY_SUCCESS_ROUTING_KEY = "pay.success"
    PAY_SUCCESS_QUEUE = "trade.pay.success.queue"

    DELAY_EXCHANGE = "trade.delay.direct"
    DELAY_ROUTING_KEY = "delay.order.query"
    DELAY_QUEUE = "trade.delay.order.queue"

    def __init__(
        self,
        host: str,
        port: int = 5672,
        vhost: str = "/hmall",
        username: str = "hmall",
        password: str = "123",
        management_port: int = 15672,
    ) -> None:
        self.host = host
        self.port = int(port)
        self.vhost = vhost
        self.username = username
        self.password = password
        self.management_port = int(management_port)

    def _build_parameters(self) -> pika.ConnectionParameters:
        """构建短连接 AMQP 参数。"""
        credentials = pika.PlainCredentials(self.username, self.password)
        return pika.ConnectionParameters(
            host=self.host,
            port=self.port,
            virtual_host=self.vhost,
            credentials=credentials,
            blocked_connection_timeout=5,
            socket_timeout=5,
        )

    def publish_raw(
        self,
        exchange: str,
        routing_key: str,
        body: bytes,
        content_type: str = "application/json",
        headers: Optional[Dict[str, Any]] = None,
    ) -> None:
        """向指定交换机与路由键投递原始持久化消息（用于正常/重复/毒丸消息注入）。"""
        props = pika.BasicProperties(
            content_type=content_type,
            delivery_mode=2,
            headers=headers or {},
        )
        conn = pika.BlockingConnection(self._build_parameters())
        try:
            channel = conn.channel()
            channel.basic_publish(
                exchange=exchange,
                routing_key=routing_key,
                body=body,
                properties=props,
            )
        finally:
            conn.close()

    def publish_pay_success(self, order_id: int) -> None:
        """投递支付成功消息；后端采用 Jackson2JsonMessageConverter，body 必须为 JSON。"""
        self.publish_raw(
            exchange=self.PAY_SUCCESS_EXCHANGE,
            routing_key=self.PAY_SUCCESS_ROUTING_KEY,
            body=str(int(order_id)).encode("utf-8"),
            content_type="application/json",
        )

    def publish_delay_order(self, order_id: int, delay_ms: int = 0) -> None:
        """投递订单超时延迟查单消息；delay_ms=0 可立即触发关单监听逻辑。"""
        self.publish_raw(
            exchange=self.DELAY_EXCHANGE,
            routing_key=self.DELAY_ROUTING_KEY,
            body=str(int(order_id)).encode("utf-8"),
            content_type="application/json",
            headers={"x-delay": int(delay_ms)},
        )

    def purge_queue(self, queue_name: str) -> int:
        """清空指定队列中的残留消息，防止毒丸消息污染后续测试。"""
        conn = pika.BlockingConnection(self._build_parameters())
        try:
            channel = conn.channel()
            res = channel.queue_purge(queue=queue_name)
            return int(res.method.message_count)
        finally:
            conn.close()

    def get_queue_info(self, queue_name: str) -> Dict[str, Any]:
        """通过 RabbitMQ Management API 查询队列实时状态与 arguments 配置。"""
        encoded_vhost = quote(self.vhost, safe="")
        encoded_queue = quote(queue_name, safe="")
        url = f"http://{self.host}:{self.management_port}/api/queues/{encoded_vhost}/{encoded_queue}"
        resp = requests.get(url, auth=(self.username, self.password), timeout=5)
        resp.raise_for_status()
        return resp.json()
