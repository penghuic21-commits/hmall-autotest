"""hmall 网关 HTTP 客户端封装。"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

import requests

try:
    import allure
except ImportError:  # pragma: no cover
    allure = None


def parse_long_id(raw_value: Any) -> int:
    """兼容后端 JsonConfig 将 Long 序列化为字符串的返回格式。"""
    if isinstance(raw_value, bool):
        raise ValueError(f"非法的 ID 值: {raw_value!r}")
    if isinstance(raw_value, int):
        return raw_value
    text = str(raw_value).strip().strip('"')
    return int(text)


def _attach_http_trace(name: str, method: str, url: str, payload: Any, resp: requests.Response) -> None:
    """将关键 HTTP 请求与响应摘要附加到 Allure 报告，非 Allure 环境静默跳过。"""
    if allure is None:
        return
    try:
        body_preview = resp.text[:1000] if resp.text else ""
        trace = {
            "request": {
                "method": method,
                "url": url,
                "payload": payload,
            },
            "response": {
                "status_code": resp.status_code,
                "body": body_preview,
            },
        }
        allure.attach(
            json.dumps(trace, ensure_ascii=False, indent=2),
            name=name,
            attachment_type=allure.attachment_type.JSON,
        )
    except Exception:
        # 并发子线程或非 Allure 运行时忽略附件写入异常，避免干扰主断言
        pass


class HmallApiClient:
    """面向网关 (8080) 的业务接口客户端。"""

    def __init__(
        self,
        base_url: str,
        timeout: int = 10,
        token: Optional[str] = None,
        user_id: Optional[int] = None,
        attach_trace: bool = True,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.token = token
        self.user_id = user_id
        self.attach_trace = attach_trace
        self.session = requests.Session()
        if token:
            # 网关 AuthGlobalFilter 直接读取裸 token，不能加 Bearer 前缀
            self.session.headers.update({"authorization": token})

    def set_token(self, token: str, user_id: Optional[int] = None) -> None:
        """设置当前会话 JWT Token 与用户 ID。"""
        self.token = token
        self.user_id = user_id
        self.session.headers.update({"authorization": token})

    def clone_with_token(self, attach_trace: bool = False) -> "HmallApiClient":
        """克隆独立 Session 的客户端实例，用于多线程并发压测隔离连接池。"""
        return HmallApiClient(
            base_url=self.base_url,
            timeout=self.timeout,
            token=self.token,
            user_id=self.user_id,
            attach_trace=attach_trace,
        )

    def close(self) -> None:
        """关闭底层 HTTP 连接池。"""
        self.session.close()

    def _request(
        self,
        method: str,
        path: str,
        trace_name: Optional[str] = None,
        **kwargs: Any,
    ) -> requests.Response:
        url = f"{self.base_url}{path}"
        kwargs.setdefault("timeout", self.timeout)
        resp = self.session.request(method, url, **kwargs)
        if self.attach_trace and trace_name:
            payload = kwargs.get("json") or kwargs.get("params")
            _attach_http_trace(trace_name, method, url, payload, resp)
        return resp

    def login(self, username: str, password: str, remember_me: bool = False) -> Dict[str, Any]:
        """用户登录并自动保存 JWT Token 到请求头。"""
        resp = self._request(
            "POST",
            "/users/login",
            trace_name="POST /users/login",
            json={"username": username, "password": password, "rememberMe": remember_me},
        )
        resp.raise_for_status()
        data = resp.json()
        token = data["token"]
        user_id = parse_long_id(data["userId"])
        self.set_token(token, user_id)
        return data

    def list_addresses(self) -> List[Dict[str, Any]]:
        """查询当前登录用户的收货地址列表。"""
        resp = self._request("GET", "/addresses", trace_name="GET /addresses")
        resp.raise_for_status()
        return resp.json()

    def create_order(
        self,
        address_id: int,
        details: List[Dict[str, int]],
        payment_type: int = 3,
    ) -> requests.Response:
        """提交订单（paymentType=3 表示余额支付）。"""
        return self._request(
            "POST",
            "/orders",
            trace_name="POST /orders",
            json={
                "addressId": address_id,
                "paymentType": payment_type,
                "details": details,
            },
        )

    def query_order(self, order_id: int) -> requests.Response:
        """根据订单 ID 查询订单详情。"""
        return self._request("GET", f"/orders/{order_id}", trace_name=f"GET /orders/{order_id}")

    def mark_order_pay_success(self, order_id: int) -> requests.Response:
        """调用标记订单已支付接口（用于越权零元改单与非法状态跃迁验证）。"""
        return self._request("PUT", f"/orders/{order_id}", trace_name=f"PUT /orders/{order_id}")

    def apply_pay_order(
        self,
        biz_order_no: int,
        amount: int,
        pay_channel_code: str = "balance",
        pay_type: int = 5,
        order_info: str = "hmall-autotest",
    ) -> requests.Response:
        """申请支付单（余额支付 payType=5）。"""
        return self._request(
            "POST",
            "/pay-orders",
            trace_name="POST /pay-orders",
            json={
                "bizOrderNo": biz_order_no,
                "amount": amount,
                "payChannelCode": pay_channel_code,
                "payType": pay_type,
                "orderInfo": order_info,
            },
        )

    def try_pay_by_balance(self, pay_order_id: int, pay_password: str) -> requests.Response:
        """使用用户余额确认支付。"""
        return self._request(
            "POST",
            f"/pay-orders/{pay_order_id}",
            trace_name=f"POST /pay-orders/{pay_order_id}",
            json={"id": pay_order_id, "pw": pay_password},
        )

    def query_pay_order_by_biz(self, biz_order_no: int) -> requests.Response:
        """按业务订单号查询支付单。"""
        return self._request(
            "GET",
            f"/pay-orders/biz/{biz_order_no}",
            trace_name=f"GET /pay-orders/biz/{biz_order_no}",
        )

    def query_carts(self) -> requests.Response:
        """查询当前登录用户的购物车列表。"""
        return self._request("GET", "/carts", trace_name="GET /carts")

    def add_cart_item(self, item_id: int) -> requests.Response:
        """将指定商品加入购物车。"""
        return self._request(
            "POST",
            "/carts",
            trace_name="POST /carts",
            json={"itemId": item_id},
        )

    def delete_cart_items(self, item_ids: List[int]) -> requests.Response:
        """批量删除购物车中的商品条目。"""
        return self._request(
            "DELETE",
            "/carts",
            trace_name="DELETE /carts",
            params={"ids": ",".join(str(i) for i in item_ids)},
        )
