# hmall 分布式核心交易链路自动化专项（独立测试仓）

定位：聚焦 `trade-service` / `pay-service` / `item-service` / `user-service` 核心交易链路的深水区质量保障，涵盖状态机校验、资金与库存一致性、MQ 幂等与竞态、微服务熔断降级与源码级漏洞复现。

## 目录结构
- `config/env.yaml`：网关、微服务端口、MySQL、RabbitMQ 与测试账号配置（支持环境变量覆盖）
- `core/api_client.py`：面向 `hm-gateway (8080)` 的 HTTP 客户端（处理裸 JWT 鉴权与 `Long` 字符串序列化）
- `core/db_client.py`：面向 `hm-user` / `hm-item` / `hm-trade` / `hm-pay` 的跨库断言与沙箱隔离清理
- `scripts/check_env.py`：启动前环境与库表约束一键体检脚本
- `tests/stage1_trade_consistency/`：Stage 1 交易状态机与资金/库存一致性专项用例

## 常用命令（Windows PowerShell 5.1）

1. 检查环境与端口连通性：
```powershell
cd d:\pycode\hmall-autotest
.\.venv\Scripts\python.exe scripts\check_env.py
```

2. 运行 Stage 1 全量用例并生成 Allure 原始数据：
```powershell
cd d:\pycode\hmall-autotest
.\.venv\Scripts\python.exe -m pytest -m stage1 --alluredir=reports\allure-results
```

3. 打开 Allure 交互式报告：
```powershell
allure serve reports\allure-results
```
