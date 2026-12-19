# hmall 分布式核心交易链路专项测试过程与修复对比报告

> **项目定位**：面向微服务电商核心交易链路（`hm-gateway` / `item-service` / `cart-service` / `user-service` / `trade-service` / `pay-service`）的深水区质量保障专项，聚焦**状态机与资金库存一致性、RabbitMQ 异步消息幂等与竞态、OpenFeign 熔断降级与故障注入、JMeter 并发压测与源码级 Bug 挖掘修复闭环**。  
> **工程隔离**：测试框架与压测资产独立建仓于 `d:\pycode\hmall-autotest`；仅在 Stage 5 获得授权后对 `d:\javacode\hmall` 实施 4 处精准最小修复。  
> **测试环境**：Windows 11（PowerShell 5.1）、JDK 17、Maven 3.8.1、Python 3.11.6、JMeter 5.6.3、Allure CLI；MySQL (`192.168.37.129:3306`)、RabbitMQ (`192.168.37.129:5672` / 管理端 `15672`, vhost `/hmall`)、Nacos (`192.168.37.129:8848`)、Elasticsearch (`192.168.37.129:9200`)。  
> **环境前提备注**：虚拟机未启动 `seata-server`，因此 `item-service`、`cart-service`、`trade-service` 均以 `--seata.enabled=false` 启动（未改动源码 Seata 注解），同时 `hm-pay.pay_order` 尚未创建 `uk_pay_order_biz_order_no` 唯一索引。报告中所有结论均严格基于该实测环境。

---

## 一、独立测试工程架构

```text
d:\pycode\hmall-autotest\
├── config/env.yaml                           # 微服务端口、MySQL、RabbitMQ、测试账号配置（支持 HMALL_* 环境变量覆盖）
├── core/
│   ├── config_loader.py                      # 配置加载器
│   ├── api_client.py                         # 网关 HTTP 客户端（裸 JWT 鉴权、Long 字符串解析、多线程 Session 克隆、Allure 追踪）
│   ├── db_client.py                          # MySQL 跨库断言与沙箱隔离客户端（autocommit=True 防快照陈旧）
│   └── mq_client.py                          # RabbitMQ 直连注入（JSON 序列化、x-delay）与 Management API 观测
├── jmeter/
│   └── order_create_stress.jmx               # 双线程组交叉商品 [A,B] vs [B,A] 下单压测计划
├── scripts/
│   ├── check_env.py                          # 微服务端口、库表约束、MQ、登录链路一键体检
│   ├── manage_services.ps1                   # 6 个微服务启停/状态管理脚本（支持单服务故障注入）
│   └── run_jmeter_bench.py                   # JMeter 压测编排、jstack 抓取、JTL 指标解析与脏数据清理
├── tests/
│   ├── conftest.py                           # session 级 cfg/db/api/mq 与 function 级 trade_sandbox 沙箱夹具
│   ├── stage1_trade_consistency/             # Stage 1：交易状态机与资金/库存一致性（9 项）
│   ├── stage2_mq_idempotency/                # Stage 2：RabbitMQ 幂等、延迟关单与并发竞态（6 项）
│   ├── stage3_fault_injection/               # Stage 3：OpenFeign 熔断降级、停服注入与配置审计（3 项）
│   └── stage4_stress_and_deadlock/           # Stage 4：交叉商品并发死锁专项（1 项）
├── reports/
│   ├── allure-results/                       # 修复前全量原始取证数据（Stage 1~4）
│   ├── allure-after-results/                 # 修复后回归原始数据（Stage 1/2/4 + BUG-006）
│   ├── jmeter_before_html/index.html         # 修复前 JMeter HTML 压测报告
│   ├── jmeter_after_html/index.html          # 修复后稳态 JMeter HTML 压测报告
│   ├── jmeter_before_summary.json            # 修复前指标汇总 JSON
│   ├── jmeter_after_summary.json             # 修复后稳态指标汇总 JSON
│   └── jstack_item_before.txt                # 修复前压测中 item-service 线程栈铁证
└── docs/
    ├── PROJECT_PROCESS_REPORT.md             # 本文档
    └── INTERVIEW_PREP_AND_RESUME.md          # 简历 STAR 话术与面试防问穿速查手册
```

---

## 二、全流程执行结果总览（Stage 1 ～ Stage 5）

### 2.1 修复前基线探测结果

| 阶段 | 专项主题 | 用例数 | 执行结果 | 核心产出与发现 |
| :--- | :--- | :---: | :---: | :--- |
| **Stage 1** | 交易状态机与资金/库存一致性 | 9 | `7 passed, 2 xfailed` (19.59s) | 验证单商品并发防超卖与并发支付防双扣通过；实锤 **BUG-001（零元白嫖改单）**、**BUG-002（int32 负金额溢出）** |
| **Stage 2** | RabbitMQ 幂等、超时关单与竞态 | 6 | `3 passed, 3 xfailed` (31.15s) | 验证 `pay.success` 重复/迟到幂等、11.03s 自动关单退库、延迟查单补偿通过；实锤 **BUG-003（已关单仍扣款）**、**3/3 并发竞态单边账**、**BUG-004（无 DLQ 丢弃毒丸消息）** |
| **Stage 3** | OpenFeign 熔断降级与故障注入 | 3 | `1 passed, 2 xfailed` (4.71s + 9.70s) | 停 `item-service` 验证 `GET /carts` 降级保活 200 及 `POST /carts` 误报下架；实锤 **BUG-005（停 `trade-service` 扣款回滚单边账）**、**BUG-006（Sentinel 未接入 & Fallback 漏注册）** |
| **Stage 4** | 交叉多商品并发死锁 + JMeter 基线 | 1 + 压测 | `1 xfailed` (5.21s) + 压测基线 | 16 线程交叉下单 32 单失败 14 单（43.75%）；JMeter 100 请求错误率 18.0%、TPS 22.91、`jstack` 抓到 14 线程阻塞在 `sleep(500)` |

### 2.2 修复后回归验证结果

* **修复后 XPASS 校验**：保留 `xfail(strict=True)` 重跑 5 个已修复缺陷用例（`BUG-001`、`BUG-002`、`BUG-003`、`BUG-005`、`BUG-007`），**5/5 全部精准触发 `[XPASS(strict)]`**，随后升级为正式回归断言。
* **修复后全量回归**（Stage 1 + Stage 2 + Stage 4，输出至 `reports/allure-after-results`）：**`14 passed, 2 xfailed in 35.38s`**；叠加 `BUG-006` 审计 **`1 xfailed in 0.27s`**；`BUG-005` 停服场景在升级前已获 `[XPASS(strict)]` 实证。
* **依然保持 `XFAIL` 的 3 项（诚实记录，不掩盖）**：
  1. `test_bug004_mq_missing_dlq_and_poison_message_handling`：按最小改动策略暂未改造 RabbitMQ 死信交换机配置。
  2. `test_bug006_trade_missing_sentinel_and_pay_client_fallback_unregistered`：暂未给 `trade-service` 引入 Sentinel Starter 依赖。
  3. `test_concurrent_delay_close_and_balance_pay_race`：**3 轮仍全部命中单边账（3/3）**！证明仅在支付前增加一次 `queryOrderForPay` 校验，只能拦住“已关闭后的串行支付（BUG-003）”，拦不住“**查完订单状态通过后、bcrypt 校验扣款期间被关单线程抢跑**”的 Check-Then-Act 并发时间窗漏洞（详见第四节分析）。

---

## 三、源码级 7 大真实缺陷台账（BUG-001 ～ BUG-007）

| 编号 | 缺陷标题 | 严重级 | 源码位置 | 缺陷根因（大白话） | 修复前实锤证据 | 修复状态与修复后实证 |
| :--- | :--- | :---: | :--- | :--- | :--- | :--- |
| **BUG-001** | 越权调用 `PUT /orders/{id}` 零元白嫖改单 | P0 | `OrderController.java:59-68` / `AuthGlobalFilter.java` | 内部改单接口暴露给网关，只校验“订单是不是当前用户的”，没校验付没付钱 | `order_id=2134183728738795522`，直接 `PUT` 返回 **`200`**，`status=2`，`pay_order_exists=false`，`balance_deducted=0` | **已修复**：网关拦截 `PUT /orders/*` 与 `/pay-orders/internal/**` 返回 **`403`**，`status` 保持 `1` |
| **BUG-002** | 下单总价 `int32` 溢出导致负数金额落库 | P1 | `OrderServiceImpl.java:93-100` | 用 32 位 `int` 累加 `price * num`，超过 21.47 亿分发生整型回绕成负数 | `order_id=2134183757822099458`，下单 `200`，预期 `2,200,000,000` 分，库内 `total_fee=-2,094,967,296` | **已修复**：改用 `long` + `Math.multiplyExact`/`Math.addExact` 并拦截超过 `Integer.MAX_VALUE` 的订单 |
| **BUG-003** | 关单未作废支付单 + 支付前未查订单状态 | P0 | `PayOrderServiceImpl.java:78-82` / `OrderServiceImpl.java:136-159` | 超时关单只改了交易单与库存，没关支付单；余额支付也没反查订单状态，导致已关单继续扣款 | `order_id=2134185007091351553`，支付返回 **`200`**，**`balance_deducted=200`、`pay_order_status=3`、`order_status=5`、`item_stock=5`** | **串行已修复**：支付前强查交易订单状态，已关闭单拒付 **`balance_deducted=0`**（但**并发竞态窗口与事务回滚小瑕疵见下文风险**） |
| **BUG-004** | 核心 MQ 队列缺 DLQ，毒丸消息静默丢弃 | P2 | `PayStatusListener.java:18-22` / `trade-service/application.yaml` | 未声明 `x-dead-letter-exchange` 与重试上限，非法消息报错后直接丢弃无审计 | `pay_queue_arguments={}`、`delay_queue_arguments={}`；注入 `"not_a_valid_order_id"` 抛 `LongDeserializer` 异常，队列消息数 `0` | **遗留跟踪**（`XFAIL`）：待补死信交换机/队列 + 重试耗尽入 DLQ 策略 |
| **BUG-005** | 停 `trade-service` 导致扣款成功但支付单回滚 | P0 | `PayOrderServiceImpl.java:110` | 仅本地 `@Transactional`：`deductMoney` 远程已提交扣款，后续同步 Feign 通知 `trade` 报错触发本地事务回滚 | `order_id=2134186072415207426`，返回 **`500`**，**`balance_deducted=300`、`ledger_count=1`，但 `pay_order_status=1`（回滚）** | **已修复**：同步通知与发 MQ 均加异常捕获降级，依赖延迟查单兜底，验证 `[XPASS(strict)]` |
| **BUG-006** | `trade-service` 未接 Sentinel 且 `PayClientFallback` 漏注册 | P2 | `DefaultFeignConfig.java` / `trade-service/pom.xml` / `application.yaml` | 全仓只有 `cart-service` 启用了 Sentinel；交易侧降级工厂未注册 Bean，降级假生效 | 三项静态检查全部为 `false` | **遗留跟踪**（`XFAIL`）：待引入 Starter、开开关并注册 Bean |
| **BUG-007** | 多商品交叉并发下单触发 MySQL 行锁死锁 | P0 | `ItemServiceImpl.java:33-62` | 循环 `UPDATE item` 时未按 `itemId` 排序，并发买 `[A,B]` 和 `[B,A]` 形成环路等待死锁 | Pytest 32 单失败 **`14` 单（43.75%）**，死锁日志 `70` 行；JMeter 100 单错误率 **`18.0%`**，死锁日志 `90` 行 | **已修复**：`deductStock`/`restoreStock` 先按 `itemId` 升序排列后再更新；回归 **32/32 与 100/100 全部 200，死锁日志 `0` 行** |

> [!NOTE]
> **Stage 3 额外实测发现**：停掉 `item-service` 时，`cart-service` 的 `GET /carts` 成功触发 Sentinel 降级保活返回 `HTTP 200`（保留商品快照，`newPrice=null`）；但 `POST /carts` 因 `ItemClientFallackFactory.queryItemByIds` 返回空列表，在 `CartServiceImpl.java:59` 抛出 `BizIllegalException("商品不存在或已下架")` 并返回 `500`——将“下游服务故障”误报为“业务商品下架”，建议后续改为显式抛出“商品服务暂不可用”。

---

## 四、JMeter 修复前后压测对比与 `jstack` 排查铁证

### 4.1 压测模型
* **脚本**：`jmeter/order_create_stress.jmx`（JMeter 5.6.3 CLI 无头模式）
* **场景**：2 个并列线程组（Group A 买 `[itemA, itemB]`，Group B 买 `[itemB, itemA]`）× 每组 10 线程（总并发 20）× 5 循环 = **100 个交叉多商品下单请求**（每次独立创建高库存隔离商品并自动清理）。

### 4.2 核心指标对比表（含冷启动反例）

| 指标 | 修复前基线 (`before`) | 修复后首次冷启动（未预热反例） | 修复后预热稳态 (`after`) | 稳态 vs 基线变化 |
| :--- | :---: | :---: | :---: | :---: |
| 总请求数 | 100 | 100 | 100 | — |
| 成功 / 失败 | 82 / **18** | 100 / 0 | **100 / 0** | 失败数清零 |
| **错误率** | **18.0%** | 0.0% | **0.0%** | **-18.0 pct（降 100%）** |
| **MySQL 死锁日志数** | **90 行** | 0 行 | **0 行** | **彻底根除（-100%）** |
| 压测总耗时 | 4.36s | 6.89s | **2.11s** | **-51.6%** |
| **TPS** | **22.91** | 14.52 | **47.44** | **+107.1%** |
| **平均 RT** | 687.49ms | 1286.30ms | **281.36ms** | **-59.1%** |
| P90 | 758.0ms | 4638.0ms | **409.0ms** | **-46.0%** |
| P95 | 769.0ms | 4989.0ms | **422.0ms** | **-45.1%** |
| P99 | 782.0ms | 5143.0ms | **436.0ms** | **-44.2%** |
| Max | 785.0ms | 5194.0ms | **448.0ms** | **-42.9%** |

> [!TIP]
> **冷启动数据说明（面试加分点）**：服务刚重启后直接跑的首轮压测中，前 20 个请求耗时集中在 `4030~5194ms`（JIT 编译、Spring 容器、数据库连接池与 Nacos 缓存首次初始化），第 21 个请求起立刻降至 `270~462ms`。因此正式对比**必须先做预热**，采用稳态数据 `after`。  
> **为什么移除 `sleep(500)` 后稳态 Avg RT 仍有 `281ms`？** 本机 20 线程跨网络访问虚拟机 MySQL，每个下单请求包含 4 次同步远程调用，且 20 线程争抢同一组 2 个商品的行锁（锁排队），属于当前单机+虚拟机环境的合理物理下限。

### 4.3 `jstack` 线程栈排查铁证（`reports/jstack_item_before.txt`）
修复前压测进行到第 2.5 秒时，抓取 `item-service` JVM 线程栈快照，精确命中 **`14` 个 Tomcat 工作线程** 同时阻塞在 `TIMED_WAITING (sleeping)`：

```text
java.lang.Thread.State: TIMED_WAITING (sleeping)
    at cn.hutool.core.thread.ThreadUtil.sleep(ThreadUtil.java:353)
    at com.hmall.item.controller.ItemController.queryItemByIds(ItemController.java:42)
```

---

## 五、Stage 5 源码修改清单与遗留风险评估

| 修改文件 | 改动内容 | 风险与遗留问题说明 |
| :--- | :--- | :--- |
| `hm-gateway/.../AuthGlobalFilter.java` | 新增 `isInternalPath()`，拦截经网关的 `PUT /orders/*` 与 `/pay-orders/internal/**` 返回 `403` | 服务间 OpenFeign 直连微服务不走网关，无副作用；需注意后续若新增面向前端的 `PUT /orders/*` 业务接口须细化路径匹配 |
| `trade-service/.../OrderServiceImpl.java` | 金额累加改 `long` + `Math.multiplyExact`/`Math.addExact`，超 `Integer.MAX_VALUE` 抛 `BadRequestException` | 未改变库表 `total_fee` INT 类型，仅守住安全上限；更大金额场景需演进为 `BIGINT` |
| `pay-service/.../PayOrderServiceImpl.java` | ① 余额支付前调用 `tradeClient.queryOrderForPay` 校验订单状态；② 同步通知 `markOrderPaySuccess` 与发 MQ 加 `try-catch` 降级 | **两项已知遗留缺陷**：① 支付前强查存在 **Check-Then-Act 并发时间窗**（已由 `test_concurrent_delay_close_and_balance_pay_race` 3/3 复现）；② 抛出 `BizIllegalException` 会触发 `@Transactional` 回滚，导致前一句将 `pay_order` 置为 `TRADE_CLOSED` 的更新也被回滚（`pay_order.status` 仍为 `1`），需改用独立事务 `REQUIRES_NEW` 或外提校验 |
| `item-service/.../ItemServiceImpl.java` | `deductStock` 与 `restoreStock` 先拷贝并按 `itemId` 升序排列后再循环更新 | 彻底消除交叉商品行锁环路死锁；仅对 `items` 做浅拷贝排序，零外部行为副作用 |
| `item-service/.../ItemController.java` | 移除 `queryItemByIds` 中的 `ThreadUtil.sleep(500)` 及无用 import | 消除人工阻塞瓶颈，恢复真实吞吐能力 |

### 后续演进建议（优先级排序）
1. **P0**：解决“关单 vs 支付并发窗口”——引入以 `orderId` 为粒度的分布式锁，或将“支付单成功但关单先完成”纳入自动原路退款/异常对账任务；并将 `BUG-003` 中的关闭支付单操作置于独立事务或移出抛异常的事务方法。
2. **P0**：在测试/生产库执行 `database/migration/V1__add_business_unique_keys.sql` 补齐 `uk_pay_order_biz_order_no` 唯一索引；恢复并演练 `seata-server` 开启状态下的全局事务回滚。
3. **P1**：为 `trade.pay.success.queue` 与 `trade.delay.order.queue` 补齐 `x-dead-letter-exchange` 死信队列与重试上限（关闭 **BUG-004**）。
4. **P2**：为 `trade-service` 引入 Sentinel 并注册 `PayClientFallback` Bean（关闭 **BUG-006**），同时优化 `cart-service` 降级语义，避免把下游宕机误报成“商品不存在或已下架”。
