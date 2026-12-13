# 开发进度（STATUS）

> 任何新会话/新终端接手 SeatFlow 开发时，**先读本文件**，再读 SPEC 与 PLAN。

## 当前状态

- 日期：2026-12-13
- 当前阶段：**PLAN 完成，业务代码未开始**
- 已完成：PROJECT.md、SPEC、PLAN、Maven 多模块骨架、docker-compose（已推送 `origin/main`）
- 下一个任务：**Task 1（依赖编排启动与健康验证）**

## 必读文档（按顺序）

1. `PROJECT.md` — 项目边界与铁律（强制遵守）
2. `docs/superpowers/specs/2026-12-13-seatflow-design.md` — SPEC
3. `docs/superpowers/plans/2026-12-13-seatflow-plan.md` — 实施计划（Task 1~14）

## 执行方式

- 采用 **方案 A：每个任务由独立子代理执行 + 审阅**（skill：`superpowers:subagent-driven-development`）
- 每个任务严格 TDD：失败测试 → 实现 → 通过 → 提交
- 任务进度用 PLAN 中的 `- [ ]` 勾选；**勾选并提交后，在本文件「任务进度」同步更新**

## 任务进度

| Task | 内容 | 状态 |
|---|---|---|
| T1 | 依赖编排启动与健康验证 | ⬜ 未开始 |
| T2 | 通用返回与错误码 | ⬜ 未开始 |
| T3 | 数据库迁移 | ⬜ 未开始 |
| T4 | 用户注册/登录与 JWT | ⬜ 未开始 |
| T5 | 场次/座位查询与 Redis 座位图缓存 | ⬜ 未开始 |
| T6 | Redis Lua 原子锁座与释放 | ⬜ 未开始 |
| T7 | 订单、状态机与锁座下单 | ⬜ 未开始 |
| T8 | 超时释放消费者 | ⬜ 未开始 |
| T9 | Mock 支付网关 | ⬜ 未开始 |
| T10 | 支付发起 | ⬜ 未开始 |
| T11 | 支付回调（验签/幂等/状态机） | ⬜ 未开始 |
| T12 | 异步出票 | ⬜ 未开始 |
| T13 | 故障注入端到端验证 | ⬜ 未开始 |
| T14 | 我的订单查询 | ⬜ 未开始 |

## 环境速查

```bash
export JAVA_HOME=/Users/pp/Library/Java/JavaVirtualMachines/azul-17.0.20.1/Contents/Home
cd /Users/pp/java-program/seatflow
docker compose up -d          # MySQL:3306 Redis:6379 RocketMQ:9876
mvn -B clean verify           # 构建 + 测试
git push                      # 走 127.0.0.1:12000 代理，gh 已登录 lukxo-1
```

## 环境注意事项

- 本机默认 Java 是 21，**必须** `JAVA_HOME` 指向 Zulu 17 再跑 Maven
- 机器 Maven 3.9.11，禁止引入 Maven wrapper
- 本机 git 凭据已配 `gh auth setup-git`（lukxo-1），代理 `http://127.0.0.1:12000`

## 近期决策记录

- 业务场景：座位型抢票（场次 → 座位图 → 锁座 → 支付 → 出票），明确不做影院管理/退改签/真实支付渠道/前端
- Redis 为锁座期间座位状态权威源；MySQL 唯一约束为幂等最终防线
- RocketMQ 选 5.x（`timerWheelEnable=true`），15 分钟精确延迟；若 starter 不兼容易时刻延迟，回退 4.x 延迟级别（15m = level 14），封装在 `MessagePublisher.sendDelay` 内
- 回调接口「业务已处理一律返回 200」，仅验签失败返回 403
