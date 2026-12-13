# SeatFlow — 项目说明（给 Claude Code / 新会话）

## 接手顺序

1. 读 `docs/STATUS.md` — 当前进度、环境速查、近期决策
2. 读 `PROJECT.md` — 项目边界与铁律（强制约束，不得违反）
3. 读 `docs/superpowers/specs/2026-12-13-seatflow-design.md` — SPEC
4. 读 `docs/superpowers/plans/2026-12-13-seatflow-plan.md` — PLAN（Task 1~14）

## 工作方式

- **SDD + TDD**：SPEC → PLAN → 逐任务执行；每个任务先写失败测试，再实现，通过后提交。
- 执行方式：每个任务由独立子代理执行 + 审阅（`superpowers:subagent-driven-development`）。
- 每完成一个任务：勾选 PLAN 中的步骤、更新 `docs/STATUS.md` 任务进度表、提交。
- 任务完成但用户未明确要求时，不要开始下一个任务。

## 构建

```bash
export JAVA_HOME=/Users/pp/Library/Java/JavaVirtualMachines/azul-17.0.20.1/Contents/Home
docker compose up -d      # MySQL 3306 / Redis 6379 / RocketMQ 9876
mvn -B clean verify
```

- 禁止引入 Maven wrapper；使用机器 Maven 3.9.11。
- 所有接口返回 `Result<T>`；订单状态只能经 `OrderStateMachine` 变更。
