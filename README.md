# SeatFlow

基于 Spring Boot 3 的座位型抢票后端项目，用 Redis Lua 原子锁座、RocketMQ 延迟消息超时释放座位，并通过模拟支付网关回调实现支付到出票的完整链路。

## 模块

- `seatflow-server`：主业务服务（8080）
- `seatflow-mock-pay`：模拟支付网关（8081，支持故障注入）

## 文档

- [项目边界与铁律](PROJECT.md)
- [开发进度（新会话先读）](docs/STATUS.md)
- [设计 SPEC](docs/superpowers/specs/2026-12-13-seatflow-design.md)
- [实施计划 PLAN](docs/superpowers/plans/2026-12-13-seatflow-plan.md)

## 本地环境

```bash
docker compose up -d
```

MySQL：`localhost:3306/seatflow`（seatflow/seatflow），Redis：`localhost:6379`，RocketMQ NameServer：`localhost:9876`。

## 构建

```bash
export JAVA_HOME=/Users/pp/Library/Java/JavaVirtualMachines/azul-17.0.20.1/Contents/Home
mvn clean verify
```
