# SeatFlow 实施计划（PLAN）

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 实现 SeatFlow 主链路——登录、座位图、Redis Lua 锁座、模拟支付回调（验签/幂等/状态机）、RocketMQ 出票与超时释放。

**Architecture:** Maven 多模块。`seatflow-server` 承载业务；`seatflow-mock-pay` 作为独立进程模拟支付平台，通过 HTTP 出站下单、入站回调，暴露故障注入开关。Redis 为座位状态权威源（Lua 原子操作），MySQL 为最终持久化（唯一约束兜底幂等），RocketMQ 延迟消息驱动超时释放、普通消息驱动异步出票。

**Tech Stack:** JDK 17、Spring Boot 3.3.5、Spring Security + jjwt（JWT）、MyBatis、Spring Data Redis（Lettuce + DefaultRedisScript）、RocketMQ 5.x（rocketmq-spring-boot-starter 2.3.1）、Flyway、JUnit 5 + Mockito + Testcontainers。

**参考 SPEC：** `docs/superpowers/specs/2026-12-13-seatflow-design.md`

**接手指南：** `docs/STATUS.md`（新会话先读进度与环境速查）

## Global Constraints

- **构建环境**：`export JAVA_HOME=/Users/pp/Library/Java/JavaVirtualMachines/azul-17.0.20.1/Contents/Home`，使用机器 `mvn`（3.9.11），禁止引入 `mvnw`/`.mvn/`。
- 技术栈锁定（见 PROJECT.md），不新增中间件或存储。
- 所有对外接口返回 `Result<T>`，错误码来自 `ErrorCode` 枚举，禁止裸抛 500。
- 订单状态变更只能走 `OrderStateMachine`，禁止直接 `UPDATE status`。
- 幂等最终防线是数据库唯一约束（`payment.provider_trade_no`、`ticket(order_id, seat_id)`、未释放的 `seat_lock(show_id, seat_id)`）。
- TDD：每个任务先写失败测试 → 实现 → 通过 → 提交。
- 中文注释、提交信息；技术名词保留英文。
- ERROR 码约定：`1xxx` 用户、`2xxx` 场次、`3xxx` 订单/锁座、`4xxx` 支付、`9001` 系统错误。

## 文件结构

```
seatflow/
├── seatflow-server/src/main/java/com/seatflow/
│   ├── SeatflowServerApplication.java
│   ├── common/            # Result、ErrorCode、BizException、GlobalExceptionHandler
│   ├── config/            # SecurityConfig、JwtFilter、MyBatis/RocketMQ/Redis 配置
│   ├── user/              # 用户：User、UserMapper、UserService、AuthController、JwtService
│   ├── show/              # 场次/座位：Show、Seat、ShowController、SeatQueryService
│   ├── lock/              # 锁座：SeatLockService（Lua）、SeatLuaScript
│   ├── order/             # 订单：Order、OrderMapper、OrderService、OrderController、OrderStateMachine、OrderNoGenerator
│   ├── payment/           # 支付：Payment、PaymentMapper、PaymentService、PayCallbackController、SignatureVerifier、PayGatewayClient
│   ├── ticket/            # 出票：Ticket、TicketMapper、TicketService
│   └── mq/                # OrderPaidConsumer、SeatLockExpireConsumer、MessagePublisher
├── seatflow-server/src/main/resources/
│   ├── application.yml
│   ├── lua/lock_seats.lua
│   ├── lua/release_seats.lua
│   ├── db/migration/V1__init.sql ...
│   └── mapper/*.xml
└── seatflow-mock-pay/src/main/java/com/seatflow/mockpay/
    ├── MockPayApplication.java
    ├── MockPayController.java
    ├── PayCallbackSender.java
    └── FaultMode.java
```

### 通用接口签名（跨任务契约）

```java
// common/Result.java
public record Result<T>(int code, String message, T data) {
    public static <T> Result<T> ok(T data);
    public static <T> Result<T> ok();
    public static <T> Result<T> fail(ErrorCode code);
}

// common/ErrorCode.java  枚举：code, message
// common/BizException.java  RuntimeException { ErrorCode code; }

// user/JwtService:  String issue(long userId);
//                   Long parseUserId(String token);   // 非法返回 null
// user/CurrentUser: Long userId();                  // 从 SecurityContextHolder 读取

// show/SeatQueryService: List<SeatView> seatPlot(long showId);

// lock/SeatLockService:  boolean lock(long showId, List<Long> seatIds, String orderNo);
//                        void release(long showId, List<Long> seatIds);

// order/OrderStateMachine: static void transit(OrderStatus from, OrderStatus to); // 非法抛 BizException

// payment/SignatureVerifier: String sign(Map<String,String> params);
//                             boolean verify(Map<String,String> params, String sign);

// payment/PayGatewayClient: PayCreated create(CreatePayCommand cmd); // HTTP → mock-pay
```

---

## Phase P0：基础设施就绪

### Task 1: 依赖编排启动与健康验证

**Files:**
- Create: `docs/demo.md`

**Interfaces:** 无（运维验证）

- [ ] **Step 1: 启动依赖**

```bash
cd /Users/pp/java-program/seatflow && docker compose up -d
docker compose ps
```

Expected: mysql / redis / namesrv / broker 均为 Up（mysql 显示 healthy）。

- [ ] **Step 2: 验证连通**

```bash
docker exec seatflow-mysql mysql -useatflow -pseatflow -e "select 1 from dual;"
docker exec seatflow-redis redis-cli ping
docker exec seatflow-broker sh mqadmin clusterList -n namesrv:9876
```

Expected: `1`、`PONG`、clusterList 输出含 `DefaultCluster`。

- [ ] **Step 3: 写 `docs/demo.md` 初始骨架**（环境启动步骤、演示用例清单 AC-8/9/10 占位章节）

- [ ] **Step 4: Commit**

```bash
git add docs/demo.md && git commit -m "chore: 记录本地环境启动与连通验证"
```

Expected: commit 成功。

### Task 2: 通用返回与错误码

**Files:**
- Create: `common/Result.java`, `common/ErrorCode.java`, `common/BizException.java`, `common/GlobalExceptionHandler.java`
- Test: `seatflow-server/src/test/java/com/seatflow/common/ResultTest.java`

**Interfaces:**
- Produces: `Result<T>`、`ErrorCode`、`BizException`

- [ ] **Step 1: 写失败测试**

```java
class ResultTest {
    @Test
    void ok_wrapsDataWithCodeZero() {
        Result<String> r = Result.ok("x");
        assertEquals(0, r.code());
        assertEquals("x", r.data());
    }

    @Test
    void fail_usesErrorCode() {
        Result<Void> r = Result.fail(ErrorCode.SEAT_LOCKED);
        assertEquals(3001, r.code());
        assertEquals("座位已被锁定", r.message());
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

```bash
cd seatflow && mvn -q -pl seatflow-server test -Dtest=ResultTest
```

Expected: 编译失败（符号不存在）。

- [ ] **Step 3: 最小实现**

`ErrorCode`（初始成员：`INVALID_PARAM(1002)`, `USERNAME_EXISTS(1001)`, `LOGIN_FAILED(1003)`, `UNAUTHORIZED(1004)`, `SHOW_NOT_FOUND(2001)`, `SEAT_LOCKED(3001)`, `SEAT_NOT_FOUND(3002)`, `TOO_MANY_PENDING_ORDERS(3003)`, `ORDER_STATUS_INVALID(3004)`, `ORDER_NOT_FOUND(3005)`, `PAY_CREATE_FAILED(4001)`, `AMOUNT_MISMATCH(4002)`, `INVALID_SIGN(4003)`, `SYSTEM_ERROR(9001)`）：

```java
public enum ErrorCode {
    USERNAME_EXISTS(1001, "用户名已存在"), INVALID_PARAM(1002, "参数错误"),
    LOGIN_FAILED(1003, "用户名或密码错误"), UNAUTHORIZED(1004, "未登录或登录已过期"),
    SHOW_NOT_FOUND(2001, "场次不存在"),
    SEAT_LOCKED(3001, "座位已被锁定"), SEAT_NOT_FOUND(3002, "座位不存在"),
    TOO_MANY_PENDING_ORDERS(3003, "未支付订单过多"), ORDER_STATUS_INVALID(3004, "订单状态不允许该操作"),
    ORDER_NOT_FOUND(3005, "订单不存在"),
    PAY_CREATE_FAILED(4001, "发起支付失败"), AMOUNT_MISMATCH(4002, "回调金额不匹配"), INVALID_SIGN(4003, "签名校验失败"),
    SYSTEM_ERROR(9001, "系统错误");
    public final int code; public final String message;
    ErrorCode(int code, String message) { this.code = code; this.message = message; }
}
```

```java
public record Result<T>(int code, String message, T data) {
    public static <T> Result<T> ok(T data) { return new Result<>(0, "ok", data); }
    public static <T> Result<T> ok() { return new Result<>(0, "ok", null); }
    public static <T> Result<T> fail(ErrorCode e) { return new Result<>(e.code, e.message, null); }
}
```

`BizException extends RuntimeException { public final ErrorCode code; }`；`GlobalExceptionHandler` 用 `@RestControllerAdvice` 捕获 `BizException`→`Result.fail`，`MethodArgumentNotValidException`→`INVALID_PARAM`，`Exception`→`SYSTEM_ERROR`。

- [ ] **Step 4: 运行测试确认通过**

```bash
mvn -q -pl seatflow-server test -Dtest=ResultTest
```

Expected: PASS（2 tests）。

- [ ] **Step 5: Commit**

```bash
git add seatflow-server/src && git commit -m "feat(common): 统一返回包装与错误码"
```

### Task 3: 数据库迁移

**Files:**
- Create: `seatflow-server/src/main/resources/db/migration/V1__init.sql`
- Modify: `seatflow-server/pom.xml`（加入 Flyway + flyway-mysql）
- Modify: `application.yml`（`spring.flyway.enabled=true`）
- Modify: `docker-compose.yml`（无需）

**Interfaces:** 表结构与 SPEC §2 对齐

- [ ] **Step 1: 加入 Flyway 依赖**

```xml
<dependency><groupId>org.flywaydb</groupId><artifactId>flyway-core</artifactId></dependency>
<dependency><groupId>org.flywaydb</groupId><artifactId>flyway-mysql</artifactId></dependency>
```

- [ ] **Step 2: 编写 V1__init.sql**

```sql
CREATE TABLE `user` (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  username VARCHAR(32) NOT NULL UNIQUE,
  password VARCHAR(72) NOT NULL,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE `show` (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  name VARCHAR(128) NOT NULL,
  start_time DATETIME NOT NULL,
  seat_count INT NOT NULL
);

CREATE TABLE seat (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  show_id BIGINT NOT NULL,
  seat_no VARCHAR(16) NOT NULL,
  area VARCHAR(32) NOT NULL DEFAULT 'A',
  status TINYINT NOT NULL DEFAULT 0 COMMENT '0可用 1已锁 2已售',
  UNIQUE KEY uk_show_seat (show_id, seat_no)
);

CREATE TABLE `order` (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_no VARCHAR(32) NOT NULL UNIQUE,
  user_id BIGINT NOT NULL,
  show_id BIGINT NOT NULL,
  seat_ids VARCHAR(128) NOT NULL COMMENT '逗号分隔',
  amount DECIMAL(10,2) NOT NULL,
  status VARCHAR(16) NOT NULL,
  expire_at DATETIME NOT NULL,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  KEY idx_user (user_id, created_at),
  KEY idx_status_expire (status, expire_at)
);

CREATE TABLE seat_lock (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  show_id BIGINT NOT NULL,
  seat_id BIGINT NOT NULL,
  order_no VARCHAR(32) NOT NULL,
  released TINYINT NOT NULL DEFAULT 0,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  lock_key BIGINT GENERATED ALWAYS AS (IF(released = 0, show_id, NULL)) STORED,
  UNIQUE KEY uk_live_seat (lock_key, seat_id)
);

CREATE TABLE payment (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  provider_trade_no VARCHAR(64) NOT NULL UNIQUE,
  order_no VARCHAR(32) NOT NULL,
  amount DECIMAL(10,2) NOT NULL,
  status VARCHAR(16) NOT NULL,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE ticket (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_no VARCHAR(32) NOT NULL,
  seat_id BIGINT NOT NULL,
  issued_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE KEY uk_order_seat (order_no, seat_id)
);
```

- [ ] **Step 3: 启动 server 触发迁移并验证**

```bash
JAVA_HOME=... mvn -q -pl seatflow-server spring-boot:run &  # 或 test 启动上下文
sleep 30 && docker exec seatflow-mysql mysql -useatflow -pseatflow seatflow -e "show tables;"
```

Expected: 输出 7 张表。

- [ ] **Step 4: Commit**

```bash
git add seatflow-server/pom.xml seatflow-server/src/main/resources && git commit -m "feat(db): 初始化表结构与唯一约束"
```

---

## Phase P1：用户与鉴权

### Task 4: 用户注册/登录与 JWT

**Files:**
- Create: `user/User.java`, `user/UserMapper.java`, `user/UserService.java`, `user/JwtService.java`, `user/AuthController.java`, `config/SecurityConfig.java`, `config/JwtAuthenticationFilter.java`, `user/CurrentUser.java`
- Test: `user/UserServiceTest.java`, `user/JwtServiceTest.java`

**Interfaces:**
- Produces: `POST /api/auth/register`、`POST /api/auth/login`、`JwtService.issue/parseUserId`

- [ ] **Step 1: 写失败测试**

```java
class JwtServiceTest {
    JwtService jwt = new JwtService("test-secret-key-test-secret-key-test-secret-key", 7200);
    @Test void roundTrip() {
        String t = jwt.issue(42L);
        assertEquals(42L, jwt.parseUserId(t));
    }
    @Test void tamperedTokenReturnsNull() {
        assertNull(jwt.parseUserId("abc.def.ghi"));
    }
}
```

```java
class UserServiceTest {
    // 使用 Mockito mock UserMapper：注册成功写入 BCrypt；重复用户名抛 USERNAME_EXISTS；密码错误抛 LOGIN_FAILED
    @Test void registerDuplicate_throws() { ... assertThrows(BizException.class, ...) }
    @Test void loginWrongPassword_throws() { ... }
    @Test void login_OK_returnsToken() { ... }
}
```

- [ ] **Step 2: 运行失败**

```bash
mvn -q -pl seatflow-server test -Dtest='JwtServiceTest,UserServiceTest'
```

Expected: FAIL（编译错误）。

- [ ] **Step 3: 实现**

- `JwtService`：JJWT 0.12 API，HS256，`Keys.hmacShaKeyFor(secret.getBytes())`，读 `SecretKey` 长度 ≥ 32 字节。
- `UserService.register(username, rawPwd)`：`BCryptPasswordEncoder.encode`；`login` 成功后 `jwt.issue`。
- `AuthController`：`POST /api/auth/register` body `{username,password}`（`@Valid` + `@Size`），登录返回 `{token, expiresInSeconds}`。
- `SecurityConfig`：`/api/auth/**`、`/api/pay/callback` permitAll，其余 `authenticated()`；`csrf.disable()`；`sessionManagement STATELESS`；`JwtAuthenticationFilter` 解析 `Authorization: Bearer`，成功则设置 `UsernamePasswordAuthenticationToken(userId, null, empty)`。
- `CurrentUser.userId()`：从 `SecurityContextHolder` 取 principal。

- [ ] **Step 4: 通过**

```bash
mvn -q -pl seatflow-server test -Dtest='JwtServiceTest,UserServiceTest'
```

Expected: PASS。

- [ ] **Step 5: curl 冒烟**

```bash
curl -s -XPOST localhost:8080/api/auth/register -H 'Content-Type: application/json' -d '{"username":"u1","password":"password1"}'
curl -s -XPOST localhost:8080/api/auth/login -H 'Content-Type: application/json' -d '{"username":"u1","password":"password1"}'
curl -s localhost:8080/api/orders
```

Expected: 注册/登录 code=0；无 token 访问 `/api/orders` 返回 401/403。

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat(auth): 用户注册登录与 JWT 鉴权"
```

---

## Phase P2：场次与座位图缓存

### Task 5: 场次/座位查询与 Redis 座位图缓存

**Files:**
- Create: `show/Show.java`, `show/Seat.java`, `show/SeatView.java`, `show/ShowMapper.java`, `show/SeatMapper.java`, `show/SeatQueryService.java`, `show/ShowController.java`
- Create: `src/main/resources/mapper/ShowMapper.xml`, `mapper/SeatMapper.xml`
- Create: `data/DemoDataInitializer.java`（`@Profile("dev")` 插入 1 个场次 + 50 座）
- Test: `show/SeatQueryServiceTest.java`（Testcontainers Redis 或 Mock RedisTemplate）

**Interfaces:**
- Produces: `GET /api/shows`、`GET /api/shows/{id}/seats`、`SeatQueryService.seatPlot(showId)`

- [ ] **Step 1: 写失败测试**（覆盖 AC-2）

```java
// 使用 @SpringBootTest + Testcontainers(Redis)：
@Test void seatPlot_firstMissLoadsFromDb_thenHitsCache() {
    List<SeatView> first = service.seatPlot(1L);
    List<SeatView> second = service.seatPlot(1L);
    assertEquals(first, second);
    assertTrue(redisTemplate.hasKey("seat:plot:1"));
    verify(seatMapper, times(1)).selectByShow(1L);   // 第二次命中缓存
}
@Test void seatPlot_unknownShow_throws() {
    assertThrows(BizException.class, () -> service.seatPlot(999L));
}
```

- [ ] **Step 2: 运行失败**

```bash
mvn -q -pl seatflow-server test -Dtest=SeatQueryServiceTest
```

Expected: FAIL。

- [ ] **Step 3: 实现**

- Redis Key：`seat:plot:{showId}`，类型 Hash，field=seatId，value=`status`。
- 未命中：查 `seat` 表 → pipeline `hset` 全部 → `expire` 24h + 随机 0~3600s。
- 空场次：写入哨兵 field `__empty__`=`1` 防穿透。
- 返回 `SeatView(seatId, seatNo, area, status)`，按 seatNo 排序。

- [ ] **Step 4: 通过 + curl**

```bash
mvn -q -pl seatflow-server test -Dtest=SeatQueryServiceTest
TOKEN=$(curl -s -XPOST localhost:8080/api/auth/login -H 'Content-Type: application/json' -d '{"username":"u1","password":"password1"}' | jq -r .data.token)
curl -s -H "Authorization: Bearer $TOKEN" localhost:8080/api/shows/1/seats
```

Expected: PASS；第二次调用 `docker exec seatflow-redis redis-cli hlen seat:plot:1` = 50。

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(show): 座位图查询与 Redis 缓存"
```

---

## Phase P3：锁座与超时释放

### Task 6: Redis Lua 原子锁座与释放

**Files:**
- Create: `src/main/resources/lua/lock_seats.lua`, `src/main/resources/lua/release_seats.lua`
- Create: `lock/SeatLuaScript.java`, `lock/SeatLockService.java`
- Test: `lock/SeatLockServiceTest.java`（Testcontainers Redis）

**Interfaces:**
- Produces: `SeatLockService.lock(showId, seatIds, orderNo): boolean`、`release(showId, seatIds)`

- [ ] **Step 1: 写失败测试（AC-3、AC-4 的底层保证）**

```java
@Test void lock_twiceSecondFails() {
    assertTrue(service.lock(1L, List.of(1L, 2L), "O1"));
    assertFalse(service.lock(1L, List.of(2L, 3L), "O2"));
}
@Test void lock_partialConflict_rollsBackAll() {
    assertTrue(service.lock(1L, List.of(1L), "O1"));
    assertFalse(service.lock(1L, List.of(1L, 2L), "O2"));
    assertTrue(service.lock(1L, List.of(2L), "O3")); // 2 号未被 O2 锁住
}
@Test void release_makesSeatAvailable() {
    service.lock(1L, List.of(1L), "O1");
    service.release(1L, List.of(1L));
    assertTrue(service.lock(1L, List.of(1L), "O2"));
}
```

- [ ] **Step 2: 运行失败** → Expected: FAIL

- [ ] **Step 3: Lua 与实现**

`lock_seats.lua`（KEYS[1]=`seat:plot:{showId}`，ARGV[1..n-1]=seatId，ARGV[n]=ttlSeconds）：

```lua
local key = KEYS[1]
local n = #ARGV - 1
for i = 1, n do
  local s = redis.call('HGET', key, ARGV[i])
  if s == false or s == nil or s ~= '0' then
    return 0
  end
end
for i = 1, n do
  redis.call('HSET', key, ARGV[i], '1')
end
redis.call('EXPIRE', key, tonumber(ARGV[n]))
return 1
```

> Lua 整体原子执行，所以无需显式回滚；任一不满足直接返回 0，未做任何修改。（对应测试 Step 1 第三条：O1 已锁 1，O2 请求 1+2 失败且 2 仍空闲。）

`release_seats.lua`：仅当当前值为 `'1'` 时置 `'0'`，幂等。

`SeatLockService` 使用 `DefaultRedisScript<Long>` 加载 classpath 脚本。

- [ ] **Step 4: 通过**

```bash
mvn -q -pl seatflow-server test -Dtest=SeatLockServiceTest
```

Expected: PASS（3 tests）。

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(lock): Redis Lua 原子锁座与释放"
```

### Task 7: 订单、状态机与锁座下单

**Files:**
- Create: `order/OrderStatus.java`, `order/Order.java`, `order/OrderMapper.java`, `order/OrderStateMachine.java`, `order/OrderNoGenerator.java`, `order/SeatLockMapper.java`（或放 lock 包）, `order/OrderService.java`, `order/OrderController.java`, `mq/MessagePublisher.java`
- Create: `mapper/OrderMapper.xml`, `mapper/SeatLockMapper.xml`
- Test: `order/OrderStateMachineTest.java`、`order/OrderServiceTest.java`

**Interfaces:**
- Produces:
  - `PUT /api/orders`（锁座下单，body `{showId, seatIds[]}`）→ `{orderNo, expireAt}`
  - `DELETE /api/orders/{orderNo}`（主动取消）
  - `OrderStateMachine.transit(from, to)`
  - `MessagePublisher.sendDelay(topic, payload, delayMillis)`

- [ ] **Step 1: 状态机测试（AC-14）**

```java
@Test void legalTransitions() {
    OrderStateMachine.transit(CREATED, PAID);
    OrderStateMachine.transit(CREATED, CANCELLED);
    OrderStateMachine.transit(PAID, ISSUED);
    OrderStateMachine.transit(ISSUED, COMPLETED);
}
@Test void illegalTransitionThrows() {
    assertThrows(BizException.class, () -> OrderStateMachine.transit(CANCELLED, PAID));
    assertThrows(BizException.class, () -> OrderStateMachine.transit(CREATED, ISSUED));
}
```

- [ ] **Step 2: 下单服务测试（AC-3、AC-4、AC-5 前半）**

```java
@Test void createOrder_seatTaken_throwsSEAT_LOCKED() { ... }
@Test void createOrder_moreThan4Throws_TOO_MANY_PENDING_ORDERS() { ... }
@Test void createOrder_success_persistsOrderAndLock_andSendsDelayMessage() {
    CreateOrderResult r = service.create(userId, showId, List.of(1L,2L));
    assertNotNull(r.orderNo());
    verify(publisher).sendDelay(eq("seat-lock-expire"), any(), eq(15 * 60 * 1000L));
}
@Test void cancel_releasesSeatAndMarksCancelled() { ... }
@Test void cancel_notOwner_throws() { ... }
```

- [ ] **Step 3: 运行失败** → Expected: FAIL

- [ ] **Step 4: 实现**

- `OrderNoGenerator`：雪花（epoch 2024-01-01，workerId=1），返回 String。
- `OrderService.create`：
  1. 校验座位属于场次（`seatMapper.selectByIds` 数量一致），否则 `SEAT_NOT_FOUND`
  2. 统计该用户该场次 `status='CREATED'` 且 `expire_at > now` 的订单，≥4 → `TOO_MANY_PENDING_ORDERS`
  3. `lock.lock()` 失败 → `SEAT_LOCKED`
  4. 事务内插入 `order`（CREATED，expire_at=now+15m）+ `seat_lock` 批量；唯一冲突回滚 → 释放 Lua → `SEAT_LOCKED`
  5. 提交后发送延迟消息 `seat-lock-expire`，payload `{"orderNo": "..."}`，延迟 900000ms（RocketMQ 5 `syncSendDelayTimeMills` 或 starter 的 `setDelayTimeLevel` 不适用→使用 `RocketMQTemplate.syncSend(msg, timeout, delayTimeLevel)` 兼容 4.x：15m 对应 level 14；**5.x 定时消息用 `org.apache.rocketmq.client.producer.DefaultMQProducer.send(msg, delayTimeMills)`**）。统一封装在 `MessagePublisher.sendDelay(topic, payload, delayMillis)` 内部，测试 mock。
- `OrderService.cancel`：查单 → 校验归属 → 状态机要求 CREATED → 更新 CANCELLED → `lock.release` → `seat_lock.released=1`。
- `OrderController`：`PUT /api/orders`、`DELETE /api/orders/{orderNo}`。

- [ ] **Step 5: 通过 + curl**

```bash
mvn -q -pl seatflow-server test -Dtest='OrderStateMachineTest,OrderServiceTest'
curl -s -XPUT -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' localhost:8080/api/orders -d '{"showId":1,"seatIds":[1,2]}'
```

Expected: PASS；返回 orderNo 与 expireAt。15 分钟后（或等延迟消息）订单变 CANCELLED，座位恢复。

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat(order): 订单状态机、锁座下单与主动取消"
```

### Task 8: 超时释放消费者

**Files:**
- Create: `mq/SeatLockExpireConsumer.java`, `mq/OrderPaidConsumer.java`（骨架，P4 补出票）
- Test: `mq/SeatLockExpireConsumerTest.java`

**Interfaces:**
- Produces: 消费 `seat-lock-expire` 与 `order-paid`

- [ ] **Step 1: 写测试（AC-5、重复消费幂等）**

```java
@Test void expire_createdOrder_cancelledAndReleased() { ... 断言状态 CANCELLED、seat_lock released=1、Redis 座位置 0 }
@Test void expire_paidOrder_ignored() { ... }
@Test void expire_duplicateMessage_idempotent() { 连续消费两次不抛错，无重复副作用 }
```

- [ ] **Step 2: 运行失败** → Expected: FAIL

- [ ] **Step 3: 实现**

`SeatLockExpireConsumer`：`@RocketMQMessageListener(topic="seat-lock-expire", consumerGroup="seatflow-expire")`；解析 orderNo → `orderMapper.selectByNo` → 缺失或非 CREATED 直接返回 → 复用 `OrderService.cancelBySystem`（不走归属校验），内部事务：更新 CANCELLED + `seat_lock.released=1` + `lock.release`（Redis，事务提交后）。

- [ ] **Step 4: 通过**

```bash
mvn -q -pl seatflow-server test -Dtest=SeatLockExpireConsumerTest
```

Expected: PASS（3 tests）。

- [ ] **Step 5: 端到端验证（缩短延迟）**

临时通过 `application-dev.yml` 的 `seatflow.lock-ttl-millis: 5000` 缩短；验证后恢复 900000。

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat(mq): 超时未支付订单自动取消与座位释放"
```

---

## Phase P4：支付与出票

### Task 9: Mock 支付网关

**Files:**
- Create: `mockpay/FaultMode.java`, `mockpay/MockPayController.java`, `mockpay/PayCallbackSender.java`, `mockpay/MockPayProperties.java`
- Test: `mockpay/PayCallbackSenderTest.java`

**Interfaces:**
- Produces: `POST /mock-pay/create` body `{orderNo, amount, callbackUrl, faultMode, delaySeconds}` → `{payUrl, tradeNo}`；回调 `POST {callbackUrl}` body JSON + header `X-Sign`

- [ ] **Step 1: 写失败测试**

```java
@Test void noneMode_sendsOneSignedCallback() { ... MockRestServiceServer 或 WireMock 断言一次请求、签名正确 }
@Test void duplicateMode_sendsThree() { ... }
@Test void badSignMode_signatureInvalid() { ... }
@Test void outOfOrder_sendsClosedThenSuccess() { ... }
```

- [ ] **Step 2: 运行失败** → Expected: FAIL

- [ ] **Step 3: 实现**

- `MockPayController.create`：生成 `tradeNo`（`MP` + 雪花），`@Async` 延迟 `delaySeconds`（默认 3）后按 `faultMode` 发送回调；立即返回 `payUrl = http://mock-pay/mock-pay/finish?tradeNo=...`。
- 签名：`HMAC-SHA256(secret, sortedParams)`，`secret` 与主服务一致（配置 `seatflow.pay.secret`，默认 `seatflow-mock-secret`）。
- 回调字段：`orderNo, tradeNo, amount, status(SUCCESS|CLOSED), timestamp, sign`。

- [ ] **Step 4: 通过**

```bash
mvn -q -pl seatflow-mock-pay test -Dtest=PayCallbackSenderTest
```

Expected: PASS（4 tests）。

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(mock-pay): 模拟支付网关与故障注入"
```

### Task 10: 支付发起

**Files:**
- Create: `payment/PayGatewayClient.java`, `payment/PaymentService.java`, `payment/PayCreateCommand.java`, `payment/PayCreated.java`
- Modify: `order/OrderController.java`（`POST /api/orders/{orderNo}/pay`）
- Test: `payment/PaymentServiceTest.java`

**Interfaces:**
- Produces: `POST /api/orders/{orderNo}/pay` → `{payUrl, tradeNo}`

- [ ] **Step 1-4: TDD**（`PaymentServiceTest`：非本人 → `ORDER_NOT_FOUND`；非 CREATED → `ORDER_STATUS_INVALID`；成功 → 返回 payUrl 且调用 gateway）

- [ ] **Step 5: Commit** → `feat(pay): 发起支付`

### Task 11: 支付回调（验签/幂等/状态机）

**Files:**
- Create: `payment/SignatureVerifier.java`, `payment/Payment.java`, `payment/PaymentMapper.java`, `payment/PayCallbackController.java`, `payment/PayCallbackRequest.java`
- Modify: `mq/MessagePublisher` 增加 `sendOrderPaid(orderNo)`
- Test: `payment/SignatureVerifierTest.java`, `payment/PayCallbackTest.java`（AC-8、AC-9、AC-11）

**Interfaces:**
- Produces: `POST /api/pay/callback`（permitAll，验签）

- [ ] **Step 1: 验签测试**

```java
@Test void signAndVerify_roundTrip() { ... }
@Test void wrongSecret_verifyFalse() { ... }
```

- [ ] **Step 2: 回调集成测试（AC-8/9/11）**

```java
@Test void sameTradeNoTwice_onlyOnePaymentAndOneOrderPaid() {
    post(signed(...)); post(signed(...));    // 两次相同
    assertEquals(1, paymentMapper.countByTradeNo(tradeNo));
    assertEquals(PAID, order.status());
}
@Test void badSign_returns403_orderUnchanged() { ... }
@Test void amountMismatch_rejected() { ... }
@Test void closedAfterSuccess_ignored() { ... }  // 乱序
```

- [ ] **Step 3: 运行失败** → Expected: FAIL

- [ ] **Step 4: 实现**

```java
@PostMapping("/api/pay/callback")
public ResponseEntity<String> callback(@RequestBody Map<String,String> body) {
    if (!verifier.verify(body, body.get("sign"))) return ResponseEntity.status(403).body("invalid sign");
    paymentService.handleCallback(body);   // 幂等 + 金额 + 状态机 + 发 MQ
    return ResponseEntity.ok("{\"code\":0}");
}
```

`handleCallback`：`status=CLOSED` → 直接返回；`SUCCESS` → `INSERT payment ON DUPLICATE KEY` 用 `selectByTradeNo` 判定已处理 → 金额校验 → `orderMapper.casStatus(orderNo, CREATED, PAID)`（`UPDATE ... WHERE status='CREATED'`，影响行数 0 表示已处理/非法，再查当前状态决定返回）→ 成功后 `publisher.sendOrderPaid(orderNo)`。

> 注意：`GlobalExceptionHandler` 对 `/api/pay/callback` 的异常不能返回非 200 以外导致支付方以为是网络错误——业务异常也返回 200（记日志），仅验签失败返回 403。

- [ ] **Step 5: 通过 + 演示**

```bash
mvn -q -pl seatflow-server test -Dtest='SignatureVerifierTest,PayCallbackTest'
```

Expected: PASS。

- [ ] **Step 6: Commit** → `feat(pay): 支付回调验签、幂等与状态机`

### Task 12: 异步出票

**Files:**
- Create: `ticket/Ticket.java`, `ticket/TicketMapper.java`, `ticket/TicketService.java`
- Modify: `mq/OrderPaidConsumer.java`
- Test: `ticket/TicketServiceTest.java`、`mq/OrderPaidConsumerTest.java`

**Interfaces:** 消费 `order-paid`：幂等出票 + 座位状态 2 + 订单 PAID→ISSUED

- [ ] **Step 1-4: TDD**（重复消费只出一次票；出票失败异常抛出触发 RocketMQ 重试；座位 Redis 与 DB 状态一致）

- [ ] **Step 5: 全链路 curl 演示（AC-7）**

```bash
# 锁座 → 支付 → 等回调 → 查订单
```

Expected: 订单 ISSUED，`ticket` 有 N 条，座位状态 2。

- [ ] **Step 6: Commit** → `feat(ticket): 支付成功异步出票`

---

## Phase P5：验证与收尾

### Task 13: 故障注入端到端验证（AC-8~11）

- [ ] duplicate / bad_sign / out_of_order / no_callback 各跑一次，记录结果到 `docs/demo.md`
- [ ] 补全 `docs/demo.md` 演示脚本
- [ ] Commit

### Task 14: 我的订单查询（AC-1 收尾）

- [ ] `GET /api/orders`（JWT，分页）TDD → Commit

---

## 自检

**SPEC 覆盖：** US-1→T4，US-2→T5，US-3→T6/T7，US-4→T10，US-5→T11，US-6→T8，US-7→T14，US-8→T9/T13；AC-2→T5，AC-3/4→T6/T7，AC-5/6→T7/T8，AC-7→T12，AC-8~11→T11/T13，AC-12→T7，AC-14→T7；AC-13 压测属第二阶段（P6），本计划不含。

**类型一致性：** `Result`/`ErrorCode` 在 T2 定义后全篇使用；`SeatLockService.lock/release` 签名在 T6 定义、T7/T8 使用一致；`MessagePublisher.sendDelay(topic,payload,delayMillis)` 与 `sendOrderPaid(orderNo)` 签名前后一致。

**已知风险：**
- RocketMQ 5.x 任意时刻延迟依赖 broker `timerWheelEnable=true`（已写进 `docker/broker.conf`）；`rocketmq-spring-boot-starter 2.3.1` 的 `syncSendDelayTimeMills` 需验证，若不可用则回退 4.x 延迟级别（15m=level 14）并在 T7 内封装，不改调用方。
- Testcontainers 启动 RocketMQ 较重，MQ 相关测试优先用 mock publisher + 真实消费者的纯逻辑测试，端到端用本地 docker compose 验证。
