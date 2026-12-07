# LikeFlow

LikeFlow 在 Redis 实时维护点赞关系，用定时封片把净变化刷到 MySQL。运行需要 Java 21、MySQL 8.4、Redis 7.4 和持久数据卷。部署一个应用实例。按已有用户 ID 登录仅用于受控演示，应用默认监听回环地址。

## 从空库运行

设置并导出 `MYSQL_ROOT_PASSWORD` 后执行 `docker compose up -d --wait`。默认端口为 MySQL 33316、Redis 36379。Compose 的 Redis 使用 AOF always、noeviction、默认 256 MiB 内存上限和持久卷。按真实数据量调整 `LIKEFLOW_REDIS_MAXMEMORY`，为 Session、积压、AOF 重写和宿主内存留出余量。使用外部实例时配置同等持久化，允许应用执行 Redis `CONFIG GET`、`INFO persistence` 和 `WAITAOF`，以及前缀内的读写和 Lua。MySQL 保持持久事务提交。卷和备份应成对管理。

以管理员连接 MySQL 创建库、按需导入演示种子。密码占位符需替换为实际值。

```sh
mysql -h127.0.0.1 -P33316 -uroot -p -e 'CREATE DATABASE likeflow'
mysql -h127.0.0.1 -P33316 -uroot -p likeflow < sql/create_table.sql
# 可选。仅在空库执行一次。
mysql -h127.0.0.1 -P33316 -uroot -p likeflow < sql/seed.sql
```

```sql
CREATE USER 'likeflow'@'%' IDENTIFIED BY '<应用密码>';
GRANT SELECT ON likeflow.* TO 'likeflow'@'%';
GRANT UPDATE ON likeflow.blog TO 'likeflow'@'%';
GRANT INSERT, DELETE ON likeflow.thumb TO 'likeflow'@'%';
GRANT INSERT, UPDATE ON likeflow.thumb_flush_slice TO 'likeflow'@'%';
```

```sh
export LIKEFLOW_TEST_SERVER=jdbc:mysql://127.0.0.1:33316
export LIKEFLOW_TEST_USER=root
export LIKEFLOW_TEST_PASSWORD="$MYSQL_ROOT_PASSWORD"
./mvnw -B -ntp clean verify

export LIKEFLOW_DB_URL=jdbc:mysql://127.0.0.1:33316/likeflow
export LIKEFLOW_DB_USER=likeflow
# 安全设置并导出 LIKEFLOW_DB_PASSWORD。
export LIKEFLOW_S3_EPOCH=$(uuidgen | tr '[:upper:]' '[:lower:]')
export LIKEFLOW_S3_WRITES=false
java -jar target/likeflow-3.0.0.jar --spring.main.web-application-type=none --likeflow.s3.action=initialize
java -jar target/likeflow-3.0.0.jar
```

记录并在每次普通启动时复用 `LIKEFLOW_S3_EPOCH`。初始化从 MySQL 一致快照全量写入并校验新世代。初始化失败后保持停写，定位故障后以新的 UUID 重做。普通启动检查 Redis 世代和 MySQL 水位，先恢复遗留片，再进入实时读写。用 `LIKEFLOW_S3_WRITES=true` 重启唯一实例启用写入。其他环境变量见 [.env.example](.env.example)。

`verify` 在随机命名的 schema 和 Redis 前缀运行历史 HTTP、事务、并发与 S2 缓存回归。测试 MySQL 账号需具备建删库和触发器权限。S3 的真实 Jar 验收入口为 `scripts/verify_s3.py`，覆盖持久回执、原 Cookie、进程及容器故障、排空与回退。

## 从 v2 升级与回退

1. 停止赞撤流量和直接 SQL 写入，等待在途请求及数据库事务结束，关闭旧 Jar。执行 `sql/reconcile.sql`，预期零行。备份 MySQL 和 Redis，保留原 Redis 卷、Session 命名空间和 Cookie 配置。
2. 应用 v3 建表 SQL，更新应用账号权限和 Redis AOF/内存配置。生成新世代，执行上面的初始化命令。保持写闸关闭，读列表和详情核对已有关系、空关系、匿名状态、大 ID 和原 Cookie。v2 的缓存字段可能含负状态且会过期，迁移数据来自 MySQL 明细。
3. 开写后先用少量已知赞撤验证即时状态。等待 MySQL 追平并对账，再开放正常流量。
4. 回退时先停流，等在途结束，重启 v3 并设置 `LIKEFLOW_S3_WRITES=false`。该模式会尽快封存和刷完最后一片。用以下命令查进度，去掉 `--status` 执行排空及全量对账。

```sh
python3 scripts/reconcile_s3.py --db likeflow --epoch "$LIKEFLOW_S3_EPOCH" --status
python3 scripts/reconcile_s3.py --db likeflow --epoch "$LIKEFLOW_S3_EPOCH"
```

脚本使用 `mysql` 和 `redis-cli` 的客户端配置和凭据。可用 `--expected` 提供每行 `userId<TAB>blogId` 的独立预期集合。回退须等 `drained=true`、关系和计数核对通过，随后停止 v3，用同一 DB 和 Session 卷启动 v2，再恢复入口。队列未排空或水位冲突时保持维护状态，保留原卷和处理标记。下次升级使用新世代。

若重新挂载旧备份或卷受损，先进行人工核对。DB 中的唯一片标记用于重放和查账，运维期间应保留。物理断电后的持久性取决于存储兑现本地 fsync。进程强杀验证使用同一个完好卷。

## 可见性与故障

- Lua 同时判重、更新个人状态和记录净变化。本地 AOF 确认后 API 才成功。成功后的列表与详情读取 Redis 状态，后续相反操作仍可改变结果。MySQL `thumbCount` 返回最近已提交计数，和 `hasThumb` 可以来自不同时间。
- 默认首写起 10 秒或 512 个净关系封片，封片按序重放。默认最多 32 个未清理封片，或最旧工作达到 30 秒时拒绝新增受理。数据库故障时计数滞后可超过该阈值。
- 客户端超时、刷盘确认失败和响应中断后，先停止同关系的并发操作并查询当前状态，再决定是否发送新操作。有 `50301` 时服务关写，需要检查 AOF/Redis 和水位，修复后受控重启。登录依赖 Redis，会话失败沿用 `500/50001`，匿名博客查询仍可访问 MySQL。
- Session 的 Cookie 名仍为 `SESSION`，默认空闲 30 分钟，业务世代和 Session 键空间独立。DTO 中的大 ID 使用十进制字符串。

## HTTP 接口

| 方法和路径 | 请求参数或 JSON | 成功数据 |
| --- | --- | --- |
| GET /api/index | | 纯文本 `hello world` |
| GET /api/user/login | `userId` | `{id,username}`，浏览器保存 Cookie |
| GET /api/user/get/login | Cookie 可选 | 用户对象或 `null` |
| GET /api/blog/list | Cookie 可选 | 博客数组 |
| GET /api/blog/get | `blogId`，Cookie 可选 | 博客对象 |
| POST /api/thumb/do | `{"blogId":"201"}`，Cookie 必需 | `true` |
| POST /api/thumb/undo | `{"blogId":"201"}`，Cookie 必需 | `true` |

JSON 响应包含 `code`、`data`、`message`，成功业务码为 `0`。ID 返回字符串，`thumbCount` 返回整数。博客的 `hasThumb` 在匿名时为 `null`，登录时为布尔值。无效请求返回 `400/40000`，未登录写入为 `401/40100`，用户或博客不存在为 `404/40400`，已赞或尚未点赞为 `409/40900`，服务错误为 `500/50001`。`503/50300` 表示本次赞撤未受理，常见原因是维护、积压或博客存在性暂不可检查。`503/50301` 表示执行结果未知。失败响应的 `data` 为 `null`。未知 ID 登录会清除当前会话的演示身份。浏览器客户端可通过同源代理访问 /api。

## 复测

导入演示种子并启用写入后，运行 `python3 scripts/smoke.py`。使用 `--phase before-restart --cookie-file` 与 `--phase after-restart --cookie-file` 可复用两个 Cookie，检查重启前后状态。脚本先验证即时个人状态，再等待计数追平。

以下操作需要独立的 `likeflow-s3-*` Compose 项目，导出其 MySQL 管理员凭据、宿主端口和 Java 21 环境。验收脚本创建独立测试 schema，可保存故障证据。

```sh
python3 scripts/verify_s3.py --project likeflow-s3-check --jar target/likeflow-3.0.0.jar --logs /tmp/likeflow-check
python3 scripts/verify_s3.py --project likeflow-s3-check --jar target/likeflow-3.0.0.jar --faults --logs /tmp/likeflow-faults
python3 scripts/verify_s3.py --project likeflow-s3-check --jar target/likeflow-3.0.0.jar --empty --logs /tmp/likeflow-empty
```

可在第一条命令传入干净 `v2.0.0` 的 `--baseline` Jar，把原 Cookie、旧缓存和 v2 回退纳入同一次验收。

`scripts/benchmark_s3.py` 复用原负载的 1,000 个用户、100 个博客、种子 42。默认 1/8/32 并发、读/写/混合、均匀/单博客热点、三轮，测量 120 秒。以 `--workload`、`--pattern`、`--concurrency`、`--seconds` 和 `--rounds` 选择组合。对照运行传入 `--sync --baseline-source <干净的v2.0.0目录>` 和对应 Jar，使用 v2 Compose 默认 AOF everysec 环境。v3 环境保持 AOF always。逐组报告 HTTP 受理率、实际 DB 变更、完整片数、最旧片龄、确认至提交延迟和停流后的追平时间。两版本顺序运行，测量之外建库、预登录、排空和对账。
