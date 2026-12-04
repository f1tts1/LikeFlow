# LikeFlow

LikeFlow 使用 MySQL 保存点赞明细和博客计数，Redis 保存演示登录态。运行需要 Java 21、MySQL 8.4 和 Redis 7.4，构建使用仓库内的 Maven Wrapper 3.9.9。按已有用户 ID 登录仅用于受控演示，应用默认监听回环地址。

## 从空库运行

设置 `MYSQL_ROOT_PASSWORD` 后运行 `docker compose up -d --wait`，在本机 33316 启动 MySQL 8.4.13，在 36379 启动 Redis 7.4.12。Compose 使用独立数据卷，Redis 启用 AOF 并每秒同步。接入现有 Redis 时按 `.env.example` 配置连接和专用命名空间。以管理员连接 MySQL，创建 schema 和应用账号。以下密码占位符需替换为实际值。

```sql
CREATE DATABASE likeflow CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
```

```sh
mysql -h127.0.0.1 -P33316 -uroot -p likeflow < sql/create_table.sql
mysql -h127.0.0.1 -P33316 -uroot -p likeflow < sql/seed.sql
```

执行建表后，以管理员授予应用运行所需权限。

```sql
CREATE USER 'likeflow'@'%' IDENTIFIED BY '<应用密码>';
GRANT SELECT ON likeflow.* TO 'likeflow'@'%';
GRANT UPDATE ON likeflow.blog TO 'likeflow'@'%';
GRANT INSERT, DELETE ON likeflow.thumb TO 'likeflow'@'%';
```

种子脚本在新库中执行一次。它创建用户 `101`、`102` 和博客 `201`、`9007199254740993`。部署到现有环境时，按实际连接来源限制数据库账号的 host。

```sh
export LIKEFLOW_TEST_SERVER=jdbc:mysql://127.0.0.1:33316
export LIKEFLOW_TEST_USER=root
export LIKEFLOW_TEST_PASSWORD="$MYSQL_ROOT_PASSWORD"
./mvnw verify

export LIKEFLOW_DB_URL=jdbc:mysql://127.0.0.1:33316/likeflow
export LIKEFLOW_DB_USER=likeflow
# 在当前 shell 安全设置并导出 LIKEFLOW_DB_PASSWORD。
java -jar target/likeflow-2.0.0.jar
```

`verify` 在随机命名的 MySQL schema 和 Redis Session 命名空间运行真实 HTTP、并发和回滚测试。测试账号需要建删测试库、建表和建触发器权限，请使用隔离实例。运行 Jar 的账号只需上述数据权限。其他环境变量见 [.env.example](.env.example)。

另开终端运行 `curl -fsS http://127.0.0.1:9199/api/index` 检查进程，用 `python3 scripts/smoke.py` 在演示库验证登录、读、点、撤。用 `--phase before-restart --cookie-file /tmp/likeflow-smoke-session.json` 留下一条赞和两份会话 Cookie。重启 Jar 后以 `--phase after-restart` 和同一个 `--cookie-file` 复用登录态、验证该赞仍在并取消。验证后删除该临时文件。用 `mysql -h127.0.0.1 -P33316 -uroot -p -N likeflow < sql/reconcile.sql` 对账，预期零行。

会话 Cookie 名为 `SESSION`，空闲期限默认 30 分钟。从 v1.0.0 升级时重新登录一次。会话存储不可用时，依赖身份读取或登录保存的请求以服务端错误结束。无 Cookie 的公开博客读仍可用。若 HTTP 响应在 MySQL 提交后中断，恢复连接后先查询状态再决定是否重试赞撤。

## 点赞读缓存

部署一个连接该 MySQL 库的应用实例。MySQL 事务同步提交点赞明细和计数。业务 Redis 缓存存储个人点赞状态，缺失或故障时回 MySQL。Session 使用独立键前缀。变更和登录读共用分片锁，写入前使旧代次的缓存失效，登录读从同一个 MySQL 快照取计数及缓存缺失的状态。

发布前暂停流量并等在途请求结束，再按 `sql/reconcile.sql` 对账和备份。直接调整 MySQL 数据后重新启动应用再开放流量。Redis 业务缓存可从 MySQL 重建，可用 `SCAN` 和 `UNLINK` 清理 `LIKEFLOW_THUMB_CACHE_NAMESPACE` 前缀下的键。完整 Redis 恢复前暂停流量，只有旧会话数据时切换 `LIKEFLOW_SESSION_NAMESPACE` 让用户重新登录，以免重新启用旧会话。

`LIKEFLOW_THUMB_CACHE_MODE` 默认为 `redis`，可切换到 `caffeine` 或 `heavykeeper` 复测热点读。两个本地模式按用户和博客保存状态，上限 1,000 项，写后五分钟过期。HeavyKeeper 默认按博客计热，开启 `LIKEFLOW_THUMB_CACHE_PAIR_HEAT` 后按用户和博客的组合计热。`LIKEFLOW_THUMB_CACHE_NEGATIVE_L1=false` 可复测只缓存正值的表现。L1 在写入时与 Redis 缓存共用代次，赞撤的判断仍在 MySQL 事务内完成。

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

JSON 响应包含 `code`、`data`、`message`，成功业务码为 `0`。ID 返回字符串，`thumbCount` 返回整数。博客的 `hasThumb` 在匿名时为 `null`，登录时为布尔值。无效请求返回 `400/40000`，未登录写入为 `401/40100`，用户或博客不存在为 `404/40400`，已赞或尚未点赞为 `409/40900`，事务失败为 `500/50001`。失败响应的 `data` 为 `null`。未知 ID 登录会清除当前会话的演示身份。浏览器客户端可通过同源代理访问 /api。

## 复测性能

另建一座空的 `likeflow_bench_*` schema，将 Jar 的 JDBC URL 指到该库并单独启动。用专用测试实例执行：

```sh
python3 scripts/benchmark.py --db likeflow_bench_local --mysql-user root
```

MySQL CLI 可通过独立的客户端凭据配置读取密码。脚本创建 1000 用户/100 博客，预登录，使用种子 42，在纯读、有效写、混合流量下分别比较均匀分布与单博客热点。每组重置关系并在结束后对账。默认并发 1、8、32，热身 30 秒、测量 120 秒、每档 3 轮。通过 `--warmup`、`--seconds`、`--rounds`、`--concurrency` 调整复测时长和并发。每轮输出 JSON，包含读写 RPS、延迟、状态核验和 MySQL 全局计数器差值。测量时使用独立实例以免其他连接污染差值。
