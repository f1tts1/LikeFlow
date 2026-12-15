# LikeFlow

LikeFlow 在 Redis 实时维护点赞状态，通过 RocketMQ 投递到 MySQL。运行需要 Java 21、MySQL 8.4、Redis 7.4 和 RocketMQ 5.5.0。单机部署运行一个应用实例，默认监听回环地址。按已有用户 ID 登录用于受控演示。

## 从空库运行

设置并导出 `MYSQL_ROOT_PASSWORD`。Redis 使用 AOF always、noeviction、持久卷和默认 256 MiB 内存上限。MySQL、Redis 和 Broker 都使用持久卷。

```sh
docker compose up -d --wait
docker compose -p likeflow-s4-mq -f compose.rocketmq.yaml up -d
docker compose -p likeflow-s4-mq -f compose.rocketmq.yaml exec -T broker \
  sh mqadmin updateTopic -n namesrv:9876 -c LikeFlowS4 -t thumb-topic -r 1 -w 1
```

等 Broker 注册后创建主题，以 `create topic ... success` 确认。MySQL、Redis 对宿主分别开放 33316、36379。NameServer 和 Broker 对宿主分别开放 49876、41011。Broker 使用同步刷盘。每套隔离环境准备独立的 MySQL schema、Redis、Broker 和 HTTP 端口。

```sh
mysql -h127.0.0.1 -P33316 -uroot -p -e 'CREATE DATABASE likeflow'
mysql -h127.0.0.1 -P33316 -uroot -p likeflow < sql/create_table.sql
mysql -h127.0.0.1 -P33316 -uroot -p likeflow < sql/upgrade_s4.sql
# 可选。仅在空库执行一次。
mysql -h127.0.0.1 -P33316 -uroot -p likeflow < sql/seed.sql
```

```sql
CREATE USER 'likeflow'@'%' IDENTIFIED BY '<应用密码>';
GRANT SELECT ON likeflow.* TO 'likeflow'@'%';
GRANT UPDATE ON likeflow.blog TO 'likeflow'@'%';
GRANT INSERT, DELETE ON likeflow.thumb TO 'likeflow'@'%';
GRANT INSERT, UPDATE ON likeflow.thumb_event_watermark TO 'likeflow'@'%';
GRANT INSERT, UPDATE, DELETE ON likeflow.thumb_active_epoch TO 'likeflow'@'%';
```

```sh
export LIKEFLOW_TEST_SERVER=jdbc:mysql://127.0.0.1:33316
export LIKEFLOW_TEST_USER=root
export LIKEFLOW_TEST_PASSWORD="$MYSQL_ROOT_PASSWORD"
./mvnw -B -ntp clean verify

export LIKEFLOW_DB_URL=jdbc:mysql://127.0.0.1:33316/likeflow
export LIKEFLOW_DB_USER=likeflow
# 导出 LIKEFLOW_DB_PASSWORD。首次初始化时生成并保存 epoch。
export LIKEFLOW_S4_EPOCH=$(uuidgen | tr '[:upper:]' '[:lower:]')
export LIKEFLOW_S4_WRITES=false
java -jar target/likeflow-4.0.0.jar --spring.main.web-application-type=none --likeflow.s4.action=initialize
java -jar target/likeflow-4.0.0.jar
```

核对存量、详情和列表后，受控重启并设置 `LIKEFLOW_S4_WRITES=true`。日常同卷重启复用已经保存的 `LIKEFLOW_S4_EPOCH`。初始化失败后检查持久卷和数据库再以新 epoch 重做。会话保留原 `SESSION` Cookie、序列化和独立命名空间。配置见 [.env.example](.env.example)。

## 确认、积压与恢复

- Lua 同时判重、更新个人态和记录待发事件。Redis 本地 AOF 确认后 HTTP 返回成功。MySQL 的 `thumbCount` 来自最近提交，可能滞后于个人态。
- 固定业务主题 `thumb-topic` 和消费组 `thumb-subscription`。发送端每次最多同步发送 128 条，Broker 确认后推进发布游标。待发记录保留到 MySQL 水位确认覆盖。消费按组合键版本淘汰重复和旧消息，撤销保留水位。点赞明细、水位和计数在同一事务提交。
- 默认待结算上限 10,000 条或最旧 30 秒，达到任一阈值就拒绝新写。可通过 `LIKEFLOW_S4_MAX_PENDING`、`LIKEFLOW_S4_MAX_AGE_MILLIS` 设置。默认回调批大小为 16，可通过 `LIKEFLOW_S4_CONSUME_BATCH_SIZE` 在 1 到 32 之间调整。
- 客户端超时或收到 `50301` 后，先停止对该关系的并发操作并查询当前状态，再决定是否重试。持久化确认结果未知会关闭写入，核验 AOF、消息和水位后受控重启。物理掉电保障取决于本地存储兑现 fsync。

### 对账与死信重驱

停止入口写入并等在途结束。应用可用 `LIKEFLOW_S4_WRITES=false` 启动，继续发布、消费和结算。运行下列命令核对待发、组位点和独立关系预期。预期文件每行包含以 TAB 分隔的十进制 userId 和 blogId。脚本使用客户端配置提供的 MySQL 和 Redis 凭据。

```sh
python3 scripts/reconcile_s4.py --db likeflow --epoch "$LIKEFLOW_S4_EPOCH" --status
docker compose -p likeflow-s4-mq -f compose.rocketmq.yaml exec -T broker \
  sh mqadmin consumerProgress -n namesrv:9876 -g thumb-subscription
python3 scripts/reconcile_s4.py --db likeflow --epoch "$LIKEFLOW_S4_EPOCH" --expected expected.tsv
```

线上定时作业报告已稳态的差异。需要修改数据时，在停止入口与服务进程后使用以下单次命令，保持 `LIKEFLOW_S4_WRITES=false`。

| `--likeflow.s4.action` | 用途 |
| --- | --- |
| `reconcile` | 核对 Redis 个人态、版本、MySQL 水位、明细和博客计数。有差异或仍有待结算记录时退出失败。 |
| `repair-counts` | 按真实明细校正博客计数。适用于计数漂移阻挡消费、尚有待结算事件的维护窗口。 |
| `redrive` | 指定 `--likeflow.s4.redrive-version=<原版本>`，从活跃 epoch 的已发布待结算记录重发原事件。核对 `%DLQ%thumb-subscription` 的来源、逻辑键和正文后使用。也可在只读服务运行时另起此命令。 |
| `repair` | 在已排空且来源可信时校正计数，并为关系或水位差异登记更高版本的补偿。启动只读服务结算，再执行独立对账。 |
| `retire` | 已排空、对账一致且服务停止后，退役该 S4 epoch。 |

```sh
export LIKEFLOW_S4_WRITES=false
java -jar target/likeflow-4.0.0.jar --spring.main.web-application-type=none --likeflow.s4.action=reconcile
```

Redis 目标缺失、个人态与目标不符、DB 水位领先等情况要保留现场并用独立预期核查。死信和重驱记录保留到 MySQL 及独立对账确认。

### 从 S3 升级与回退

1. 停止 S3 新写、等待在途。用原 S3 Jar、原 epoch 和 `LIKEFLOW_S3_WRITES=false` 排空封片，使用 `scripts/reconcile_s3.py --expected` 核对关系和计数，再停止 S3 Jar。保留原数据库及 Redis Session 卷。
2. 应用 S4 增量 DDL 和上面的权限，创建并保存新 S4 epoch。初始化后以只读模式启动，核对原 Cookie 的列表、详情和存量大 ID 后放流。
3. 回退时先停 S4 新写，排空并核对 Redis、MySQL、RocketMQ 位点和重驱证据。停止 S4 并运行 `retire`。从已对账的 MySQL 库初始化**新 S3 epoch**，使用原 S3 Jar 和原 Session 卷。核对原 Cookie 后再启写。再次升级时生成新 S4 epoch。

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

默认 Maven 回归在独立 schema 验证旧表、Cookie 和 Redis 契约。RocketMQ 探针使用固定业务组，仅连接隔离 Broker。连接可通过 `LIKEFLOW_TEST_NAMESERVER` 指定。

```sh
./mvnw -B -ntp -Dtest=RocketMqProbeIT test
python3 scripts/verify_s4.py --project likeflow-s4-data --jar target/likeflow-4.0.0.jar \
  --s3-jar /path/to/likeflow-3.0.0.jar --logs /tmp/likeflow-s4 \
  --broker-compose compose.rocketmq.yaml --broker-project likeflow-s4-mq
```

验收脚本创建隔离 schema。使用 `--consumer` 验证重投与单条崩溃窗口，`--batch` 验证真实批事务回滚，`--pressure --repair` 验证压力闸、死信重驱、对账修复及真实 S3 回退。为各次验收准备独立 Broker 卷，避免前一轮待重试消息干扰位点断言。

`scripts/benchmark_s4.py` 沿用 1,000 个用户、100 个博客和随机种子 42，可选择均匀热点分布、并发、预热与时长。记录 HTTP 受理、MySQL 实际明细修改、待结算峰值和追平时间。
