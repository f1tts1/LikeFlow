# LikeFlow

LikeFlow 在 Redis 实时维护点赞状态，通过 RocketMQ 投递到 MySQL。运行需要 Java 21、MySQL 8.4、Redis 7.4 和 RocketMQ 5.5.0。单机 Compose 通过 Nginx 提供 Vue 页面及同源 API，后端可运行两个副本。按已有用户 ID 登录用于受控演示，网关默认只监听回环地址。

## 从空库运行双实例

### 1. 配置并启动中间件

在仓库根目录准备 JDK 21、Node/npm 和 Docker Compose。以下步骤使用本机回环端口，执行前确认端口空闲。同一套服务始终使用同一个 Compose 项目。项目名隔离网络和数据卷，宿主端口仍需单独核对。

```sh
cp .env.example .env
uuidgen | tr '[:upper:]' '[:lower:]'
export COMPOSE_PROJECT_NAME=likeflow-demo
export COMPOSE_FILE=compose.yaml:compose.rocketmq.yaml:compose.s5.yaml
```

使用未占用的项目名。编辑 `.env`，设置 `MYSQL_ROOT_PASSWORD`、`LIKEFLOW_DB_PASSWORD`，把上一步的 UUID 保存为 `LIKEFLOW_S4_EPOCH`，首次启动保持 `LIKEFLOW_S4_WRITES=false`。Compose 会读取 `.env`，同名的已导出 shell 变量优先。容器内使用 `mysql:3306`、`redis:6379` 和 `namesrv:9876`，示例文件中的宿主连接地址用于直接运行 Jar 或宿主工具。

```sh
docker compose config -q
docker compose up -d --wait mysql redis broker
```

如果 Docker 报告默认地址池已用完，在本地 Compose 覆盖文件中为 `networks.default.ipam.config` 指定一个经核对可用的子网。将该文件追加到 `COMPOSE_FILE`，后续始终保留它。

### 2. 建库、导入演示数据并创建主题

从当前项目的 MySQL 容器执行下列命令。MySQL 客户端在容器内可用，`-T` 使重定向的 SQL 能通过标准输入传入。

```sh
mysql_admin() {
  docker compose exec -T mysql sh -c \
    'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot --default-character-set=utf8mb4 "$@"' sh "$@"
}
mysql_admin -e 'CREATE DATABASE likeflow'
mysql_admin likeflow < sql/create_table.sql
mysql_admin likeflow < sql/upgrade_s4.sql
mysql_admin likeflow < sql/seed.sql
docker compose exec mysql mysql -uroot -p
```

在最后打开的 MySQL 会话执行[数据库账号授权](#数据库账号授权)，使用 `.env` 中的应用账号密码，然后退出 MySQL。种子仅在空演示库导入一次，提供用户 `101`、`102`，博客 `201`、`9007199254740993`，初始没有点赞。可用 `mysql_admin likeflow -e 'SELECT id,title,thumbCount FROM blog;'` 检查标题和计数。

使用下列第一条命令，等 `LikeFlowS4` 下出现 `likeflow-s4-broker`，再执行建主题命令。以 `create topic ... success` 和读写队列数各为 1 确认成功。未注册时用 `docker compose logs namesrv broker` 检查当前项目。

```sh
docker compose exec -T broker sh mqadmin clusterList -n namesrv:9876
docker compose exec -T broker sh mqadmin updateTopic -n namesrv:9876 -c LikeFlowS4 -t thumb-topic -r 1 -w 1
```

### 3. 构建并以只读模式启动

Maven 在宿主上运行。用这个演示项目的隔离 MySQL 和 Redis，测试会建删临时 schema。启动 Maven 前显式提供测试连接和凭据。下例使用默认映射端口，改端口时同步修改。把 `LIKEFLOW_TEST_PASSWORD` 替换为本项目的 MySQL 管理密码，或从本地凭据环境注入。

```sh
(
  export LIKEFLOW_TEST_SERVER=jdbc:mysql://127.0.0.1:33316
  export LIKEFLOW_TEST_USER=root
  export LIKEFLOW_TEST_PASSWORD='<本项目的 MySQL 管理密码>'
  export LIKEFLOW_REDIS_HOST=127.0.0.1 LIKEFLOW_REDIS_PORT=36379
  export LIKEFLOW_S4_WRITES=false
  ./mvnw -B -ntp clean verify
)
npm --prefix thumb-front ci --registry=https://registry.npmjs.org --replace-registry-host=always
npm --prefix thumb-front run build
docker compose build app-a web
docker compose run --rm --no-deps app-a --spring.main.web-application-type=none --likeflow.s4.action=initialize
docker compose up -d --wait app-a app-b web
docker compose ps
curl -fsS http://127.0.0.1:8080/api/ready
```

初始化只对新库和新 epoch 执行一次，成功时日志包含 `S4 initialized epoch=`。两个应用容器应为 healthy，网关探针应返回 HTTP 200。若只需一个应用副本，可以启动 `app-a web`。

### 4. 浏览器演示

打开 http://127.0.0.1:8080，以 `101` 登录，在列表打开「大 ID 博客」，刷新 `/blog/9007199254740993`，核对仍显示同一用户和博客。然后将 `.env` 中的 `LIKEFLOW_S4_WRITES` 改为 `true` 并重建两个应用容器。

```sh
docker compose up -d --no-deps --force-recreate --wait app-a app-b
curl -fsS http://127.0.0.1:8080/api/ready
```

以 `101` 点赞大 ID 博客并刷新，个人按钮应仍显示「取消点赞」。切换到 `102`，同篇博客应显示「点赞」。切回 `101`，取消点赞再刷新，个人状态恢复为未赞。两名用户身份由服务端 Session 恢复。退出后页面回到匿名状态。MySQL 计数随异步结算更新，需要检查落库时按[对账步骤](#对账与死信重驱)验证。若期间没有其他写入，撤销后的预期关系为空。

应用重建后等待健康检查和 Nginx 的两秒 DNS 更新周期，必要时看网关 upstream 日志。替换实例时个别在途请求可能失败，通过详情核实未知写入结果。

## 指标、告警与保护

在双实例已运行的 Compose 项目中，将 `compose.s6.yaml` 追加到 `COMPOSE_FILE` 并设置 `LIKEFLOW_GRAFANA_PASSWORD`。原 Jar、前端构建和数据卷可继续使用。重新启动应用以开启独立管理端口。

```sh
export COMPOSE_FILE=compose.yaml:compose.rocketmq.yaml:compose.s5.yaml:compose.s6.yaml
docker compose config -q
docker compose up -d --wait app-a app-b prometheus grafana alertmanager alert-receiver
docker compose exec -T prometheus promtool check rules /etc/prometheus/rules.yml
```

Grafana 在本机 3000 端口提供预置的 LikeFlow 面板。Prometheus 通过容器内 9200 端口抓两个应用的 Actuator 指标，业务网关不转发管理路径。Alertmanager 向 Compose 内的本地接收器发通知，本机 9081 端口的 `/alerts` 提供近 100 条验收回执。抓取缺失不等同于积压为零。统计共享 Stream 和消费组时先在数据源内求和，再合并副本对同一资源的采样。

入口限流由 `LIKEFLOW_THUMB_RATE` 和 `LIKEFLOW_THUMB_BURST` 控制，默认先记录超额请求（`LIKEFLOW_THUMB_LIMIT_DRY_RUN=on`）。将其改为 `off` 并重建网关后，两个赞撤端点共享额度，超额返回 429/42900 和 Retry-After。此时请求尚未进入应用。维持监控和其他路由可用。

`LIKEFLOW_S6_CIRCUITS` 可针对博客存在性查询和 RocketMQ 在线发布启用熔断。候选窗口为连续五次失败、打开五秒、一次半开探测。博客校验拒绝发生在 Lua 前，返回 50300。Broker 中断按原上限和最老年龄约束待结算，SEND_OK 缺失时保留原键和游标。恢复时先看依赖、闸门与积压，按下文流程核实结果未知、走离线恢复、追平和对账。

告警排查顺序如下。

| 观测 | 排查入口 |
| --- | --- |
| LikeFlowAppTargetDown、LikeFlowTelemetryStale | 从 Prometheus targets 区分应用抓取失败和 Redis/Broker 的采样时间过期。用网关访问日志核实原请求是否进入存活实例。 |
| LikeFlowOutboxPressure、LikeFlowCircuitOpen | 看最老未发布事件、已发布待结算年龄和 Broker 消费组滞后。熔断状态值分别为 0 关闭、1 打开、2 半开、-1 禁用。复位依赖后观察真实半开成功，确认 Redis 待发及 Broker 组位点收敛。 |
| LikeFlowWriteGateClosed、LikeFlowUnknownAdmission | 核验当前 epoch、AOF 和共享 inFlight 状态。停止写入口和应用后，按下文的 recover 流程处理，并保留未知请求的核实记录。 |
| LikeFlowNewDeadLetters、LikeFlowReconcileDifference | 核对死信逻辑键、Redis 版本及 MySQL 水位。按下文离线修复或重驱，恢复写入口前运行独立对账。 |

## 数据库与单 Jar 部署

下列独立项目启动命令适用于宿主直接运行 Jar。请使用独立 shell，设置自己的宿主连接和凭据。设置并导出 `MYSQL_ROOT_PASSWORD`。Redis 使用 AOF always、noeviction、持久卷和默认 256 MiB 内存上限。MySQL、Redis 和 Broker 都使用持久卷。

```sh
docker compose -p likeflow-s4-data -f compose.yaml up -d --wait
docker compose -p likeflow-s4-mq -f compose.rocketmq.yaml up -d
# 先确认 Broker 已注册，再创建主题。
docker compose -p likeflow-s4-mq -f compose.rocketmq.yaml exec -T broker \
  sh mqadmin updateTopic -n namesrv:9876 -c LikeFlowS4 -t thumb-topic -r 1 -w 1
```

等 Broker 注册后创建主题，以 `create topic ... success` 确认。MySQL、Redis 对宿主分别开放 33316、36379。NameServer 和 Broker 对宿主分别开放 49876、41011。Broker 使用同步刷盘。每套隔离环境准备独立的 MySQL schema、Redis、Broker 和 HTTP 端口。

```sh
mysql -h127.0.0.1 -P33316 -uroot -p -e 'CREATE DATABASE likeflow'
mysql -h127.0.0.1 -P33316 -uroot -p likeflow < sql/create_table.sql
mysql -h127.0.0.1 -P33316 -uroot -p likeflow < sql/upgrade_s4.sql
# 可选。仅在空库执行一次。
mysql --default-character-set=utf8mb4 -h127.0.0.1 -P33316 -uroot -p likeflow < sql/seed.sql
```

### 数据库账号授权

使用 MySQL 管理账号，在建表后执行。

```sql
CREATE USER 'likeflow'@'%' IDENTIFIED BY '<应用密码>';
GRANT SELECT ON likeflow.* TO 'likeflow'@'%';
GRANT UPDATE ON likeflow.blog TO 'likeflow'@'%';
GRANT INSERT, DELETE ON likeflow.thumb TO 'likeflow'@'%';
GRANT INSERT, UPDATE ON likeflow.thumb_event_watermark TO 'likeflow'@'%';
GRANT INSERT, UPDATE, DELETE ON likeflow.thumb_active_epoch TO 'likeflow'@'%';
```

### 构建和启动宿主 Jar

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
java -jar target/likeflow-6.0.0.jar --spring.main.web-application-type=none --likeflow.s4.action=initialize
java -jar target/likeflow-6.0.0.jar
```

核对存量、详情和列表后，受控重启并设置 `LIKEFLOW_S4_WRITES=true`。日常同卷重启复用已经保存的 `LIKEFLOW_S4_EPOCH`。初始化失败后检查持久卷和数据库再以新 epoch 重做。会话保留原 `SESSION` Cookie、序列化和独立命名空间。配置见 [.env.example](.env.example)。

## 停止与同卷重启

双实例正常停机前停止新写入并等待在途结束。若要确保停机前已全部落库，先按[对账步骤](#对账与死信重驱)排空并核对。保留 `.env` 中的 epoch 和原数据卷。

```sh
docker compose stop
docker compose ps --status running
```

用原项目名和相同的 `COMPOSE_FILE` 执行 `docker compose up -d --wait mysql redis broker`。确认原主题可用后执行 `docker compose up -d --wait app-a app-b web`。带监控部署时继续使用含 `compose.s6.yaml` 的文件组合，按[监控启动命令](#指标告警与保护)启动监控服务。恢复验收时先以只读配置核对数据，确认后再开写。普通重启跳过种子导入、建主题和 epoch 初始化。

宿主 Jar 部署先停止 Jar 进程，再执行：

```sh
docker compose -p likeflow-s4-data -f compose.yaml stop
docker compose -p likeflow-s4-mq -f compose.rocketmq.yaml stop
```

## 确认、积压与恢复

- Lua 同时判重、更新个人态和记录待发事件。共享标记覆盖本地 AOF 确认窗口，成功确认后由原版本清除标记并返回 HTTP 成功。MySQL 的 `thumbCount` 来自最近提交，可能滞后于个人态。
- 固定业务主题 `thumb-topic` 和消费组 `thumb-subscription`。两实例均可选取和同步发送最多 128 条。选批与资格检查取同一原子快照，Broker 确认后比较原游标再推进。重复投递由事务水位覆盖。待发记录保留到 MySQL 水位确认覆盖。消费按组合键版本淘汰重复和旧消息，撤销保留水位。点赞明细、水位和计数在同一事务提交。
- 默认待结算上限 10,000 条或最旧 30 秒，达到任一阈值就拒绝新写。可通过 `LIKEFLOW_S4_MAX_PENDING`、`LIKEFLOW_S4_MAX_AGE_MILLIS` 设置。默认回调批大小为 16。宿主 Jar 可通过 `LIKEFLOW_S4_CONSUME_BATCH_SIZE` 在 1 到 32 之间调整。当前双实例 Compose 使用默认值 16。
- 客户端超时或收到 `50301` 后，先停止对该关系的并发操作并查询当前状态，再决定是否重试。持久化确认窗口中断后，共享标记会阻止后续写入和发布。停入口与两个应用，核对数据库和原卷后运行一次离线 `recover`。再启只读副本，排空并对账，确认后恢复写入。物理掉电保障取决于本地存储兑现 fsync。

正常 AOF 确认期间，个人态查询短暂等待共享标记释放。超过等待预算或发现部分执行时返回暂不可用。池与连接超时仍独立生效。

### 对账与死信重驱

停止新增请求并等待在途结束。进入维护窗口时关闭入口，将 `.env` 的 `LIKEFLOW_S4_WRITES` 改为 `false` 并重建应用。只读应用继续发布、消费和结算。

宿主对账需要 Python 3、MySQL 客户端和支持 `--json` 的 redis-cli。使用当前部署的 epoch 和端口。对账脚本用 `--mysql-user` 指定本机 TCP 可用的账号，凭据由 MySQL 客户端配置提供。Redis 启用认证时提供 `REDISCLI_AUTH`。下例的预期文件由种子和已核实的操作生成。若只由 `101` 点赞大 ID 博客并保留，则写入一对；若已撤销至无点赞，则以空文件替换。

```sh
# 从部署记录中取原 epoch。
export LIKEFLOW_S4_EPOCH='<已保存的 epoch>'
printf '101\t9007199254740993\n' > expected.tsv
# 空集合时使用 : > expected.tsv
python3 scripts/reconcile_s4.py --db likeflow --epoch "$LIKEFLOW_S4_EPOCH" --status
docker compose exec -T broker sh mqadmin consumerProgress -n namesrv:9876 -g thumb-subscription
python3 scripts/reconcile_s4.py --db likeflow --epoch "$LIKEFLOW_S4_EPOCH" --expected expected.tsv
```

以上 Broker 命令用于当前双实例项目。宿主 Jar 部署改用 `docker compose -p likeflow-s4-mq -f compose.rocketmq.yaml exec -T broker sh mqadmin consumerProgress -n namesrv:9876 -g thumb-subscription`。自定义映射端口时给 Python 命令加上 `--mysql-port`、`--redis-port`。先等待结算为零、`drained=true`，并核实消费组位点追平及相关重试已处理，再执行带独立预期文件的全量对账。空预期使用实际空文件。

线上定时作业报告已稳态的差异。需要修改数据时，在停止入口与服务进程后使用以下单次命令，保持 `LIKEFLOW_S4_WRITES=false`。

| `--likeflow.s4.action` | 用途 |
| --- | --- |
| `recover` | 核实落在 Redis 中的未完成登记，按原版本恢复并确认 AOF。需要停入口和所有应用。 |
| `reconcile` | 核对 Redis 个人态、版本、MySQL 水位、明细和博客计数。有差异或仍有待结算记录时退出失败。 |
| `repair-counts` | 按真实明细校正博客计数。适用于计数漂移阻挡消费、尚有待结算事件的维护窗口。 |
| `redrive` | 指定 `--likeflow.s4.redrive-version=<原版本>`，从活跃 epoch 的已发布待结算记录重发原事件。核对 `%DLQ%thumb-subscription` 的来源、逻辑键和正文后使用。命令完成后再启动只读副本结算。 |
| `repair` | 在已排空且来源可信时校正计数，并为关系或水位差异登记更高版本的补偿。启动只读服务结算，再执行独立对账。 |
| `retire` | 已排空、对账一致且服务停止后，退役该 S4 epoch。 |

双实例离线维护先停 `web`、等待在途请求结束，再停 `app-a app-b`。核对活动 epoch、原数据卷和依赖。存在未决的共享 `inFlight` 登记时，使用当前项目的应用镜像离线恢复原版本：

```sh
docker compose run --rm --no-deps app-a --spring.main.web-application-type=none \
  --likeflow.s4.writes=false --likeflow.s4.action=recover
```

要离线核对已排空的状态，可将 `recover` 换为 `reconcile`。恢复后以 `LIKEFLOW_S4_WRITES=false` 启动两应用，等待追平，完成独立对账，再开写并恢复网关。宿主 Jar 使用原环境变量和下面的同类入口：

```sh
export LIKEFLOW_S4_WRITES=false
java -jar target/likeflow-6.0.0.jar --spring.main.web-application-type=none --likeflow.s4.action=reconcile
```

Redis 目标缺失、个人态与目标不符、DB 水位领先等情况要保留现场并用独立预期核查。死信和重驱记录保留到 MySQL 及独立对账确认。

### v5 同卷升级与回退

S6 沿用 S5 数据与事件格式。可先通过配置切回仅业务部署。回退 Jar 前停写、等在途、处理共享标记、排空并独立对账，保留原卷、Cookie、活动 epoch 和主题组。

### v4 同卷升级与回退

关闭入口并等待在途，使用当前版本排空和独立对账，备份一致的 MySQL、Redis Session、Broker 卷以及 epoch 配置。停旧应用后，用原卷和 epoch 启动新版本只读实例。核对原 Cookie、明细和大 ID 后放流。v4 和 v5 发布协议不同，升级采用停写切换，两台 v5 之间可逐台重启。

回退先用 v5 恢复未决登记、结算待发、消化重试并完成对账。确认没有共享关闸标记后停止两台，使用同卷及原 epoch 启动 v4 Jar。若容器切回宿主 Jar，恢复宿主可达的 Broker 公布地址。保留所有已确认写入及有效 Session。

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
| POST /api/user/logout | Cookie 可选 | `true`，使已有 Session 失效 |
| GET /api/blog/list | Cookie 可选 | 博客数组 |
| GET /api/blog/get | `blogId`，Cookie 可选 | 博客对象 |
| POST /api/thumb/do | `{"blogId":"201"}`，Cookie 必需 | `true` |
| POST /api/thumb/undo | `{"blogId":"201"}`，Cookie 必需 | `true` |

JSON 响应包含 `code`、`data`、`message`，成功业务码为 `0`。ID 返回字符串，`thumbCount` 返回整数。博客的 `hasThumb` 在匿名时为 `null`，登录时为布尔值。无效请求返回 `400/40000`，未登录写入为 `401/40100`，用户或博客不存在为 `404/40400`，已赞或尚未点赞为 `409/40900`，服务错误为 `500/50001`。`503/50300` 表示本次赞撤未受理，常见原因是维护、积压或博客存在性暂不可检查。`503/50301` 表示执行结果未知。失败响应的 `data` 为 `null`。未知 ID 登录会清除当前会话的演示身份。浏览器客户端可通过同源代理访问 /api。

## 复测

默认 Maven 回归在独立 schema 验证旧表、Cookie 和 Redis 契约。RocketMQ 探针使用固定业务组，仅连接隔离 Broker。连接可通过 `LIKEFLOW_TEST_NAMESERVER` 指定。

```sh
./mvnw -B -ntp -Dtest=RocketMqProbeIT test
python3 scripts/verify_s4.py --project likeflow-s4-data --jar target/likeflow-6.0.0.jar \
  --s3-jar /path/to/likeflow-3.0.0.jar --logs /tmp/likeflow-s4 \
  --broker-compose compose.rocketmq.yaml --broker-project likeflow-s4-mq
```

验收脚本创建隔离 schema。使用 `--consumer` 验证重投与单条崩溃窗口，`--batch` 验证真实批事务回滚，`--pressure --repair` 验证压力闸、死信重驱、对账修复及真实 S3 回退。为各次验收准备独立 Broker 卷，避免前一轮待重试消息干扰位点断言。

`scripts/benchmark_s4.py` 沿用 1,000 个用户、100 个博客和随机种子 42，可选择均匀热点分布、并发、预热与时长。记录 HTTP 受理、MySQL 实际明细修改、待结算峰值和追平时间。

真实浏览器脚本使用启写的空种子演示库，完成后预期关系为空。验收机需有 Playwright 和与其配套的 Chromium。若 Playwright 安装在独立工具目录，先将该目录的 `node_modules` 加入 `NODE_PATH`，用 `node -p "require.resolve('playwright')"` 检查模块解析。使用自备 Chromium 时设 `LIKEFLOW_CHROMIUM` 为可执行文件路径。

```sh
LIKEFLOW_BROWSER_URL=http://127.0.0.1:8080 node scripts/verify_s5_browser.cjs
```

双实例故障试验入口为 `python3 scripts/verify_s5_cluster.py --epoch "$LIKEFLOW_S4_EPOCH" -- docker compose`，只对专用测试项目执行。

虚拟线程开关是 `LIKEFLOW_VIRTUAL_THREADS`。默认值为 false。可在隔离环境启用 `LIKEFLOW_PROFILE=benchmark`，用 `scripts/benchmark_s5.py` 记录实际请求线程类型、池样本、延迟、受理、落库及追平情况。

S6 验收可用 `python3 scripts/verify_s6.py --epoch "$LIKEFLOW_S4_EPOCH" --scenario monitoring -- docker compose`。专用测试环境选用 `database`、`broker`、`redis` 或 `rate` 触发故障。数据库和 Broker 场景开启熔断，限流场景关闭 dry run。故障脚本会重启测试服务并检查关系及计数。
