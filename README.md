# LikeFlow

LikeFlow 是使用 MySQL 的单机点赞服务。需要 JDK 21 和 MySQL 8.4，Maven Wrapper 固定为 3.9.9。

建一个空 schema，以该 schema 为当前库执行 `sql/create_table.sql`。`sql/seed.sql` 在空表中建立两名演示用户和两篇博客。配置 `LIKEFLOW_DB_URL`、`LIKEFLOW_DB_USER`、`LIKEFLOW_DB_PASSWORD`，用 `./mvnw verify` 构建，再用 `java -jar target/likeflow-1.0.0.jar` 启动。默认监听 `127.0.0.1:9199`，以 `GET /api/index` 检查 HTTP 就绪，以 `GET /api/blog/list` 检查数据库读取。按 ID 登录仅用于受控环境演示。
