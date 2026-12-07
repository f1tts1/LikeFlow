package com.likeflow.thumb;

import com.fasterxml.jackson.databind.JsonNode;
import com.likeflow.thumb.service.ThumbReadCache;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.io.FileSystemResource;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;

@org.springframework.test.context.ActiveProfiles("s2-regression")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MySqlApiTest {
    private static final String SCHEMA = "likeflow_test_" + UUID.randomUUID().toString().replace("-", "");
    private static final String SERVER = System.getenv().getOrDefault("LIKEFLOW_TEST_SERVER", "jdbc:mysql://127.0.0.1:33316");
    private static final String USER = System.getenv().getOrDefault("LIKEFLOW_TEST_USER", "root");
    private static final String PASSWORD = System.getenv().getOrDefault("LIKEFLOW_TEST_PASSWORD", "");
    private static boolean schemaCreated;

    @Autowired TestRestTemplate http;
    @Autowired DataSource dataSource;
    @Autowired JdbcTemplate jdbc;
    @Autowired StringRedisTemplate redis;
    @MockitoSpyBean ThumbReadCache cache;

    @DynamicPropertySource
    static void mysql(DynamicPropertyRegistry properties) throws SQLException {
        if (!schemaCreated) {
            try (var connection = DriverManager.getConnection(SERVER + "/", USER, PASSWORD);
                 var statement = connection.createStatement()) {
                statement.execute("CREATE DATABASE " + SCHEMA);
                schemaCreated = true;
            }
        }
        properties.add("spring.datasource.url", () -> SERVER + "/" + SCHEMA);
        properties.add("spring.datasource.username", () -> USER);
        properties.add("spring.datasource.password", () -> PASSWORD);
        properties.add("spring.datasource.hikari.connection-init-sql", () -> "SET SESSION innodb_lock_wait_timeout=2");
        properties.add("spring.session.redis.namespace", () -> "likeflow:test:" + SCHEMA);
        properties.add("likeflow.thumb-cache.namespace", () -> "likeflow:test:thumb:" + SCHEMA);
        properties.add("likeflow.thumb-cache.mode", () -> "redis");
    }

    @AfterAll
    static void dropSchema() throws SQLException {
        if (schemaCreated) {
            try (var connection = DriverManager.getConnection(SERVER + "/", USER, PASSWORD);
                 var statement = connection.createStatement()) {
                statement.execute("DROP DATABASE " + SCHEMA);
            }
        }
    }

    @BeforeEach
    void reset() {
        try (var keys = redis.scan(ScanOptions.scanOptions().match("likeflow:test:thumb:" + SCHEMA + ":*").build())) {
            keys.forEachRemaining(redis::unlink);
        }
        runSql("create_table");
        jdbc.update("DELETE FROM thumb");
        jdbc.update("DELETE FROM blog");
        jdbc.update("DELETE FROM user");
    }

    @Test
    void readsEmptySchemaAndAnonymousBlogsWithoutStartingSession() {
        assertThat(expect(get("/blog/list", null), 200, 0).size()).isZero();
        var anonymous = get("/user/get/login", null);
        assertThat(expect(anonymous, 200, 0).isNull()).isTrue();
        assertThat(anonymous.getHeaders().getFirst(HttpHeaders.SET_COOKIE)).isNull();

        runSql("seed");
        JsonNode list = expect(get("/blog/list", null), 200, 0);
        assertThat(list.size()).isEqualTo(2);
        assertThat(list.get(0).get("hasThumb").isNull()).isTrue();
        JsonNode large = expect(get("/blog/get?blogId=9007199254740993", null), 200, 0);
        assertThat(large.get("id").textValue()).isEqualTo("9007199254740993");
        assertThat(large.get("hasThumb").isNull()).isTrue();
        assertThat(large.get("thumbCount").intValue()).isZero();
        assertThat(large.get("createTime").isTextual()).isTrue();
        assertThat(large.get("content").textValue()).contains("字符串 ID");
        expect(get("/blog/get?blogId=999", null), 404, 40400);
        expect(get("/blog/get?blogId=0", null), 400, 40000);
        expect(get("/blog/get?blogId=1.2", null), 400, 40000);
        expect(get("/blog/get?blogId=0xc9", null), 400, 40000);
        expect(get("/blog/get", null), 400, 40000);
    }

    @Test
    void cookieIdentifiesUserAndReadPathsAgreeOnPersonalState() {
        runSql("seed");
        // SQL seed uses auto-increment, while the application assigns IDs on insert.
        jdbc.update("INSERT INTO thumb (userId,blogId) VALUES (101,201)");
        jdbc.update("UPDATE blog SET thumbCount=1 WHERE id=201");
        String first = login(101);
        String second = login(102);
        assertThat(expect(get("/user/get/login", first), 200, 0).get("id").textValue()).isEqualTo("101");

        assertState(first, 201, true, 1);
        assertState(second, 201, false, 1);
        assertState(first, 9007199254740993L, false, 0);
        expect(get("/user/login?userId=999", first), 404, 40400);
        assertThat(expect(get("/user/get/login", first), 200, 0).isNull()).isTrue();
        assertState(second, 201, false, 1);
    }

    @Test
    void rotatesSessionCookieAndPreservesExactUserIdInRedis() {
        runSql("seed");
        long largeId = 9007199254740993L;
        jdbc.update("INSERT INTO user(id,username) VALUES (?, 'large user')", largeId);
        String oldCookie = login(101);
        var switched = get("/user/login?userId=" + largeId, oldCookie);
        assertThat(expect(switched, 200, 0).get("id").textValue()).isEqualTo(Long.toString(largeId));
        String header = switched.getHeaders().getFirst(HttpHeaders.SET_COOKIE);
        assertThat(header).startsWith("SESSION=").contains("Path=/", "HttpOnly", "SameSite=Lax");
        String cookie = Objects.requireNonNull(header).split(";", 2)[0];
        assertThat(cookie).isNotEqualTo(oldCookie);
        assertThat(expect(get("/user/get/login", oldCookie), 200, 0).isNull()).isTrue();
        assertThat(expect(get("/user/get/login", cookie), 200, 0).get("id").textValue())
                .isEqualTo(Long.toString(largeId));

        String sessionId = new String(Base64.getDecoder().decode(cookie.substring("SESSION=".length())),
                StandardCharsets.UTF_8);
        String key = "likeflow:test:" + SCHEMA + ":sessions:" + sessionId;
        assertThat(redis.getExpire(key)).isBetween(1L, 1800L);
        assertThat(redis.opsForHash().get(key, "sessionAttr:login_user").toString()).contains(Long.toString(largeId));
        String foreignKey = "likeflow:test:other:" + SCHEMA + ":sessions:" + sessionId;
        redis.rename(key, foreignKey);
        try {
            assertThat(expect(get("/user/get/login", cookie), 200, 0).isNull()).isTrue();
        } finally {
            redis.rename(foreignKey, key);
        }
        assertThat(redis.expire(key, Duration.ZERO)).isTrue();
        assertThat(expect(get("/user/get/login", cookie), 200, 0).isNull()).isTrue();
    }

    @Test
    void fillsMixedStatusesAndRejectsRestoredPositiveAndNegativeSnapshots() {
        runSql("seed");
        String first = login(101);
        String second = login(102);
        long initialGets = redisCalls("hget");
        expect(get("/blog/get?blogId=201", first), 200, 0);
        assertThat(redisCalls("hget") - initialGets).isEqualTo(1);
        String key = cacheKey(101);
        var fields = redis.<String, String>opsForHash();
        assertThat(fields.entries(key)).containsOnlyKeys("201");
        assertThat(fields.get(key, "201")).endsWith(":0");
        byte[] negative = redis.dump(key);
        long initialMultiGets = redisCalls("hmget");
        assertState(first, 201, false, 0);
        assertThat(redisCalls("hmget") - initialMultiGets).isEqualTo(1);
        assertThat(fields.entries(key)).containsOnlyKeys("201", "9007199254740993");

        expect(thumb("do", first, 201), 200, 0);
        redis.restore(key, negative, 5, TimeUnit.MINUTES, true);
        assertState(first, 201, true, 1);
        assertState(second, 201, false, 1);
        Long thumbId = jdbc.queryForObject("SELECT id FROM thumb WHERE userId=101 AND blogId=201", Long.class);
        assertThat(fields.get(key, "201")).endsWith(":" + thumbId);
        byte[] positive = redis.dump(key);

        expect(thumb("undo", first, 201), 200, 0);
        redis.restore(key, positive, 5, TimeUnit.MINUTES, true);
        assertState(first, 201, false, 0);
        redis.unlink(key);
        assertThat(expect(get("/user/get/login", first), 200, 0).get("id").asText()).isEqualTo("101");
        assertState(first, 201, false, 0);
        assertThat(fields.get(key, "201")).endsWith(":0");
        assertReconciled();
    }

    @Test
    void holdsTheSnapshotAcrossRefillAndSerializesTheSameUsersWrite() throws Exception {
        runSql("seed");
        String reader = login(101);
        String writer = login(101);
        String other = login(102);
        var refillReached = new CountDownLatch(1);
        var writerReached = new CountDownLatch(1);
        var releaseRefill = new CountDownLatch(1);
        doAnswer(call -> {
            refillReached.countDown();
            assertThat(releaseRefill.await(5, TimeUnit.SECONDS)).isTrue();
            return call.callRealMethod();
        }).when(cache).store(eq(101L), anyLong(), any());
        doAnswer(call -> {
            writerReached.countDown();
            return call.callRealMethod();
        }).when(cache).write(eq(101L), any());

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var read = pool.submit(() -> get("/blog/get?blogId=201", reader));
            try {
                assertThat(refillReached.await(5, TimeUnit.SECONDS)).isTrue();
                var write = pool.submit(() -> thumb("do", writer, 201));
                assertThat(writerReached.await(5, TimeUnit.SECONDS)).isTrue();
                expect(thumb("do", other, 201), 200, 0);
                assertThatThrownBy(() -> write.get(150, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                releaseRefill.countDown();
                JsonNode old = expect(read.get(5, TimeUnit.SECONDS), 200, 0);
                assertThat(old.get("hasThumb").booleanValue()).isFalse();
                assertThat(old.get("thumbCount").intValue()).isZero();
                expect(write.get(5, TimeUnit.SECONDS), 200, 0);
                // Simulate the Redis server receiving an old refill after the writer completed.
                String key = cacheKey(101);
                var fields = redis.<String, String>opsForHash();
                String oldField = fields.get(key, "201");
                assertState(reader, 201, true, 2);
                fields.put(key, "201", oldField);
                assertState(reader, 201, true, 2);
            } finally {
                releaseRefill.countDown();
            }
        }
        assertThat(likedUsers(201)).containsExactly(101L, 102L);
        assertReconciled();
    }

    @Test
    void appliesOnlyValidStateTransitions() {
        runSql("seed");
        String first = login(101);
        String second = login(102);
        for (String action : List.of("do", "undo")) {
            expect(thumb(action, null, 201), 401, 40100);
            expect(thumb(action, first, 999), 404, 40400);
            for (String invalid : List.of("{}", "null", "{", "{\"blogId\":0}", "{\"blogId\":1.2}",
                    "{\"blogId\":\"1.2\"}", "{\"blogId\":\"9223372036854775808\"}")) {
                expect(post(action, first, invalid), 400, 40000);
            }
        }
        expect(thumb("undo", first, 201), 409, 40900);
        assertThat(expect(thumb("do", first, 201), 200, 0).booleanValue()).isTrue();
        expect(thumb("do", first, 201), 409, 40900);
        assertState(first, 201, true, 1);
        assertState(second, 201, false, 1);
        assertThat(likedUsers(201)).containsExactly(101L);
        assertReconciled();

        assertThat(expect(thumb("undo", first, 201), 200, 0).booleanValue()).isTrue();
        expect(thumb("undo", first, 201), 409, 40900);
        assertState(first, 201, false, 0);
        assertThat(likedUsers(201)).isEmpty();

        long largeId = 9007199254740993L;
        expect(thumb("do", first, largeId), 200, 0);
        assertState(first, largeId, true, 1);
        expect(post("undo", first, "{\"blogId\":" + largeId + "}"), 200, 0);
        assertState(first, largeId, false, 0);
        assertReconciled();
    }

    @Test
    void serializesDuplicateRequestsForOneCookie() throws Exception {
        runSql("seed");
        String cookie = login(101);
        for (int round = 0; round < 2; round++) {
            for (String action : List.of("do", "undo")) {
                var responses = parallel(32, index -> thumb(action, cookie, 201));
                assertThat(responses).filteredOn(r -> r.getStatusCode().value() == 200).hasSize(1)
                        .allSatisfy(r -> assertThat(expect(r, 200, 0).booleanValue()).isTrue());
                assertThat(responses).filteredOn(r -> r.getStatusCode().value() != 200).hasSize(31)
                        .allSatisfy(r -> expect(r, 409, 40900));
                List<Long> expected = action.equals("do") ? List.of(101L) : List.of();
                assertThat(likedUsers(201)).containsExactlyElementsOf(expected);
                assertReconciled();
            }
        }
    }

    @Test
    void reconcilesMixedConcurrentActionsForTheSamePair() throws Exception {
        runSql("seed");
        String cookie = login(101);
        var responses = parallel(32, index -> thumb(index % 2 == 0 ? "do" : "undo", cookie, 201));
        int expected = 0;
        for (int index = 0; index < responses.size(); index++) {
            var response = responses.get(index);
            if (response.getStatusCode().value() == 200) {
                assertThat(expect(response, 200, 0).booleanValue()).isTrue();
                expected += index % 2 == 0 ? 1 : -1;
            } else {
                expect(response, 409, 40900);
            }
        }
        assertThat(expected).isBetween(0, 1);
        assertThat(likedUsers(201)).containsExactlyElementsOf(expected == 1 ? List.of(101L) : List.of());
        assertReconciled();
    }

    @Test
    void preservesEveryUsersLikeOnAHotBlog() throws Exception {
        runSql("seed");
        List<Long> users = IntStream.range(300, 332).mapToObj(i -> (long) i).toList();
        jdbc.batchUpdate("INSERT INTO user (id,username) VALUES (?,?)",
                users.stream().map(id -> new Object[]{id, "并发用户 " + id}).toList());
        List<String> cookies = users.stream().map(this::login).toList();
        assertThat(parallel(32, i -> thumb("do", cookies.get(i), 201)))
                .allSatisfy(r -> assertThat(expect(r, 200, 0).booleanValue()).isTrue());
        assertThat(likedUsers(201)).containsExactlyElementsOf(users);
        assertReconciled();

        assertThat(parallel(16, i -> thumb("undo", cookies.get(2 * i), 201)))
                .allSatisfy(r -> assertThat(expect(r, 200, 0).booleanValue()).isTrue());
        assertThat(likedUsers(201)).containsExactlyElementsOf(users.stream().filter(id -> id % 2 == 1).toList());
        assertReconciled();
    }

    @Test
    void rollsBackBothInsertAndDeleteWhenCountUpdateThrows() {
        runSql("seed");
        String cookie = login(101);
        rejectCountUpdates();
        try {
            expect(thumb("do", cookie, 201), 500, 50001);
            assertThat(likedUsers(201)).isEmpty();
            assertState(cookie, 201, false, 0);
            assertReconciled();
        } finally {
            jdbc.execute("DROP TRIGGER reject_count");
        }

        expect(thumb("do", cookie, 201), 200, 0);
        Long original = jdbc.queryForObject("SELECT id FROM thumb WHERE userId=101 AND blogId=201", Long.class);
        assertThat(original).isPositive();
        rejectCountUpdates();
        try {
            expect(thumb("undo", cookie, 201), 500, 50001);
            assertThat(jdbc.queryForObject("SELECT id FROM thumb WHERE userId=101 AND blogId=201", Long.class))
                    .isEqualTo(original);
            assertState(cookie, 201, true, 1);
            assertReconciled();
        } finally {
            jdbc.execute("DROP TRIGGER reject_count");
        }
        expect(thumb("undo", cookie, 201), 200, 0);
        assertReconciled();
    }

    @Test
    void rollsBackDeleteWhenCountUpdateMatchesZeroRows() {
        runSql("seed");
        jdbc.update("INSERT INTO thumb (userId,blogId) VALUES (101,201)");
        String cookie = login(101);
        expect(thumb("undo", cookie, 201), 500, 50001);
        assertThat(likedUsers(201)).containsExactly(101L);
        assertThat(jdbc.queryForObject("SELECT thumbCount FROM blog WHERE id=201", Integer.class)).isZero();
        assertState(cookie, 201, true, 0);
    }

    @Test
    void exitsFailedLockWaitAndCanWriteAfterRelease() throws SQLException {
        runSql("seed");
        String cookie = login(101);
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            connection.setAutoCommit(false);
            try (var locked = statement.executeQuery("SELECT id FROM blog WHERE id=201 FOR UPDATE")) {
                assertThat(locked.next()).isTrue();
                expect(thumb("do", cookie, 201), 500, 50001);
                assertThat(likedUsers(201)).isEmpty();
            } finally {
                connection.rollback();
            }
        }
        expect(thumb("do", cookie, 201), 200, 0);
        assertThat(likedUsers(201)).containsExactly(101L);
        assertReconciled();
    }

    private void rejectCountUpdates() {
        jdbc.execute("""
                CREATE TRIGGER reject_count BEFORE UPDATE ON blog FOR EACH ROW
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test count update failure'
                """);
    }

    private List<Long> likedUsers(long blogId) {
        return jdbc.queryForList("SELECT userId FROM thumb WHERE blogId=? ORDER BY userId", Long.class, blogId);
    }

    private String cacheKey(long userId) {
        String pattern = "likeflow:test:thumb:" + SCHEMA + ":*:" + userId;
        try (var keys = redis.scan(ScanOptions.scanOptions().match(pattern).build())) {
            String key = keys.next();
            assertThat(keys.hasNext()).isFalse();
            return key;
        }
    }

    private long redisCalls(String command) {
        var info = redis.execute((RedisCallback<java.util.Properties>) connection ->
                connection.serverCommands().info("commandstats"));
        return Long.parseLong(Objects.requireNonNull(info).getProperty("cmdstat_" + command, "calls=0")
                .split(",", 2)[0].substring("calls=".length()));
    }

    private void assertReconciled() {
        String sql;
        try {
            sql = java.nio.file.Files.readString(java.nio.file.Path.of("sql/reconcile.sql"));
        } catch (java.io.IOException error) {
            throw new java.io.UncheckedIOException(error);
        }
        for (String query : sql.split(";")) {
            if (!query.isBlank()) {
                assertThat(jdbc.queryForList(query)).isEmpty();
            }
        }
    }

    private List<ResponseEntity<JsonNode>> parallel(int count, IntFunction<ResponseEntity<JsonNode>> call)
            throws Exception {
        var barrier = new CyclicBarrier(count);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var futures = IntStream.range(0, count).mapToObj(index -> pool.submit(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                return call.apply(index);
            })).toList();
            var responses = new java.util.ArrayList<ResponseEntity<JsonNode>>();
            for (var future : futures) {
                responses.add(future.get(15, TimeUnit.SECONDS));
            }
            return responses;
        }
    }

    private ResponseEntity<JsonNode> thumb(String action, String cookie, long blogId) {
        return post(action, cookie, "{\"blogId\":\"" + blogId + "\"}");
    }

    private ResponseEntity<JsonNode> post(String action, String cookie, String payload) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (cookie != null) {
            headers.set(HttpHeaders.COOKIE, cookie);
        }
        return http.exchange("/api/thumb/" + action, HttpMethod.POST, new HttpEntity<>(payload, headers), JsonNode.class);
    }

    private void runSql(String name) {
        new ResourceDatabasePopulator(new FileSystemResource("sql/" + name + ".sql")).execute(dataSource);
    }

    private String login(long id) {
        var response = get("/user/login?userId=" + id, null);
        assertThat(expect(response, 200, 0).get("id").textValue()).isEqualTo(Long.toString(id));
        return Objects.requireNonNull(response.getHeaders().getFirst(HttpHeaders.SET_COOKIE)).split(";", 2)[0];
    }

    private void assertState(String cookie, long blogId, boolean liked, int count) {
        JsonNode detail = expect(get("/blog/get?blogId=" + blogId, cookie), 200, 0);
        JsonNode list = expect(get("/blog/list", cookie), 200, 0);
        assertThat(list).contains(detail);
        assertThat(detail.get("hasThumb").isBoolean()).isTrue();
        assertThat(detail.get("hasThumb").booleanValue()).isEqualTo(liked);
        assertThat(detail.get("thumbCount").intValue()).isEqualTo(count);
    }

    private ResponseEntity<JsonNode> get(String path, String cookie) {
        HttpHeaders headers = new HttpHeaders();
        if (cookie != null) {
            headers.set(HttpHeaders.COOKIE, cookie);
        }
        return http.exchange("/api" + path, HttpMethod.GET, new HttpEntity<>(headers), JsonNode.class);
    }

    private static JsonNode expect(ResponseEntity<JsonNode> result, int status, int code) {
        assertThat(result.getStatusCode().value()).isEqualTo(status);
        JsonNode body = Objects.requireNonNull(result.getBody());
        assertThat(body.get("code").intValue()).isEqualTo(code);
        return body.get("data");
    }
}
