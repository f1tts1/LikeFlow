package com.likeflow.thumb;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.io.FileSystemResource;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MySqlApiTest {
    private static final String SCHEMA = "likeflow_test_" + UUID.randomUUID().toString().replace("-", "");
    private static final String SERVER = System.getenv().getOrDefault("LIKEFLOW_TEST_SERVER", "jdbc:mysql://127.0.0.1:33316");
    private static final String USER = System.getenv().getOrDefault("LIKEFLOW_TEST_USER", "root");
    private static final String PASSWORD = System.getenv().getOrDefault("LIKEFLOW_TEST_PASSWORD", "");
    private static final String EPOCH = UUID.randomUUID().toString();
    private static final String PREFIX = "likeflow:s3:" + EPOCH + ":";
    private static boolean schemaCreated;

    @Autowired TestRestTemplate http;
    @Autowired JdbcTemplate jdbc;
    @Autowired ThreadPoolTaskScheduler scheduler;
    @Autowired StringRedisTemplate redis;

    @DynamicPropertySource
    static void mysql(DynamicPropertyRegistry properties) throws SQLException {
        if (!schemaCreated) {
            try (var connection = DriverManager.getConnection(SERVER + "/", USER, PASSWORD);
                 var statement = connection.createStatement()) {
                statement.execute("CREATE DATABASE " + SCHEMA);
                schemaCreated = true;
            }
            try (var connection = DriverManager.getConnection(SERVER + "/" + SCHEMA, USER, PASSWORD);
                 var statement = connection.createStatement()) {
                ScriptUtils.executeSqlScript(connection, new FileSystemResource("sql/create_table.sql"));
                ScriptUtils.executeSqlScript(connection, new FileSystemResource("sql/seed.sql"));
                statement.executeUpdate("INSERT INTO thumb(userId,blogId) VALUES (101,201)");
                statement.executeUpdate("UPDATE blog SET thumbCount=1 WHERE id=201");
            }
            try (var ignored = new SpringApplicationBuilder(LikeFlowApplication.class).run(
                    "--spring.main.web-application-type=none", "--likeflow.thumb-mode=s3",
                    "--likeflow.s3.action=initialize",
                    "--likeflow.s3.writes=false", "--likeflow.s3.epoch=" + EPOCH,
                    "--spring.datasource.url=" + SERVER + "/" + SCHEMA,
                    "--spring.datasource.username=" + USER, "--spring.datasource.password=" + PASSWORD)) {
                // Complete offline import before the HTTP server takes ownership.
            }
        }
        properties.add("spring.datasource.url", () -> SERVER + "/" + SCHEMA);
        properties.add("spring.datasource.username", () -> USER);
        properties.add("spring.datasource.password", () -> PASSWORD);
        properties.add("spring.session.redis.namespace", () -> "likeflow:test:" + SCHEMA);
        properties.add("likeflow.thumb-mode", () -> "s3");
        properties.add("likeflow.s3.epoch", () -> EPOCH);
        properties.add("likeflow.s3.writes", () -> true);
        properties.add("likeflow.s3.slice-millis", () -> 250);
    }

    @BeforeAll
    void awaitPersonalReads() {
        String cookie = login(101);
        await().atMost(Duration.ofSeconds(15)).until(() ->
                get("/blog/get?blogId=201", cookie).getStatusCode() == HttpStatus.OK);
    }

    @AfterAll
    void dropSchema() throws SQLException {
        if (schemaCreated) {
            awaitDrain();
            scheduler.shutdown();
            for (String pattern : List.of(PREFIX + "*", "likeflow:test:" + SCHEMA + ":*")) {
                try (var keys = redis.scan(ScanOptions.scanOptions().match(pattern).build())) {
                    keys.forEachRemaining(redis::unlink);
                }
            }
            try (var connection = DriverManager.getConnection(SERVER + "/", USER, PASSWORD);
                 var statement = connection.createStatement()) {
                statement.execute("DROP DATABASE " + SCHEMA);
            }
        }
    }

    private void awaitDrain() {
        await().atMost(Duration.ofSeconds(15)).until(() -> {
            var meta = redis.opsForHash().multiGet(PREFIX + "meta", List.of("active", "cleaned", "first"));
            return meta.get(2) == null && Long.parseLong(meta.get(0).toString())
                    == Long.parseLong(meta.get(1).toString()) + 1;
        });
    }

    @Test
    void readsAnonymousBlogsWithoutStartingSession() {
        var anonymous = get("/user/get/login", null);
        assertThat(expect(anonymous, 200, 0).isNull()).isTrue();
        assertThat(anonymous.getHeaders().getFirst(HttpHeaders.SET_COOKIE)).isNull();

        JsonNode list = expect(get("/blog/list", null), 200, 0);
        assertThat(list.size()).isGreaterThanOrEqualTo(2);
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
    void readsAcrossBatchBoundaryInBlogOrder() {
        jdbc.batchUpdate("INSERT INTO blog(id,userId,content) VALUES (?,101,'batch')",
                IntStream.range(1000, 1513).mapToObj(id -> new Object[]{id}).toList());
        String cookie = login(101);
        long last = 9007199254740993L;
        expect(thumb("do", cookie, last), 200, 0);
        JsonNode list = expect(get("/blog/list", cookie), 200, 0);
        assertThat(list.size()).isGreaterThan(512);
        assertThat(list.get(0).path("id").asText()).isEqualTo("201");
        assertThat(list.get(0).get("hasThumb").booleanValue()).isTrue();
        assertThat(list.get(511).get("hasThumb").booleanValue()).isFalse();
        assertThat(list.get(list.size() - 1).path("id").asText()).isEqualTo(Long.toString(last));
        assertThat(list.get(list.size() - 1).get("hasThumb").booleanValue()).isTrue();
        expect(thumb("undo", cookie, last), 200, 0);
        awaitDrain();
    }

    @Test
    void rotatesSessionCookieAndPreservesExactUserIdInRedis() {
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
    void appliesOnlyValidStateTransitions() {
        jdbc.update("INSERT INTO blog(id,userId,content) VALUES (301,101,'并发测试')");
        String first = login(101);
        String second = login(102);
        for (String action : List.of("do", "undo")) {
            expect(thumb(action, null, 301), 401, 40100);
            expect(thumb(action, first, 999), 404, 40400);
            for (String invalid : List.of("{}", "null", "{", "{\"blogId\":0}", "{\"blogId\":1.2}",
                    "{\"blogId\":\"1.2\"}", "{\"blogId\":\"9223372036854775808\"}")) {
                expect(post(action, first, invalid), 400, 40000);
            }
        }
        expect(thumb("undo", first, 301), 409, 40900);
        assertThat(expect(thumb("do", first, 301), 200, 0).booleanValue()).isTrue();
        expect(thumb("do", first, 301), 409, 40900);
        assertThat(redis.opsForHash().get(PREFIX + "user:101", "301")).isEqualTo("1");
        assertThat(expect(get("/blog/get?blogId=301", first), 200, 0).path("hasThumb").asBoolean()).isTrue();
        awaitDrain();
        assertState(first, 301, true, 1);
        assertState(second, 301, false, 1);
        assertThat(likedUsers(301)).containsExactly(101L);
        assertReconciled();

        assertThat(expect(thumb("undo", first, 301), 200, 0).booleanValue()).isTrue();
        expect(thumb("undo", first, 301), 409, 40900);
        awaitDrain();
        assertState(first, 301, false, 0);
        assertThat(likedUsers(301)).isEmpty();

        long largeId = 9007199254740993L;
        expect(thumb("do", first, largeId), 200, 0);
        awaitDrain();
        assertState(first, largeId, true, 1);
        expect(post("undo", first, "{\"blogId\":" + largeId + "}"), 200, 0);
        awaitDrain();
        assertState(first, largeId, false, 0);
        assertReconciled();
    }

    @Test
    void serializesDuplicateRequestsForOneCookie() throws Exception {
        jdbc.update("INSERT INTO blog(id,userId,content) VALUES (302,101,'并发测试')");
        String cookie = login(101);
        for (int round = 0; round < 2; round++) {
            for (String action : List.of("do", "undo")) {
                var responses = parallel(32, index -> thumb(action, cookie, 302));
                assertThat(responses).filteredOn(r -> r.getStatusCode().value() == 200).hasSize(1)
                        .allSatisfy(r -> assertThat(expect(r, 200, 0).booleanValue()).isTrue());
                assertThat(responses).filteredOn(r -> r.getStatusCode().value() != 200).hasSize(31)
                        .allSatisfy(r -> expect(r, 409, 40900));
                List<Long> expected = action.equals("do") ? List.of(101L) : List.of();
                awaitDrain();
                assertThat(likedUsers(302)).containsExactlyElementsOf(expected);
                assertReconciled();
            }
        }
    }

    @Test
    void reconcilesMixedConcurrentActionsForTheSamePair() throws Exception {
        jdbc.update("INSERT INTO blog(id,userId,content) VALUES (303,101,'并发测试')");
        String cookie = login(101);
        var responses = parallel(32, index -> thumb(index % 2 == 0 ? "do" : "undo", cookie, 303));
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
        awaitDrain();
        assertThat(likedUsers(303)).containsExactlyElementsOf(expected == 1 ? List.of(101L) : List.of());
        assertReconciled();
    }

    @Test
    void preservesEveryUsersLikeOnAHotBlog() throws Exception {
        jdbc.update("INSERT INTO blog(id,userId,content) VALUES (304,101,'并发测试')");
        List<Long> users = IntStream.range(300, 332).mapToObj(i -> (long) i).toList();
        jdbc.batchUpdate("INSERT INTO user (id,username) VALUES (?,?)",
                users.stream().map(id -> new Object[]{id, "并发用户 " + id}).toList());
        List<String> cookies = users.stream().map(this::login).toList();
        assertThat(parallel(32, i -> thumb("do", cookies.get(i), 304)))
                .allSatisfy(r -> assertThat(expect(r, 200, 0).booleanValue()).isTrue());
        awaitDrain();
        assertThat(likedUsers(304)).containsExactlyElementsOf(users);
        assertReconciled();

        assertThat(parallel(16, i -> thumb("undo", cookies.get(2 * i), 304)))
                .allSatisfy(r -> assertThat(expect(r, 200, 0).booleanValue()).isTrue());
        awaitDrain();
        assertThat(likedUsers(304)).containsExactlyElementsOf(users.stream().filter(id -> id % 2 == 1).toList());
        assertReconciled();
    }

    private List<Long> likedUsers(long blogId) {
        return jdbc.queryForList("SELECT userId FROM thumb WHERE blogId=? ORDER BY userId", Long.class, blogId);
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

    @Test
    void logoutInvalidatesTheOriginalCookieAndIsRepeatable() {
        String cookie = login(101);
        var headers = new HttpHeaders();
        headers.set(HttpHeaders.COOKIE, cookie);
        for (int i = 0; i < 2; i++) {
            var response = http.exchange("/api/user/logout", HttpMethod.POST,
                    new HttpEntity<>(headers), JsonNode.class);
            assertThat(expect(response, 200, 0).booleanValue()).isTrue();
            assertThat(expect(get("/user/get/login", cookie), 200, 0).isNull()).isTrue();
        }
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
