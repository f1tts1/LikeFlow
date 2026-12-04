package com.likeflow.thumb;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.io.FileSystemResource;
import org.springframework.http.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import javax.sql.DataSource;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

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
