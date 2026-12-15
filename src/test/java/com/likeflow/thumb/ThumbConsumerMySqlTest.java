package com.likeflow.thumb;

import com.likeflow.thumb.listener.thumb.ThumbConsumer;
import com.likeflow.thumb.listener.thumb.msg.ThumbEvent;
import com.likeflow.thumb.service.mq.ThumbMqState;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import redis.clients.jedis.params.ScanParams;

import java.sql.DriverManager;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ThumbConsumerMySqlTest {
    @Test
    void concurrentFirstWatermarkAndConflictingReplayUseRealMysqlTransactions() throws Exception {
        String server = System.getenv().getOrDefault("LIKEFLOW_TEST_SERVER", "jdbc:mysql://127.0.0.1:33316");
        String user = System.getenv().getOrDefault("LIKEFLOW_TEST_USER", "root");
        String password = System.getenv().getOrDefault("LIKEFLOW_TEST_PASSWORD", "");
        String epoch = UUID.randomUUID().toString();
        String schema = "likeflow_consumer_" + epoch.replace("-", "");
        try (var admin = DriverManager.getConnection(server + "/", user, password);
             var statement = admin.createStatement()) {
            statement.execute("CREATE DATABASE " + schema);
            try {
                try (var database = DriverManager.getConnection(server + "/" + schema, user, password)) {
                    for (String script : List.of("create_table.sql", "upgrade_s4.sql", "seed.sql")) {
                        ScriptUtils.executeSqlScript(database, new FileSystemResource("sql/" + script));
                    }
                }
                try (var app = new SpringApplicationBuilder(LikeFlowApplication.class).run(
                        "--spring.main.web-application-type=none", "--likeflow.thumb-mode=s4",
                        "--likeflow.s4.action=initialize", "--likeflow.s4.epoch=" + epoch,
                        "--spring.datasource.url=" + server + "/" + schema,
                        "--spring.datasource.username=" + user, "--spring.datasource.password=" + password)) {
                    try {
                        verify(app.getBean(ThumbConsumer.class), app.getBean(JdbcTemplate.class), epoch);
                    } finally {
                        var state = app.getBean(ThumbMqState.class);
                        state.redis(jedis -> {
                            String cursor = "0";
                            do {
                                var page = jedis.scan(cursor, new ScanParams().match(state.key("*")));
                                for (String key : page.getResult()) {
                                    jedis.unlink(key);
                                }
                                cursor = page.getCursor();
                            } while (!"0".equals(cursor));
                            return null;
                        });
                    }
                }
            } finally {
                statement.execute("DROP DATABASE " + schema);
            }
        }
    }

    private static void verify(ThumbConsumer consumer, JdbcTemplate jdbc, String epoch) throws Exception {
        var time = LocalDateTime.of(2026, 12, 15, 0, 0);
        var like = new ThumbEvent(101L, 201L, ThumbEvent.EventType.INCR, time, 1, epoch, 1);
        var conflict = new ThumbEvent(101L, 201L, ThumbEvent.EventType.DECR, time, 1, epoch, 1);
        var undo = new ThumbEvent(101L, 201L, ThumbEvent.EventType.DECR, time, 1, epoch, 2);
        var start = new CyclicBarrier(2);
        try (var workers = Executors.newFixedThreadPool(2)) {
            var first = workers.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                consumer.processBatch(List.of(like));
                return true;
            });
            var second = workers.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                consumer.processBatch(List.of(like));
                return true;
            });
            assertThat(first.get(10, TimeUnit.SECONDS)).isTrue();
            assertThat(second.get(10, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM thumb", Long.class)).isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT thumbCount FROM blog WHERE id=201", Integer.class)).isEqualTo(1);
        assertThatThrownBy(() -> consumer.processBatch(List.of(undo, conflict)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(like.key());
        assertThat(jdbc.queryForObject("SELECT version FROM thumb_event_watermark", Long.class)).isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM thumb", Long.class)).isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT thumbCount FROM blog WHERE id=201", Integer.class)).isEqualTo(1);
        consumer.processBatch(List.of(undo, like));
        assertThat(jdbc.queryForObject("SELECT version FROM thumb_event_watermark", Long.class)).isEqualTo(2L);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM thumb", Long.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT thumbCount FROM blog WHERE id=201", Integer.class)).isZero();
    }
}
