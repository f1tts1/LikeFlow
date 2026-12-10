package com.likeflow.thumb.job;

import com.likeflow.thumb.config.FlushSettings;
import com.likeflow.thumb.service.flush.ThumbState;
import com.likeflow.thumb.util.RedisKeyUtil;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.ScanParams;

import java.util.Map;

@Slf4j
@Component
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s3", matchIfMissing = true)
@RequiredArgsConstructor
class ThumbFlushStartup implements ApplicationRunner {
    private final ThumbState state;
    private final FlushSettings settings;
    private final JdbcTemplate jdbc;
    private final PlatformTransactionManager manager;
    private final SyncThumb2DBJob job;

    @Override
    public void run(ApplicationArguments args) {
        if ("initialize".equals(settings.action())) {
            initialize();
            return;
        }
        verifyMySqlDurability();
        state.redis(jedis -> {
            state.verifyRedis(jedis);
            validateWatermarks(jedis);
            state.barrier(jedis);
            return null;
        });
        job.enable();
    }

    private void initialize() {
        if (settings.writes()) {
            throw new IllegalStateException("Close the write gate before initialization");
        }
        verifyMySqlDurability();
        var snapshot = new TransactionTemplate(manager);
        snapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        snapshot.executeWithoutResult(status -> {
            if (job.lastCommitted() >= 0 || !jdbc.queryForList("""
                    SELECT b.id FROM blog b LEFT JOIN thumb t ON b.id=t.blogId
                    GROUP BY b.id, b.thumbCount
                    HAVING b.thumbCount != COUNT(t.id) OR b.thumbCount < 0
                    LIMIT 1
                    """).isEmpty() || !jdbc.queryForList("""
                    SELECT t.id FROM thumb t LEFT JOIN blog b ON b.id=t.blogId
                    LEFT JOIN user u ON u.id=t.userId WHERE b.id IS NULL OR u.id IS NULL LIMIT 1
                    """).isEmpty()) {
                throw new IllegalStateException("Use a new S3 epoch and reconcile the source database");
            }
            state.redis(jedis -> {
                state.verifyRedis(jedis);
                if (scan(jedis, state.key("*"), key -> 1) != 0) {
                    throw new IllegalStateException("S3 namespace already contains data");
                }
                String prefix = RedisKeyUtil.prefix(settings.epoch());
                long imported = visitPairs(pair -> jedis.hset(RedisKeyUtil.userKey(prefix, pair.user()), pair.blog(), "1"));
                visitPairs(pair -> {
                    if (!"1".equals(jedis.hget(RedisKeyUtil.userKey(prefix, pair.user()), pair.blog()))) {
                        throw new IllegalStateException("S3 snapshot contains a missing relationship");
                    }
                });
                long actual = scan(jedis, state.key("user:*"), jedis::hlen);
                if (actual != imported) {
                    throw new IllegalStateException("S3 snapshot relationship counts differ");
                }
                state.barrier(jedis);
                log.info("Verified S3 import epoch={} relationships={}", settings.epoch(), imported);
                return null;
            });
            jdbc.update("INSERT INTO thumb_flush_slice(epoch, seq) VALUES (?, 0)", settings.epoch());
        });
        state.redis(jedis -> {
            jedis.hset(state.key("meta"), Map.of("active", "1", "cleaned", "0"));
            state.confirm(jedis);
            return null;
        });
    }

    private static long scan(Jedis jedis, String pattern, java.util.function.ToLongFunction<String> count) {
        String cursor = "0";
        long total = 0;
        var seen = new java.util.HashSet<String>();
        do {
            var page = jedis.scan(cursor, new ScanParams().match(pattern).count(512));
            for (String key : page.getResult()) {
                if (seen.add(key)) {
                    total += count.applyAsLong(key);
                }
            }
            cursor = page.getCursor();
        } while (!cursor.equals("0"));
        return total;
    }

    private long visitPairs(java.util.function.Consumer<Pair> visit) {
        long after = 0;
        long total = 0;
        while (true) {
            var page = jdbc.query("SELECT id, userId, blogId FROM thumb WHERE id > ? ORDER BY id LIMIT 512",
                    (rs, row) -> new Pair(rs.getLong(1), rs.getString(2), rs.getString(3)), after);
            if (page.isEmpty()) {
                return total;
            }
            page.forEach(visit);
            total += page.size();
            after = page.getLast().id();
        }
    }

    private void verifyMySqlDurability() {
        int flush = jdbc.queryForObject("SELECT @@GLOBAL.innodb_flush_log_at_trx_commit", Integer.class);
        boolean unsafeBinlog = jdbc.queryForObject("SELECT @@GLOBAL.log_bin AND @@GLOBAL.sync_binlog <> 1",
                Boolean.class);
        if (flush != 1 || unsafeBinlog) {
            throw new IllegalStateException("S3 requires durable MySQL commits");
        }
    }

    private void validateWatermarks(Jedis jedis) {
        var meta = jedis.hgetAll(state.key("meta"));
        if (!meta.containsKey("active") || !meta.containsKey("cleaned")) {
            throw new IllegalStateException("S3 epoch is missing or unpublished");
        }
        long active = Long.parseLong(meta.get("active"));
        long cleaned = Long.parseLong(meta.get("cleaned"));
        var queue = jedis.lrange(state.key("sealed"), 0, -1);
        long committed = job.lastCommitted();
        if (cleaned < 0 || active - cleaned - 1 != queue.size() || committed < cleaned
                || committed > cleaned + queue.size()
                || committed > cleaned + 1) {
            throw new IllegalStateException("Redis and MySQL S3 watermarks disagree");
        }
        for (int i = 0; i < queue.size(); i++) {
            if (job.parse(queue.get(i)).seq() != cleaned + i + 1) {
                throw new IllegalStateException("Noncontiguous S3 sealed queue");
            }
        }
    }

    private record Pair(long id, String user, String blog) {}
}
