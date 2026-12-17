package com.likeflow.thumb.job;

import com.likeflow.thumb.config.ThumbConsumerConfig;
import com.likeflow.thumb.config.ThumbMqSettings;
import com.likeflow.thumb.listener.thumb.ThumbConsumer;
import com.likeflow.thumb.service.mq.ThumbMqState;
import com.likeflow.thumb.service.mq.ThumbOutbox;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;

import java.util.List;
import java.util.Map;

@Component
@Slf4j
@RequiredArgsConstructor
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s4")
class ThumbMqStartup implements ApplicationRunner {
    private final ThumbMqState state;
    private final ThumbMqSettings settings;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final ThumbConsumerConfig rocket;
    private final ThumbConsumer consumer;
    private final ThumbOutbox outbox;
    private final ThumbReconcileJob reconcile;

    @Override
    public void run(ApplicationArguments args) throws Exception {
        if (!Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT @@GLOBAL.innodb_flush_log_at_trx_commit=1
                AND (NOT @@GLOBAL.log_bin OR @@GLOBAL.sync_binlog=1)
                """, Boolean.class))) {
            throw new IllegalStateException("S4 requires durable MySQL commits");
        }
        if (!"serve".equals(settings.action())) {
            if (!reconcile.exclusive(() -> maintenance(args))) {
                throw new IllegalStateException("Another S4 maintenance operation is active");
            }
            return;
        }
        verifyEpoch(false);
        rocket.start();
        state.start();
        log.info("S4 ready epoch={} writes={}", settings.epoch(), settings.writes());
    }

    private void verifyEpoch(boolean recover) {
        consumer.requireActive(false);
        long committed = jdbc.queryForObject("""
                SELECT COALESCE(MAX(version),0) FROM thumb_event_watermark WHERE epoch=?
                """, Long.class, settings.epoch());
        state.redis(jedis -> {
            jedisReady(jedis, committed, recover);
            return null;
        });
    }

    private void maintenance(ApplicationArguments args) throws Exception {
        if (settings.writes()) {
            throw new IllegalStateException("Close S4 writes before maintenance");
        }
        switch (settings.action()) {
            case "initialize" -> initialize();
            case "recover" -> {
                verifyEpoch(true);
                var report = reconcile.inspect();
                if (!report.unsafe().isEmpty()) {
                    throw new IllegalStateException("S4 state still requires inspection");
                }
                state.redis(jedis -> {
                    if (jedis.hexists(state.key("meta"), "closed") && !report.clean()) {
                        throw new IllegalStateException("Reconcile the closed epoch before reopening");
                    }
                    jedis.hdel(state.key("meta"), "closed");
                    state.barrier(jedis);
                    return null;
                });
            }
            case "reconcile" -> {
                if (!reconcile.inspect().clean()) {
                    throw new IllegalStateException("S4 reconciliation found differences or pending events");
                }
            }
            case "repair" -> reconcile.repair();
            case "repair-counts" -> reconcile.repairCounts();
            case "redrive" -> {
                var versions = args.getOptionValues("likeflow.s4.redrive-version");
                if (versions == null || versions.size() != 1) {
                    throw new IllegalArgumentException("Supply one --likeflow.s4.redrive-version");
                }
                outbox.redrive(Long.parseLong(versions.getFirst()));
            }
            case "retire" -> reconcile.retire();
            default -> throw new IllegalStateException("Unexpected S4 action " + settings.action());
        }
    }

    private void jedisReady(Jedis jedis, long committed, boolean recover) {
        state.verifyRedis(jedis);
        String meta = state.key("meta");
        String outbox = state.key("outbox");
        if (!"1".equals(jedis.hget(meta, "ready")) || !"stream".equals(jedis.type(outbox))) {
            throw new IllegalStateException("S4 Redis epoch not initialized");
        }
        var snapshot = jedis.hgetAll(meta);
        long sequence = Long.parseLong(snapshot.get("sequence"));
        String published = snapshot.get("published");
        if (sequence < committed || new StreamEntryID(published).getTime() > sequence) {
            throw new IllegalStateException("S4 Redis sequence disagrees with durable watermarks");
        }
        String unfinished = snapshot.get("inFlight");
        if (recover && unfinished != null) {
            var id = new StreamEntryID(unfinished);
            if (id.getTime() != sequence || id.getSequence() != 0 || committed >= sequence
                    || new StreamEntryID(published).compareTo(id) >= 0) {
                throw new IllegalStateException("Unrecognized S4 partial admission");
            }
            var partial = jedis.xrange(outbox, unfinished, unfinished, 1);
            if (!partial.isEmpty()) {
                var event = ThumbOutbox.event(partial.getFirst(), settings.epoch());
                event.validate();
                String blog = event.blogId().toString();
                var restored = jedis.eval("""
                        if redis.call('HGET', KEYS[1], 'inFlight') ~= ARGV[1] then return 0 end
                        redis.call('HSET', KEYS[2], ARGV[2], ARGV[3])
                        if ARGV[4] == '1' then redis.call('HSET', KEYS[3], ARGV[2], '1')
                        else redis.call('HDEL', KEYS[3], ARGV[2]) end
                        return 1
                        """, List.of(meta, state.targetKey(event.userId()), state.userKey(event.userId())),
                        List.of(unfinished, blog, sequence + (event.liked() ? ":1" : ":0"),
                                event.liked() ? "1" : "0"));
                if (!Long.valueOf(1).equals(restored)) {
                    throw new IllegalStateException("S4 recovery ownership changed");
                }
            }
            state.barrier(jedis);
            state.finish(jedis, unfinished);
            log.warn("Recovered incomplete S4 admission id={} journaled={}", unfinished, !partial.isEmpty());
        }
        state.barrier(jedis);
    }

    private void initialize() {
        if (settings.writes()) {
            throw new IllegalStateException("Close S4 writes before initialization");
        }
        var snapshot = new TransactionTemplate(transactions.getTransactionManager());
        snapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        snapshot.executeWithoutResult(status -> {
            if (!jdbc.queryForList("""
                    SELECT b.id FROM blog b LEFT JOIN thumb t ON t.blogId=b.id
                    GROUP BY b.id,b.thumbCount HAVING b.thumbCount<>COUNT(t.id)
                    """, Long.class).isEmpty()
                    || Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT EXISTS(SELECT 1 FROM thumb t LEFT JOIN blog b ON b.id=t.blogId
                    LEFT JOIN user u ON u.id=t.userId WHERE b.id IS NULL OR u.id IS NULL)
                    """, Boolean.class))) {
                throw new IllegalStateException("S4 migration requires a reconciled database");
            }
            state.redis(jedis -> {
                state.verifyRedis(jedis);
                String meta = state.key("meta");
                if (jedis.hsetnx(meta, "initializing", "1") != 1 || jedis.hexists(meta, "ready")) {
                    throw new IllegalStateException("S4 initialization requires a new epoch");
                }
                seed(jedis);
                String outbox = state.key("outbox");
                var sentinel = new StreamEntryID(1, 0);
                jedis.xadd(outbox, sentinel, Map.of("initializing", "1"));
                jedis.xdel(outbox, sentinel);
                jedis.hset(meta, Map.of("sequence", "1", "published", "1-0", "ready", "1"));
                state.barrier(jedis);
                return null;
            });
            jdbc.update("""
                    INSERT INTO thumb_active_epoch(id,epoch) VALUES (1,?)
                    ON DUPLICATE KEY UPDATE epoch=?
                    """, settings.epoch(), settings.epoch());
        });
        log.info("S4 initialized epoch={}", settings.epoch());
    }

    private void seed(Jedis jedis) {
        long after = 0;
        while (true) {
            var page = jdbc.query("""
                    SELECT id,userId,blogId FROM thumb WHERE id>? ORDER BY id LIMIT 512
                    """, (row, index) -> new Pair(row.getLong(1), row.getLong(2), row.getLong(3)), after);
            if (page.isEmpty()) {
                return;
            }
            try (var pipeline = jedis.pipelined()) {
                for (var pair : page) {
                    String blog = Long.toString(pair.blog());
                    pipeline.hset(state.userKey(pair.user()), blog, "1");
                    pipeline.hset(state.targetKey(pair.user()), blog, "0:1");
                }
                pipeline.syncAndReturnAll().forEach(result -> {
                    if (!(result instanceof Long)) {
                        throw new IllegalStateException("S4 Redis baseline write failed: " + result);
                    }
                });
            }
            jdbc.batchUpdate("""
                    INSERT INTO thumb_event_watermark(epoch,userId,blogId,version,target) VALUES (?,?,?,0,1)
                    """, page, 512, (statement, pair) -> {
                statement.setString(1, settings.epoch());
                statement.setLong(2, pair.user());
                statement.setLong(3, pair.blog());
            });
            after = page.getLast().id();
        }
    }

    private record Pair(long id, long user, long blog) {}
}
