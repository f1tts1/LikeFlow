package com.likeflow.thumb.job;

import com.likeflow.thumb.config.ThumbMqSettings;
import com.likeflow.thumb.listener.thumb.ThumbConsumer;
import com.likeflow.thumb.monitoring.ThumbMetrics;
import com.likeflow.thumb.mapper.ThumbMapper.Pair;
import com.likeflow.thumb.service.mq.ThumbMqState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.ScanParams;

import java.time.LocalDate;
import java.time.LocalTime;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

@Component
@Slf4j
@RequiredArgsConstructor
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s4")
class ThumbReconcileJob {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final ThumbMqState state;
    private final ThumbMqSettings settings;
    private final ThumbConsumer consumer;
    private final ThumbMetrics metrics;

    @Scheduled(fixedDelayString = "${likeflow.s4.reconcile-delay:60s}")
    public void run() {
        if (!state.started()) {
            return;
        }
        var now = LocalDate.now();
        String due = (LocalTime.now().getHour() >= 2 ? now : now.minusDays(1)).toString();
        String meta = state.key("meta");
        try {
            if (due.equals(state.redis(jedis -> jedis.hget(meta, "lastInspection")))) {
                return;
            }
            exclusive(() -> {
                if (due.equals(state.redis(jedis -> jedis.hget(meta, "lastInspection")))) {
                    return;
                }
                var result = inspect();
                metrics.reconciliation(!result.stable() ? "deferred" : result.clean() ? "clean" : "difference");
                if (result.stable()) {
                    if (!result.unsafe().isEmpty()) {
                        state.closeSharedGate();
                    }
                    state.redis(jedis -> jedis.hset(meta, "lastInspection", due));
                }
            });
        } catch (IllegalStateException | NumberFormatException | JedisDataException error) {
            metrics.reconciliation("unsafe");
            state.closeSharedGate();
            log.error("S4 reconciliation cannot establish trustworthy state; writes closed", error);
        } catch (Exception error) {
            log.warn("S4 inspection deferred", error);
        }
    }

    @FunctionalInterface
    interface Operation {
        void run() throws Exception;
    }

    boolean exclusive(Operation work) {
        return Boolean.TRUE.equals(jdbc.execute((ConnectionCallback<Boolean>) connection -> {
            try (var statement = connection.createStatement()) {
                String lock = "CONCAT('lf:',LEFT(SHA2(DATABASE(),256),60))";
                try (var result = statement.executeQuery("SELECT GET_LOCK(" + lock + ",0)")) {
                    if (!result.next() || result.getInt(1) != 1) return false;
                }
                try {
                    work.run();
                    return true;
                } catch (RuntimeException error) {
                    throw error;
                } catch (Exception error) {
                    throw new IllegalStateException("S4 maintenance failed", error);
                } finally {
                    try (var result = statement.executeQuery("SELECT RELEASE_LOCK(" + lock + ")")) {
                        if (!result.next() || result.getInt(1) != 1) {
                            throw new IllegalStateException("S4 maintenance ownership lost");
                        }
                    }
                }
            }
        }));
    }

    Report inspect() {
        return transactions.execute(status -> {
            consumer.requireActive(true);
            var before = state.redis(this::progress);
            if (before.pending() != 0 || before.inFlight()) {
                log.info("S4 reconciliation deferred pending={} inFlight={}", before.pending(), before.inFlight());
                return Report.deferred();
            }
            var intended = new HashMap<Pair, Target>();
            var personal = new HashSet<Pair>();
            state.redis(jedis -> {
                scan(jedis, "target:", (pair, value) -> intended.put(pair, Target.parse(value)));
                scan(jedis, "user:", (pair, value) -> {
                    if (!"1".equals(value)) {
                        throw new IllegalStateException("Invalid S4 personal state: " + pair);
                    }
                    personal.add(pair);
                });
                return null;
            });
            var watermark = new HashMap<Pair, Target>();
            jdbc.query("SELECT userId,blogId,version,target FROM thumb_event_watermark WHERE epoch=?",
                    (RowCallbackHandler) row -> watermark.put(new Pair(row.getLong(1), row.getLong(2)),
                            new Target(row.getLong(3), row.getBoolean(4))), settings.epoch());
            var actual = new HashSet<Pair>();
            jdbc.query("SELECT userId,blogId FROM thumb", (RowCallbackHandler) row ->
                    actual.add(new Pair(row.getLong(1), row.getLong(2))));
            var counts = countDrifts();
            if (!before.equals(state.redis(this::progress))) {
                log.info("S4 reconciliation deferred because admissions changed during the check");
                return Report.deferred();
            }
            var all = new HashSet<>(intended.keySet());
            all.addAll(watermark.keySet());
            all.addAll(personal);
            all.addAll(actual);
            var unsafe = new HashSet<Pair>();
            var repairs = new HashMap<Pair, Target>();
            for (var pair : all) {
                var target = intended.get(pair);
                var stored = watermark.get(pair);
                if (target == null || target.liked() != personal.contains(pair)
                        || target.version() > before.sequence()
                        || stored != null && (stored.version() > target.version()
                                || stored.version() == target.version() && stored.liked() != target.liked())) {
                    unsafe.add(pair);
                } else if (!target.equals(stored) || target.liked() != actual.contains(pair)) {
                    repairs.put(pair, target);
                }
            }
            log.info("S4 reconciliation unsafe={} relationRepairs={} countRepairs={}",
                    unsafe.size(), repairs.size(), counts.size());
            unsafe.stream().limit(20).forEach(pair -> log.warn("Untrusted S4 relation {}", pair));
            return new Report(true, unsafe, repairs, counts);
        });
    }

    void repair() {
        var report = inspect();
        if (!report.stable() || !report.unsafe().isEmpty()) {
            throw new IllegalStateException("S4 repair requires a settled, trustworthy baseline");
        }
        repairCounts();
        report.repairs().forEach((pair, target) ->
                state.compensate(pair.userId(), pair.blogId(), target.version(), target.liked()));
        log.info("S4 queued {} compensating events", report.repairs().size());
    }

    void repairCounts() {
        transactions.executeWithoutResult(status -> {
            consumer.requireActive(true);
            for (var entry : countDrifts().entrySet()) {
                int updated = jdbc.update("UPDATE blog SET thumbCount=? WHERE id=?", entry.getValue(), entry.getKey());
                if (updated != 1) {
                    throw new IllegalStateException("Unable to repair count for blog " + entry.getKey());
                }
            }
        });
    }

    void retire() {
        if (!inspect().clean()) {
            throw new IllegalStateException("S4 retirement requires a clean, settled reconciliation");
        }
        if (jdbc.update("DELETE FROM thumb_active_epoch WHERE id=1 AND epoch=?", settings.epoch()) != 1) {
            throw new IllegalStateException("S4 epoch could not be retired");
        }
    }

    private Map<Long, Long> countDrifts() {
        return jdbc.query("""
                SELECT b.id, COUNT(t.id) AS actual FROM blog b LEFT JOIN thumb t ON t.blogId=b.id
                GROUP BY b.id,b.thumbCount HAVING b.thumbCount<>COUNT(t.id)
                """, rows -> {
            var counts = new HashMap<Long, Long>();
            while (rows.next()) {
                counts.put(rows.getLong(1), rows.getLong(2));
            }
            return counts;
        });
    }

    private Progress progress(Jedis jedis) {
        var meta = jedis.hgetAll(state.key("meta"));
        if (!"1".equals(meta.get("ready")) || !"stream".equals(jedis.type(state.key("outbox")))) {
            throw new IllegalStateException("S4 Redis epoch is missing");
        }
        return new Progress(Long.parseLong(meta.get("sequence")), jedis.xlen(state.key("outbox")),
                meta.containsKey("inFlight"));
    }

    private void scan(Jedis jedis, String kind, BiConsumer<Pair, String> accept) {
        String prefix = state.key(kind);
        var keys = new ScanParams().match(prefix + "*").count(128);
        String cursor = "0";
        do {
            var page = jedis.scan(cursor, keys);
            for (String key : page.getResult()) {
                long user = Long.parseLong(key.substring(prefix.length()));
                String fields = "0";
                do {
                    var entries = jedis.hscan(key, fields, new ScanParams().count(128));
                    for (var entry : entries.getResult()) {
                        accept.accept(new Pair(user, Long.parseLong(entry.getKey())), entry.getValue());
                    }
                    fields = entries.getCursor();
                } while (!"0".equals(fields));
            }
            cursor = page.getCursor();
        } while (!"0".equals(cursor));
    }

    private record Progress(long sequence, long pending, boolean inFlight) {}

    private record Target(long version, boolean liked) {
        static Target parse(String value) {
            if (!value.matches("[0-9]+:[01]")) {
                throw new IllegalStateException("Invalid S4 target: " + value);
            }
            return new Target(Long.parseLong(value.substring(0, value.length() - 2)), value.endsWith(":1"));
        }
    }

    record Report(boolean stable, Set<Pair> unsafe, Map<Pair, Target> repairs, Map<Long, Long> counts) {
        static Report deferred() {
            return new Report(false, Set.of(), Map.of(), Map.of());
        }

        boolean clean() {
            return stable && unsafe.isEmpty() && repairs.isEmpty() && counts.isEmpty();
        }
    }
}
