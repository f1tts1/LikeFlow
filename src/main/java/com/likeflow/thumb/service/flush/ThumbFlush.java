package com.likeflow.thumb.service.flush;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.params.ScanParams;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

@Slf4j
@Component
@Profile("!s2-regression")
class ThumbFlush implements ApplicationRunner {
    private final ThumbState state;
    private final FlushSettings settings;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private volatile boolean running;
    private boolean retrying;
    private boolean recovering = true;
    private long retryAt;
    private long nextReport;

    ThumbFlush(ThumbState state, FlushSettings settings, JdbcTemplate jdbc, PlatformTransactionManager manager) {
        this.state = state;
        this.settings = settings;
        this.jdbc = jdbc;
        this.transactions = new TransactionTemplate(manager);
        this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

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
        running = true;
    }

    private void initialize() {
        if (settings.writes()) {
            throw new IllegalStateException("Close the write gate before initialization");
        }
        verifyMySqlDurability();
        var snapshot = new TransactionTemplate(transactions.getTransactionManager());
        snapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        snapshot.executeWithoutResult(status -> {
            if (lastCommitted() >= 0 || !jdbc.queryForList("""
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
                long imported = visitPairs(pair -> jedis.hset(state.key("user:" + pair.user()), pair.blog(), "1"));
                visitPairs(pair -> {
                    if (!"1".equals(jedis.hget(state.key("user:" + pair.user()), pair.blog()))) {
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

    private long lastCommitted() {
        return jdbc.queryForObject("SELECT COALESCE(MAX(seq), -1) FROM thumb_flush_slice WHERE epoch = ?",
                Long.class, settings.epoch());
    }

    private void validateWatermarks(Jedis jedis) {
        var meta = jedis.hgetAll(state.key("meta"));
        if (!meta.containsKey("active") || !meta.containsKey("cleaned")) {
            throw new IllegalStateException("S3 epoch is missing or unpublished");
        }
        long active = Long.parseLong(meta.get("active"));
        long cleaned = Long.parseLong(meta.get("cleaned"));
        var queue = jedis.lrange(state.key("sealed"), 0, -1);
        long committed = lastCommitted();
        if (cleaned < 0 || active - cleaned - 1 != queue.size() || committed < cleaned
                || committed > cleaned + queue.size()
                || committed > cleaned + 1) {
            throw new IllegalStateException("Redis and MySQL S3 watermarks disagree");
        }
        for (int i = 0; i < queue.size(); i++) {
            if (parse(queue.get(i)).seq() != cleaned + i + 1) {
                throw new IllegalStateException("Noncontiguous S3 sealed queue");
            }
        }
    }

    @Scheduled(fixedDelay = 100)
    void tick() {
        if (!running || System.currentTimeMillis() < retryAt) {
            return;
        }
        try {
            boolean progressed = flushOne(recovering || !settings.writes());
            if (recovering && !progressed) {
                recovering = false;
                state.start();
            }
            if (retrying) {
                retrying = false;
                log.info("S3 flush retries recovered");
            }
            reportBacklog();
        } catch (JedisException | DataAccessException error) {
            if (!retrying) {
                log.warn("S3 queue head retained for retry", error);
            }
            retrying = true;
            retryAt = System.currentTimeMillis() + 1000;
        } catch (IllegalStateException | IllegalArgumentException error) {
            state.stopWrites();
            running = false;
            log.error("S3 recovery requires inspection; write gate closed", error);
        }
    }

    private void reportBacklog() {
        long now = System.currentTimeMillis();
        if (now < nextReport) {
            return;
        }
        nextReport = now + 5000;
        state.redis(jedis -> {
            String head = jedis.lindex(state.key("sealed"), 0);
            var meta = jedis.hmget(state.key("meta"), "active", "first");
            long sealed = jedis.llen(state.key("sealed"));
            long activePairs = jedis.hlen(state.key("delta:" + meta.getFirst()));
            long first = head != null ? parse(head).first()
                    : meta.getLast() == null ? now : Long.parseLong(meta.getLast());
            long age = Math.max(now - first, 0);
            if (age >= settings.maxAgeMillis() || sealed >= settings.maxSealed()) {
                log.warn("S3 backlog at admission limit sealed={} activePairs={} oldestMs={}", sealed, activePairs, age);
            } else {
                log.debug("s3 backlog sealed={} activePairs={} oldestMs={}", sealed, activePairs, age);
            }
            return null;
        });
    }

    private boolean flushOne(boolean force) {
        Slice slice = state.redis(jedis -> {
            if (Long.valueOf(1).equals(state.execute(jedis, "seal", force ? "force" : "timed",
                    Integer.toString(settings.sliceMillis())))) {
                state.confirm(jedis);
            }
            String head = jedis.lindex(state.key("sealed"), 0);
            if (head == null) {
                return null;
            }
            state.barrier(jedis);
            Slice header = parse(head);
            if (Long.parseLong(jedis.hget(state.key("meta"), "cleaned")) + 1 != header.seq()) {
                throw new IllegalStateException("Unexpected S3 FIFO head " + header.seq());
            }
            String deltaKey = state.key("delta:" + header.seq());
            if (jedis.hlen(deltaKey) != header.size()) {
                throw new IllegalStateException("Missing or invalid sealed S3 data");
            }
            return new Slice(header.seq(), header.first(), header.size(), head, jedis.hgetAll(deltaKey));
        });
        if (slice == null) {
            return false;
        }

        transactions.executeWithoutResult(status -> apply(slice));
        log.debug("s3 committed seq={} first={} time={}", slice.seq(), slice.first(), System.currentTimeMillis());

        state.redis(jedis -> {
            if (!Long.valueOf(1).equals(state.execute(jedis, "clean", slice.head()))) {
                throw new IllegalStateException("S3 cleanup did not find expected head");
            }
            return null;
        });
        return true;
    }

    private Slice parse(String head) {
        String[] fields = head.split(":", -1);
        if (fields.length != 3) {
            throw new IllegalStateException("Invalid S3 sealed header " + head);
        }
        long seq = Long.parseLong(fields[0]);
        long first = Long.parseLong(fields[1]);
        int size = Integer.parseInt(fields[2]);
        if (seq <= 0 || first <= 0 || size < 0 || size > settings.maxPairs()) {
            throw new IllegalStateException("Invalid S3 sealed slice " + head);
        }
        return new Slice(seq, first, size, head, Map.of());
    }

    private void apply(Slice slice) {
        long committed = lastCommitted();
        if (committed == slice.seq()) {
            return;
        }
        if (committed != slice.seq() - 1) {
            throw new IllegalStateException("Unexpected S3 MySQL watermark " + committed);
        }
        jdbc.update("INSERT INTO thumb_flush_slice(epoch, seq) VALUES (?, ?)", settings.epoch(), slice.seq());
        Map<Long, Integer> blogs = new TreeMap<>();
        var inserts = new ArrayList<Long>();
        var deletes = new ArrayList<Long>();
        for (var entry : new TreeMap<>(slice.deltas()).entrySet()) {
            String[] pair = entry.getKey().split(":", -1);
            if (pair.length != 2) {
                throw new IllegalStateException("Invalid S3 relationship");
            }
            long user = Long.parseLong(pair[0]);
            long blog = Long.parseLong(pair[1]);
            int change = Integer.parseInt(entry.getValue());
            if (user <= 0 || blog <= 0 || (change != 1 && change != -1)) {
                throw new IllegalStateException("Invalid S3 relationship delta");
            }
            List<Long> parameters = change == 1 ? inserts : deletes;
            parameters.add(user);
            parameters.add(blog);
            blogs.merge(blog, change, Integer::sum);
        }
        int added;
        try {
            added = changeDetails("INSERT INTO thumb(userId, blogId) VALUES ", inserts, "");
        } catch (DuplicateKeyException error) {
            throw new IllegalStateException("S3 addition already exists in MySQL", error);
        }
        int removed = changeDetails("DELETE FROM thumb WHERE (userId, blogId) IN (", deletes, ")");
        int updated = 0;
        for (var blog : blogs.entrySet()) {
            int change = blog.getValue();
            if (change != 0) {
                requireOne(jdbc.update("""
                        UPDATE blog SET thumbCount = thumbCount + ?
                        WHERE id = ? AND thumbCount + ? BETWEEN 0 AND 2147483647
                        """, change, blog.getKey(), change));
                updated++;
            }
        }
        requireOne(jdbc.update("""
                UPDATE thumb_flush_slice SET inserted = ?, deleted = ?, blogs_updated = ?,
                committed_at = CURRENT_TIMESTAMP(6) WHERE epoch = ? AND seq = ?
                """, added, removed, updated, settings.epoch(), slice.seq()));
    }

    private int changeDetails(String prefix, List<Long> pairs, String suffix) {
        int count = pairs.size() / 2;
        if (count == 0) {
            return 0;
        }
        String tuples = String.join(",", Collections.nCopies(count, "(?, ?)"));
        int changed = jdbc.update(prefix + tuples + suffix, pairs.toArray());
        if (changed != count) {
            throw new IllegalStateException("S3 expected " + count + " changed records, got " + changed);
        }
        return changed;
    }

    private static void requireOne(int rows) {
        if (rows != 1) {
            throw new IllegalStateException("S3 flush expected one affected row, got " + rows);
        }
    }

    private record Pair(long id, String user, String blog) {}
    private record Slice(long seq, long first, int size, String head, Map<String, String> deltas) {}
}
