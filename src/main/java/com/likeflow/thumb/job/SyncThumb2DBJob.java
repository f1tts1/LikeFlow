package com.likeflow.thumb.job;

import com.likeflow.thumb.config.FlushSettings;
import com.likeflow.thumb.mapper.BlogMapper;
import com.likeflow.thumb.mapper.ThumbMapper;
import com.likeflow.thumb.service.flush.ThumbState;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import redis.clients.jedis.exceptions.JedisException;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

@Slf4j
@Component
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s3", matchIfMissing = true)
class SyncThumb2DBJob {
    private final ThumbState state;
    private final FlushSettings settings;
    private final JdbcTemplate jdbc;
    private final BlogMapper blogMapper;
    private final ThumbMapper thumbMapper;
    private final TransactionTemplate transactions;
    private volatile boolean running;
    private boolean retrying;
    private boolean recovering = true;
    private long retryAt;
    private long nextReport;

    SyncThumb2DBJob(ThumbState state, FlushSettings settings, JdbcTemplate jdbc, PlatformTransactionManager manager,
                    BlogMapper blogMapper, ThumbMapper thumbMapper) {
        this.state = state;
        this.settings = settings;
        this.jdbc = jdbc;
        this.blogMapper = blogMapper;
        this.thumbMapper = thumbMapper;
        this.transactions = new TransactionTemplate(manager);
        this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    void enable() {
        running = true;
    }

    long lastCommitted() {
        return jdbc.queryForObject("SELECT COALESCE(MAX(seq), -1) FROM thumb_flush_slice WHERE epoch = ?",
                Long.class, settings.epoch());
    }

    @Scheduled(fixedDelay = 100)
    public void run() {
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

    Slice parse(String head) {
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
        Map<Long, Long> blogs = new LinkedHashMap<>();
        var inserts = new ArrayList<ThumbMapper.Pair>();
        var deletes = new ArrayList<ThumbMapper.Pair>();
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
            (change == 1 ? inserts : deletes).add(new ThumbMapper.Pair(user, blog));
            blogs.merge(blog, (long) change, Long::sum);
        }
        int added;
        try {
            added = inserts.isEmpty() ? 0 : thumbMapper.batchInsert(inserts);
        } catch (DuplicateKeyException error) {
            throw new IllegalStateException("S3 addition already exists in MySQL", error);
        }
        requireRows(inserts.size(), added);
        int removed = deletes.isEmpty() ? 0 : thumbMapper.batchDelete(deletes);
        requireRows(deletes.size(), removed);
        blogs.values().removeIf(change -> change == 0);
        int updated = blogs.isEmpty() ? 0 : blogMapper.batchUpdateThumbCount(blogs);
        requireRows(blogs.size(), updated);
        requireRows(1, jdbc.update("""
                UPDATE thumb_flush_slice SET inserted = ?, deleted = ?, blogs_updated = ?,
                committed_at = CURRENT_TIMESTAMP(6) WHERE epoch = ? AND seq = ?
                """, added, removed, updated, settings.epoch(), slice.seq()));
    }

    private static void requireRows(int expected, int rows) {
        if (rows != expected) {
            throw new IllegalStateException("S3 expected " + expected + " affected rows, got " + rows);
        }
    }

    record Slice(long seq, long first, int size, String head, Map<String, String> deltas) {}
}
