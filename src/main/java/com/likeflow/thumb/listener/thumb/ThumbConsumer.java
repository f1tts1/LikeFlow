package com.likeflow.thumb.listener.thumb;

import com.likeflow.thumb.config.ThumbMqSettings;
import com.likeflow.thumb.listener.thumb.msg.ThumbEvent;
import com.likeflow.thumb.mapper.BlogMapper;
import com.likeflow.thumb.monitoring.ThumbMetrics;
import com.likeflow.thumb.mapper.ThumbMapper;
import com.likeflow.thumb.mapper.ThumbMapper.Pair;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;

@Service
@Slf4j
@RequiredArgsConstructor
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s4")
public class ThumbConsumer {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final ThumbMqSettings settings;
    private final ThumbMapper thumbs;
    private final BlogMapper blogs;
    private final ThumbMetrics metrics;

    public void processBatch(List<ThumbEvent> events) {
        var grouped = new TreeMap<Pair, NavigableMap<Long, ThumbEvent>>(
                Comparator.comparingLong(Pair::userId).thenComparingLong(Pair::blogId));
        var identities = new HashMap<Long, ThumbEvent>();
        for (var event : events) {
            event.validate();
            if (!settings.epoch().equals(event.epoch())) {
                continue;
            }
            var previous = identities.putIfAbsent(event.version(), event);
            if (previous != null && (!previous.userId().equals(event.userId())
                    || !previous.blogId().equals(event.blogId()) || previous.type() != event.type())) {
                throw new IllegalArgumentException("Conflicting thumb event " + event.key());
            }
            var pair = new Pair(event.userId(), event.blogId());
            grouped.computeIfAbsent(pair, unused -> new TreeMap<>()).putIfAbsent(event.version(), event);
        }
        var result = transactions.execute(status -> {
            requireActive(true);
            for (var event : events) {
                if (!settings.epoch().equals(event.epoch())) {
                    log.info("Skipped inactive thumb event key={}", event.key());
                }
            }
            return apply(grouped);
        });
        var committedAt = Instant.now();
        int active = (int) events.stream().filter(event -> settings.epoch().equals(event.epoch())).count();
        metrics.committed(result.inserted(), result.deleted(), active - result.applied().size());
        result.applied().forEach(event -> metrics.commitAge(
                Duration.between(event.eventTime().toInstant(ZoneOffset.UTC), committedAt)));
        log.debug("S4 committed time={} pairs={} insert={} delete={} blogs={}",
                System.currentTimeMillis(), grouped.size(), result.inserted(), result.deleted(), result.blogs());
    }

    public void requireActive(boolean lock) {
        String sql = "SELECT epoch FROM thumb_active_epoch WHERE id=1";
        List<String> epochs = jdbc.queryForList(lock ? sql + " FOR SHARE" : sql, String.class);
        if (!epochs.equals(List.of(settings.epoch()))) {
            throw new InactiveEpochException();
        }
    }

    public Set<Long> covered(List<ThumbEvent> events) {
        if (events.isEmpty()) {
            return Set.of();
        }
        var pairs = events.stream().map(event -> new Pair(event.userId(), event.blogId())).distinct().toList();
        var parameters = new ArrayList<Object>();
        parameters.add(settings.epoch());
        for (var pair : pairs) {
            parameters.add(pair.userId());
            parameters.add(pair.blogId());
        }
        String tuples = String.join(", ", Collections.nCopies(pairs.size(), "(?, ?)"));
        var watermarks = jdbc.query("""
                SELECT w.userId, w.blogId, w.version, w.target FROM thumb_event_watermark w
                JOIN thumb_active_epoch a ON a.id=1 AND a.epoch=w.epoch
                WHERE w.epoch=? AND (w.userId,w.blogId) IN (
                """ + tuples + ")", rows -> {
            var stored = new HashMap<Pair, Watermark>();
            while (rows.next()) {
                stored.put(new Pair(rows.getLong(1), rows.getLong(2)),
                        new Watermark(rows.getLong(3), rows.getBoolean(4)));
            }
            return stored;
        }, parameters.toArray());
        var covered = new HashSet<Long>();
        for (var event : events) {
            var watermark = watermarks.get(new Pair(event.userId(), event.blogId()));
            if (watermark != null && (watermark.version() > event.version()
                    || watermark.version() == event.version() && watermark.liked() == event.liked())) {
                covered.add(event.version());
            }
        }
        return covered;
    }

    private BatchResult apply(Map<Pair, NavigableMap<Long, ThumbEvent>> grouped) {
        var applied = new ArrayList<ThumbEvent>();
        var insert = new ArrayList<Pair>();
        var delete = new ArrayList<Pair>();
        var delta = new TreeMap<Long, Long>();
        for (var entry : grouped.entrySet()) {
            var pair = entry.getKey();
            var versions = entry.getValue();
            var watermark = lockWatermark(pair);
            var same = versions.get(watermark.version());
            if (same != null && same.liked() != watermark.liked()) {
                throw new IllegalArgumentException("Conflicting thumb event " + same.key());
            }
            var latest = versions.lastEntry().getValue();
            if (latest.version() <= watermark.version()) {
                continue;
            }
            applied.add(latest);
            boolean exists = !jdbc.queryForList("""
                    SELECT id FROM thumb WHERE userId=? AND blogId=? FOR UPDATE
                    """, Long.class, pair.userId(), pair.blogId()).isEmpty();
            if (exists != latest.liked()) {
                (latest.liked() ? insert : delete).add(pair);
                delta.merge(pair.blogId(), latest.liked() ? 1L : -1L, Long::sum);
            }
            requireRows(1, jdbc.update("""
                    UPDATE thumb_event_watermark SET version=?, target=?
                    WHERE epoch=? AND userId=? AND blogId=?
                    """, latest.version(), latest.liked(), latest.epoch(), pair.userId(), pair.blogId()));
        }
        batchDeleteThumbs(delete);
        batchInsertThumbs(insert);
        delta.values().removeIf(value -> value == 0);
        batchUpdateBlogs(new LinkedHashMap<>(delta));
        return new BatchResult(insert.size(), delete.size(), delta.size(), applied);
    }

    private Watermark lockWatermark(Pair pair) {
        jdbc.update("""
                INSERT INTO thumb_event_watermark(epoch,userId,blogId,version,target)
                VALUES (?,?,?,0,0) ON DUPLICATE KEY UPDATE version=version
                """, settings.epoch(), pair.userId(), pair.blogId());
        return jdbc.queryForObject("""
                SELECT version, target FROM thumb_event_watermark
                WHERE epoch=? AND userId=? AND blogId=? FOR UPDATE
                """, (row, index) -> new Watermark(row.getLong("version"), row.getBoolean("target")),
                settings.epoch(), pair.userId(), pair.blogId());
    }

    private void batchInsertThumbs(List<Pair> pairs) {
        if (!pairs.isEmpty()) {
            requireRows(pairs.size(), thumbs.batchInsert(pairs));
        }
    }

    private void batchDeleteThumbs(List<Pair> pairs) {
        if (!pairs.isEmpty()) {
            requireRows(pairs.size(), thumbs.batchDelete(pairs));
        }
    }

    private void batchUpdateBlogs(Map<Long, Long> delta) {
        if (!delta.isEmpty()) {
            requireRows(delta.size(), blogs.batchUpdateThumbCount(delta));
        }
    }

    private static void requireRows(int expected, int rows) {
        if (rows != expected) {
            throw new IllegalStateException("Expected " + expected + " affected rows, got " + rows);
        }
    }

    private record BatchResult(int inserted, int deleted, int blogs, List<ThumbEvent> applied) {}

    private record Watermark(long version, boolean liked) {}

    public static class InactiveEpochException extends IllegalStateException {
        public InactiveEpochException() {
            super("S4 configured epoch is not active in MySQL");
        }
    }
}
