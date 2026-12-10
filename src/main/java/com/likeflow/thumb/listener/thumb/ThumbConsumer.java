package com.likeflow.thumb.listener.thumb;

import com.likeflow.thumb.config.ThumbMqSettings;
import com.likeflow.thumb.listener.thumb.msg.ThumbEvent;
import com.likeflow.thumb.mapper.BlogMapper;
import com.likeflow.thumb.mapper.ThumbMapper;
import com.likeflow.thumb.mapper.ThumbMapper.Pair;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.Map;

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

    public void processBatch(List<ThumbEvent> events) {
        if (events.size() != 1) {
            throw new IllegalArgumentException("S4 single-event consumer requires one message");
        }
        ThumbEvent event = events.getFirst();
        event.validate();
        transactions.executeWithoutResult(status -> {
            requireActive(true);
            if (!settings.epoch().equals(event.epoch())) {
                log.info("Skipped inactive thumb event key={}", event.key());
                return;
            }
            apply(event);
        });
    }

    public void requireActive(boolean lock) {
        String sql = "SELECT epoch FROM thumb_active_epoch WHERE id=1";
        List<String> epochs = jdbc.queryForList(lock ? sql + " FOR SHARE" : sql, String.class);
        if (!epochs.equals(List.of(settings.epoch()))) {
            throw new InactiveEpochException();
        }
    }

    public boolean covered(ThumbEvent event) {
        return jdbc.query("""
                SELECT w.version, w.target FROM thumb_event_watermark w
                JOIN thumb_active_epoch a ON a.id=1 AND a.epoch=w.epoch
                WHERE w.epoch=? AND w.userId=? AND w.blogId=?
                """, rows -> rows.next() && (rows.getLong(1) > event.version()
                || rows.getLong(1) == event.version() && rows.getBoolean(2) == event.liked()),
                settings.epoch(), event.userId(), event.blogId());
    }

    private void apply(ThumbEvent event) {
        jdbc.update("""
                INSERT INTO thumb_event_watermark(epoch,userId,blogId,version,target)
                VALUES (?,?,?,0,0) ON DUPLICATE KEY UPDATE version=version
                """, event.epoch(), event.userId(), event.blogId());
        var watermark = jdbc.queryForObject("""
                SELECT version, target FROM thumb_event_watermark
                WHERE epoch=? AND userId=? AND blogId=? FOR UPDATE
                """, (row, index) -> new Watermark(row.getLong("version"), row.getBoolean("target")),
                event.epoch(), event.userId(), event.blogId());
        if (event.version() <= watermark.version()) {
            if (event.version() == watermark.version() && watermark.liked() != event.liked()) {
                throw new IllegalArgumentException("Conflicting thumb event " + event.key());
            }
            return;
        }
        boolean exists = Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM thumb WHERE userId=? AND blogId=?)
                """, Boolean.class, event.userId(), event.blogId()));
        if (exists != event.liked()) {
            var pairs = List.of(new Pair(event.userId(), event.blogId()));
            requireRow(event.liked() ? thumbs.batchInsert(pairs) : thumbs.batchDelete(pairs));
            requireRow(blogs.batchUpdateThumbCount(Map.of(event.blogId(), event.liked() ? 1L : -1L)));
        }
        requireRow(jdbc.update("""
                UPDATE thumb_event_watermark SET version=?, target=?
                WHERE epoch=? AND userId=? AND blogId=?
                """, event.version(), event.liked(), event.epoch(), event.userId(), event.blogId()));
    }

    private static void requireRow(int rows) {
        if (rows != 1) {
            throw new IllegalStateException("Expected one affected row, got " + rows);
        }
    }

    private record Watermark(long version, boolean liked) {}

    public static class InactiveEpochException extends IllegalStateException {
        public InactiveEpochException() {
            super("S4 configured epoch is not active in MySQL");
        }
    }
}
