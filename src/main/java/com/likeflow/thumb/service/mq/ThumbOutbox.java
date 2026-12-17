package com.likeflow.thumb.service.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.likeflow.thumb.config.ThumbConsumerConfig;
import com.likeflow.thumb.config.ThumbCircuits;
import com.likeflow.thumb.monitoring.ThumbMetrics;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import com.likeflow.thumb.config.ThumbMqSettings;
import com.likeflow.thumb.listener.thumb.ThumbConsumer;
import com.likeflow.thumb.listener.thumb.msg.ThumbEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.resps.StreamEntry;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

@Component
@Slf4j
@RequiredArgsConstructor
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s4")
public class ThumbOutbox {
    private static final int PUBLISH_BATCH_SIZE = 128;

    private final ThumbMqState state;
    private final ThumbMqSettings settings;
    private final ThumbConsumerConfig rocket;
    private final ThumbConsumer consumer;
    private final ObjectMapper json;
    private final ThumbCircuits circuits;
    private final ThumbMetrics metrics;

    @Scheduled(fixedDelayString = "${likeflow.s4.publish-delay:100ms}")
    public void run() {
        if (!state.started()) {
            return;
        }
        try {
            consumer.requireActive(false);
            settle();
            publish();
        } catch (CallNotPermittedException skipped) {
            // The retained page is eligible for the next probe.
        } catch (ThumbConsumer.InactiveEpochException error) {
            state.stopWrites();
            log.warn("Skipped S4 publishing for inactive epoch {}", settings.epoch());
        } catch (Exception error) {
            log.warn("S4 outbox will retry: {}", error.toString());
        }
    }

    private void publish() throws Exception {
        if (circuits.broker().getState() == CircuitBreaker.State.OPEN) {
            metrics.publish("circuit_open", 0);
            return;
        }
        var page = state.redis(jedis -> {
            String meta = state.key("meta");
            String cursor = jedis.hget(meta, "published");
            if (cursor == null) {
                throw new IllegalStateException("S4 outbox not initialized");
            }
            // EXEC samples eligibility and the page without interleaving an admission.
            try (var tx = jedis.multi()) {
                var current = tx.hget(meta, "published");
                var unfinished = tx.hexists(meta, "inFlight");
                var next = tx.xrange(state.key("outbox"), "(" + cursor, "+", PUBLISH_BATCH_SIZE);
                tx.exec();
                if (unfinished.get() || !cursor.equals(current.get()) || next.get().isEmpty()) {
                    return new Page(cursor, List.of());
                }
                state.barrier(jedis);
                return new Page(cursor, next.get());
            }
        });
        var entries = page.entries();
        if (entries.isEmpty()) {
            return;
        }
        var messages = new ArrayList<Message>(entries.size());
        for (var entry : entries) {
            messages.add(message(event(entry, settings.epoch())));
        }
        String messageIds;
        try {
            messageIds = circuits.broker().executeCallable(() -> send(messages));
            metrics.publish("confirmed", messages.size());
        } catch (CallNotPermittedException error) {
            metrics.publish("circuit_open", 0);
            throw error;
        } catch (Exception error) {
            metrics.publish("failed", messages.size());
            throw error;
        }
        String last = entries.getLast().getID().toString();
        state.redis(jedis -> {
            var advanced = jedis.eval("""
                    if redis.call('HGET', KEYS[1], 'published') ~= ARGV[1] then return 0 end
                    redis.call('HSET', KEYS[1], 'published', ARGV[2])
                    return 1
                    """, List.of(state.key("meta")), List.of(page.cursor(), last));
            if (Long.valueOf(1).equals(advanced)) {
                ThumbMqState.confirm(jedis);
                metrics.publish("advanced", entries.size());
            } else {
                metrics.publish("duplicate_page", entries.size());
            }
            return null;
        });
        log.debug("Published S4 events through={} count={} messageIds={}", last, entries.size(), messageIds);
    }

    private record Page(String cursor, List<StreamEntry> entries) {}

    public void redrive(long version) throws Exception {
        if (version < 1 || settings.writes()) {
            throw new IllegalArgumentException("Redrive requires a positive version and writes disabled");
        }
        consumer.requireActive(false);
        var entry = state.redis(jedis -> {
            var id = new StreamEntryID(version, 0);
            var meta = jedis.hgetAll(state.key("meta"));
            if (!"1".equals(meta.get("ready")) || meta.containsKey("inFlight")
                    || id.compareTo(new StreamEntryID(meta.get("published"))) > 0) {
                throw new IllegalArgumentException("Redrive requires a published event in the active outbox");
            }
            var entries = jedis.xrange(state.key("outbox"), id, id);
            if (entries.isEmpty()) {
                throw new IllegalArgumentException("No retained outbox event at version " + version);
            }
            state.barrier(jedis);
            return entries.getFirst();
        });
        var event = event(entry, settings.epoch());
        event.validate();
        rocket.startProducer();
        log.info("Redrove S4 event key={} group={} messageId={}", event.key(), ThumbConsumerConfig.GROUP, send(List.of(message(event))));
    }

    private Message message(ThumbEvent event) throws Exception {
        event.validate();
        return new Message(ThumbConsumerConfig.TOPIC, null, event.key(), json.writeValueAsBytes(event));
    }

    private String send(List<Message> messages) throws Exception {
        var result = messages.size() == 1
                ? rocket.producer().send(messages.getFirst(), 1500) : rocket.producer().send(messages, 1500);
        if (result.getSendStatus() != SendStatus.SEND_OK) {
            throw new IllegalStateException("Unconfirmed S4 publish from " + messages.getFirst().getKeys()
                    + " size=" + messages.size() + " " + result.getSendStatus());
        }
        return result.getMsgId();
    }

    private void settle() {
        var entries = state.redis(jedis -> {
            String cursor = jedis.hget(state.key("meta"), "published");
            return jedis.xrange(state.key("outbox"), "-", cursor, 128);
        });
        var events = entries.stream().map(entry -> event(entry, settings.epoch())).toList();
        var versions = consumer.covered(events);
        var covered = entries.stream().map(StreamEntry::getID)
                .filter(id -> versions.contains(id.getTime())).toList();
        if (!covered.isEmpty()) {
            state.redis(jedis -> jedis.xdel(state.key("outbox"),
                    covered.toArray(StreamEntryID[]::new)));
        }
    }

    public static ThumbEvent event(StreamEntry entry, String epoch) {
        var fields = entry.getFields();
        String liked = fields.get("like");
        if (!"0".equals(liked) && !"1".equals(liked)) {
            throw new IllegalStateException("Invalid S4 outbox target");
        }
        var type = "1".equals(liked) ? ThumbEvent.EventType.INCR : ThumbEvent.EventType.DECR;
        var time = LocalDateTime.ofInstant(Instant.ofEpochMilli(Long.parseLong(fields.get("time"))), ZoneOffset.UTC);
        return new ThumbEvent(Long.valueOf(fields.get("user")), Long.valueOf(fields.get("blog")),
                type, time, 1, epoch, entry.getID().getTime());
    }
}
