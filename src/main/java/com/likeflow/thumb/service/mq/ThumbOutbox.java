package com.likeflow.thumb.service.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.likeflow.thumb.config.ThumbConsumerConfig;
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
import redis.clients.jedis.resps.StreamEntry;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

@Component
@Slf4j
@RequiredArgsConstructor
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s4")
public class ThumbOutbox {
    private final ThumbMqState state;
    private final ThumbMqSettings settings;
    private final ThumbConsumerConfig rocket;
    private final ThumbConsumer consumer;
    private final ObjectMapper json;

    @Scheduled(fixedDelayString = "${likeflow.s4.publish-delay:100ms}")
    public void run() {
        if (!state.started()) {
            return;
        }
        try {
            consumer.requireActive(false);
            publish();
            settle();
        } catch (ThumbConsumer.InactiveEpochException error) {
            state.stopWrites();
            log.warn("Skipped S4 publishing for inactive epoch {}", settings.epoch());
        } catch (Exception error) {
            log.warn("S4 outbox will retry: {}", error.toString());
        }
    }

    private void publish() throws Exception {
        var entries = state.redis(jedis -> {
            String cursor = jedis.hget(state.key("meta"), "published");
            if (cursor == null || jedis.hexists(state.key("meta"), "inFlight")) {
                throw new IllegalStateException("S4 outbox not ready");
            }
            var next = jedis.xrange(state.key("outbox"), "(" + cursor, "+", 32);
            if (!next.isEmpty()) {
                state.barrier(jedis);
            }
            return next;
        });
        for (var entry : entries) {
            var event = event(entry, settings.epoch());
            event.validate();
            var result = rocket.producer().send(new Message(ThumbConsumerConfig.TOPIC, null,
                    event.key(), json.writeValueAsBytes(event)));
            if (result.getSendStatus() != SendStatus.SEND_OK) {
                throw new IllegalStateException("Unconfirmed S4 publish " + event.key() + " " + result.getSendStatus());
            }
            state.redis(jedis -> {
                jedis.hset(state.key("meta"), "published", entry.getID().toString());
                ThumbMqState.confirm(jedis);
                return null;
            });
            log.debug("Published S4 event key={} messageId={}", event.key(), result.getMsgId());
        }
    }

    private void settle() {
        var entries = state.redis(jedis -> {
            String cursor = jedis.hget(state.key("meta"), "published");
            return jedis.xrange(state.key("outbox"), "-", cursor, 128);
        });
        var covered = entries.stream().filter(entry -> consumer.covered(event(entry, settings.epoch())))
                .map(StreamEntry::getID).toList();
        if (!covered.isEmpty()) {
            state.redis(jedis -> jedis.xdel(state.key("outbox"),
                    covered.toArray(redis.clients.jedis.StreamEntryID[]::new)));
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
