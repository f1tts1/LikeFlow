package com.likeflow.thumb.service;

import com.likeflow.thumb.manager.cache.CacheManager;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongFunction;
import java.util.function.Supplier;

import static java.nio.charset.StandardCharsets.UTF_8;

@Slf4j
@Component
public class ThumbReadCache {
    private static final int STRIPE_COUNT = 4096;
    private static final Duration TTL = Duration.ofMinutes(5);
    private final Stripe[] stripes = new Stripe[STRIPE_COUNT];
    private final StringRedisTemplate redis;
    private final CacheManager local;
    private final String keyPrefix;

    public ThumbReadCache(StringRedisTemplate redis, CacheManager local,
                          @Value("${likeflow.thumb-cache.namespace:likeflow:s2:thumb}") String namespace) {
        this.redis = redis;
        this.local = local;
        this.keyPrefix = namespace + ":" + UUID.randomUUID() + ":";
        for (int i = 0; i < stripes.length; i++) {
            stripes[i] = new Stripe();
        }
    }

    public <T> T read(long userId, LongFunction<T> action) {
        Stripe stripe = stripe(userId);
        stripe.lock.lock();
        try {
            return action.apply(stripe.generation);
        } finally {
            stripe.lock.unlock();
        }
    }

    public <T> T write(long userId, Supplier<T> action) {
        Stripe stripe = stripe(userId);
        stripe.lock.lock();
        try {
            // A failed transaction may make values cold, but no old generation can become visible again.
            stripe.generation++;
            return action.get();
        } finally {
            stripe.lock.unlock();
        }
    }

    public Long get(long userId, long generation, long blogId) {
        Long localHit = local.get(userId, generation, blogId);
        if (localHit != null) {
            return localHit;
        }
        Long status = null;
        try {
            String encoded = redis.<String, String>opsForHash().get(keyPrefix + userId, Long.toString(blogId));
            status = decode(encoded, generation);
        } catch (DataAccessException error) {
            log.debug("Could not read cached thumb status", error);
        }
        local.recordRedis(1, status == null ? 0 : 1);
        if (status != null) {
            local.put(userId, generation, blogId, status);
        }
        return status;
    }

    public Map<Long, Long> getAll(long userId, long generation, List<Long> blogIds) {
        Map<Long, Long> hits = new HashMap<>();
        List<Long> remaining = blogIds;
        if (local.usesLocalCache()) {
            var misses = new ArrayList<Long>();
            for (Long id : blogIds) {
                Long status = local.get(userId, generation, id);
                if (status == null) {
                    misses.add(id);
                } else {
                    hits.put(id, status);
                }
            }
            remaining = misses;
        }
        if (remaining.isEmpty()) {
            return hits;
        }
        int redisHits = 0;
        try {
            List<String> fields = remaining.stream().map(String::valueOf).toList();
            List<String> encoded = redis.<String, String>opsForHash().multiGet(keyPrefix + userId, fields);
            for (int i = 0; i < remaining.size(); i++) {
                Long status = decode(encoded.get(i), generation);
                if (status != null) {
                    long id = remaining.get(i);
                    hits.put(id, status);
                    local.put(userId, generation, id, status);
                    redisHits++;
                }
            }
        } catch (DataAccessException error) {
            log.debug("Could not read cached thumb statuses", error);
        }
        local.recordRedis(remaining.size(), redisHits);
        return hits;
    }

    public void store(long userId, long generation, Map<Long, Long> statuses) {
        if (local.usesLocalCache()) {
            statuses.forEach((blogId, thumbId) -> local.put(userId, generation, blogId, thumbId));
        }
        byte[] key = (keyPrefix + userId).getBytes(UTF_8);
        Map<byte[], byte[]> fields = new HashMap<>();
        statuses.forEach((blogId, thumbId) -> fields.put(Long.toString(blogId).getBytes(UTF_8),
                (generation + ":" + thumbId).getBytes(UTF_8)));
        try {
            redis.execute((RedisCallback<Void>) connection -> {
                connection.multi();
                connection.hashCommands().hMSet(key, fields);
                connection.keyCommands().pExpire(key, TTL.toMillis());
                connection.exec();
                return null;
            });
        } catch (DataAccessException error) {
            log.debug("Could not populate thumb status cache", error);
        }
    }

    private Stripe stripe(long userId) {
        return stripes[Long.hashCode(userId) & (STRIPE_COUNT - 1)];
    }

    private static Long decode(String value, long generation) {
        String prefix = generation + ":";
        if (value == null || !value.startsWith(prefix)) {
            return null;
        }
        try {
            long thumbId = Long.parseLong(value.substring(prefix.length()));
            return thumbId >= 0 ? thumbId : null;
        } catch (NumberFormatException invalid) {
            return null;
        }
    }

    private static class Stripe {
        private final ReentrantLock lock = new ReentrantLock();
        private long generation;
    }
}
