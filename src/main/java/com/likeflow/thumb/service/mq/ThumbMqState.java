package com.likeflow.thumb.service.mq;

import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.config.ThumbMqSettings;
import com.likeflow.thumb.util.RedisKeyUtil;
import com.likeflow.thumb.monitoring.ThumbMetrics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;

@Component
@Slf4j
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s4")
public class ThumbMqState {
    private final RedisConnectionFactory connections;
    private final ThumbMqSettings settings;
    private final ThumbMetrics metrics;
    private final String prefix;
    private final String admit;
    private final String read;
    private volatile boolean started;
    private volatile boolean uncertain;

    ThumbMqState(RedisConnectionFactory connections, ThumbMqSettings settings, ThumbMetrics metrics) throws IOException {
        this.connections = connections;
        this.settings = settings;
        this.metrics = metrics;
        prefix = "likeflow:s4:" + settings.epoch() + ":";
        admit = script("admit-mq.lua");
        read = script("read-mq.lua");
    }

    private static String script(String name) throws IOException {
        try (var stream = new ClassPathResource("redis/" + name).getInputStream()) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    public void requireWritable() {
        if (!started || !settings.writes() || uncertain) {
            metrics.admissionRejected("local_gate");
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50300, "点赞写入暂不可用");
        }
    }

    public void change(long user, long blog, boolean like) {
        requireWritable();
        Long result;
        try {
            result = admit(user, blog, like, null);
        } catch (JedisException | IllegalStateException error) {
            uncertain = true;
            metrics.admissionRejected("unknown");
            log.error("S4 mutation outcome unknown; write gate closed", error);
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50301, "点赞结果未知，请查询当前状态");
        }
        if (result == -1) {
            throw new ApiException(HttpStatus.CONFLICT, 40900, like ? "已点赞" : "尚未点赞");
        }
        if (result != 1) {
            String reason = switch (result.intValue()) {
                case -2 -> "in_flight";
                case -3 -> "capacity";
                case -4 -> "age";
                default -> "shared_gate";
            };
            metrics.admissionRejected(reason);
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50300, "点赞积压或恢复中");
        }
    }

    public void compensate(long user, long blog, long version, boolean like) {
        String expected = version + (like ? ":1" : ":0");
        if (settings.writes() || admit(user, blog, like, expected) != 1) {
            throw new IllegalStateException("Cannot compensate relation " + user + ":" + blog);
        }
    }

    private static final String FINISH = """
            if redis.call('HGET', KEYS[1], 'inFlight') ~= ARGV[1] then return 0 end
            return redis.call('HDEL', KEYS[1], 'inFlight')
            """;

    public void finish(Jedis jedis, String id) {
        if ((Long) jedis.eval(FINISH, List.of(key("meta")), List.of(id)) < 1) {
            throw new IllegalStateException("S4 admission ownership changed");
        }
    }

    private long admit(long user, long blog, boolean like, String expected) {
        var arguments = new ArrayList<>(List.of(Long.toString(blog), Long.toString(user), like ? "1" : "0",
                Integer.toString(settings.maxPending()), Long.toString(settings.maxAgeMillis())));
        if (expected != null) {
            arguments.add(expected);
        }
        var keys = List.of(key("meta"), key("outbox"), targetKey(user), userKey(user));
        long deadline = System.nanoTime() + Duration.ofMillis(100).toNanos();
        do {
            long status = redis(jedis -> {
                Object result = jedis.eval(admit, keys, arguments);
                if (result instanceof Long rejection) {
                    return rejection;
                }
                confirm(jedis);
                finish(jedis, (String) result);
                return 1L;
            });
            if (status != -2) {
                return status;
            }
        } while (waitForAdmission(deadline));
        return -2;
    }

    public List<Boolean> read(long user, List<Long> blogs) {
        if (!started) {
            throw unavailable();
        }
        var keys = List.of(key("meta"), userKey(user));
        var ids = blogs.stream().map(String::valueOf).toList();
        long deadline = System.nanoTime() + Duration.ofMillis(25).toNanos();
        do {
            Object response = redis(jedis -> jedis.eval(read, keys, ids));
            if (response instanceof List<?> statuses) {
                return statuses.stream().map(value -> {
                    if (value != null && !"1".equals(value)) {
                        throw new IllegalStateException("Unexpected S4 status");
                    }
                    return value != null;
                }).toList();
            }
            if (response == null) {
                break;
            }
        } while (waitForAdmission(deadline));
        throw unavailable();
    }

    private static boolean waitForAdmission(long deadline) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
            return false;
        }
        LockSupport.parkNanos(Math.min(remaining, 1_000_000L));
        return !Thread.currentThread().isInterrupted();
    }

    private static ApiException unavailable() {
        return new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50300, "点赞状态恢复中");
    }

    public void start() {
        started = true;
    }

    public boolean started() {
        return started;
    }

    public void stopWrites() {
        uncertain = true;
    }

    public void closeSharedGate() {
        stopWrites();
        redis(jedis -> {
            jedis.hset(key("meta"), "closed", "1");
            confirm(jedis);
            return null;
        });
    }

    public <T> T redis(Function<Jedis, T> work) {
        try (var connection = connections.getConnection()) {
            return work.apply((Jedis) connection.getNativeConnection());
        }
    }

    public void verifyRedis(Jedis jedis) {
        var expected = Map.of("appendonly", "yes", "appendfsync", "always",
                "no-appendfsync-on-rewrite", "no", "maxmemory-policy", "noeviction");
        if (!jedis.configGet(expected.keySet().toArray(String[]::new)).equals(expected)
                || Long.parseLong(jedis.configGet("maxmemory").get("maxmemory")) <= 0
                || !jedis.info("persistence").lines().anyMatch("aof_last_write_status:ok"::equals)) {
            throw new IllegalStateException("S4 requires a healthy bounded Redis with AOF always");
        }
    }

    public void barrier(Jedis jedis) {
        jedis.set(key("barrier"), UUID.randomUUID().toString());
        confirm(jedis);
    }

    public static void confirm(Jedis jedis) {
        if (jedis.waitAOF(1, 0, 500).getKey() != 1) {
            throw new IllegalStateException("Redis local AOF acknowledgment missing");
        }
    }

    public String userKey(long user) {
        return RedisKeyUtil.userKey(prefix, Long.toString(user));
    }

    public String targetKey(long user) {
        return key("target:" + user);
    }

    public String key(String suffix) {
        return prefix + suffix;
    }
}
