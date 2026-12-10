package com.likeflow.thumb.service.flush;

import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.config.FlushSettings;
import com.likeflow.thumb.util.RedisKeyUtil;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

@Component
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s3", matchIfMissing = true)
@Slf4j
public class ThumbState {
    private final RedisConnectionFactory connections;
    private final FlushSettings settings;
    private final String prefix;
    private final String script;
    private final String readScript;
    private volatile boolean started;
    private volatile boolean uncertain;

    ThumbState(RedisConnectionFactory connections, FlushSettings settings) throws IOException {
        this.connections = connections;
        this.settings = settings;
        this.prefix = RedisKeyUtil.prefix(settings.epoch());
        script = loadScript("redis/thumb.lua");
        readScript = loadScript("redis/read.lua");
    }

    private static String loadScript(String name) throws IOException {
        try (var resource = new ClassPathResource(name).getInputStream()) {
            return new String(resource.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    public void requireWritable() {
        if (!started || !settings.writes() || uncertain) {
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50300, "点赞写入暂不可用");
        }
    }

    public void change(long user, long blog, boolean like) {
        requireWritable();
        Object result;
        try {
            result = redis(jedis -> {
                var changed = execute(jedis, "write", Long.toString(user), Long.toString(blog),
                        like ? "1" : "-1", Integer.toString(settings.maxAgeMillis()));
                if (changed instanceof List<?>) {
                    confirm(jedis);
                }
                return changed;
            });
        } catch (JedisException | IllegalStateException error) {
            uncertain = true;
            log.error("S3 mutation outcome unknown; write gate closed", error);
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50301, "点赞结果未知，请查询当前状态");
        }
        if (Long.valueOf(-1L).equals(result)) {
            throw new ApiException(HttpStatus.CONFLICT, 40900, like ? "已点赞" : "尚未点赞");
        }
        if (Long.valueOf(0L).equals(result)) {
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50300, "点赞刷库积压，请稍后重试");
        }
        var receipt = (List<?>) result;
        log.debug("s3 accepted seq={} time={} confirmed={} user={} blog={} like={}",
                receipt.get(0), receipt.get(1), System.currentTimeMillis(), user, blog, like);
    }

    public List<Boolean> read(long user, List<Long> blogs) {
        if (!started) {
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50300, "点赞状态恢复中");
        }
        var fields = blogs.stream().map(String::valueOf).toList();
        return redis(jedis -> {
            var response = (List<?>) jedis.eval(readScript, List.of(key("meta"), RedisKeyUtil.userKey(prefix, Long.toString(user))), fields);
            return response.stream().map(value -> {
                if (value != null && !"1".equals(value)) {
                    throw new IllegalStateException("Unexpected S3 status");
                }
                return value != null;
            }).toList();
        });
    }

    public void start() {
        started = true;
    }

    public void stopWrites() {
        uncertain = true;
    }

    public <T> T redis(Function<Jedis, T> work) {
        try (var connection = connections.getConnection()) {
            return work.apply((Jedis) connection.getNativeConnection());
        }
    }

    public Object execute(Jedis jedis, String operation, String... arguments) {
        var args = new ArrayList<>(List.of(operation, Integer.toString(settings.maxPairs()),
                Integer.toString(settings.maxSealed())));
        args.addAll(List.of(arguments));
        return jedis.eval(script, List.of(prefix), args);
    }

    public void verifyRedis(Jedis jedis) {
        var expected = Map.of("appendonly", "yes", "appendfsync", "always",
                "no-appendfsync-on-rewrite", "no", "maxmemory-policy", "noeviction");
        if (!jedis.configGet(expected.keySet().toArray(String[]::new)).equals(expected)
                || Long.parseLong(jedis.configGet("maxmemory").get("maxmemory")) <= 0
                || !jedis.info("persistence").lines().anyMatch("aof_last_write_status:ok"::equals)) {
            throw new IllegalStateException("S3 requires a healthy bounded Redis with AOF always");
        }
    }

    public void barrier(Jedis jedis) {
        jedis.set(prefix + "barrier", UUID.randomUUID().toString());
        confirm(jedis);
    }

    public void confirm(Jedis jedis) {
        if (jedis.waitAOF(1, 0, 500).getKey() != 1) {
            throw new IllegalStateException("Redis local AOF acknowledgment missing");
        }
    }

    public String key(String suffix) {
        return prefix + suffix;
    }
}
