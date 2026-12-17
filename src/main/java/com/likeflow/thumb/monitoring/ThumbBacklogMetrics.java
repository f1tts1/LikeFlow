package com.likeflow.thumb.monitoring;

import com.likeflow.thumb.config.ThumbConsumerConfig;
import com.likeflow.thumb.config.ThumbMqSettings;
import com.likeflow.thumb.service.mq.ThumbMqState;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import javax.management.ObjectName;
import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.function.ToDoubleFunction;

@Slf4j
@Configuration(proxyBeanMethods = false)
@ConditionalOnExpression("${likeflow.monitoring.enabled:false} && '${likeflow.thumb-mode:s4}' == 's4'")
class ThumbBacklogMetrics {
    private static final String SNAPSHOT = """
            if redis.call('HGET', KEYS[1], 'ready') ~= '1' or redis.call('TYPE', KEYS[2]).ok ~= 'stream' then
                return nil
            end
            local cursor = redis.call('HGET', KEYS[1], 'published')
            local now = redis.call('TIME')
            local ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
            local oldest = redis.call('XRANGE', KEYS[2], '-', '+', 'COUNT', 1)[1]
            local unpublished = redis.call('XRANGE', KEYS[2], '(' .. cursor, '+', 'COUNT', 1)[1]
            local published = redis.call('XRANGE', KEYS[2], '-', cursor, 'COUNT', 1)[1]
            return {redis.call('XLEN', KEYS[2]), oldest and ms - tonumber(oldest[2][2]) or 0,
                    unpublished and ms - tonumber(unpublished[2][2]) or 0,
                    published and ms - tonumber(published[2][2]) or 0,
                    redis.call('HEXISTS', KEYS[1], 'inFlight'), redis.call('HEXISTS', KEYS[1], 'closed')}
            """;

    private final ThumbMqState state;
    private final ThumbMqSettings settings;
    private DefaultMQAdminExt admin;
    private volatile RedisSample redis;
    private volatile BrokerSample broker;
    private volatile long redisSuccess;
    private volatile long brokerSuccess;
    private volatile PoolSample pool;

    ThumbBacklogMetrics(ThumbMqState state, ThumbMqSettings settings, MeterRegistry registry) {
        this.state = state;
        this.settings = settings;
        gauge(registry, "likeflow.thumb.outbox.pending", self -> self.redis(RedisSample::pending));
        gauge(registry, "likeflow.thumb.outbox.oldest.seconds", self -> self.redis(RedisSample::oldest));
        gauge(registry, "likeflow.thumb.outbox.unpublished.oldest.seconds", self -> self.redis(RedisSample::unpublished));
        gauge(registry, "likeflow.thumb.outbox.published.unsettled.oldest.seconds", self -> self.redis(RedisSample::published));
        gauge(registry, "likeflow.thumb.admission.in.flight", self -> self.redis(RedisSample::inFlight));
        gauge(registry, "likeflow.thumb.admission.closed", self -> self.redis(RedisSample::closed));
        gauge(registry, "likeflow.thumb.outbox.capacity", self -> self.settings.maxPending());
        gauge(registry, "likeflow.thumb.outbox.max.age.seconds", self -> self.settings.maxAgeMillis() / 1000.0);
        gauge(registry, "likeflow.thumb.broker.pending", self -> self.broker(BrokerSample::pending));
        gauge(registry, "likeflow.thumb.broker.dlq.retained", self -> self.broker(BrokerSample::dlq));
        Gauge.builder("likeflow.thumb.monitor.sample.timestamp.seconds", this, self -> self.redisSuccess / 1000.0)
                .tag("source", "redis").register(registry);
        Gauge.builder("likeflow.thumb.monitor.sample.timestamp.seconds", this, self -> self.brokerSuccess / 1000.0)
                .tag("source", "broker").register(registry);
        gauge(registry, "likeflow.thumb.redis.pool.active", self -> self.pool(PoolSample::active));
        gauge(registry, "likeflow.thumb.redis.pool.waiting", self -> self.pool(PoolSample::waiting));
    }

    private void gauge(MeterRegistry registry, String name, ToDoubleFunction<ThumbBacklogMetrics> value) {
        Gauge.builder(name, this, value).register(registry);
    }

    private double redis(ToDoubleFunction<RedisSample> value) {
        RedisSample sample = redis;
        return sample == null || stale(redisSuccess, 15_000) ? Double.NaN : value.applyAsDouble(sample);
    }

    private double broker(ToDoubleFunction<BrokerSample> value) {
        BrokerSample sample = broker;
        return sample == null || stale(brokerSuccess, 30_000) ? Double.NaN : value.applyAsDouble(sample);
    }

    private double pool(ToDoubleFunction<PoolSample> value) {
        PoolSample sample = pool;
        return sample == null ? Double.NaN : value.applyAsDouble(sample);
    }

    private static boolean stale(long timestamp, long allowedMillis) {
        return System.currentTimeMillis() - timestamp > allowedMillis;
    }

    @Bean
    ThreadPoolTaskScheduler s6MetricsScheduler() {
        var scheduler = new ThreadPoolTaskScheduler();
        scheduler.setThreadNamePrefix("thumb-metrics-");
        return scheduler;
    }

    @Scheduled(fixedDelay = 5000, scheduler = "s6MetricsScheduler")
    void sampleRedis() {
        if (!state.started()) return;
        try {
            var values = state.redis(jedis -> (List<?>) jedis.eval(SNAPSHOT,
                    List.of(state.key("meta"), state.key("outbox")), List.of()));
            if (values == null) throw new IllegalStateException("Redis epoch not ready");
            redis = new RedisSample((long) values.get(0), Math.max(0L, (long) values.get(1)) / 1000.0,
                    Math.max(0L, (long) values.get(2)) / 1000.0, Math.max(0L, (long) values.get(3)) / 1000.0,
                    (long) values.get(4), (long) values.get(5));
            redisSuccess = System.currentTimeMillis();
        } catch (RuntimeException error) {
            redis = null;
            log.debug("Redis outbox sample unavailable", error);
        }
        try {
            var server = ManagementFactory.getPlatformMBeanServer();
            var names = server.queryNames(new ObjectName("org.apache.commons.pool2:type=GenericObjectPool,*"), null);
            int active = 0;
            int waiting = 0;
            for (var name : names) {
                active += (int) server.getAttribute(name, "NumActive");
                waiting += (int) server.getAttribute(name, "NumWaiters");
            }
            pool = names.isEmpty() ? null : new PoolSample(active, waiting);
        } catch (javax.management.JMException error) {
            pool = null;
            log.debug("Jedis pool sample unavailable", error);
        }
    }

    @Scheduled(fixedDelay = 10000, scheduler = "s6MetricsScheduler")
    void sampleBroker() {
        if (!state.started()) return;
        try {
            var client = admin();
            var offsets = client.examineConsumeStats(ThumbConsumerConfig.GROUP, ThumbConsumerConfig.TOPIC)
                    .getOffsetTable();
            if (offsets.isEmpty()) throw new IllegalStateException("Missing thumb consumer queue offsets");
            long pending = offsets.values().stream()
                    .mapToLong(offset -> Math.max(0, offset.getBrokerOffset() - offset.getConsumerOffset())).sum();
            broker = new BrokerSample(pending, deadLetters(client));
            brokerSuccess = System.currentTimeMillis();
        } catch (Exception error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            broker = null;
            log.debug("RocketMQ queue sample unavailable", error);
        }
    }

    private DefaultMQAdminExt admin() throws MQClientException {
        if (admin == null) {
            var client = new DefaultMQAdminExt(1500L);
            client.setNamesrvAddr(settings.nameserver());
            client.setInstanceName("likeflow-monitor");
            client.setVipChannelEnabled(false);
            client.start();
            admin = client;
        }
        return admin;
    }

    private static long deadLetters(DefaultMQAdminExt client) throws Exception {
        try {
            return client.examineTopicStats("%DLQ%" + ThumbConsumerConfig.GROUP).getOffsetTable().values()
                    .stream().mapToLong(offset -> Math.max(0, offset.getMaxOffset() - offset.getMinOffset())).sum();
        } catch (MQClientException error) {
            if (error.getResponseCode() == ResponseCode.TOPIC_NOT_EXIST) return 0;
            throw error;
        }
    }

    @PreDestroy
    void shutdown() {
        if (admin != null) admin.shutdown();
    }

    private record RedisSample(long pending, double oldest, double unpublished, double published, long inFlight, long closed) {}
    private record BrokerSample(long pending, long dlq) {}
    private record PoolSample(int active, int waiting) {}
}
