package com.likeflow.thumb.manager.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jmx.export.annotation.ManagedAttribute;
import org.springframework.jmx.export.annotation.ManagedResource;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;

@Component
@ManagedResource(objectName = "com.likeflow.thumb.cache:type=ThumbCache")
public class CacheManager {
    private final Cache<Key, Status> local;
    private final TopK detector;
    private final boolean pairHeat;
    private final boolean cacheNegative;
    private final LongAdder l1Lookups = new LongAdder();
    private final LongAdder l1Hits = new LongAdder();
    private final LongAdder l2Lookups = new LongAdder();
    private final LongAdder l2Hits = new LongAdder();

    @Autowired
    public CacheManager(@Value("${likeflow.thumb-cache.mode:redis}") String mode,
                        @Value("${likeflow.thumb-cache.pair-heat:false}") boolean pairHeat,
                        @Value("${likeflow.thumb-cache.negative-l1:true}") boolean cacheNegative) {
        this(mode, pairHeat, cacheNegative, Ticker.systemTicker());
    }

    CacheManager(String mode, boolean pairHeat, boolean cacheNegative, Ticker ticker) {
        this.local = switch (mode) {
            case "redis" -> null;
            case "caffeine", "heavykeeper" -> Caffeine.newBuilder().maximumSize(1000)
                    .expireAfterWrite(Duration.ofMinutes(5)).ticker(ticker).build();
            default -> throw new IllegalArgumentException("Unknown thumb cache mode: " + mode);
        };
        this.detector = "heavykeeper".equals(mode) ? new HeavyKeeper(100, 100_000, 5, .92, 10, ticker::read) : null;
        this.pairHeat = pairHeat;
        this.cacheNegative = cacheNegative;
    }

    public boolean usesLocalCache() {
        return local != null;
    }

    public Long get(long userId, long generation, long blogId) {
        if (local == null) {
            return null;
        }
        if (detector != null) {
            detector.record(pairHeat ? userId : 0, blogId);
        }
        l1Lookups.increment();
        var key = new Key(userId, blogId);
        Status status = local.getIfPresent(key);
        if (status == null || status.generation != generation) {
            return null;
        }
        l1Hits.increment();
        return status.thumbId;
    }

    public void put(long userId, long generation, long blogId, long thumbId) {
        if (local != null && (thumbId != 0 || cacheNegative)
                && (detector == null || detector.contains(pairHeat ? userId : 0, blogId))) {
            local.put(new Key(userId, blogId), new Status(generation, thumbId));
        }
    }

    public void recordRedis(int lookups, int hits) {
        l2Lookups.add(lookups);
        l2Hits.add(hits);
    }

    @ManagedAttribute
    public long getL1Lookups() {
        return l1Lookups.sum();
    }

    @ManagedAttribute
    public long getL1Hits() {
        return l1Hits.sum();
    }

    @ManagedAttribute
    public long getL2Lookups() {
        return l2Lookups.sum();
    }

    @ManagedAttribute
    public long getL2Hits() {
        return l2Hits.sum();
    }

    @ManagedAttribute
    public String getTopKeys() {
        return detector == null ? "" : detector.list().stream()
                .map(item -> item.userId() + ":" + item.blogId())
                .collect(Collectors.joining(","));
    }

    private record Key(long userId, long blogId) {
    }

    private record Status(long generation, long thumbId) {
    }
}
