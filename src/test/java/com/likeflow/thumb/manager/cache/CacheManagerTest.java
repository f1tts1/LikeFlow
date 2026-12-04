package com.likeflow.thumb.manager.cache;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class CacheManagerTest {
    @ParameterizedTest
    @ValueSource(strings = {"caffeine", "heavykeeper"})
    void acceptsOnlyTheCurrentUsersGenerationAndExpiresEntries(String mode) {
        var time = new AtomicLong();
        var cache = new CacheManager(mode, false, true, time::get);
        for (int i = 0; i < 10; i++) {
            cache.get(101, 7, 201);
        }
        cache.put(101, 7, 201, 0);
        cache.put(102, 2, 201, 9007199254740993L);
        assertThat(cache.get(101, 7, 201)).isZero();
        assertThat(cache.get(102, 2, 201)).isEqualTo(9007199254740993L);
        assertThat(cache.get(101, 8, 201)).isNull();
        assertThat(cache.get(103, 7, 201)).isNull();
        time.addAndGet(Duration.ofMinutes(5).toNanos());
        assertThat(cache.get(102, 2, 201)).isNull();
    }

    @Test
    void pairHeatIncludesNegativeReadsAndCanUsePositiveOnlyAdmission() {
        var cache = new CacheManager("heavykeeper", true, false, () -> 0);
        for (int i = 0; i < 10; i++) {
            cache.get(101, 0, 201);
            cache.get(102 + i, 0, 201);
        }
        cache.put(101, 0, 201, 0);
        assertThat(cache.get(101, 0, 201)).isNull();
        cache.put(101, 0, 201, 42);
        cache.put(102, 0, 201, 43);
        assertThat(cache.get(101, 0, 201)).isEqualTo(42L);
        assertThat(cache.get(102, 0, 201)).isNull();
        assertThat(cache.getTopKeys()).isEqualTo("101:201");
    }

    @Test
    void agesOldCandidatesAndTracksConcurrentReadsWithinTheTopKBound() throws Exception {
        var time = new AtomicLong();
        var detector = new HeavyKeeper(2, 127, 5, .92, 10, time::get);
        try (var tasks = Executors.newFixedThreadPool(4)) {
            var calls = IntStream.range(0, 4).mapToObj(index -> tasks.submit(() -> {
                for (int i = 0; i < 100; i++) {
                    detector.record(0, Long.MIN_VALUE);
                    detector.record(0, index + 1);
                }
            })).toList();
            for (var call : calls) {
                call.get();
            }
        }
        assertThat(detector.list()).hasSize(2);
        assertThat(detector.list().getFirst()).isEqualTo(new Item(0, Long.MIN_VALUE, 400));
        time.addAndGet(Duration.ofSeconds(120).toNanos());
        for (int i = 0; i < 15; i++) {
            detector.record(0, 11);
        }
        assertThat(detector.list()).containsExactly(new Item(0, 11, 15));
    }
}
