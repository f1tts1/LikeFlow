package com.likeflow.thumb.manager.cache;

import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.LongSupplier;

final class HeavyKeeper implements TopK {
    private static final long FADE_NANOS = Duration.ofSeconds(20).toNanos();
    private static final long ROW_SALT = 0x9e3779b97f4a7c15L;
    private final int k;
    private final int minCount;
    private final long[][] fingerprints;
    private final int[][] counts;
    private final double[] decay = new double[256];
    private final Map<Key, Integer> candidates = new HashMap<>();
    private final Random random = new Random(42);
    private final LongSupplier time;
    private long lastFade;

    HeavyKeeper(int k, int width, int depth, double decayBase, int minCount, LongSupplier time) {
        this.k = k;
        this.minCount = minCount;
        this.fingerprints = new long[depth][width];
        this.counts = new int[depth][width];
        this.time = time;
        this.lastFade = time.getAsLong();
        for (int i = 0; i < decay.length; i++) {
            decay[i] = Math.pow(decayBase, i);
        }
    }

    @Override
    public synchronized void record(long userId, long blogId) {
        fadeIfDue();
        long fingerprint = mix(blogId ^ mix(userId));
        int estimate = 0;
        for (int row = 0; row < counts.length; row++) {
            int column = Math.floorMod(mix(fingerprint + ROW_SALT * (row + 1)), counts[row].length);
            int count = counts[row][column];
            if (count > 0 && fingerprints[row][column] == fingerprint) {
                if (count < Integer.MAX_VALUE) {
                    counts[row][column] = ++count;
                }
                estimate = Math.max(estimate, count);
            } else {
                if (count > 0 && random.nextDouble() < decay[Math.min(count, decay.length - 1)]) {
                    counts[row][column] = --count;
                }
                if (count == 0) {
                    fingerprints[row][column] = fingerprint;
                    counts[row][column] = 1;
                    estimate = Math.max(estimate, 1);
                }
            }
        }
        if (estimate >= minCount) {
            updateCandidates(new Key(userId, blogId), estimate);
        }
    }

    private void updateCandidates(Key key, int estimate) {
        if (candidates.containsKey(key) || candidates.size() < k) {
            candidates.put(key, estimate);
            return;
        }
        var lowest = candidates.entrySet().stream().min(Map.Entry.comparingByValue()).orElseThrow();
        if (estimate > lowest.getValue()) {
            candidates.remove(lowest.getKey());
            candidates.put(key, estimate);
        }
    }

    private void fadeIfDue() {
        long elapsedPeriods = (time.getAsLong() - lastFade) / FADE_NANOS;
        if (elapsedPeriods < 1) {
            return;
        }
        int shift = (int) Math.min(elapsedPeriods, Integer.SIZE - 1L);
        for (int[] row : counts) {
            for (int column = 0; column < row.length; column++) {
                row[column] >>>= shift;
            }
        }
        candidates.replaceAll((key, count) -> count >>> shift);
        candidates.values().removeIf(count -> count < minCount);
        lastFade += elapsedPeriods * FADE_NANOS;
    }

    @Override
    public synchronized boolean contains(long userId, long blogId) {
        return candidates.containsKey(new Key(userId, blogId));
    }

    @Override
    public synchronized List<Item> list() {
        return candidates.entrySet().stream()
                .map(entry -> new Item(entry.getKey().userId, entry.getKey().blogId, entry.getValue()))
                .sorted(Comparator.comparingInt(Item::count).reversed()).toList();
    }

    private static long mix(long value) {
        value = (value ^ (value >>> 33)) * 0xff51afd7ed558ccdL;
        value = (value ^ (value >>> 33)) * 0xc4ceb9fe1a85ec53L;
        return value ^ (value >>> 33);
    }

    private record Key(long userId, long blogId) {
    }
}
