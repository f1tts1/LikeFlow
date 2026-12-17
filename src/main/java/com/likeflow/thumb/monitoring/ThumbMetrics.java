package com.likeflow.thumb.monitoring;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class ThumbMetrics {
    private final MeterRegistry registry;
    private final Timer commitAge;

    public ThumbMetrics(MeterRegistry registry) {
        this.registry = registry;
        registry.counter("likeflow.thumb.reconcile", "outcome", "difference");
        registry.counter("likeflow.thumb.reconcile", "outcome", "unsafe");
        this.commitAge = Timer.builder("likeflow.thumb.commit.age")
                .description("Redis journal time to the commit that advanced the relationship watermark")
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(Duration.ofMinutes(2))
                .register(registry);
    }

    public void admissionRejected(String reason) {
        registry.counter("likeflow.thumb.admission.rejected", "reason", reason).increment();
    }

    public void publish(String outcome, int messages) {
        registry.counter("likeflow.thumb.publish.batches", "outcome", outcome).increment();
        if (messages > 0) {
            registry.counter("likeflow.thumb.publish.messages", "outcome", outcome).increment(messages);
        }
    }

    public void consume(String outcome) {
        registry.counter("likeflow.thumb.consume.callbacks", "outcome", outcome).increment();
    }

    public void committed(int inserted, int deleted, int superseded) {
        registry.counter("likeflow.thumb.commit.batches").increment();
        details("inserted", inserted);
        details("deleted", deleted);
        if (superseded > 0) {
            registry.counter("likeflow.thumb.consume.covered").increment(superseded);
        }
    }

    private void details(String action, int rows) {
        Counter counter = registry.counter("likeflow.thumb.commit.rows", "action", action);
        if (rows > 0) {
            counter.increment(rows);
        }
    }

    public void commitAge(Duration age) {
        if (!age.isNegative()) {
            commitAge.record(age);
        } else {
            registry.counter("likeflow.thumb.commit.clock.skew").increment();
        }
    }

    public void reconciliation(String outcome) {
        registry.counter("likeflow.thumb.reconcile", "outcome", outcome).increment();
    }
}
