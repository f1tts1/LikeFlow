package com.likeflow.thumb.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
@Slf4j
public class ThumbCircuits {
    private final CircuitBreaker database;
    private final CircuitBreaker broker;

    public ThumbCircuits(MeterRegistry registry,
                         @Value("${likeflow.protection.circuits:false}") boolean enabled) {
        var config = CircuitBreakerConfig.custom()
                .slidingWindowSize(5)
                .minimumNumberOfCalls(5)
                .failureRateThreshold(100)
                .permittedNumberOfCallsInHalfOpenState(1)
                .waitDurationInOpenState(Duration.ofSeconds(5))
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .build();
        database = register("blog_db", config, registry, enabled);
        broker = register("broker_publish", config, registry, enabled);
    }

    private CircuitBreaker register(String dependency, CircuitBreakerConfig config, MeterRegistry registry,
                                    boolean enabled) {
        var breaker = CircuitBreaker.of(dependency, config);
        if (!enabled) breaker.transitionToDisabledState();
        Gauge.builder("likeflow.thumb.circuit.state", breaker, value -> switch (value.getState()) {
            case CLOSED -> 0;
            case OPEN -> 1;
            case HALF_OPEN -> 2;
            default -> -1;
        }).tag("dependency", dependency).register(registry);
        breaker.getEventPublisher().onStateTransition(event -> {
            registry.counter("likeflow.thumb.circuit.transitions", "dependency", dependency,
                    "state", event.getStateTransition().getToState().name().toLowerCase(java.util.Locale.ROOT)).increment();
            log.info("Thumb circuit {} {}", dependency, event.getStateTransition());
        });
        return breaker;
    }

    public CircuitBreaker database() {
        return database;
    }

    public CircuitBreaker broker() {
        return broker;
    }
}
