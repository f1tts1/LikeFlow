package com.likeflow.thumb;

import com.likeflow.thumb.config.ThumbCircuits;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ThumbCircuitsTest {
    @Test
    void opensAfterFiveDependencyFailuresAndLeavesTheOtherCircuitClosed() {
        var registry = new SimpleMeterRegistry();
        var circuits = new ThumbCircuits(registry, true);
        var database = circuits.database();
        assertThat(database.executeSupplier(() -> false)).isFalse();
        for (int i = 0; i < 5; i++) {
            assertThatThrownBy(() -> database.executeSupplier(() -> {
                throw new IllegalStateException("unavailable");
            })).isInstanceOf(IllegalStateException.class);
        }
        assertThat(registry.get("likeflow.thumb.circuit.state").tag("dependency", "blog_db")
                .gauge().value()).isEqualTo(1);
        assertThatThrownBy(() -> database.executeSupplier(() -> true)).isInstanceOf(CallNotPermittedException.class);
        assertThat(circuits.broker().getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }
}
