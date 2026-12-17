package com.likeflow.thumb.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Set;
import java.util.UUID;

@ConfigurationProperties("likeflow.s4")
public record ThumbMqSettings(String epoch, boolean writes, String action, String nameserver,
                              int maxPending, long maxAgeMillis, int maxRetries, int consumeBatchSize) {
    public ThumbMqSettings {
        if (epoch == null || !UUID.fromString(epoch).toString().equals(epoch)) {
            throw new IllegalArgumentException("S4 requires a canonical UUID epoch");
        }
        if (!Set.of("serve", "initialize", "reconcile", "recover", "repair", "repair-counts", "redrive", "retire").contains(action)) {
            throw new IllegalArgumentException("Unsupported S4 action: " + action);
        }
        if (nameserver == null || nameserver.isBlank() || maxPending < 1 || maxAgeMillis < 1 || maxRetries < 1
                || consumeBatchSize < 1 || consumeBatchSize > 32) {
            throw new IllegalArgumentException("Invalid S4 RocketMQ or backlog configuration");
        }
    }
}
