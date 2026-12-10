package com.likeflow.thumb.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.UUID;

@ConfigurationProperties("likeflow.s3")
public record FlushSettings(String epoch, boolean writes, String action, int sliceMillis,
                     int maxPairs, int maxSealed, int maxAgeMillis) {
    public FlushSettings {
        if (epoch == null || !UUID.fromString(epoch).toString().equals(epoch)) {
            throw new IllegalArgumentException("LIKEFLOW_S3_EPOCH must be a canonical UUID");
        }
        if (sliceMillis < 1 || maxPairs < 1 || maxPairs > 4096 || maxSealed < 1
                || maxAgeMillis <= sliceMillis) {
            throw new IllegalArgumentException("Invalid S3 slice limits");
        }
        if (!"serve".equals(action) && !"initialize".equals(action)) {
            throw new IllegalArgumentException("Invalid S3 action");
        }
    }
}
