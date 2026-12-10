package com.likeflow.thumb.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s3", matchIfMissing = true)
@EnableScheduling
@EnableConfigurationProperties(FlushSettings.class)
class FlushConfiguration {
}
