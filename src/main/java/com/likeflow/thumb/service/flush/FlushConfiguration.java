package com.likeflow.thumb.service.flush;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@Profile("!s2-regression")
@EnableScheduling
@EnableConfigurationProperties(FlushSettings.class)
class FlushConfiguration {
}
