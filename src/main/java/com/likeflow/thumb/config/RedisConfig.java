package com.likeflow.thumb.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.jsontype.BasicPolymorphicTypeValidator;
import com.likeflow.thumb.model.entity.User;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.session.web.http.SessionRepositoryFilter;

@Configuration
public class RedisConfig {
    @Bean
    RedisSerializer<Object> springSessionDefaultRedisSerializer() {
        var allowedTypes = BasicPolymorphicTypeValidator.builder()
                .allowIfSubType(User.class)
                .build();
        var mapper = JsonMapper.builder().build();
        mapper.activateDefaultTypingAsProperty(allowedTypes, ObjectMapper.DefaultTyping.NON_FINAL, "@class");
        return new GenericJackson2JsonRedisSerializer(mapper);
    }

    @Bean
    FilterRegistrationBean<SessionFailureFilter> sessionFailureFilter(ObjectMapper mapper) {
        var registration = new FilterRegistrationBean<>(new SessionFailureFilter(mapper));
        registration.setOrder(SessionRepositoryFilter.DEFAULT_ORDER - 1);
        return registration;
    }
}
