package com.likeflow.thumb.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.likeflow.thumb.listener.thumb.ThumbConsumer;
import com.likeflow.thumb.listener.thumb.msg.ThumbEvent;
import com.likeflow.thumb.service.mq.ThumbMqState;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.List;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties(ThumbMqSettings.class)
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s4")
@Slf4j
public class ThumbConsumerConfig {
    public static final String TOPIC = "thumb-topic";
    public static final String GROUP = "thumb-subscription";

    private final DefaultMQProducer producer;
    private final DefaultMQPushConsumer consumer;

    public ThumbConsumerConfig(ThumbMqSettings settings, ObjectMapper json, ThumbConsumer thumbs, ThumbMqState state) {
        producer = new DefaultMQProducer("thumb-publisher");
        producer.setNamesrvAddr(settings.nameserver());
        producer.setVipChannelEnabled(false);
        producer.setRetryTimesWhenSendFailed(0);

        consumer = new DefaultMQPushConsumer(GROUP);
        consumer.setNamesrvAddr(settings.nameserver());
        consumer.setVipChannelEnabled(false);
        consumer.setPollNameServerInterval(1000);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.setConsumeThreadMin(1);
        consumer.setConsumeThreadMax(1);
        consumer.setConsumeMessageBatchMaxSize(1);
        consumer.setMaxReconsumeTimes(settings.maxRetries());
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, ignored) -> {
            var message = messages.getFirst();
            try {
                var event = json.readValue(message.getBody(), ThumbEvent.class);
                thumbs.processBatch(List.of(event));
                log.debug("Committed or covered thumb event key={} reconsume={}", event.key(), message.getReconsumeTimes());
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            } catch (ThumbConsumer.InactiveEpochException error) {
                state.stopWrites();
                consumer.suspend();
                log.error("Stopped consumption for inactive S4 configuration", error);
            } catch (Exception error) {
                log.warn("Thumb consumption failed key={} messageId={} reconsume={}",
                        message.getKeys(), message.getMsgId(), message.getReconsumeTimes(), error);
            }
            return ConsumeConcurrentlyStatus.RECONSUME_LATER;
        });
    }

    public void start() throws Exception {
        producer.start();
        consumer.subscribe(TOPIC, "*");
        consumer.start();
    }

    public DefaultMQProducer producer() {
        return producer;
    }

    @PreDestroy
    void stop() {
        consumer.shutdown();
        producer.shutdown();
    }
}
