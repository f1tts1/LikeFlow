package com.likeflow.thumb;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.likeflow.thumb.listener.thumb.msg.ThumbEvent;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;

import java.sql.DriverManager;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class RocketMqProbeIT {
    private static final String TOPIC = "thumb-topic";
    private static final String GROUP = "thumb-subscription";
    private static final String NAMESERVER = System.getenv().getOrDefault("LIKEFLOW_TEST_NAMESERVER", "127.0.0.1:49876");
    private static final String SERVER = System.getenv().getOrDefault("LIKEFLOW_TEST_SERVER", "jdbc:mysql://127.0.0.1:43316");
    private static final String USER = System.getenv().getOrDefault("LIKEFLOW_TEST_USER", "root");
    private static final String PASSWORD = System.getenv().getOrDefault("LIKEFLOW_TEST_PASSWORD", "");

    @Test
    void confirmedMessageRetriesUntilCommitAndPoisonReachesBrokerDeadLetterQueue() throws Exception {
        var json = JsonMapper.builder().addModule(new JavaTimeModule()).build();
        String epoch = UUID.randomUUID().toString();
        String schema = "likeflow_probe_" + epoch.replace("-", "");
        var time = LocalDateTime.of(2026, 12, 11, 0, 0, 0, 123_000_000);
        var like = new ThumbEvent(9007199254740993L, 9007199254740997L, ThumbEvent.EventType.INCR, time, 1, epoch, 1);
        var undo = new ThumbEvent(like.userId(), like.blogId(), ThumbEvent.EventType.DECR, time, 1, epoch, 2);
        var poison = new ThumbEvent(like.userId(), like.blogId(), ThumbEvent.EventType.INCR, time, 1, epoch, 3);
        var attempts = new CopyOnWriteArrayList<Integer>();
        var committed = new CopyOnWriteArrayList<ThumbEvent>();
        var failures = new ConcurrentLinkedQueue<Exception>();
        var producer = new DefaultMQProducer("thumb-probe-publisher-" + epoch);
        producer.setNamesrvAddr(NAMESERVER);
        producer.setVipChannelEnabled(false);
        producer.setRetryTimesWhenSendFailed(0);
        var consumer = receiver(GROUP, TOPIC);
        String deadLetterTopic = "%DLQ%" + GROUP;
        var deadLetters = receiver("thumb-probe-dlq-" + epoch, deadLetterTopic);
        var dlq = new CopyOnWriteArrayList<ThumbEvent>();

        try (var admin = connection("")) {
            admin.createStatement().execute("CREATE DATABASE " + schema);
            try {
                try (var connection = connection(schema); var statement = connection.createStatement()) {
                    statement.execute("CREATE TABLE seen (userId BIGINT, blogId BIGINT, KEY (userId, blogId)) ENGINE=InnoDB");
                }
                consumer.registerMessageListener((MessageListenerConcurrently) (messages, ignored) -> {
                    var message = messages.getFirst();
                    try {
                        var event = json.readValue(message.getBody(), ThumbEvent.class);
                        if (!epoch.equals(event.epoch())) {
                            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                        }
                        if (event.equals(poison)) {
                            attempts.add(message.getReconsumeTimes());
                            return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                        }
                        if (event.equals(like)) {
                            int attempt = message.getReconsumeTimes();
                            attempts.add(attempt);
                            if (attempt == 0) {
                                return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                            }
                        }
                        try (var database = connection(schema)) {
                            database.setAutoCommit(false);
                            String sql = event.equals(like) ? "INSERT INTO seen VALUES (?,?)"
                                    : "DELETE FROM seen WHERE userId=? AND blogId=?";
                            try (var statement = database.prepareStatement(sql)) {
                                statement.setLong(1, event.userId());
                                statement.setLong(2, event.blogId());
                                if (statement.executeUpdate() != 1) {
                                    throw new IllegalStateException("Unexpected row count for " + event.key());
                                }
                            }
                            database.commit();
                        }
                        committed.add(event);
                        return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                    } catch (Exception error) {
                        failures.add(error);
                        return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                    }
                });
                deadLetters.registerMessageListener((MessageListenerConcurrently) (messages, ignored) -> {
                    try {
                        dlq.add(json.readValue(messages.getFirst().getBody(), ThumbEvent.class));
                        return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                    } catch (Exception error) {
                        failures.add(error);
                        return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                    }
                });
                consumer.start();
                producer.start();
                send(producer, json, like);
                await().atMost(Duration.ofSeconds(25)).untilAsserted(() -> assertThat(committed).containsExactly(like));
                try (var database = connection(schema); var statement = database.createStatement();
                     var rows = statement.executeQuery("SELECT userId,blogId FROM seen")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong("userId")).isEqualTo(like.userId());
                    assertThat(rows.getLong("blogId")).isEqualTo(like.blogId());
                    assertThat(rows.next()).isFalse();
                }
                send(producer, json, undo);
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(committed).containsExactly(like, undo));
                try (var database = connection(schema); var statement = database.createStatement();
                     var rows = statement.executeQuery("SELECT userId FROM seen")) {
                    assertThat(rows.next()).isFalse();
                }
                send(producer, json, poison);
                await().atMost(Duration.ofSeconds(65)).pollInterval(Duration.ofSeconds(1))
                        .ignoreException(MQClientException.class)
                        .until(() -> !producer.fetchPublishMessageQueues(deadLetterTopic).isEmpty());
                deadLetters.start();
                await().atMost(Duration.ofSeconds(25)).untilAsserted(() -> assertThat(dlq).contains(poison));
                assertThat(attempts).containsExactly(0, 1, 0, 1, 2);
                assertThat(failures).isEmpty();
                System.out.printf("Probe committed %s and %s, attempts %s, poison read from %%DLQ%%%s%n",
                        like.key(), undo.key(), attempts, GROUP);
            } finally {
                deadLetters.shutdown();
                consumer.shutdown();
                producer.shutdown();
                admin.createStatement().execute("DROP DATABASE " + schema);
            }
        }
    }

    private static void send(DefaultMQProducer producer, ObjectMapper json, ThumbEvent event) throws Exception {
        byte[] body = json.writeValueAsBytes(event);
        var tree = json.readTree(body);
        assertThat(tree.get("userId").textValue()).isEqualTo(event.userId().toString());
        assertThat(tree.get("blogId").textValue()).isEqualTo(event.blogId().toString());
        assertThat(tree.get("version").textValue()).isEqualTo(Long.toString(event.version()));
        assertThat(tree.get("eventTime").isTextual()).isTrue();
        var sent = producer.send(new Message(TOPIC, null, event.key(), body));
        assertThat(sent.getSendStatus()).isEqualTo(SendStatus.SEND_OK);
        var stored = producer.viewMessage(TOPIC, sent.getOffsetMsgId());
        assertThat(stored.getKeys()).isEqualTo(event.key());
        assertThat(json.readValue(stored.getBody(), ThumbEvent.class)).isEqualTo(event);
        System.out.printf("Broker SEND_OK key=%s messageId=%s offsetId=%s%n",
                event.key(), sent.getMsgId(), sent.getOffsetMsgId());
    }

    private static DefaultMQPushConsumer receiver(String group, String topic) throws Exception {
        var consumer = new DefaultMQPushConsumer(group);
        consumer.setNamesrvAddr(NAMESERVER);
        consumer.setVipChannelEnabled(false);
        consumer.setPollNameServerInterval(1000);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.setConsumeThreadMin(1);
        consumer.setConsumeThreadMax(1);
        consumer.setConsumeMessageBatchMaxSize(1);
        consumer.setMaxReconsumeTimes(2);
        consumer.subscribe(topic, "*");
        return consumer;
    }

    private static java.sql.Connection connection(String schema) throws Exception {
        return DriverManager.getConnection(SERVER + "/" + schema, USER, PASSWORD);
    }
}
