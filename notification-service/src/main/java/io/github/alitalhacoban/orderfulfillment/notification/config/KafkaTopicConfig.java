package io.github.alitalhacoban.orderfulfillment.notification.config;

import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.stream.Stream;

@Configuration(proxyBeanMethods = false)
public class KafkaTopicConfig {

    static final int PARTITIONS = 3;
    static final int REPLICAS = 1;

    @Bean
    KafkaAdmin.NewTopics deadLetterTopics() {
        return new KafkaAdmin.NewTopics(Stream.of(
                        Topics.ORDER_ORDER_CONFIRMED_EVENT,
                        Topics.ORDER_ORDER_CANCELLED_EVENT)
                .map(topic -> TopicBuilder.name(topic + KafkaErrorHandlingConfig.DEAD_LETTER_TOPIC_SUFFIX)
                        .partitions(PARTITIONS)
                        .replicas(REPLICAS)
                        .build())
                .toArray(NewTopic[]::new));
    }
}
