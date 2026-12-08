package io.github.alitalhacoban.orderfulfillment.inventory.config;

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
    NewTopic stockReservedReplyTopic() {
        return TopicBuilder.name(Topics.INVENTORY_STOCK_RESERVED_REPLY)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic stockReservationFailedReplyTopic() {
        return TopicBuilder.name(Topics.INVENTORY_STOCK_RESERVATION_FAILED_REPLY)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic stockReleasedReplyTopic() {
        return TopicBuilder.name(Topics.INVENTORY_STOCK_RELEASED_REPLY)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    KafkaAdmin.NewTopics deadLetterTopics() {
        return new KafkaAdmin.NewTopics(Stream.of(
                        Topics.INVENTORY_RESERVE_STOCK_COMMAND,
                        Topics.INVENTORY_RELEASE_STOCK_COMMAND)
                .map(topic -> TopicBuilder.name(topic + KafkaErrorHandlingConfig.DEAD_LETTER_TOPIC_SUFFIX)
                        .partitions(PARTITIONS)
                        .replicas(REPLICAS)
                        .build())
                .toArray(NewTopic[]::new));
    }
}
