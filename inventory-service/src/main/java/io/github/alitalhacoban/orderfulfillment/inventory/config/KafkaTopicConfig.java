package io.github.alitalhacoban.orderfulfillment.inventory.config;

import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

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
}
