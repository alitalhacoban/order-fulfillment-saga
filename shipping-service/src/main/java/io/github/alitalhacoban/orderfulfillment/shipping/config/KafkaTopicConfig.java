package io.github.alitalhacoban.orderfulfillment.shipping.config;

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
    NewTopic shipmentCreatedReplyTopic() {
        return TopicBuilder.name(Topics.SHIPPING_SHIPMENT_CREATED_REPLY)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic shipmentFailedReplyTopic() {
        return TopicBuilder.name(Topics.SHIPPING_SHIPMENT_FAILED_REPLY)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic shipmentCancelledReplyTopic() {
        return TopicBuilder.name(Topics.SHIPPING_SHIPMENT_CANCELLED_REPLY)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    KafkaAdmin.NewTopics deadLetterTopics() {
        return new KafkaAdmin.NewTopics(Stream.of(
                        Topics.SHIPPING_CREATE_SHIPMENT_COMMAND,
                        Topics.SHIPPING_CANCEL_SHIPMENT_COMMAND)
                .map(topic -> TopicBuilder.name(topic + KafkaErrorHandlingConfig.DEAD_LETTER_TOPIC_SUFFIX)
                        .partitions(PARTITIONS)
                        .replicas(REPLICAS)
                        .build())
                .toArray(NewTopic[]::new));
    }
}
