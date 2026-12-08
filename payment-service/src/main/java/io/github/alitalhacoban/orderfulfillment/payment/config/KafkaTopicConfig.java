package io.github.alitalhacoban.orderfulfillment.payment.config;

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
    NewTopic paymentCompletedReplyTopic() {
        return TopicBuilder.name(Topics.PAYMENT_PAYMENT_COMPLETED_REPLY)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic paymentFailedReplyTopic() {
        return TopicBuilder.name(Topics.PAYMENT_PAYMENT_FAILED_REPLY)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic paymentRefundedReplyTopic() {
        return TopicBuilder.name(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic paymentRefundFailedReplyTopic() {
        return TopicBuilder.name(Topics.PAYMENT_PAYMENT_REFUND_FAILED_REPLY)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    KafkaAdmin.NewTopics deadLetterTopics() {
        return new KafkaAdmin.NewTopics(Stream.of(
                        Topics.PAYMENT_PROCESS_PAYMENT_COMMAND,
                        Topics.PAYMENT_REFUND_PAYMENT_COMMAND)
                .map(topic -> TopicBuilder.name(topic + KafkaErrorHandlingConfig.DEAD_LETTER_TOPIC_SUFFIX)
                        .partitions(PARTITIONS)
                        .replicas(REPLICAS)
                        .build())
                .toArray(NewTopic[]::new));
    }
}
