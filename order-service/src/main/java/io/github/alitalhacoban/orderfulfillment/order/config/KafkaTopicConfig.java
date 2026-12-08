package io.github.alitalhacoban.orderfulfillment.order.config;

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
    NewTopic reserveStockCommandTopic() {
        return TopicBuilder.name(Topics.INVENTORY_RESERVE_STOCK_COMMAND)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic processPaymentCommandTopic() {
        return TopicBuilder.name(Topics.PAYMENT_PROCESS_PAYMENT_COMMAND)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic createShipmentCommandTopic() {
        return TopicBuilder.name(Topics.SHIPPING_CREATE_SHIPMENT_COMMAND)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic releaseStockCommandTopic() {
        return TopicBuilder.name(Topics.INVENTORY_RELEASE_STOCK_COMMAND)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic refundPaymentCommandTopic() {
        return TopicBuilder.name(Topics.PAYMENT_REFUND_PAYMENT_COMMAND)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic orderConfirmedEventTopic() {
        return TopicBuilder.name(Topics.ORDER_ORDER_CONFIRMED_EVENT)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }
}
