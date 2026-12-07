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
}
