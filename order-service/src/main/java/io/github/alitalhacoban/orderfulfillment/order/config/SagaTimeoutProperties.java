package io.github.alitalhacoban.orderfulfillment.order.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties("saga.timeout")
public record SagaTimeoutProperties(
        Duration stepTimeout,
        int batchSize) {
}
