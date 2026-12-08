package io.github.alitalhacoban.orderfulfillment.inventory.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties("outbox.publisher")
public record OutboxPublisherProperties(
        int batchSize,
        int maxAttempts,
        Duration sendTimeout,
        Duration retryInitialDelay,
        Duration retryMaxDelay) {
}
