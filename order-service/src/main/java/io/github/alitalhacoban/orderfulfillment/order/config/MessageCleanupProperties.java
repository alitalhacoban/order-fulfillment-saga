package io.github.alitalhacoban.orderfulfillment.order.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties("message.cleanup")
public record MessageCleanupProperties(
        Duration retention,
        int batchSize) {
}
