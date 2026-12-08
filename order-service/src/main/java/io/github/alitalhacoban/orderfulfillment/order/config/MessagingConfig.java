package io.github.alitalhacoban.orderfulfillment.order.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Clock;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties({
        OutboxPublisherProperties.class, MessageCleanupProperties.class, SagaTimeoutProperties.class})
public class MessagingConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
