package io.github.alitalhacoban.orderfulfillment.notification.config;

import io.github.alitalhacoban.orderfulfillment.notification.exception.InvalidMessageException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

@Configuration(proxyBeanMethods = false)
public class KafkaErrorHandlingConfig {

    static final String DEAD_LETTER_TOPIC_SUFFIX = "-dlt";
    static final int MAX_RETRIES = 3;
    static final long INITIAL_RETRY_INTERVAL_MS = 1_000;
    static final double RETRY_MULTIPLIER = 2.0;

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(MAX_RETRIES);
        backOff.setInitialInterval(INITIAL_RETRY_INTERVAL_MS);
        backOff.setMultiplier(RETRY_MULTIPLIER);
        DefaultErrorHandler errorHandler =
                new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafkaTemplate), backOff);
        errorHandler.addNotRetryableExceptions(InvalidMessageException.class);
        return errorHandler;
    }
}
