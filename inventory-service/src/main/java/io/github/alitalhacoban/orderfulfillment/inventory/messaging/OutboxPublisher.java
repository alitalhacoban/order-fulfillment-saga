package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.inventory.config.OutboxPublisherProperties;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.inventory.mapper.OutboxRecordMapper;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.OutboxMessageRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "outbox.publisher", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OutboxPublisher {

    private static final int MAX_BACKOFF_SHIFT = 30;

    private final OutboxMessageRepository outboxMessageRepository;
    private final OutboxRecordMapper outboxRecordMapper;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxPublisherProperties properties;
    private final Clock clock;

    @Transactional
    @Scheduled(fixedDelayString = "${outbox.publisher.poll-interval}")
    public void publishPendingMessages() {
        List<OutboxMessage> messages = outboxMessageRepository.findPendingForUpdate(
                Instant.now(clock), properties.batchSize());
        if (messages.isEmpty()) {
            return;
        }
        List<CompletableFuture<?>> deliveries = messages.stream()
                .<CompletableFuture<?>>map(this::send)
                .toList();
        for (int i = 0; i < messages.size(); i++) {
            awaitDelivery(messages.get(i), deliveries.get(i));
        }
    }

    private CompletableFuture<?> send(OutboxMessage message) {
        try {
            return kafkaTemplate.send(outboxRecordMapper.toProducerRecord(message));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private void awaitDelivery(OutboxMessage message, CompletableFuture<?> delivery) {
        try {
            delivery.get(properties.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
            message.markPublished(Instant.now(clock));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            registerFailure(message, e);
        } catch (ExecutionException e) {
            registerFailure(message, e.getCause());
        } catch (TimeoutException e) {
            registerFailure(message, e);
        }
    }

    private void registerFailure(OutboxMessage message, Throwable error) {
        Instant nextAttemptAt = Instant.now(clock).plus(retryDelay(message.getAttemptCount() + 1));
        message.registerFailedAttempt(error.toString(), properties.maxAttempts(), nextAttemptAt);
        log.warn("Failed to publish outbox message id={} eventType={} attempt={} status={} nextAttemptAt={}",
                message.getId(), message.getEventType(), message.getAttemptCount(), message.getStatus(),
                message.getNextAttemptAt(), error);
    }

    private Duration retryDelay(int attempt) {
        Duration delay = properties.retryInitialDelay().multipliedBy(1L << Math.min(attempt - 1, MAX_BACKOFF_SHIFT));
        return delay.compareTo(properties.retryMaxDelay()) > 0 ? properties.retryMaxDelay() : delay;
    }
}
