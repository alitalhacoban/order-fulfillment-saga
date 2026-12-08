package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.inventory.config.OutboxPublisherProperties;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxStatus;
import io.github.alitalhacoban.orderfulfillment.inventory.mapper.OutboxRecordMapper;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.OutboxMessageRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxPublisherTest {

    private static final Instant NOW = Instant.parse("2026-12-07T12:00:00Z");
    private static final int MAX_ATTEMPTS = 15;
    private static final int BATCH_SIZE = 100;
    private static final Duration RETRY_INITIAL_DELAY = Duration.ofSeconds(1);
    private static final Duration RETRY_MAX_DELAY = Duration.ofSeconds(60);

    @Mock
    private OutboxMessageRepository outboxMessageRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private OutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        OutboxPublisherProperties properties = new OutboxPublisherProperties(
                BATCH_SIZE, MAX_ATTEMPTS, Duration.ofSeconds(1), RETRY_INITIAL_DELAY, RETRY_MAX_DELAY);
        publisher = new OutboxPublisher(
                outboxMessageRepository,
                new OutboxRecordMapper(),
                kafkaTemplate,
                properties,
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void publishPendingMessages_noPendingMessages_sendsNothing() {
        when(outboxMessageRepository.findPendingForUpdate(NOW, BATCH_SIZE)).thenReturn(List.of());

        publisher.publishPendingMessages();

        verify(kafkaTemplate, never()).send(any(ProducerRecord.class));
    }

    @Test
    void publishPendingMessages_sendSucceeds_marksPublished() {
        OutboxMessage message = pendingMessage(0);
        when(outboxMessageRepository.findPendingForUpdate(NOW, BATCH_SIZE)).thenReturn(List.of(message));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        publisher.publishPendingMessages();

        assertThat(message.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(message.getPublishedAt()).isEqualTo(NOW);
        assertThat(message.getAttemptCount()).isZero();
    }

    @Test
    void publishPendingMessages_sendFails_incrementsAttemptAndKeepsPending() {
        OutboxMessage message = pendingMessage(0);
        when(outboxMessageRepository.findPendingForUpdate(NOW, BATCH_SIZE)).thenReturn(List.of(message));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")));

        publisher.publishPendingMessages();

        assertThat(message.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(message.getAttemptCount()).isEqualTo(1);
        assertThat(message.getLastError()).contains("broker down");
        assertThat(message.getPublishedAt()).isNull();
    }

    @Test
    void publishPendingMessages_sendFails_schedulesNextAttemptWithBackoff() {
        OutboxMessage message = pendingMessage(2);
        when(outboxMessageRepository.findPendingForUpdate(NOW, BATCH_SIZE)).thenReturn(List.of(message));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")));

        publisher.publishPendingMessages();

        assertThat(message.getAttemptCount()).isEqualTo(3);
        assertThat(message.getNextAttemptAt()).isEqualTo(NOW.plusSeconds(4));
    }

    @Test
    void publishPendingMessages_backoffExceedsMax_capsAtMaxDelay() {
        OutboxMessage message = pendingMessage(10);
        when(outboxMessageRepository.findPendingForUpdate(NOW, BATCH_SIZE)).thenReturn(List.of(message));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")));

        publisher.publishPendingMessages();

        assertThat(message.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(message.getNextAttemptAt()).isEqualTo(NOW.plus(RETRY_MAX_DELAY));
    }

    @Test
    void publishPendingMessages_sendThrowsSynchronously_incrementsAttemptAndKeepsPending() {
        OutboxMessage message = pendingMessage(0);
        when(outboxMessageRepository.findPendingForUpdate(NOW, BATCH_SIZE)).thenReturn(List.of(message));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenThrow(new IllegalStateException("metadata timeout"));

        publisher.publishPendingMessages();

        assertThat(message.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(message.getAttemptCount()).isEqualTo(1);
        assertThat(message.getLastError()).contains("metadata timeout");
    }

    @Test
    void publishPendingMessages_maxAttemptsReached_marksFailed() {
        OutboxMessage message = pendingMessage(MAX_ATTEMPTS - 1);
        when(outboxMessageRepository.findPendingForUpdate(NOW, BATCH_SIZE)).thenReturn(List.of(message));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")));

        publisher.publishPendingMessages();

        assertThat(message.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(message.getAttemptCount()).isEqualTo(MAX_ATTEMPTS);
    }

    @Test
    void publishPendingMessages_oneOfTwoFails_publishesOtherMessage() {
        OutboxMessage failing = pendingMessage(0);
        OutboxMessage succeeding = pendingMessage(0);
        when(outboxMessageRepository.findPendingForUpdate(NOW, BATCH_SIZE)).thenReturn(List.of(failing, succeeding));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        publisher.publishPendingMessages();

        assertThat(failing.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(failing.getAttemptCount()).isEqualTo(1);
        assertThat(succeeding.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
    }

    private OutboxMessage pendingMessage(int attemptCount) {
        OutboxMessage message = new OutboxMessage();
        message.setId(UUID.randomUUID());
        message.setAggregateType("Order");
        message.setAggregateId(UUID.randomUUID());
        message.setCorrelationId(UUID.randomUUID());
        message.setTopic("test.sample.event.v1");
        message.setEventType("SampleEvent");
        message.setPayload("{}");
        message.setStatus(OutboxStatus.PENDING);
        message.setAttemptCount(attemptCount);
        message.setCreatedAt(NOW.minusSeconds(5));
        message.setNextAttemptAt(NOW.minusSeconds(5));
        return message;
    }
}
