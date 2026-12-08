package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.inventory.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.inventory.config.MessageCleanupProperties;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxStatus;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.InboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.OutboxMessageRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "message.cleanup.enabled=false"})
class MessageCleanupIntegrationTest {

    private static final Instant NOW = Instant.now().truncatedTo(ChronoUnit.MICROS);
    private static final Duration RETENTION = Duration.ofDays(7);
    private static final Instant EXPIRED = NOW.minus(RETENTION).minusSeconds(60);
    private static final Instant RECENT = NOW.minus(RETENTION).plusSeconds(60);

    @Autowired
    private OutboxMessageRepository outboxMessageRepository;

    @Autowired
    private InboxMessageRepository inboxMessageRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @BeforeEach
    void setUp() {
        outboxMessageRepository.deleteAll();
        inboxMessageRepository.deleteAll();
    }

    @Test
    void deleteExpiredMessages_expiredAndRecentRecords_deletesOnlyExpiredPublishedOutboxAndInbox() {
        UUID expiredPublished = insertOutbox(OutboxStatus.PUBLISHED, EXPIRED);
        UUID recentPublished = insertOutbox(OutboxStatus.PUBLISHED, RECENT);
        UUID expiredPending = insertOutbox(OutboxStatus.PENDING, EXPIRED);
        UUID expiredFailed = insertOutbox(OutboxStatus.FAILED, EXPIRED);
        UUID expiredInbox = insertInbox(EXPIRED);
        UUID recentInbox = insertInbox(RECENT);

        runCleanup(100);

        assertThat(outboxIds()).containsExactlyInAnyOrder(recentPublished, expiredPending, expiredFailed)
                .doesNotContain(expiredPublished);
        assertThat(inboxIds()).containsExactly(recentInbox).doesNotContain(expiredInbox);
    }

    @Test
    void deleteExpiredMessages_moreExpiredThanBatchSize_deletesOnlyBatchSize() {
        for (int i = 0; i < 3; i++) {
            insertOutbox(OutboxStatus.PUBLISHED, EXPIRED);
            insertInbox(EXPIRED);
        }

        runCleanup(2);

        assertThat(outboxIds()).hasSize(1);
        assertThat(inboxIds()).hasSize(1);
    }

    private void runCleanup(int batchSize) {
        MessageCleanupJob job = new MessageCleanupJob(
                outboxMessageRepository,
                inboxMessageRepository,
                new MessageCleanupProperties(RETENTION, batchSize),
                Clock.fixed(NOW, ZoneOffset.UTC));
        transactionTemplate.executeWithoutResult(status -> job.deleteExpiredMessages());
    }

    private UUID insertOutbox(OutboxStatus status, Instant timestamp) {
        UUID id = UUID.randomUUID();
        Timestamp time = Timestamp.from(timestamp);
        jdbcTemplate.update("""
                        INSERT INTO outbox_message (id, aggregate_type, aggregate_id, correlation_id, topic, event_type,
                            payload, status, attempt_count, version, created_at, published_at, next_attempt_at)
                        VALUES (?, 'Order', ?, ?, 'test.topic', 'SamplePayload', CAST('{}' AS jsonb), ?, 0, 0, ?, ?, ?)
                        """,
                id, UUID.randomUUID(), UUID.randomUUID(), status.name(), time,
                status == OutboxStatus.PUBLISHED ? time : null, time);
        return id;
    }

    private UUID insertInbox(Instant processedAt) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
                        INSERT INTO inbox_message (message_id, correlation_id, event_type, topic, processed_at)
                        VALUES (?, ?, 'SamplePayload', 'test.topic', ?)
                        """,
                id, UUID.randomUUID(), Timestamp.from(processedAt));
        return id;
    }

    private List<UUID> outboxIds() {
        return jdbcTemplate.queryForList("SELECT id FROM outbox_message", UUID.class);
    }

    private List<UUID> inboxIds() {
        return jdbcTemplate.queryForList("SELECT message_id FROM inbox_message", UUID.class);
    }
}
