package io.github.alitalhacoban.orderfulfillment.notification.messaging;

import io.github.alitalhacoban.orderfulfillment.notification.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.notification.config.MessageCleanupProperties;
import io.github.alitalhacoban.orderfulfillment.notification.repository.InboxMessageRepository;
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
@SpringBootTest(properties = "message.cleanup.enabled=false")
class MessageCleanupIntegrationTest {

    private static final Instant NOW = Instant.now().truncatedTo(ChronoUnit.MICROS);
    private static final Duration RETENTION = Duration.ofDays(7);
    private static final Instant EXPIRED = NOW.minus(RETENTION).minusSeconds(60);
    private static final Instant RECENT = NOW.minus(RETENTION).plusSeconds(60);

    @Autowired
    private InboxMessageRepository inboxMessageRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @BeforeEach
    void setUp() {
        inboxMessageRepository.deleteAll();
    }

    @Test
    void deleteExpiredMessages_expiredAndRecentRecords_deletesOnlyExpired() {
        UUID expiredInbox = insertInbox(EXPIRED);
        UUID recentInbox = insertInbox(RECENT);

        runCleanup(100);

        assertThat(inboxIds()).containsExactly(recentInbox).doesNotContain(expiredInbox);
    }

    @Test
    void deleteExpiredMessages_moreExpiredThanBatchSize_deletesOnlyBatchSize() {
        for (int i = 0; i < 3; i++) {
            insertInbox(EXPIRED);
        }

        runCleanup(2);

        assertThat(inboxIds()).hasSize(1);
    }

    private void runCleanup(int batchSize) {
        MessageCleanupJob job = new MessageCleanupJob(
                inboxMessageRepository,
                new MessageCleanupProperties(RETENTION, batchSize),
                Clock.fixed(NOW, ZoneOffset.UTC));
        transactionTemplate.executeWithoutResult(status -> job.deleteExpiredMessages());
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

    private List<UUID> inboxIds() {
        return jdbcTemplate.queryForList("SELECT message_id FROM inbox_message", UUID.class);
    }
}
