package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.inventory.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.inventory.config.OutboxPublisherProperties;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxStatus;
import io.github.alitalhacoban.orderfulfillment.inventory.mapper.OutboxRecordMapper;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.OutboxMessageRepository;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class OutboxIntegrationTest {

    @Autowired
    private OutboxWriter outboxWriter;

    @Autowired
    private OutboxMessageRepository outboxMessageRepository;

    @Autowired
    private OutboxRecordMapper outboxRecordMapper;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private OutboxPublisherProperties properties;

    @Autowired
    private Clock clock;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private KafkaContainer kafkaContainer;

    @Autowired
    private JsonMapper jsonMapper;

    private OutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        outboxMessageRepository.deleteAll();
        publisher = new OutboxPublisher(
                outboxMessageRepository, outboxRecordMapper, kafkaTemplate, properties, clock);
    }

    @Test
    void liquibase_onStartup_createsOutboxMessageTable() {
        List<String> columns = jdbcTemplate.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'outbox_message'",
                String.class);

        assertThat(columns).containsExactlyInAnyOrder(
                "id", "aggregate_type", "aggregate_id", "correlation_id", "topic", "event_type", "payload",
                "status", "attempt_count", "last_error", "version", "created_at", "published_at", "next_attempt_at");
    }

    @Test
    void save_newMessage_persistsSameInstanceWithInitialVersion() {
        OutboxMessage message = new OutboxMessage();
        message.setId(UUID.randomUUID());
        message.setAggregateType("Order");
        message.setAggregateId(UUID.randomUUID());
        message.setCorrelationId(UUID.randomUUID());
        message.setTopic("test.topic");
        message.setEventType("SamplePayload");
        message.setPayload("{}");
        message.setStatus(OutboxStatus.PENDING);
        message.setCreatedAt(Instant.now());
        message.setNextAttemptAt(Instant.now());

        OutboxMessage saved = outboxMessageRepository.saveAndFlush(message);

        assertThat(saved).isSameAs(message);
        assertThat(saved.getVersion()).isZero();
    }

    @Test
    void save_withoutTransaction_throwsIllegalTransactionState() {
        MessageEnvelope<SamplePayload> envelope = envelope(UUID.randomUUID());

        assertThatThrownBy(() -> outboxWriter.save("test.topic", "Order", UUID.randomUUID(), envelope))
                .isInstanceOf(IllegalTransactionStateException.class);
        assertThat(outboxMessageRepository.count()).isZero();
    }

    @Test
    void publishPendingMessages_pendingMessage_deliversToKafkaAndMarksPublished() throws Exception {
        String topic = "test.outbox-" + UUID.randomUUID() + ".event.v1";
        createTopic(topic);
        UUID aggregateId = UUID.randomUUID();
        MessageEnvelope<SamplePayload> envelope = envelope(aggregateId);
        transactionTemplate.executeWithoutResult(
                status -> outboxWriter.save(topic, "Order", aggregateId, envelope));

        transactionTemplate.executeWithoutResult(status -> publisher.publishPendingMessages());

        OutboxMessage stored = outboxMessageRepository.findById(envelope.metadata().messageId()).orElseThrow();
        assertThat(stored.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(stored.getPublishedAt()).isNotNull();
        assertThat(stored.getAttemptCount()).isZero();

        ConsumerRecord<String, String> record = consumeSingleRecord(topic);
        MessageMetadata metadata = envelope.metadata();
        assertThat(record.key()).isEqualTo(aggregateId.toString());
        assertThat(jsonMapper.readTree(record.value()))
                .isEqualTo(jsonMapper.readTree("{\"name\":\"abc\",\"quantity\":3}"));
        assertThat(header(record, MessageHeaderNames.MESSAGE_ID)).isEqualTo(metadata.messageId().toString());
        assertThat(header(record, MessageHeaderNames.CORRELATION_ID)).isEqualTo(metadata.correlationId().toString());
        assertThat(header(record, MessageHeaderNames.EVENT_TYPE)).isEqualTo("SamplePayload");
        assertThat(header(record, MessageHeaderNames.OCCURRED_AT)).isEqualTo(metadata.occurredAt().toString());
    }

    @Test
    void findPendingForUpdate_rowsLockedByOtherTransaction_skipsLockedRows() throws Exception {
        MessageEnvelope<SamplePayload> first = envelope(UUID.randomUUID());
        MessageEnvelope<SamplePayload> second = envelope(UUID.randomUUID());
        transactionTemplate.executeWithoutResult(status -> {
            outboxWriter.save("test.topic", "Order", UUID.randomUUID(), first);
            outboxWriter.save("test.topic", "Order", UUID.randomUUID(), second);
        });
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch released = new CountDownLatch(1);

        CompletableFuture<List<UUID>> lockingTransaction = CompletableFuture.supplyAsync(() ->
                transactionTemplate.execute(status -> {
                    List<UUID> ids = ids(outboxMessageRepository.findPendingForUpdate(Instant.now(clock), 1));
                    locked.countDown();
                    await(released);
                    return ids;
                }));
        assertThat(locked.await(10, TimeUnit.SECONDS)).isTrue();

        List<UUID> visibleToSecondTransaction = transactionTemplate.execute(
                status -> ids(outboxMessageRepository.findPendingForUpdate(Instant.now(clock), 10)));
        released.countDown();
        List<UUID> lockedByFirstTransaction = lockingTransaction.get(10, TimeUnit.SECONDS);

        assertThat(lockedByFirstTransaction).containsExactly(first.metadata().messageId());
        assertThat(visibleToSecondTransaction).containsExactly(second.metadata().messageId());
    }

    @Test
    void findPendingForUpdate_nextAttemptInFuture_skipsMessage() {
        MessageEnvelope<SamplePayload> due = envelope(UUID.randomUUID());
        MessageEnvelope<SamplePayload> delayed = envelope(UUID.randomUUID());
        transactionTemplate.executeWithoutResult(status -> {
            outboxWriter.save("test.topic", "Order", UUID.randomUUID(), due);
            outboxWriter.save("test.topic", "Order", UUID.randomUUID(), delayed)
                    .setNextAttemptAt(Instant.now(clock).plusSeconds(60));
        });

        List<UUID> pending = transactionTemplate.execute(
                status -> ids(outboxMessageRepository.findPendingForUpdate(Instant.now(clock), 10)));

        assertThat(pending).containsExactly(due.metadata().messageId());
    }

    private MessageEnvelope<SamplePayload> envelope(UUID correlationId) {
        MessageMetadata metadata = new MessageMetadata(
                UUID.randomUUID(),
                correlationId,
                "SamplePayload",
                Instant.now().truncatedTo(ChronoUnit.MICROS));
        return new MessageEnvelope<>(metadata, new SamplePayload("abc", 3));
    }

    private void createTopic(String topic) throws Exception {
        try (Admin admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }
    }

    private ConsumerRecord<String, String> consumeSingleRecord(String topic) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "outbox-test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of(topic));
            List<ConsumerRecord<String, String>> received = new ArrayList<>();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (received.isEmpty() && System.nanoTime() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                records.forEach(received::add);
            }
            assertThat(received).hasSize(1);
            return received.getFirst();
        }
    }

    private String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private List<UUID> ids(List<OutboxMessage> messages) {
        return messages.stream().map(OutboxMessage::getId).toList();
    }

    private void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private record SamplePayload(String name, int quantity) {
    }
}
