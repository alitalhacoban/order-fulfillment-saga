package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.inventory.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.InboxMessage;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.InboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.OutboxMessageRepository;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Import({TestcontainersConfiguration.class, InboxIntegrationTest.ListenerConfiguration.class})
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class InboxIntegrationTest {

    private static final String TOPIC = "test.inbox-sample.reply.v1";
    private static final String LISTENER_TOPIC = "test.inbox-listener.reply.v1";
    private static final String COMMAND_TOPIC = "test.inbox-follow-up.command.v1";

    @Autowired
    private InboxProcessor inboxProcessor;

    @Autowired
    private InboxMessageRepository inboxMessageRepository;

    @Autowired
    private OutboxMessageRepository outboxMessageRepository;

    @Autowired
    private OutboxWriter outboxWriter;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private Clock clock;

    @Autowired
    private SampleListener sampleListener;

    @BeforeEach
    void setUp() {
        inboxMessageRepository.deleteAll();
        outboxMessageRepository.deleteAll();
    }

    @Test
    void liquibase_onStartup_createsInboxMessageTable() {
        List<String> columns = jdbcTemplate.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'inbox_message'",
                String.class);

        assertThat(columns).containsExactlyInAnyOrder(
                "message_id", "correlation_id", "event_type", "topic", "processed_at");
    }

    @Test
    void process_newMessage_persistsInboxRecord() {
        UUID messageId = UUID.randomUUID();
        UUID correlationId = UUID.randomUUID();
        AtomicInteger handled = new AtomicInteger();

        boolean processed = inboxProcessor.process(
                record(messageId, correlationId), SamplePayload.class, envelope -> handled.incrementAndGet());

        assertThat(processed).isTrue();
        assertThat(handled).hasValue(1);
        InboxMessage stored = inboxMessageRepository.findById(messageId).orElseThrow();
        assertThat(stored.getCorrelationId()).isEqualTo(correlationId);
        assertThat(stored.getEventType()).isEqualTo("SamplePayload");
        assertThat(stored.getTopic()).isEqualTo(TOPIC);
        assertThat(stored.getProcessedAt()).isNotNull();
    }

    @Test
    void process_duplicateMessage_invokesHandlerOnce() {
        ConsumerRecord<String, String> record = record(UUID.randomUUID(), UUID.randomUUID());
        AtomicInteger handled = new AtomicInteger();

        boolean first = inboxProcessor.process(record, SamplePayload.class, envelope -> handled.incrementAndGet());
        boolean second = inboxProcessor.process(record, SamplePayload.class, envelope -> handled.incrementAndGet());

        assertThat(first).isTrue();
        assertThat(second).isFalse();
        assertThat(handled).hasValue(1);
        assertThat(inboxMessageRepository.count()).isEqualTo(1);
    }

    @Test
    void process_handlerThrows_rollsBackInboxRecord() {
        ConsumerRecord<String, String> record = record(UUID.randomUUID(), UUID.randomUUID());

        assertThatThrownBy(() -> inboxProcessor.process(record, SamplePayload.class, envelope -> {
            throw new IllegalStateException("handler failure");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(inboxMessageRepository.count()).isZero();

        boolean redelivered = inboxProcessor.process(record, SamplePayload.class, envelope -> {
        });

        assertThat(redelivered).isTrue();
        assertThat(inboxMessageRepository.count()).isEqualTo(1);
    }

    @Test
    void process_handlerWritesOutbox_commitsBothAtomically() {
        UUID messageId = UUID.randomUUID();
        UUID correlationId = UUID.randomUUID();

        inboxProcessor.process(record(messageId, correlationId), SamplePayload.class, this::writeFollowUpCommand);

        assertThat(inboxMessageRepository.existsById(messageId)).isTrue();
        List<OutboxMessage> outbox = outboxMessageRepository.findAll();
        assertThat(outbox).hasSize(1);
        assertThat(outbox.getFirst().getCorrelationId()).isEqualTo(correlationId);
    }

    @Test
    void process_handlerFailsAfterWritingOutbox_rollsBackBoth() {
        ConsumerRecord<String, String> record = record(UUID.randomUUID(), UUID.randomUUID());

        assertThatThrownBy(() -> inboxProcessor.process(record, SamplePayload.class, envelope -> {
            writeFollowUpCommand(envelope);
            throw new IllegalStateException("handler failure");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(inboxMessageRepository.count()).isZero();
        assertThat(outboxMessageRepository.count()).isZero();
    }

    @Test
    void process_concurrentDuplicates_invokesHandlerOnce() throws Exception {
        ConsumerRecord<String, String> record = record(UUID.randomUUID(), UUID.randomUUID());
        AtomicInteger handled = new AtomicInteger();
        CountDownLatch firstInserted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);

        CompletableFuture<Boolean> first = CompletableFuture.supplyAsync(() ->
                inboxProcessor.process(record, SamplePayload.class, envelope -> {
                    handled.incrementAndGet();
                    firstInserted.countDown();
                    await(releaseFirst);
                }));
        assertThat(firstInserted.await(10, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Boolean> second = CompletableFuture.supplyAsync(() ->
                inboxProcessor.process(record, SamplePayload.class, envelope -> handled.incrementAndGet()));
        assertThat(second).failsWithin(Duration.ofMillis(500))
                .withThrowableOfType(TimeoutException.class);
        releaseFirst.countDown();

        assertThat(first.get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(second.get(10, TimeUnit.SECONDS)).isFalse();
        assertThat(handled).hasValue(1);
        assertThat(inboxMessageRepository.count()).isEqualTo(1);
    }

    @Test
    void kafkaListener_duplicateDelivery_processesOnce() throws Exception {
        UUID messageId = UUID.randomUUID();
        UUID correlationId = UUID.randomUUID();
        ProducerRecord<String, String> producerRecord = new ProducerRecord<>(
                LISTENER_TOPIC, correlationId.toString(), "{\"name\":\"abc\",\"quantity\":3}");
        headers(messageId, correlationId).forEach(header ->
                producerRecord.headers().add(header.name(), header.value().getBytes(StandardCharsets.UTF_8)));

        kafkaTemplate.send(producerRecord).get(10, TimeUnit.SECONDS);
        kafkaTemplate.send(producerRecord).get(10, TimeUnit.SECONDS);

        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (sampleListener.deliveries(messageId) < 2 && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        assertThat(sampleListener.deliveries(messageId)).isEqualTo(2);
        assertThat(inboxMessageRepository.existsById(messageId)).isTrue();
        assertThat(outboxMessageRepository.findAll())
                .filteredOn(message -> message.getCorrelationId().equals(correlationId))
                .hasSize(1);
    }

    private void writeFollowUpCommand(MessageEnvelope<SamplePayload> envelope) {
        UUID correlationId = envelope.metadata().correlationId();
        MessageMetadata metadata = MessageMetadata.create(correlationId, "SampleFollowUpCommand", clock);
        outboxWriter.save(COMMAND_TOPIC, "Order", correlationId, new MessageEnvelope<>(metadata, envelope.payload()));
    }

    private ConsumerRecord<String, String> record(UUID messageId, UUID correlationId) {
        ConsumerRecord<String, String> record =
                new ConsumerRecord<>(TOPIC, 0, 0L, correlationId.toString(), "{\"name\":\"abc\",\"quantity\":3}");
        headers(messageId, correlationId).forEach(header ->
                record.headers().add(header.name(), header.value().getBytes(StandardCharsets.UTF_8)));
        return record;
    }

    private static List<SampleHeader> headers(UUID messageId, UUID correlationId) {
        return List.of(
                new SampleHeader(MessageHeaderNames.MESSAGE_ID, messageId.toString()),
                new SampleHeader(MessageHeaderNames.CORRELATION_ID, correlationId.toString()),
                new SampleHeader(MessageHeaderNames.EVENT_TYPE, "SamplePayload"),
                new SampleHeader(MessageHeaderNames.OCCURRED_AT,
                        Instant.now().truncatedTo(ChronoUnit.MICROS).toString()));
    }

    private void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    record SamplePayload(String name, int quantity) {
    }

    private record SampleHeader(String name, String value) {
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class ListenerConfiguration {

        @Bean
        NewTopic inboxListenerTopic() {
            return new NewTopic(LISTENER_TOPIC, 1, (short) 1);
        }

        @Bean
        SampleListener sampleListener(InboxProcessor inboxProcessor, OutboxWriter outboxWriter, Clock clock) {
            return new SampleListener(inboxProcessor, outboxWriter, clock);
        }
    }

    static class SampleListener {

        private final InboxProcessor inboxProcessor;
        private final OutboxWriter outboxWriter;
        private final Clock clock;
        private final Map<UUID, AtomicInteger> deliveries = new ConcurrentHashMap<>();

        SampleListener(InboxProcessor inboxProcessor, OutboxWriter outboxWriter, Clock clock) {
            this.inboxProcessor = inboxProcessor;
            this.outboxWriter = outboxWriter;
            this.clock = clock;
        }

        @KafkaListener(topics = LISTENER_TOPIC)
        void onMessage(ConsumerRecord<String, String> record) {
            inboxProcessor.process(record, SamplePayload.class, envelope -> {
                UUID correlationId = envelope.metadata().correlationId();
                MessageMetadata metadata = MessageMetadata.create(correlationId, "SampleFollowUpCommand", clock);
                outboxWriter.save(COMMAND_TOPIC, "Order", correlationId,
                        new MessageEnvelope<>(metadata, envelope.payload()));
            });
            UUID messageId = UUID.fromString(new String(
                    record.headers().lastHeader(MessageHeaderNames.MESSAGE_ID).value(), StandardCharsets.UTF_8));
            deliveries.computeIfAbsent(messageId, id -> new AtomicInteger()).incrementAndGet();
        }

        int deliveries(UUID messageId) {
            AtomicInteger count = deliveries.get(messageId);
            return count == null ? 0 : count.get();
        }
    }
}
