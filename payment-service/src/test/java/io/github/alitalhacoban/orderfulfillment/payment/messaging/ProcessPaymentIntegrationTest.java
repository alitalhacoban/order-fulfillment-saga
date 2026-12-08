package io.github.alitalhacoban.orderfulfillment.payment.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ProcessPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentCompleted;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentFailed;
import io.github.alitalhacoban.orderfulfillment.payment.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.payment.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.payment.entity.Payment;
import io.github.alitalhacoban.orderfulfillment.payment.entity.PaymentStatus;
import io.github.alitalhacoban.orderfulfillment.payment.repository.InboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.payment.repository.OutboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.payment.repository.PaymentRepository;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Import({TestcontainersConfiguration.class, ProcessPaymentIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "payment.mock.delay=100ms"})
class ProcessPaymentIntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private OutboxMessageRepository outboxMessageRepository;

    @Autowired
    private InboxMessageRepository inboxMessageRepository;

    @Autowired
    private JsonMapper jsonMapper;

    @Test
    void processPaymentCommand_approvedAmount_savesApprovedPaymentAndWritesPaymentCompletedReply() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(UUID.randomUUID(), orderId, new BigDecimal("26.00"));

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.PAYMENT_PAYMENT_COMPLETED_REPLY);
        assertThat(reply.getEventType()).isEqualTo(PaymentCompleted.EVENT_TYPE);
        assertThat(reply.getAggregateType()).isEqualTo("Order");
        assertThat(reply.getAggregateId()).isEqualTo(orderId);
        assertThat(jsonMapper.readValue(reply.getPayload(), PaymentCompleted.class))
                .isEqualTo(new PaymentCompleted(orderId));
        Payment payment = paymentRepository.findByOrderId(orderId).orElseThrow();
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.APPROVED);
        assertThat(payment.getAmount()).isEqualByComparingTo("26.00");
        assertThat(payment.getCurrency()).isEqualTo("EUR");
    }

    @Test
    void processPaymentCommand_declinedAmount_savesDeclinedPaymentAndWritesPaymentFailedReply() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(UUID.randomUUID(), orderId, new BigDecimal("10.01"));

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.PAYMENT_PAYMENT_FAILED_REPLY);
        assertThat(reply.getEventType()).isEqualTo(PaymentFailed.EVENT_TYPE);
        assertThat(jsonMapper.readValue(reply.getPayload(), PaymentFailed.class))
                .isEqualTo(new PaymentFailed(orderId, PaymentFailed.Reason.DECLINED));
        assertThat(paymentRepository.findByOrderId(orderId).orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.DECLINED);
    }

    @Test
    void processPaymentCommand_delayedAmount_writesPaymentCompletedReply() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(UUID.randomUUID(), orderId, new BigDecimal("10.02"));

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.PAYMENT_PAYMENT_COMPLETED_REPLY);
        assertThat(paymentRepository.findByOrderId(orderId).orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.APPROVED);
    }

    @Test
    void processPaymentCommand_duplicateDelivery_processesOnce() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();

        send(messageId, orderId, new BigDecimal("26.00"));
        send(messageId, orderId, new BigDecimal("26.00"));
        UUID markerOrderId = UUID.randomUUID();
        send(UUID.randomUUID(), orderId.toString(), markerOrderId, new BigDecimal("1.00"));

        awaitReplies(markerOrderId, 1);
        assertThat(repliesOf(orderId)).hasSize(1);
        assertThat(inboxMessageRepository.existsById(messageId)).isTrue();
        assertThat(paymentRepository.findByOrderId(orderId)).isPresent();
    }

    @Test
    void processPaymentCommand_resentWithNewMessageId_chargesOnceAndRepliesAgain() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(UUID.randomUUID(), orderId, new BigDecimal("26.00"));
        send(UUID.randomUUID(), orderId, new BigDecimal("26.00"));

        List<OutboxMessage> replies = awaitReplies(orderId, 2);
        assertThat(replies).extracting(OutboxMessage::getTopic)
                .containsOnly(Topics.PAYMENT_PAYMENT_COMPLETED_REPLY);
        assertThat(paymentRepository.findAll())
                .filteredOn(payment -> payment.getOrderId().equals(orderId))
                .hasSize(1);
    }

    private void send(UUID messageId, UUID orderId, BigDecimal amount) throws Exception {
        send(messageId, orderId.toString(), orderId, amount);
    }

    private void send(UUID messageId, String key, UUID orderId, BigDecimal amount) throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                Topics.PAYMENT_PROCESS_PAYMENT_COMMAND, key,
                jsonMapper.writeValueAsString(new ProcessPaymentCommand(orderId, amount, "EUR")));
        header(record, MessageHeaderNames.MESSAGE_ID, messageId.toString());
        header(record, MessageHeaderNames.CORRELATION_ID, orderId.toString());
        header(record, MessageHeaderNames.EVENT_TYPE, ProcessPaymentCommand.EVENT_TYPE);
        header(record, MessageHeaderNames.OCCURRED_AT, Instant.now().toString());
        kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
    }

    private void header(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    private List<OutboxMessage> awaitReplies(UUID orderId, int expectedCount) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        List<OutboxMessage> replies = repliesOf(orderId);
        while (replies.size() < expectedCount && System.nanoTime() < deadline) {
            Thread.sleep(100);
            replies = repliesOf(orderId);
        }
        assertThat(replies).hasSize(expectedCount);
        return replies;
    }

    private List<OutboxMessage> repliesOf(UUID orderId) {
        return outboxMessageRepository.findAll().stream()
                .filter(message -> message.getCorrelationId().equals(orderId))
                .toList();
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class TopicConfiguration {

        @Bean
        NewTopic processPaymentCommandTopic() {
            return TopicBuilder.name(Topics.PAYMENT_PROCESS_PAYMENT_COMMAND).partitions(3).replicas(1).build();
        }
    }
}
