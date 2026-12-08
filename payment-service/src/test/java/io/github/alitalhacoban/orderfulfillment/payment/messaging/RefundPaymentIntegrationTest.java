package io.github.alitalhacoban.orderfulfillment.payment.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.RefundPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefundFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefunded;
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
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Import({TestcontainersConfiguration.class, RefundPaymentIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class RefundPaymentIntegrationTest {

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
    void refundPaymentCommand_approvedPayment_marksRefundedAndWritesPaymentRefundedReply() throws Exception {
        UUID orderId = createPayment(new BigDecimal("26.00"), PaymentStatus.APPROVED);

        send(UUID.randomUUID(), orderId);

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY);
        assertThat(reply.getEventType()).isEqualTo(PaymentRefunded.EVENT_TYPE);
        assertThat(reply.getAggregateType()).isEqualTo("Order");
        assertThat(reply.getAggregateId()).isEqualTo(orderId);
        assertThat(jsonMapper.readValue(reply.getPayload(), PaymentRefunded.class))
                .isEqualTo(new PaymentRefunded(orderId));
        Payment payment = paymentRepository.findByOrderId(orderId).orElseThrow();
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        assertThat(payment.getRefundedAt()).isNotNull();
    }

    @Test
    void refundPaymentCommand_refundDeclinedAmount_keepsApprovedAndWritesPaymentRefundFailedReply() throws Exception {
        UUID orderId = createPayment(new BigDecimal("10.03"), PaymentStatus.APPROVED);

        send(UUID.randomUUID(), orderId);

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.PAYMENT_PAYMENT_REFUND_FAILED_REPLY);
        assertThat(reply.getEventType()).isEqualTo(PaymentRefundFailed.EVENT_TYPE);
        assertThat(jsonMapper.readValue(reply.getPayload(), PaymentRefundFailed.class))
                .isEqualTo(new PaymentRefundFailed(orderId, PaymentRefundFailed.Reason.DECLINED));
        Payment payment = paymentRepository.findByOrderId(orderId).orElseThrow();
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.APPROVED);
        assertThat(payment.getRefundedAt()).isNull();
    }

    @Test
    void refundPaymentCommand_duplicateDelivery_refundsOnce() throws Exception {
        UUID orderId = createPayment(new BigDecimal("26.00"), PaymentStatus.APPROVED);
        UUID messageId = UUID.randomUUID();

        send(messageId, orderId);
        send(messageId, orderId);
        UUID markerOrderId = UUID.randomUUID();
        send(UUID.randomUUID(), orderId.toString(), markerOrderId);

        awaitReplies(markerOrderId, 1);
        assertThat(repliesOf(orderId)).hasSize(1);
        assertThat(inboxMessageRepository.existsById(messageId)).isTrue();
        assertThat(paymentRepository.findByOrderId(orderId).orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.REFUNDED);
    }

    @Test
    void refundPaymentCommand_resentWithNewMessageId_repliesRefundedAgain() throws Exception {
        UUID orderId = createPayment(new BigDecimal("26.00"), PaymentStatus.APPROVED);

        send(UUID.randomUUID(), orderId);
        send(UUID.randomUUID(), orderId);

        List<OutboxMessage> replies = awaitReplies(orderId, 2);
        assertThat(replies).extracting(OutboxMessage::getTopic)
                .containsOnly(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY);
        assertThat(paymentRepository.findByOrderId(orderId).orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.REFUNDED);
    }

    @Test
    void refundPaymentCommand_unknownOrder_writesPaymentRefundedReply() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(UUID.randomUUID(), orderId);

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY);
        assertThat(paymentRepository.findByOrderId(orderId)).isEmpty();
    }

    @Test
    void refundPaymentCommand_declinedPayment_writesPaymentRefundedReplyAndKeepsDeclined() throws Exception {
        UUID orderId = createPayment(new BigDecimal("10.01"), PaymentStatus.DECLINED);

        send(UUID.randomUUID(), orderId);

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY);
        assertThat(paymentRepository.findByOrderId(orderId).orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.DECLINED);
    }

    private UUID createPayment(BigDecimal amount, PaymentStatus status) {
        UUID orderId = UUID.randomUUID();
        paymentRepository.save(Payment.create(
                orderId, amount, "EUR", status, Instant.now().truncatedTo(ChronoUnit.MICROS)));
        return orderId;
    }

    private void send(UUID messageId, UUID orderId) throws Exception {
        send(messageId, orderId.toString(), orderId);
    }

    private void send(UUID messageId, String key, UUID orderId) throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                Topics.PAYMENT_REFUND_PAYMENT_COMMAND, key,
                jsonMapper.writeValueAsString(new RefundPaymentCommand(orderId)));
        header(record, MessageHeaderNames.MESSAGE_ID, messageId.toString());
        header(record, MessageHeaderNames.CORRELATION_ID, orderId.toString());
        header(record, MessageHeaderNames.EVENT_TYPE, RefundPaymentCommand.EVENT_TYPE);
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
        NewTopic refundPaymentCommandTopic() {
            return TopicBuilder.name(Topics.PAYMENT_REFUND_PAYMENT_COMMAND).partitions(3).replicas(1).build();
        }
    }
}
