package io.github.alitalhacoban.orderfulfillment.payment.service;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ProcessPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.RefundPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentCompleted;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefundFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefunded;
import io.github.alitalhacoban.orderfulfillment.payment.entity.Payment;
import io.github.alitalhacoban.orderfulfillment.payment.entity.PaymentStatus;
import io.github.alitalhacoban.orderfulfillment.payment.exception.InvalidMessageException;
import io.github.alitalhacoban.orderfulfillment.payment.messaging.OutboxWriter;
import io.github.alitalhacoban.orderfulfillment.payment.repository.PaymentRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-08T10:15:30Z");
    private static final UUID ORDER_ID = UUID.randomUUID();
    private static final UUID CORRELATION_ID = UUID.randomUUID();
    private static final BigDecimal AMOUNT = new BigDecimal("26.00");

    @Mock
    private PaymentRepository paymentRepository;

    @Mock
    private MockPaymentProvider paymentProvider;

    @Mock
    private OutboxWriter outboxWriter;

    private PaymentService paymentService;

    @BeforeEach
    void setUp() {
        paymentService = new PaymentService(
                paymentRepository, paymentProvider, outboxWriter, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void process_approvedCharge_savesApprovedPaymentAndWritesPaymentCompletedReply() {
        when(paymentRepository.findByOrderId(ORDER_ID)).thenReturn(Optional.empty());
        when(paymentProvider.charge(ORDER_ID, AMOUNT)).thenReturn(MockPaymentProvider.Outcome.APPROVED);
        when(paymentRepository.save(any(Payment.class))).thenAnswer(invocation -> invocation.getArgument(0));

        paymentService.process(processEnvelope(new ProcessPaymentCommand(ORDER_ID, AMOUNT, "EUR")));

        Payment saved = captureSavedPayment();
        assertThat(saved.getOrderId()).isEqualTo(ORDER_ID);
        assertThat(saved.getAmount()).isEqualByComparingTo(AMOUNT);
        assertThat(saved.getCurrency()).isEqualTo("EUR");
        assertThat(saved.getStatus()).isEqualTo(PaymentStatus.APPROVED);
        assertThat(saved.getCreatedAt()).isEqualTo(NOW);
        MessageEnvelope<?> reply = captureReply(Topics.PAYMENT_PAYMENT_COMPLETED_REPLY);
        assertThat(reply.metadata().eventType()).isEqualTo(PaymentCompleted.EVENT_TYPE);
        assertThat(reply.payload()).isEqualTo(new PaymentCompleted(ORDER_ID));
    }

    @Test
    void process_declinedCharge_savesDeclinedPaymentAndWritesPaymentFailedReply() {
        when(paymentRepository.findByOrderId(ORDER_ID)).thenReturn(Optional.empty());
        when(paymentProvider.charge(ORDER_ID, AMOUNT)).thenReturn(MockPaymentProvider.Outcome.DECLINED);
        when(paymentRepository.save(any(Payment.class))).thenAnswer(invocation -> invocation.getArgument(0));

        paymentService.process(processEnvelope(new ProcessPaymentCommand(ORDER_ID, AMOUNT, "EUR")));

        assertThat(captureSavedPayment().getStatus()).isEqualTo(PaymentStatus.DECLINED);
        MessageEnvelope<?> reply = captureReply(Topics.PAYMENT_PAYMENT_FAILED_REPLY);
        assertThat(reply.metadata().eventType()).isEqualTo(PaymentFailed.EVENT_TYPE);
        assertThat(reply.payload()).isEqualTo(new PaymentFailed(ORDER_ID, PaymentFailed.Reason.DECLINED));
    }

    @ParameterizedTest
    @EnumSource(value = PaymentStatus.class, names = {"APPROVED", "REFUNDED"})
    void process_existingSuccessfulPayment_repliesPaymentCompletedWithoutCharging(PaymentStatus status) {
        when(paymentRepository.findByOrderId(ORDER_ID)).thenReturn(Optional.of(payment(status)));

        paymentService.process(processEnvelope(new ProcessPaymentCommand(ORDER_ID, AMOUNT, "EUR")));

        verifyNoInteractions(paymentProvider);
        verify(paymentRepository, never()).save(any());
        assertThat(captureReply(Topics.PAYMENT_PAYMENT_COMPLETED_REPLY).payload())
                .isEqualTo(new PaymentCompleted(ORDER_ID));
    }

    @Test
    void process_existingDeclinedPayment_repliesPaymentFailedWithoutCharging() {
        when(paymentRepository.findByOrderId(ORDER_ID)).thenReturn(Optional.of(payment(PaymentStatus.DECLINED)));

        paymentService.process(processEnvelope(new ProcessPaymentCommand(ORDER_ID, AMOUNT, "EUR")));

        verifyNoInteractions(paymentProvider);
        verify(paymentRepository, never()).save(any());
        assertThat(captureReply(Topics.PAYMENT_PAYMENT_FAILED_REPLY).payload())
                .isEqualTo(new PaymentFailed(ORDER_ID, PaymentFailed.Reason.DECLINED));
    }

    @ParameterizedTest
    @MethodSource("invalidProcessCommands")
    void process_invalidCommand_throwsInvalidMessageException(ProcessPaymentCommand command) {
        assertThatThrownBy(() -> paymentService.process(processEnvelope(command)))
                .isInstanceOf(InvalidMessageException.class);

        verifyNoInteractions(paymentRepository, paymentProvider, outboxWriter);
    }

    static Stream<Arguments> invalidProcessCommands() {
        return Stream.of(
                Arguments.of(new ProcessPaymentCommand(null, AMOUNT, "EUR")),
                Arguments.of(new ProcessPaymentCommand(ORDER_ID, null, "EUR")),
                Arguments.of(new ProcessPaymentCommand(ORDER_ID, AMOUNT, null)),
                Arguments.of(new ProcessPaymentCommand(ORDER_ID, BigDecimal.ZERO, "EUR")),
                Arguments.of(new ProcessPaymentCommand(ORDER_ID, new BigDecimal("-1.00"), "EUR")),
                Arguments.of(new ProcessPaymentCommand(ORDER_ID, new BigDecimal("1.001"), "EUR")),
                Arguments.of(new ProcessPaymentCommand(ORDER_ID, AMOUNT, "eur")),
                Arguments.of(new ProcessPaymentCommand(ORDER_ID, AMOUNT, "EURO")));
    }

    @Test
    void refund_approvedPayment_marksRefundedAndWritesPaymentRefundedReply() {
        Payment payment = payment(PaymentStatus.APPROVED);
        when(paymentRepository.findWithLockByOrderId(ORDER_ID)).thenReturn(Optional.of(payment));
        when(paymentProvider.refund(ORDER_ID, AMOUNT)).thenReturn(MockPaymentProvider.Outcome.APPROVED);

        paymentService.refund(refundEnvelope(ORDER_ID));

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        assertThat(payment.getRefundedAt()).isEqualTo(NOW);
        MessageEnvelope<?> reply = captureReply(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY);
        assertThat(reply.metadata().eventType()).isEqualTo(PaymentRefunded.EVENT_TYPE);
        assertThat(reply.payload()).isEqualTo(new PaymentRefunded(ORDER_ID));
    }

    @Test
    void refund_providerDeclines_keepsApprovedAndWritesPaymentRefundFailedReply() {
        Payment payment = payment(PaymentStatus.APPROVED);
        when(paymentRepository.findWithLockByOrderId(ORDER_ID)).thenReturn(Optional.of(payment));
        when(paymentProvider.refund(ORDER_ID, AMOUNT)).thenReturn(MockPaymentProvider.Outcome.DECLINED);

        paymentService.refund(refundEnvelope(ORDER_ID));

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.APPROVED);
        assertThat(payment.getRefundedAt()).isNull();
        MessageEnvelope<?> reply = captureReply(Topics.PAYMENT_PAYMENT_REFUND_FAILED_REPLY);
        assertThat(reply.metadata().eventType()).isEqualTo(PaymentRefundFailed.EVENT_TYPE);
        assertThat(reply.payload()).isEqualTo(new PaymentRefundFailed(ORDER_ID, PaymentRefundFailed.Reason.DECLINED));
    }

    @ParameterizedTest
    @EnumSource(value = PaymentStatus.class, names = {"DECLINED", "REFUNDED"})
    void refund_paymentNotApproved_writesPaymentRefundedReplyWithoutProvider(PaymentStatus status) {
        Payment payment = payment(status);
        when(paymentRepository.findWithLockByOrderId(ORDER_ID)).thenReturn(Optional.of(payment));

        paymentService.refund(refundEnvelope(ORDER_ID));

        verifyNoInteractions(paymentProvider);
        assertThat(payment.getStatus()).isEqualTo(status);
        assertThat(captureReply(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY).payload())
                .isEqualTo(new PaymentRefunded(ORDER_ID));
    }

    @Test
    void refund_noPayment_writesPaymentRefundedReplyWithoutProvider() {
        when(paymentRepository.findWithLockByOrderId(ORDER_ID)).thenReturn(Optional.empty());

        paymentService.refund(refundEnvelope(ORDER_ID));

        verifyNoInteractions(paymentProvider);
        assertThat(captureReply(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY).payload())
                .isEqualTo(new PaymentRefunded(ORDER_ID));
    }

    @Test
    void refund_nullOrderId_throwsInvalidMessageException() {
        assertThatThrownBy(() -> paymentService.refund(refundEnvelope(null)))
                .isInstanceOf(InvalidMessageException.class);

        verifyNoInteractions(paymentRepository, paymentProvider, outboxWriter);
    }

    private Payment payment(PaymentStatus status) {
        return Payment.create(ORDER_ID, AMOUNT, "EUR", status, NOW.minusSeconds(60));
    }

    private Payment captureSavedPayment() {
        ArgumentCaptor<Payment> captor = ArgumentCaptor.forClass(Payment.class);
        verify(paymentRepository).save(captor.capture());
        return captor.getValue();
    }

    private MessageEnvelope<?> captureReply(String topic) {
        ArgumentCaptor<MessageEnvelope<?>> captor = ArgumentCaptor.captor();
        verify(outboxWriter).save(eq(topic), eq("Order"), eq(ORDER_ID), captor.capture());
        MessageEnvelope<?> reply = captor.getValue();
        assertThat(reply.metadata().correlationId()).isEqualTo(CORRELATION_ID);
        assertThat(reply.metadata().occurredAt()).isEqualTo(NOW);
        return reply;
    }

    private MessageEnvelope<ProcessPaymentCommand> processEnvelope(ProcessPaymentCommand command) {
        MessageMetadata metadata = new MessageMetadata(
                UUID.randomUUID(), CORRELATION_ID, ProcessPaymentCommand.EVENT_TYPE, NOW);
        return new MessageEnvelope<>(metadata, command);
    }

    private MessageEnvelope<RefundPaymentCommand> refundEnvelope(UUID orderId) {
        MessageMetadata metadata = new MessageMetadata(
                UUID.randomUUID(), CORRELATION_ID, RefundPaymentCommand.EVENT_TYPE, NOW);
        return new MessageEnvelope<>(metadata, new RefundPaymentCommand(orderId));
    }
}
