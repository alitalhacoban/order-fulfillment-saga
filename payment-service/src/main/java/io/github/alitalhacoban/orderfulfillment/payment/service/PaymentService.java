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
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentService {

    static final String AGGREGATE_TYPE = "Order";

    private static final Pattern CURRENCY = Pattern.compile("^[A-Z]{3}$");
    private static final int MAX_AMOUNT_SCALE = 2;

    private final PaymentRepository paymentRepository;
    private final MockPaymentProvider paymentProvider;
    private final OutboxWriter outboxWriter;
    private final Clock clock;

    @Transactional
    public void process(MessageEnvelope<ProcessPaymentCommand> envelope) {
        ProcessPaymentCommand command = envelope.payload();
        validate(command);

        Optional<Payment> existing = paymentRepository.findByOrderId(command.orderId());
        existing.ifPresent(payment -> log.info("Payment already processed for order id={} status={}",
                command.orderId(), payment.getStatus()));
        Payment payment = existing.orElseGet(() -> charge(command));

        if (payment.getStatus() == PaymentStatus.DECLINED) {
            reply(envelope, command.orderId(), Topics.PAYMENT_PAYMENT_FAILED_REPLY, PaymentFailed.EVENT_TYPE,
                    new PaymentFailed(command.orderId(), PaymentFailed.Reason.DECLINED));
        } else {
            reply(envelope, command.orderId(), Topics.PAYMENT_PAYMENT_COMPLETED_REPLY, PaymentCompleted.EVENT_TYPE,
                    new PaymentCompleted(command.orderId()));
        }
    }

    @Transactional
    public void refund(MessageEnvelope<RefundPaymentCommand> envelope) {
        UUID orderId = envelope.payload().orderId();
        if (orderId == null) {
            throw new InvalidMessageException("RefundPaymentCommand requires orderId");
        }

        Optional<Payment> refundable = paymentRepository.findWithLockByOrderId(orderId)
                .filter(payment -> payment.getStatus() == PaymentStatus.APPROVED);
        if (refundable.isEmpty()) {
            log.info("No approved payment to refund for order id={}", orderId);
            replyRefunded(envelope, orderId);
            return;
        }

        Payment payment = refundable.get();
        if (paymentProvider.refund(orderId, payment.getAmount()) == MockPaymentProvider.Outcome.DECLINED) {
            log.info("Refund declined for order id={}", orderId);
            reply(envelope, orderId, Topics.PAYMENT_PAYMENT_REFUND_FAILED_REPLY, PaymentRefundFailed.EVENT_TYPE,
                    new PaymentRefundFailed(orderId, PaymentRefundFailed.Reason.DECLINED));
            return;
        }
        payment.refund(Instant.now(clock));
        log.info("Refunded payment for order id={}", orderId);
        replyRefunded(envelope, orderId);
    }

    private Payment charge(ProcessPaymentCommand command) {
        MockPaymentProvider.Outcome outcome = paymentProvider.charge(command.orderId(), command.amount());
        PaymentStatus status = outcome == MockPaymentProvider.Outcome.APPROVED
                ? PaymentStatus.APPROVED
                : PaymentStatus.DECLINED;
        log.info("Payment {} for order id={}", status, command.orderId());
        return paymentRepository.save(Payment.create(
                command.orderId(), command.amount(), command.currency(), status, Instant.now(clock)));
    }

    private void validate(ProcessPaymentCommand command) {
        if (command.orderId() == null || command.amount() == null || command.currency() == null) {
            throw new InvalidMessageException("ProcessPaymentCommand requires orderId, amount and currency");
        }
        BigDecimal amount = command.amount();
        if (amount.signum() <= 0 || amount.stripTrailingZeros().scale() > MAX_AMOUNT_SCALE) {
            throw new InvalidMessageException(
                    "ProcessPaymentCommand amount must be positive with at most 2 decimals for order "
                            + command.orderId());
        }
        if (!CURRENCY.matcher(command.currency()).matches()) {
            throw new InvalidMessageException(
                    "ProcessPaymentCommand currency must be a 3-letter code for order " + command.orderId());
        }
    }

    private void replyRefunded(MessageEnvelope<RefundPaymentCommand> envelope, UUID orderId) {
        reply(envelope, orderId, Topics.PAYMENT_PAYMENT_REFUNDED_REPLY, PaymentRefunded.EVENT_TYPE,
                new PaymentRefunded(orderId));
    }

    private void reply(MessageEnvelope<?> command, UUID orderId, String topic, String eventType, Object payload) {
        MessageMetadata metadata = MessageMetadata.create(command.metadata().correlationId(), eventType, clock);
        outboxWriter.save(topic, AGGREGATE_TYPE, orderId, new MessageEnvelope<>(metadata, payload));
    }
}
