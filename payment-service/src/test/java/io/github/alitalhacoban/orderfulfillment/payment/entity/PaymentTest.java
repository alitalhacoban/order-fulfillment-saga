package io.github.alitalhacoban.orderfulfillment.payment.entity;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentTest {

    private static final Instant NOW = Instant.parse("2026-12-08T10:15:30Z");

    @Test
    void create_newPayment_assignsIdAndFields() {
        UUID orderId = UUID.randomUUID();

        Payment payment = Payment.create(orderId, new BigDecimal("26.00"), "EUR", PaymentStatus.APPROVED, NOW);

        assertThat(payment.getId()).isNotNull();
        assertThat(payment.getOrderId()).isEqualTo(orderId);
        assertThat(payment.getAmount()).isEqualByComparingTo("26.00");
        assertThat(payment.getCurrency()).isEqualTo("EUR");
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.APPROVED);
        assertThat(payment.getCreatedAt()).isEqualTo(NOW);
        assertThat(payment.getRefundedAt()).isNull();
        assertThat(payment.getVersion()).isNull();
    }

    @Test
    void refund_approvedPayment_marksRefunded() {
        Payment payment = payment(PaymentStatus.APPROVED);
        Instant refundedAt = NOW.plusSeconds(60);

        payment.refund(refundedAt);

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        assertThat(payment.getRefundedAt()).isEqualTo(refundedAt);
    }

    @ParameterizedTest
    @EnumSource(value = PaymentStatus.class, names = {"DECLINED", "REFUNDED"})
    void refund_notApprovedPayment_throwsIllegalState(PaymentStatus status) {
        Payment payment = payment(status);

        assertThatThrownBy(() -> payment.refund(NOW)).isInstanceOf(IllegalStateException.class);
        assertThat(payment.getStatus()).isEqualTo(status);
    }

    private Payment payment(PaymentStatus status) {
        return Payment.create(UUID.randomUUID(), new BigDecimal("10.00"), "EUR", status, NOW);
    }
}
