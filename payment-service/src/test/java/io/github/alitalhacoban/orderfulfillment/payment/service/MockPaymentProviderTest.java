package io.github.alitalhacoban.orderfulfillment.payment.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class MockPaymentProviderTest {

    private static final Duration DELAY = Duration.ofMillis(100);

    private final MockPaymentProvider provider = new MockPaymentProvider(DELAY);

    @ParameterizedTest
    @ValueSource(strings = {"10.01", "110.01", "0.01"})
    void charge_amountWithCents01_returnsDeclined(String amount) {
        MockPaymentProvider.Outcome outcome = provider.charge(UUID.randomUUID(), new BigDecimal(amount));

        assertThat(outcome).isEqualTo(MockPaymentProvider.Outcome.DECLINED);
    }

    @Test
    void charge_amountWithCents02_waitsDelayAndReturnsApproved() {
        long start = System.nanoTime();

        MockPaymentProvider.Outcome outcome = provider.charge(UUID.randomUUID(), new BigDecimal("10.02"));

        assertThat(outcome).isEqualTo(MockPaymentProvider.Outcome.APPROVED);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(DELAY);
    }

    @ParameterizedTest
    @ValueSource(strings = {"10.00", "10.50", "10.1", "199.90", "1.03"})
    void charge_otherAmount_returnsApprovedWithoutDelay(String amount) {
        long start = System.nanoTime();

        MockPaymentProvider.Outcome outcome = provider.charge(UUID.randomUUID(), new BigDecimal(amount));

        assertThat(outcome).isEqualTo(MockPaymentProvider.Outcome.APPROVED);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(DELAY);
    }

    @ParameterizedTest
    @ValueSource(strings = {"10.03", "110.03", "0.03"})
    void refund_amountWithCents03_returnsDeclined(String amount) {
        MockPaymentProvider.Outcome outcome = provider.refund(UUID.randomUUID(), new BigDecimal(amount));

        assertThat(outcome).isEqualTo(MockPaymentProvider.Outcome.DECLINED);
    }

    @ParameterizedTest
    @ValueSource(strings = {"10.00", "10.02", "10.3", "199.90"})
    void refund_otherAmount_returnsApprovedWithoutDelay(String amount) {
        long start = System.nanoTime();

        MockPaymentProvider.Outcome outcome = provider.refund(UUID.randomUUID(), new BigDecimal(amount));

        assertThat(outcome).isEqualTo(MockPaymentProvider.Outcome.APPROVED);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(DELAY);
    }
}
