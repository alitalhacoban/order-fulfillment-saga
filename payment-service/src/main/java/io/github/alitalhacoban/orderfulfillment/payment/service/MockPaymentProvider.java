package io.github.alitalhacoban.orderfulfillment.payment.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

@Slf4j
@Component
public class MockPaymentProvider {

    static final int DECLINED_CENTS = 1;
    static final int DELAYED_CENTS = 2;

    private static final BigDecimal CENTS_PER_UNIT = BigDecimal.valueOf(100);

    private final Duration delay;

    public MockPaymentProvider(@Value("${payment.mock.delay}") Duration delay) {
        this.delay = delay;
    }

    public Outcome charge(UUID orderId, BigDecimal amount) {
        int cents = amount.movePointRight(2).remainder(CENTS_PER_UNIT).intValue();
        if (cents == DECLINED_CENTS) {
            log.info("Mock payment declined for order id={} amount={}", orderId, amount);
            return Outcome.DECLINED;
        }
        if (cents == DELAYED_CENTS) {
            log.info("Mock payment delayed by {} for order id={} amount={}", delay, orderId, amount);
            sleep();
        }
        log.info("Mock payment approved for order id={} amount={}", orderId, amount);
        return Outcome.APPROVED;
    }

    private void sleep() {
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Mock payment delay interrupted", e);
        }
    }

    public enum Outcome {
        APPROVED,
        DECLINED
    }
}
