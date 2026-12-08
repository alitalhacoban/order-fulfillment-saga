package io.github.alitalhacoban.orderfulfillment.order.entity;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

class OrderStatusTest {

    @ParameterizedTest
    @CsvSource({
            "PENDING, STOCK_RESERVED",
            "PENDING, CANCELLED",
            "PENDING, CANCELLING",
            "STOCK_RESERVED, PAID",
            "STOCK_RESERVED, CANCELLING",
            "PAID, CONFIRMED",
            "PAID, CANCELLING",
            "CANCELLING, CANCELLED",
            "CANCELLING, CANCELLATION_FAILED"
    })
    void canTransitionTo_allowedTransition_returnsTrue(OrderStatus from, OrderStatus to) {
        assertThat(from.canTransitionTo(to)).isTrue();
    }

    @ParameterizedTest
    @CsvSource({
            "PENDING, PAID",
            "PENDING, PENDING",
            "STOCK_RESERVED, CONFIRMED",
            "STOCK_RESERVED, CANCELLED",
            "PAID, CANCELLED",
            "PAID, STOCK_RESERVED",
            "CANCELLING, CONFIRMED",
            "CANCELLING, CANCELLING"
    })
    void canTransitionTo_forbiddenTransition_returnsFalse(OrderStatus from, OrderStatus to) {
        assertThat(from.canTransitionTo(to)).isFalse();
    }

    @ParameterizedTest
    @EnumSource(value = OrderStatus.class, names = {"CONFIRMED", "CANCELLED", "CANCELLATION_FAILED"})
    void canTransitionTo_fromTerminalStatus_returnsFalse(OrderStatus terminal) {
        for (OrderStatus target : OrderStatus.values()) {
            assertThat(terminal.canTransitionTo(target)).isFalse();
        }
    }
}
