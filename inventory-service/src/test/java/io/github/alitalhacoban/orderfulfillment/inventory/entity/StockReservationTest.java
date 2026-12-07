package io.github.alitalhacoban.orderfulfillment.inventory.entity;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StockReservationTest {

    private static final Instant NOW = Instant.parse("2026-12-08T10:15:30Z");

    @Test
    void release_activeReservation_setsReleasedAt() {
        StockReservation reservation = StockReservation.create(UUID.randomUUID(), UUID.randomUUID(), 2, NOW);

        reservation.release(NOW.plusSeconds(60));

        assertThat(reservation.getReleasedAt()).isEqualTo(NOW.plusSeconds(60));
    }

    @Test
    void release_alreadyReleased_throwsIllegalStateException() {
        StockReservation reservation = StockReservation.create(UUID.randomUUID(), UUID.randomUUID(), 2, NOW);
        reservation.release(NOW);

        assertThatThrownBy(() -> reservation.release(NOW.plusSeconds(60))).isInstanceOf(IllegalStateException.class);
        assertThat(reservation.getReleasedAt()).isEqualTo(NOW);
    }
}
