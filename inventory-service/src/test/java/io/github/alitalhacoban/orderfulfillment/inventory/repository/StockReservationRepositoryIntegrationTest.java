package io.github.alitalhacoban.orderfulfillment.inventory.repository;

import io.github.alitalhacoban.orderfulfillment.inventory.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.StockReservation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class StockReservationRepositoryIntegrationTest {

    private static final UUID KEYBOARD_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
    private static final UUID MOUSE_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");

    @Autowired
    private StockReservationRepository stockReservationRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @AfterEach
    void tearDown() {
        stockReservationRepository.deleteAll();
    }

    @Test
    void liquibase_onStartup_createsStockReservationTable() {
        List<String> columns = jdbcTemplate.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'stock_reservation'",
                String.class);

        assertThat(columns).containsExactlyInAnyOrder(
                "id", "order_id", "product_id", "quantity", "version", "created_at", "released_at");
    }

    @Test
    void findByOrderIdAndReleasedAtIsNull_releasedReservation_isExcluded() {
        UUID orderId = UUID.randomUUID();
        StockReservation active = StockReservation.create(orderId, KEYBOARD_ID, 1, Instant.now());
        StockReservation released = StockReservation.create(orderId, MOUSE_ID, 2, Instant.now());
        released.release(Instant.now());
        stockReservationRepository.saveAllAndFlush(List.of(active, released));
        stockReservationRepository.saveAndFlush(
                StockReservation.create(UUID.randomUUID(), KEYBOARD_ID, 3, Instant.now()));

        List<StockReservation> found = transactionTemplate.execute(
                status -> stockReservationRepository.findByOrderIdAndReleasedAtIsNull(orderId));

        assertThat(found).extracting(StockReservation::getId).containsExactly(active.getId());
    }

    @Test
    void save_newReservation_persistsSameInstanceWithInitialVersion() {
        StockReservation reservation = StockReservation.create(UUID.randomUUID(), KEYBOARD_ID, 1, Instant.now());

        StockReservation saved = stockReservationRepository.saveAndFlush(reservation);

        assertThat(saved).isSameAs(reservation);
        assertThat(saved.getVersion()).isZero();
    }

    @Test
    void save_sameOrderAndProductTwice_violatesUniqueConstraint() {
        UUID orderId = UUID.randomUUID();
        stockReservationRepository.saveAndFlush(StockReservation.create(orderId, KEYBOARD_ID, 1, Instant.now()));

        assertThatThrownBy(() -> stockReservationRepository.saveAndFlush(
                StockReservation.create(orderId, KEYBOARD_ID, 2, Instant.now())))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("uk_stock_reservation_order_product");
    }

    @Test
    void save_unknownProduct_violatesForeignKey() {
        StockReservation reservation = StockReservation.create(UUID.randomUUID(), UUID.randomUUID(), 1, Instant.now());

        assertThatThrownBy(() -> stockReservationRepository.saveAndFlush(reservation))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("fk_stock_reservation_product");
    }

    @Test
    void save_nonPositiveQuantity_violatesCheckConstraint() {
        StockReservation reservation = StockReservation.create(UUID.randomUUID(), KEYBOARD_ID, 0, Instant.now());

        assertThatThrownBy(() -> stockReservationRepository.saveAndFlush(reservation))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("ck_stock_reservation_quantity_positive");
    }
}
