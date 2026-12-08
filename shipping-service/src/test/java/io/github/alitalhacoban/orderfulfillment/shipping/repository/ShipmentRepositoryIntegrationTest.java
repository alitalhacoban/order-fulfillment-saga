package io.github.alitalhacoban.orderfulfillment.shipping.repository;

import io.github.alitalhacoban.orderfulfillment.shipping.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.shipping.entity.Shipment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class ShipmentRepositoryIntegrationTest {

    @Autowired
    private ShipmentRepository shipmentRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        shipmentRepository.deleteAll();
    }

    @Test
    void liquibase_onStartup_createsShipmentTable() {
        List<String> columns = jdbcTemplate.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'shipment'",
                String.class);

        assertThat(columns).containsExactlyInAnyOrder("id", "order_id", "tracking_number", "version", "created_at", "cancelled_at");
    }

    @Test
    void save_cancelledShipment_persistsCancelledAt() {
        Shipment shipment = shipmentRepository.saveAndFlush(shipment(UUID.randomUUID(), "SHP-000000000005"));
        Instant cancelledAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
        shipment.cancel(cancelledAt);
        shipmentRepository.saveAndFlush(shipment);

        Shipment found = shipmentRepository.findByOrderId(shipment.getOrderId()).orElseThrow();

        assertThat(found.getCancelledAt()).isEqualTo(cancelledAt);
        assertThat(found.getVersion()).isEqualTo(1L);
    }

    @Test
    void save_newShipment_persistsAndFindsByOrderId() {
        Shipment shipment = shipmentRepository.saveAndFlush(shipment(UUID.randomUUID(), "SHP-000000000001"));

        Shipment found = shipmentRepository.findByOrderId(shipment.getOrderId()).orElseThrow();

        assertThat(found.getId()).isEqualTo(shipment.getId());
        assertThat(found.getTrackingNumber()).isEqualTo("SHP-000000000001");
        assertThat(found.getCreatedAt()).isEqualTo(shipment.getCreatedAt());
        assertThat(found.getVersion()).isZero();
        assertThat(found.getCancelledAt()).isNull();
    }

    @Test
    void findByOrderId_unknownOrder_returnsEmpty() {
        assertThat(shipmentRepository.findByOrderId(UUID.randomUUID())).isEmpty();
    }

    @Test
    void save_secondShipmentForSameOrder_violatesUniqueConstraint() {
        UUID orderId = UUID.randomUUID();
        shipmentRepository.saveAndFlush(shipment(orderId, "SHP-000000000002"));

        assertThatThrownBy(() -> shipmentRepository.saveAndFlush(shipment(orderId, "SHP-000000000003")))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void save_duplicateTrackingNumber_violatesUniqueConstraint() {
        shipmentRepository.saveAndFlush(shipment(UUID.randomUUID(), "SHP-000000000004"));

        assertThatThrownBy(() -> shipmentRepository.saveAndFlush(shipment(UUID.randomUUID(), "SHP-000000000004")))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    private Shipment shipment(UUID orderId, String trackingNumber) {
        return Shipment.create(orderId, trackingNumber, Instant.now().truncatedTo(ChronoUnit.MICROS));
    }
}
