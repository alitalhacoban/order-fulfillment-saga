package io.github.alitalhacoban.orderfulfillment.shipping.repository;

import io.github.alitalhacoban.orderfulfillment.shipping.entity.Shipment;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface ShipmentRepository extends JpaRepository<Shipment, UUID> {

    Optional<Shipment> findByOrderId(UUID orderId);
}
