package io.github.alitalhacoban.orderfulfillment.shipping.repository;

import io.github.alitalhacoban.orderfulfillment.shipping.entity.Shipment;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;

import java.util.Optional;
import java.util.UUID;

public interface ShipmentRepository extends JpaRepository<Shipment, UUID> {

    Optional<Shipment> findByOrderId(UUID orderId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<Shipment> findWithLockByOrderId(UUID orderId);
}
