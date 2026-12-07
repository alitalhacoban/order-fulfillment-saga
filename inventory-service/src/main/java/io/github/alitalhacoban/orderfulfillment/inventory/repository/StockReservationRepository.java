package io.github.alitalhacoban.orderfulfillment.inventory.repository;

import io.github.alitalhacoban.orderfulfillment.inventory.entity.StockReservation;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;

import java.util.List;
import java.util.UUID;

public interface StockReservationRepository extends JpaRepository<StockReservation, UUID> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    List<StockReservation> findByOrderIdAndReleasedAtIsNull(UUID orderId);
}
