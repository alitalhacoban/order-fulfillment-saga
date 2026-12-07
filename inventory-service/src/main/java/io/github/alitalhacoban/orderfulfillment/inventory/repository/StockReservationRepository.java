package io.github.alitalhacoban.orderfulfillment.inventory.repository;

import io.github.alitalhacoban.orderfulfillment.inventory.entity.StockReservation;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface StockReservationRepository extends JpaRepository<StockReservation, UUID> {
}
