package io.github.alitalhacoban.orderfulfillment.inventory.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "stock_reservation")
@Getter
@Setter
@NoArgsConstructor
public class StockReservation {

    @Id
    private UUID id;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Column(name = "product_id", nullable = false)
    private UUID productId;

    @Column(name = "quantity", nullable = false)
    private int quantity;

    @Version
    @Column(name = "version", nullable = false)
    private Long version;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "released_at")
    private Instant releasedAt;

    public static StockReservation create(UUID orderId, UUID productId, int quantity, Instant now) {
        StockReservation reservation = new StockReservation();
        reservation.id = UUID.randomUUID();
        reservation.orderId = orderId;
        reservation.productId = productId;
        reservation.quantity = quantity;
        reservation.createdAt = now;
        return reservation;
    }

    public void release(Instant now) {
        if (releasedAt != null) {
            throw new IllegalStateException("Stock reservation " + id + " is already released");
        }
        releasedAt = now;
    }
}
