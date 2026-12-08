package io.github.alitalhacoban.orderfulfillment.order.grpc;

import java.math.BigDecimal;
import java.util.UUID;

public record InventoryProduct(UUID id, BigDecimal unitPrice, String currency, int availableQuantity) {
}
