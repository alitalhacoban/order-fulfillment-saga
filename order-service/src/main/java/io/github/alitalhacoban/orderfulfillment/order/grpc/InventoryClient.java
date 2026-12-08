package io.github.alitalhacoban.orderfulfillment.order.grpc;

import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.GetProductsRequest;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.Product;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.ProductServiceGrpc;
import io.github.alitalhacoban.orderfulfillment.order.exception.InventoryUnavailableException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Collection;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
@RequiredArgsConstructor
public class InventoryClient {

    private static final long DEADLINE_SECONDS = 2;

    private final ProductServiceGrpc.ProductServiceBlockingStub productServiceStub;

    public Map<UUID, InventoryProduct> getProducts(Collection<UUID> productIds) {
        GetProductsRequest request = GetProductsRequest.newBuilder()
                .addAllProductIds(productIds.stream().map(UUID::toString).toList())
                .build();
        try {
            return productServiceStub.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS)
                    .getProducts(request)
                    .getProductsList().stream()
                    .map(this::toInventoryProduct)
                    .collect(Collectors.toMap(InventoryProduct::id, Function.identity()));
        } catch (StatusRuntimeException ex) {
            Status.Code code = ex.getStatus().getCode();
            if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED) {
                throw new InventoryUnavailableException(ex);
            }
            throw ex;
        }
    }

    private InventoryProduct toInventoryProduct(Product product) {
        return new InventoryProduct(
                UUID.fromString(product.getId()),
                new BigDecimal(product.getUnitPrice()),
                product.getCurrency(),
                product.getAvailableQuantity());
    }
}
