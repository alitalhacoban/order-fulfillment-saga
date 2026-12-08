package io.github.alitalhacoban.orderfulfillment.inventory.mapper;

import io.github.alitalhacoban.orderfulfillment.inventory.dto.ProductResponse;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.Product;
import org.springframework.stereotype.Component;

@Component
public class ProductMapper {

    public ProductResponse toResponse(Product product) {
        return new ProductResponse(
                product.getId(),
                product.getSku(),
                product.getName(),
                product.getUnitPrice(),
                product.getCurrency(),
                product.getAvailableQuantity());
    }

    public io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.Product toGrpcProduct(Product product) {
        return io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.Product.newBuilder()
                .setId(product.getId().toString())
                .setUnitPrice(product.getUnitPrice().toPlainString())
                .setCurrency(product.getCurrency())
                .setAvailableQuantity(product.getAvailableQuantity())
                .build();
    }
}
