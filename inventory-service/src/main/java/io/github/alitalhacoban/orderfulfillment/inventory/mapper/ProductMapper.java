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
}
