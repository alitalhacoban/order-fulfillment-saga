package io.github.alitalhacoban.orderfulfillment.inventory.mapper;

import io.github.alitalhacoban.orderfulfillment.inventory.dto.ProductResponse;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.Product;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ProductMapperTest {

    private final ProductMapper productMapper = new ProductMapper();

    @Test
    void toResponse_product_mapsAllFields() {
        Product product = new Product();
        product.setId(UUID.randomUUID());
        product.setSku("SKU-MONITOR");
        product.setName("27-inch Monitor");
        product.setUnitPrice(new BigDecimal("199.90"));
        product.setCurrency("EUR");
        product.setAvailableQuantity(10);

        ProductResponse response = productMapper.toResponse(product);

        assertThat(response).isEqualTo(new ProductResponse(
                product.getId(), "SKU-MONITOR", "27-inch Monitor", new BigDecimal("199.90"), "EUR", 10));
    }

    @Test
    void toGrpcProduct_product_mapsPriceAsPlainDecimalString() {
        Product product = new Product();
        product.setId(UUID.randomUUID());
        product.setSku("SKU-MOUSE");
        product.setName("Wireless Mouse");
        product.setUnitPrice(new BigDecimal("5.00"));
        product.setCurrency("EUR");
        product.setAvailableQuantity(100);

        var grpcProduct = productMapper.toGrpcProduct(product);

        assertThat(grpcProduct.getId()).isEqualTo(product.getId().toString());
        assertThat(grpcProduct.getUnitPrice()).isEqualTo("5.00");
        assertThat(grpcProduct.getCurrency()).isEqualTo("EUR");
        assertThat(grpcProduct.getAvailableQuantity()).isEqualTo(100);
    }
}
