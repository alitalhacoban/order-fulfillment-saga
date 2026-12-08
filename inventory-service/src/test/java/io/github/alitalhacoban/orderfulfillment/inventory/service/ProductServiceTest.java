package io.github.alitalhacoban.orderfulfillment.inventory.service;

import io.github.alitalhacoban.orderfulfillment.inventory.dto.ProductResponse;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.Product;
import io.github.alitalhacoban.orderfulfillment.inventory.mapper.ProductMapper;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.ProductRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ProductServiceTest {

    @Mock
    private ProductRepository productRepository;

    private ProductService productService;

    @BeforeEach
    void setUp() {
        productService = new ProductService(productRepository, new ProductMapper());
    }

    @Test
    void listProducts_existingProducts_returnsMappedPage() {
        Pageable pageable = PageRequest.of(0, 2, Sort.by("sku"));
        Product keyboard = product("SKU-KEYBOARD", 100);
        Product mouse = product("SKU-MOUSE", 50);
        when(productRepository.findAll(pageable)).thenReturn(new PageImpl<>(List.of(keyboard, mouse), pageable, 5));

        Page<ProductResponse> result = productService.listProducts(pageable);

        assertThat(result.getTotalElements()).isEqualTo(5);
        assertThat(result.getContent())
                .extracting(ProductResponse::id, ProductResponse::sku, ProductResponse::availableQuantity)
                .containsExactly(
                        tuple(keyboard.getId(), "SKU-KEYBOARD", 100),
                        tuple(mouse.getId(), "SKU-MOUSE", 50));
    }

    @Test
    void findProducts_ids_returnsProductsFromRepository() {
        Product keyboard = product("SKU-KEYBOARD", 100);
        List<UUID> ids = List.of(keyboard.getId(), UUID.randomUUID());
        when(productRepository.findAllById(ids)).thenReturn(List.of(keyboard));

        List<Product> result = productService.findProducts(ids);

        assertThat(result).containsExactly(keyboard);
    }

    private Product product(String sku, int availableQuantity) {
        Product product = new Product();
        product.setId(UUID.randomUUID());
        product.setSku(sku);
        product.setName(sku);
        product.setUnitPrice(new BigDecimal("1.00"));
        product.setCurrency("EUR");
        product.setAvailableQuantity(availableQuantity);
        return product;
    }
}
