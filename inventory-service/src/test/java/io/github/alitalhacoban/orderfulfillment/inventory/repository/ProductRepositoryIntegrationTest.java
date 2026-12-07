package io.github.alitalhacoban.orderfulfillment.inventory.repository;

import io.github.alitalhacoban.orderfulfillment.inventory.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.Product;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class ProductRepositoryIntegrationTest {

    private static final UUID KEYBOARD_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
    private static final UUID MOUSE_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");

    @Autowired
    private ProductRepository productRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void liquibase_onStartup_createsProductTable() {
        List<String> columns = jdbcTemplate.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'product'", String.class);

        assertThat(columns).containsExactlyInAnyOrder(
                "id", "sku", "name", "unit_price", "currency", "available_quantity");
    }

    @Test
    void liquibase_onStartup_seedsProducts() {
        assertThat(productRepository.findAll())
                .extracting(Product::getSku)
                .contains("SKU-KEYBOARD", "SKU-MOUSE", "SKU-MONITOR", "SKU-HEADSET", "SKU-WEBCAM");

        Product keyboard = productRepository.findById(KEYBOARD_ID).orElseThrow();
        assertThat(keyboard.getUnitPrice()).isEqualByComparingTo("10.50");
        assertThat(keyboard.getCurrency()).isEqualTo("EUR");
        assertThat(keyboard.getAvailableQuantity()).isEqualTo(100);

        Product mouse = productRepository.findById(MOUSE_ID).orElseThrow();
        assertThat(mouse.getUnitPrice()).isEqualByComparingTo("5.00");
        assertThat(mouse.getAvailableQuantity()).isEqualTo(100);
    }

    @Test
    void save_negativeAvailableQuantity_violatesCheckConstraint() {
        Product product = product("SKU-NEGATIVE", -1);

        assertThatThrownBy(() -> productRepository.saveAndFlush(product))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("ck_product_available_quantity_non_negative");
        assertThat(productRepository.existsById(product.getId())).isFalse();
    }

    @Test
    void save_duplicateSku_violatesUniqueConstraint() {
        Product product = product("SKU-MOUSE", 1);

        assertThatThrownBy(() -> productRepository.saveAndFlush(product))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("uk_product_sku");
        assertThat(productRepository.existsById(product.getId())).isFalse();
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
