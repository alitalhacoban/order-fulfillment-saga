package io.github.alitalhacoban.orderfulfillment.inventory.entity;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProductTest {

    @Test
    void reserve_enoughStock_decreasesAvailableQuantity() {
        Product product = product(5);

        product.reserve(5);

        assertThat(product.getAvailableQuantity()).isZero();
    }

    @Test
    void reserve_moreThanAvailable_throwsIllegalStateException() {
        Product product = product(2);

        assertThatThrownBy(() -> product.reserve(3)).isInstanceOf(IllegalStateException.class);
        assertThat(product.getAvailableQuantity()).isEqualTo(2);
    }

    @Test
    void release_positiveQuantity_increasesAvailableQuantity() {
        Product product = product(2);

        product.release(3);

        assertThat(product.getAvailableQuantity()).isEqualTo(5);
    }

    @Test
    void hasAvailable_quantityAboveStock_returnsFalse() {
        Product product = product(2);

        assertThat(product.hasAvailable(2)).isTrue();
        assertThat(product.hasAvailable(3)).isFalse();
    }

    private Product product(int availableQuantity) {
        Product product = new Product();
        product.setAvailableQuantity(availableQuantity);
        return product;
    }
}
