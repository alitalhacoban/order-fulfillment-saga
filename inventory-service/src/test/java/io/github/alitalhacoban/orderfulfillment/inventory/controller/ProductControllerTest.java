package io.github.alitalhacoban.orderfulfillment.inventory.controller;

import io.github.alitalhacoban.orderfulfillment.inventory.dto.ProductResponse;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.Product;
import io.github.alitalhacoban.orderfulfillment.inventory.service.ProductService;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.data.core.PropertyReferenceException;
import org.springframework.data.core.TypeInformation;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(ProductController.class)
class ProductControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private ProductService productService;

    @Test
    void listProducts_noParams_usesDefaultPageSortedBySku() throws Exception {
        when(productService.listProducts(any(Pageable.class))).thenReturn(Page.empty());

        mockMvc.perform(get("/products")).andExpect(status().isOk());

        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(productService).listProducts(pageable.capture());
        assertThat(pageable.getValue().getPageNumber()).isZero();
        assertThat(pageable.getValue().getPageSize()).isEqualTo(20);
        assertThat(pageable.getValue().getSort()).isEqualTo(Sort.by(Sort.Direction.ASC, "sku"));
    }

    @Test
    void listProducts_validRequest_returnsPagedModel() throws Exception {
        ProductResponse product = new ProductResponse(
                UUID.randomUUID(), "SKU-MOUSE", "Wireless Mouse", new BigDecimal("5.00"), "EUR", 100);
        Pageable pageable = PageRequest.of(1, 1, Sort.by("sku"));
        when(productService.listProducts(any(Pageable.class)))
                .thenReturn(new PageImpl<>(List.of(product), pageable, 3));

        mockMvc.perform(get("/products").param("page", "1").param("size", "1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content", hasSize(1)))
                .andExpect(jsonPath("$.content[0].id").value(product.id().toString()))
                .andExpect(jsonPath("$.content[0].sku").value("SKU-MOUSE"))
                .andExpect(jsonPath("$.content[0].unitPrice").value(5.00))
                .andExpect(jsonPath("$.content[0].currency").value("EUR"))
                .andExpect(jsonPath("$.content[0].availableQuantity").value(100))
                .andExpect(jsonPath("$.page.number").value(1))
                .andExpect(jsonPath("$.page.size").value(1))
                .andExpect(jsonPath("$.page.totalElements").value(3))
                .andExpect(jsonPath("$.page.totalPages").value(3));
    }

    @Test
    void listProducts_unknownSortProperty_returnsBadRequestProblem() throws Exception {
        when(productService.listProducts(any(Pageable.class)))
                .thenThrow(new PropertyReferenceException("bogus", TypeInformation.of(Product.class), List.of()));

        mockMvc.perform(get("/products").param("sort", "bogus"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.title").value("Invalid sort property"))
                .andExpect(jsonPath("$.detail").value("Unknown sort property: bogus"));
    }
}
