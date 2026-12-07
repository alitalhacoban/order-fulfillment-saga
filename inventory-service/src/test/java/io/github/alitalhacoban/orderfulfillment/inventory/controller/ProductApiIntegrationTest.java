package io.github.alitalhacoban.orderfulfillment.inventory.controller;

import io.github.alitalhacoban.orderfulfillment.inventory.TestcontainersConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Import(TestcontainersConfiguration.class)
@AutoConfigureMockMvc
@SpringBootTest
class ProductApiIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void listProducts_seededDatabase_returnsFirstPageSortedBySku() throws Exception {
        mockMvc.perform(get("/products").param("size", "2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content", hasSize(2)))
                .andExpect(jsonPath("$.content[0].sku").value("SKU-HEADSET"))
                .andExpect(jsonPath("$.content[0].id").value("55555555-5555-5555-5555-555555555555"))
                .andExpect(jsonPath("$.content[0].unitPrice").value(49.99))
                .andExpect(jsonPath("$.content[0].availableQuantity").value(3))
                .andExpect(jsonPath("$.content[1].sku").value("SKU-KEYBOARD"))
                .andExpect(jsonPath("$.page.number").value(0))
                .andExpect(jsonPath("$.page.size").value(2))
                .andExpect(jsonPath("$.page.totalElements").value(5))
                .andExpect(jsonPath("$.page.totalPages").value(3));
    }

    @Test
    void listProducts_unknownSortProperty_returnsBadRequest() throws Exception {
        mockMvc.perform(get("/products").param("sort", "bogus"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.detail").value("Unknown sort property: bogus"));
    }
}
