package io.github.alitalhacoban.orderfulfillment.order.controller;

import io.github.alitalhacoban.orderfulfillment.order.config.SecurityConfig;
import io.github.alitalhacoban.orderfulfillment.order.exception.OrderNotFoundException;
import io.github.alitalhacoban.orderfulfillment.order.service.OrderService;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.UUID;

import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(OrderController.class)
@Import(SecurityConfig.class)
class OrderControllerTokenTest {

    private static final TestTokenIssuer TOKEN_ISSUER = new TestTokenIssuer();

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private OrderService orderService;

    @DynamicPropertySource
    static void issuer(DynamicPropertyRegistry registry) {
        registry.add("KEYCLOAK_ISSUER_URI", TOKEN_ISSUER::issuerUri);
    }

    @AfterAll
    static void stopIssuer() {
        TOKEN_ISSUER.stop();
    }

    @Test
    void getOrder_signedToken_usesSubjectAsCustomerId() throws Exception {
        UUID customerId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        when(orderService.getOrder(customerId, orderId)).thenThrow(new OrderNotFoundException(orderId));

        mockMvc.perform(get("/orders/{id}", orderId)
                        .header("Authorization", "Bearer " + TOKEN_ISSUER.token(customerId.toString())))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Order not found"));
    }

    @Test
    void getOrder_subjectIsNotUuid_returnsUnauthorizedProblem() throws Exception {
        mockMvc.perform(get("/orders/{id}", UUID.randomUUID())
                        .header("Authorization", "Bearer " + TOKEN_ISSUER.token("service-account")))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.title").value("Unauthorized"));
        verifyNoInteractions(orderService);
    }
}
