package io.github.alitalhacoban.orderfulfillment.order.controller;

import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemResponse;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderResponse;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.exception.InvalidOrderException;
import io.github.alitalhacoban.orderfulfillment.order.exception.InventoryUnavailableException;
import io.github.alitalhacoban.orderfulfillment.order.exception.OrderNotFoundException;
import io.github.alitalhacoban.orderfulfillment.order.exception.OrderRejectedException;
import io.github.alitalhacoban.orderfulfillment.order.service.OrderService;
import io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.hasSize;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(OrderController.class)
class OrderControllerTest {

    private static final String VALID_REQUEST = """
            {
              "customerId": "11111111-1111-1111-1111-111111111111",
              "items": [
                {"productId": "22222222-2222-2222-2222-222222222222", "quantity": 2}
              ]
            }
            """;

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private OrderService orderService;

    @Test
    void createOrder_validRequest_returnsCreatedWithLocation() throws Exception {
        OrderResponse response = sampleResponse();
        when(orderService.createOrder(any(CreateOrderRequest.class))).thenReturn(response);

        mockMvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(VALID_REQUEST))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", "http://localhost/orders/" + response.id()))
                .andExpect(jsonPath("$.id").value(response.id().toString()))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.totalAmount").value(21.00))
                .andExpect(jsonPath("$.items", hasSize(1)));
    }

    @Test
    void createOrder_invalidRequest_returnsBadRequestProblemWithFieldErrors() throws Exception {
        String invalidRequest = """
                {
                  "items": [
                    {"quantity": 0}
                  ]
                }
                """;

        mockMvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(invalidRequest))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.errors[*].field").value(containsInAnyOrder(
                        "customerId", "items[0].productId", "items[0].quantity")));
        verifyNoInteractions(orderService);
    }

    @Test
    void createOrder_emptyItems_returnsBadRequest() throws Exception {
        String request = """
                {"customerId": "11111111-1111-1111-1111-111111111111", "items": []}
                """;

        mockMvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(request))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("items"));
    }

    @Test
    void createOrder_malformedJson_returnsBadRequestProblem() throws Exception {
        mockMvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content("{not json"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
    }

    @Test
    void createOrder_duplicateProduct_returnsBadRequestProblem() throws Exception {
        when(orderService.createOrder(any(CreateOrderRequest.class)))
                .thenThrow(new InvalidOrderException("Product x appears more than once"));

        mockMvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(VALID_REQUEST))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Invalid order"))
                .andExpect(jsonPath("$.detail").value("Product x appears more than once"));
    }

    @Test
    void createOrder_orderRejected_returnsUnprocessableContentProblem() throws Exception {
        when(orderService.createOrder(any(CreateOrderRequest.class)))
                .thenThrow(new OrderRejectedException("Insufficient stock for product x: requested 2, available 0"));

        mockMvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(VALID_REQUEST))
                .andExpect(status().isUnprocessableContent())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(422))
                .andExpect(jsonPath("$.title").value("Order rejected"))
                .andExpect(jsonPath("$.detail").value("Insufficient stock for product x: requested 2, available 0"));
    }

    @Test
    void createOrder_inventoryUnavailable_returnsServiceUnavailableProblem() throws Exception {
        when(orderService.createOrder(any(CreateOrderRequest.class)))
                .thenThrow(new InventoryUnavailableException(Status.UNAVAILABLE.asRuntimeException()));

        mockMvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(VALID_REQUEST))
                .andExpect(status().isServiceUnavailable())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(503))
                .andExpect(jsonPath("$.title").value("Inventory unavailable"));
    }

    @Test
    void getOrder_existingId_returnsOrder() throws Exception {
        OrderResponse response = sampleResponse();
        when(orderService.getOrder(response.id())).thenReturn(response);

        mockMvc.perform(get("/orders/{id}", response.id()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(response.id().toString()))
                .andExpect(jsonPath("$.currency").value("EUR"));
    }

    @Test
    void getOrder_unknownId_returnsNotFoundProblem() throws Exception {
        UUID orderId = UUID.randomUUID();
        when(orderService.getOrder(orderId)).thenThrow(new OrderNotFoundException(orderId));

        mockMvc.perform(get("/orders/{id}", orderId))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.title").value("Order not found"))
                .andExpect(jsonPath("$.status").value(404));
    }

    @Test
    void getOrder_invalidId_returnsBadRequest() throws Exception {
        mockMvc.perform(get("/orders/{id}", "not-a-uuid"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(orderService);
    }

    @Test
    void getOrder_unexpectedFailure_returnsInternalServerErrorProblem() throws Exception {
        UUID orderId = UUID.randomUUID();
        when(orderService.getOrder(orderId)).thenThrow(new IllegalStateException("db password leaked"));

        mockMvc.perform(get("/orders/{id}", orderId))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.detail").value("An unexpected error occurred"));
    }

    private OrderResponse sampleResponse() {
        Instant now = Instant.parse("2026-12-07T10:15:30Z");
        return new OrderResponse(
                UUID.randomUUID(),
                UUID.fromString("11111111-1111-1111-1111-111111111111"),
                OrderStatus.PENDING,
                new BigDecimal("21.00"),
                "EUR",
                null,
                List.of(new OrderItemResponse(UUID.randomUUID(),
                        UUID.fromString("22222222-2222-2222-2222-222222222222"), 2,
                        new BigDecimal("10.50"), new BigDecimal("21.00"))),
                now,
                now);
    }
}
