package io.github.alitalhacoban.orderfulfillment.order.controller;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.order.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.order.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.order.entity.OutboxStatus;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryClient;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryProduct;
import io.github.alitalhacoban.orderfulfillment.order.messaging.OutboxWriter;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
import io.github.alitalhacoban.orderfulfillment.order.repository.OutboxMessageRepository;
import org.apache.kafka.clients.admin.TopicDescription;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.JwtRequestPostProcessor;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Import(TestcontainersConfiguration.class)
@AutoConfigureMockMvc
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class OrderApiIntegrationTest {

    private static final UUID CUSTOMER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
    private static final UUID PRODUCT_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
    private static final UUID SECOND_PRODUCT_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
    private static final String CREATE_REQUEST = """
            {
              "customerId": "99999999-9999-9999-9999-999999999999",
              "items": [
                {"productId": "22222222-2222-2222-2222-222222222222", "quantity": 2},
                {"productId": "33333333-3333-3333-3333-333333333333", "quantity": 1}
              ]
            }
            """;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OutboxMessageRepository outboxMessageRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private JsonMapper jsonMapper;

    @Autowired
    private KafkaAdmin kafkaAdmin;

    @MockitoSpyBean
    private OutboxWriter outboxWriter;

    @MockitoBean
    private InventoryClient inventoryClient;

    @BeforeEach
    void setUp() {
        outboxMessageRepository.deleteAll();
        orderRepository.deleteAll();
        stubInventory(100);
    }

    @Test
    void createOrder_validRequest_persistsOrderAndReserveStockOutboxMessage() throws Exception {
        String body = mockMvc.perform(post("/orders").with(customer(CUSTOMER_ID))
                        .contentType(MediaType.APPLICATION_JSON).content(CREATE_REQUEST))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        UUID orderId = UUID.fromString(jsonMapper.readTree(body).get("id").asString());

        assertThat(countRows("orders")).isEqualTo(1);
        assertThat(countRows("order_item")).isEqualTo(2);
        assertThat(jdbcTemplate.queryForObject("SELECT customer_id FROM orders WHERE id = ?", UUID.class, orderId))
                .isEqualTo(CUSTOMER_ID);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT total_amount FROM orders WHERE id = ?", BigDecimal.class, orderId))
                .isEqualByComparingTo("26.00");
        assertThat(jdbcTemplate.queryForList(
                "SELECT to_status FROM order_status_history WHERE order_id = ? AND from_status IS NULL",
                String.class, orderId))
                .containsExactly("PENDING");
        assertThat(countRows("order_status_history")).isEqualTo(1);

        List<OutboxMessage> outbox = outboxMessageRepository.findAll();
        assertThat(outbox).singleElement().satisfies(message -> {
            assertThat(message.getTopic()).isEqualTo(Topics.INVENTORY_RESERVE_STOCK_COMMAND);
            assertThat(message.getEventType()).isEqualTo(ReserveStockCommand.EVENT_TYPE);
            assertThat(message.getAggregateType()).isEqualTo("Order");
            assertThat(message.getAggregateId()).isEqualTo(orderId);
            assertThat(message.getCorrelationId()).isEqualTo(orderId);
            assertThat(message.getStatus()).isEqualTo(OutboxStatus.PENDING);
            ReserveStockCommand command = jsonMapper.readValue(message.getPayload(), ReserveStockCommand.class);
            assertThat(command.orderId()).isEqualTo(orderId);
            assertThat(command.items()).contains(new ReserveStockCommand.Item(PRODUCT_ID, 2)).hasSize(2);
        });
    }

    @Test
    void getOrder_afterCreate_returnsSameOrder() throws Exception {
        String body = mockMvc.perform(post("/orders").with(customer(CUSTOMER_ID))
                        .contentType(MediaType.APPLICATION_JSON).content(CREATE_REQUEST))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        JsonNode created = jsonMapper.readTree(body);

        mockMvc.perform(get("/orders/{id}", created.get("id").asString()).with(customer(CUSTOMER_ID)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(created.get("id").asString()))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.totalAmount").value(26.00))
                .andExpect(jsonPath("$.items.length()").value(2));
    }

    @Test
    void getOrder_otherCustomersOrder_returnsNotFound() throws Exception {
        String body = mockMvc.perform(post("/orders").with(customer(CUSTOMER_ID))
                        .contentType(MediaType.APPLICATION_JSON).content(CREATE_REQUEST))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();

        mockMvc.perform(get("/orders/{id}", jsonMapper.readTree(body).get("id").asString())
                        .with(customer(UUID.randomUUID())))
                .andExpect(status().isNotFound());
    }

    @Test
    void getOrder_unknownId_returnsNotFound() throws Exception {
        mockMvc.perform(get("/orders/{id}", UUID.randomUUID()).with(customer(CUSTOMER_ID)))
                .andExpect(status().isNotFound());
    }

    @Test
    void createOrder_outboxWriteFails_rollsBackOrder() throws Exception {
        OutboxWriter spyTarget = AopTestUtils.getUltimateTargetObject(outboxWriter);
        doThrow(new IllegalStateException("outbox unavailable"))
                .when(spyTarget).save(anyString(), anyString(), any(UUID.class), any(MessageEnvelope.class));

        mockMvc.perform(post("/orders").with(customer(CUSTOMER_ID))
                        .contentType(MediaType.APPLICATION_JSON).content(CREATE_REQUEST))
                .andExpect(status().isInternalServerError());

        assertThat(countRows("orders")).isZero();
        assertThat(countRows("order_item")).isZero();
        assertThat(countRows("outbox_message")).isZero();
        assertThat(countRows("order_status_history")).isZero();
    }

    @Test
    void createOrder_insufficientStock_returnsUnprocessableAndPersistsNothing() throws Exception {
        stubInventory(1);

        mockMvc.perform(post("/orders").with(customer(CUSTOMER_ID))
                        .contentType(MediaType.APPLICATION_JSON).content(CREATE_REQUEST))
                .andExpect(status().isUnprocessableContent())
                .andExpect(jsonPath("$.title").value("Order rejected"));

        assertThat(countRows("orders")).isZero();
        assertThat(countRows("outbox_message")).isZero();
    }

    @Test
    void startup_kafkaAdmin_createsReserveStockCommandTopic() {
        Map<String, TopicDescription> topics = kafkaAdmin.describeTopics(Topics.INVENTORY_RESERVE_STOCK_COMMAND);

        assertThat(topics.get(Topics.INVENTORY_RESERVE_STOCK_COMMAND).partitions()).hasSize(3);
    }

    private static JwtRequestPostProcessor customer(UUID customerId) {
        return jwt().jwt(token -> token.subject(customerId.toString()));
    }

    private void stubInventory(int availableQuantity) {
        when(inventoryClient.getProducts(any())).thenReturn(Map.of(
                PRODUCT_ID, new InventoryProduct(PRODUCT_ID, new BigDecimal("10.50"), "EUR", availableQuantity),
                SECOND_PRODUCT_ID, new InventoryProduct(SECOND_PRODUCT_ID, new BigDecimal("5.00"), "EUR", availableQuantity)));
    }

    private int countRows(String table) {
        return jdbcTemplate.queryForObject("SELECT count(*) FROM " + table, Integer.class);
    }
}
