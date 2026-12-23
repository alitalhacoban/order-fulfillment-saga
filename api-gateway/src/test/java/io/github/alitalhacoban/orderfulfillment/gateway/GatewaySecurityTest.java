package io.github.alitalhacoban.orderfulfillment.gateway;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@AutoConfigureMockMvc
@SpringBootTest
class GatewaySecurityTest {

    private static final String NO_TOKEN = "none";
    private static final TestTokenIssuer TOKEN_ISSUER = new TestTokenIssuer();
    private static final List<String> RECEIVED_AUTHORIZATIONS = new CopyOnWriteArrayList<>();
    private static final HttpServer SERVICE = startService();

    @Autowired
    private MockMvc mockMvc;

    @DynamicPropertySource
    static void urls(DynamicPropertyRegistry registry) {
        String serviceUrl = "http://localhost:" + SERVICE.getAddress().getPort();
        registry.add("KEYCLOAK_ISSUER_URI", TOKEN_ISSUER::issuerUri);
        registry.add("ORDER_SERVICE_URL", () -> serviceUrl);
        registry.add("INVENTORY_SERVICE_URL", () -> serviceUrl);
    }

    @BeforeEach
    void clearReceivedRequests() {
        RECEIVED_AUTHORIZATIONS.clear();
    }

    @AfterAll
    static void stopServers() {
        SERVICE.stop(0);
        TOKEN_ISSUER.stop();
    }

    @Test
    void orders_validToken_forwardsTokenToService() throws Exception {
        String authorization = "Bearer " + TOKEN_ISSUER.validToken("customer");

        mockMvc.perform(get("/orders/1").header("Authorization", authorization))
                .andExpect(status().isNoContent());

        assertThat(RECEIVED_AUTHORIZATIONS).containsExactly(authorization);
    }

    @ParameterizedTest
    @MethodSource("rejectedTokens")
    void orders_rejectedToken_returnsUnauthorizedProblemWithoutCallingService(String token) throws Exception {
        mockMvc.perform(get("/orders/1").header("Authorization", "Bearer " + token))
                .andExpect(status().isUnauthorized())
                .andExpect(header().exists("WWW-Authenticate"))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.title").value("Unauthorized"));

        assertThat(RECEIVED_AUTHORIZATIONS).isEmpty();
    }

    @Test
    void orders_noToken_returnsUnauthorizedProblemWithoutCallingService() throws Exception {
        mockMvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().exists("WWW-Authenticate"))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.title").value("Unauthorized"));

        assertThat(RECEIVED_AUTHORIZATIONS).isEmpty();
    }

    @Test
    void products_getWithoutToken_reachesService() throws Exception {
        mockMvc.perform(get("/products"))
                .andExpect(status().isNoContent());

        assertThat(RECEIVED_AUTHORIZATIONS).containsExactly(NO_TOKEN);
    }

    @Test
    void products_postWithoutToken_returnsUnauthorized() throws Exception {
        mockMvc.perform(post("/products"))
                .andExpect(status().isUnauthorized());

        assertThat(RECEIVED_AUTHORIZATIONS).isEmpty();
    }

    static Stream<String> rejectedTokens() {
        return Stream.of(
                TOKEN_ISSUER.expiredToken("customer"),
                TOKEN_ISSUER.tokenWithWrongSignature("customer"),
                TOKEN_ISSUER.tokenFromOtherIssuer("customer"),
                "not-a-jwt");
    }

    private static HttpServer startService() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/", exchange -> {
                RECEIVED_AUTHORIZATIONS.add(
                        exchange.getRequestHeaders().getOrDefault("Authorization", List.of(NO_TOKEN)).getFirst());
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            });
            server.start();
            return server;
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
