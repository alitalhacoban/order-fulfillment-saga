package io.github.alitalhacoban.orderfulfillment.gateway;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "spring.http.clients.read-timeout=500ms")
class GatewayRoutingTest {

    private static final String PROBLEM_JSON = "application/problem+json";
    private static final String REJECTED_ORDER = """
            {"title":"Order rejected","status":422,"detail":"Insufficient stock"}""";

    private static final TestTokenIssuer TOKEN_ISSUER = new TestTokenIssuer();
    private static final CountDownLatch SHUTDOWN = new CountDownLatch(1);
    private static final HttpServer ORDER_SERVICE = startServer(GatewayRoutingTest::handleOrderRequest);
    private static final HttpServer INVENTORY_SERVICE = startServer(
            exchange -> respond(exchange, 200, "application/json", "inventory"));

    private static volatile ReceivedRequest lastRequest;

    @LocalServerPort
    private int port;

    @DynamicPropertySource
    static void serviceUrls(DynamicPropertyRegistry registry) {
        registry.add("KEYCLOAK_ISSUER_URI", TOKEN_ISSUER::issuerUri);
        registry.add("ORDER_SERVICE_URL", () -> url(ORDER_SERVICE.getAddress().getPort()));
        registry.add("INVENTORY_SERVICE_URL", () -> url(INVENTORY_SERVICE.getAddress().getPort()));
        registry.add("spring.cloud.gateway.server.webmvc.routes-map.stopped-service.uri", () -> url(unusedPort()));
        registry.add("spring.cloud.gateway.server.webmvc.routes-map.stopped-service.predicates[0]", () -> "Path=/stopped");
    }

    @BeforeEach
    void resetLastRequest() {
        lastRequest = null;
    }

    @AfterAll
    static void stopServers() {
        SHUTDOWN.countDown();
        ORDER_SERVICE.stop(0);
        INVENTORY_SERVICE.stop(0);
        TOKEN_ISSUER.stop();
    }

    @Test
    void createOrder_validRequest_forwardsBodyAndReturnsGatewayLocation() throws Exception {
        HttpResponse<String> response = post("/orders", "{\"customerId\":\"c1\"}");

        assertThat(response.statusCode()).isEqualTo(201);
        assertThat(response.headers().firstValue("Location")).hasValue(url(port) + "/orders/1");
        assertThat(lastRequest).isEqualTo(new ReceivedRequest("POST", "/orders", "{\"customerId\":\"c1\"}"));
    }

    @Test
    void createOrder_serviceReturnsProblem_passesItThroughUnchanged() throws Exception {
        HttpResponse<String> response = post("/orders", "reject");

        assertThat(response.statusCode()).isEqualTo(422);
        assertThat(response.headers().firstValue("Content-Type")).hasValue(PROBLEM_JSON);
        assertThat(response.body()).isEqualTo(REJECTED_ORDER);
    }

    @Test
    void getOrder_existingId_routesToOrderService() throws Exception {
        HttpResponse<String> response = get("/orders/1");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo("order");
        assertThat(lastRequest).isEqualTo(new ReceivedRequest("GET", "/orders/1", ""));
    }

    @Test
    void listProducts_queryParams_routesToInventoryServiceWithQuery() throws Exception {
        HttpResponse<String> response = get("/products?page=0&size=20&sort=sku,desc");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo("inventory");
        assertThat(lastRequest.method()).isEqualTo("GET");
        assertThat(URI.create(lastRequest.uri()).getPath()).isEqualTo("/products");
        assertThat(URI.create(lastRequest.uri()).getQuery().split("&"))
                .containsExactlyInAnyOrder("page=0", "size=20", "sort=sku,desc");
    }

    @Test
    void route_serviceStopped_returnsServiceUnavailableProblem() throws Exception {
        assertProblem(get("/stopped"), 503, "Service unavailable");
    }

    @Test
    void route_serviceTooSlow_returnsGatewayTimeoutProblem() throws Exception {
        assertProblem(get("/orders/slow"), 504, "Service timeout");
    }

    @Test
    void route_unknownPath_returnsNotFoundProblem() throws Exception {
        assertProblem(get("/unknown"), 404, "Not Found");
        assertThat(lastRequest).isNull();
    }

    private static void assertProblem(HttpResponse<String> response, int status, String title) {
        assertThat(response.statusCode()).isEqualTo(status);
        assertThat(response.headers().firstValue("Content-Type")).hasValue(PROBLEM_JSON);
        assertThat(response.body()).contains("\"title\":\"" + title + "\"");
    }

    private HttpResponse<String> get(String path) throws Exception {
        return send(authorizedRequest(path).build());
    }

    private HttpResponse<String> post(String path, String body) throws Exception {
        return send(authorizedRequest(path)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build());
    }

    private HttpRequest.Builder authorizedRequest(String path) {
        return HttpRequest.newBuilder(URI.create(url(port) + path))
                .header("Authorization", "Bearer " + TOKEN_ISSUER.validToken("customer"));
    }

    private HttpResponse<String> send(HttpRequest request) throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(request, HttpResponse.BodyHandlers.ofString());
        }
    }

    private static void handleOrderRequest(HttpExchange exchange) throws IOException {
        if (exchange.getRequestURI().getPath().endsWith("/slow")) {
            awaitShutdown();
            exchange.close();
        } else if (exchange.getRequestMethod().equals("GET")) {
            respond(exchange, 200, "application/json", "order");
        } else if (lastRequest.body().equals("reject")) {
            respond(exchange, 422, PROBLEM_JSON, REJECTED_ORDER);
        } else {
            exchange.getResponseHeaders().set("Location",
                    "http://" + exchange.getRequestHeaders().getFirst("Host") + "/orders/1");
            respond(exchange, 201, "application/json", "created");
        }
    }

    private static void awaitShutdown() {
        try {
            SHUTDOWN.await();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private static void respond(HttpExchange exchange, int status, String contentType, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    private static HttpServer startServer(HttpHandler handler) {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            server.createContext("/", exchange -> {
                lastRequest = new ReceivedRequest(
                        exchange.getRequestMethod(),
                        exchange.getRequestURI().toString(),
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                handler.handle(exchange);
            });
            server.start();
            return server;
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }

    private static int unusedPort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }

    private static String url(int port) {
        return "http://localhost:" + port;
    }

    private record ReceivedRequest(String method, String uri, String body) {
    }
}
