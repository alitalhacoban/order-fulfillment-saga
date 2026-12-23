package io.github.alitalhacoban.orderfulfillment.gateway;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@AutoConfigureMockMvc
@SpringBootTest(properties = "KEYCLOAK_ISSUER_URI=http://localhost:1")
class GatewayIssuerUnavailableTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void orders_signingKeysUnavailable_returnsServiceUnavailableProblem() throws Exception {
        TestTokenIssuer tokenIssuer = new TestTokenIssuer();
        String token = tokenIssuer.validToken("customer");
        tokenIssuer.stop();

        mockMvc.perform(get("/orders/1").header("Authorization", "Bearer " + token))
                .andExpect(status().isServiceUnavailable())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.title").value("Authentication unavailable"));
    }
}
