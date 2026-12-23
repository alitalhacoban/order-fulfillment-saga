package io.github.alitalhacoban.orderfulfillment.gateway;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;

final class TestTokenIssuer {

    private static final String KEY_ID = "test-key";

    private final RSAKey signingKey = generateKey();
    private final HttpServer server = startServer();

    String issuerUri() {
        return "http://localhost:" + server.getAddress().getPort();
    }

    String validToken(String subject) {
        return token(signingKey, issuerUri(), subject, Duration.ofMinutes(5));
    }

    String expiredToken(String subject) {
        return token(signingKey, issuerUri(), subject, Duration.ofMinutes(-5));
    }

    String tokenWithWrongSignature(String subject) {
        return token(generateKey(), issuerUri(), subject, Duration.ofMinutes(5));
    }

    String tokenFromOtherIssuer(String subject) {
        return token(signingKey, "http://localhost/other", subject, Duration.ofMinutes(5));
    }

    void stop() {
        server.stop(0);
    }

    private static String token(RSAKey key, String issuer, String subject, Duration timeToLive) {
        Instant expiresAt = Instant.now().plus(timeToLive);
        SignedJWT token = new SignedJWT(
                new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(KEY_ID).build(),
                new JWTClaimsSet.Builder()
                        .issuer(issuer)
                        .subject(subject)
                        .issueTime(Date.from(expiresAt.minus(Duration.ofMinutes(10))))
                        .expirationTime(Date.from(expiresAt))
                        .build());
        try {
            token.sign(new RSASSASigner(key));
        } catch (JOSEException ex) {
            throw new IllegalStateException(ex);
        }
        return token.serialize();
    }

    private static RSAKey generateKey() {
        try {
            return new RSAKeyGenerator(2048).keyID(KEY_ID).generate();
        } catch (JOSEException ex) {
            throw new IllegalStateException(ex);
        }
    }

    private HttpServer startServer() {
        byte[] keys = new JWKSet(signingKey.toPublicJWK()).toString().getBytes(StandardCharsets.UTF_8);
        try {
            HttpServer jwksServer = HttpServer.create(
                    new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            jwksServer.createContext("/protocol/openid-connect/certs", exchange -> {
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, keys.length);
                exchange.getResponseBody().write(keys);
                exchange.close();
            });
            jwksServer.start();
            return jwksServer;
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
